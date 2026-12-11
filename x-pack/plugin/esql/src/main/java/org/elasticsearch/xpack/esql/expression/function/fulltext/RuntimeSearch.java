/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.index.memory.MemoryIndex;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.FuzzyQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.similarities.BooleanSimilarity;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.ann.Fixed;
import org.elasticsearch.compute.ann.Position;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.expression.ConstantEvaluators;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.CandidateValues;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.index.mapper.TokenStreamMatching;
import org.elasticsearch.lucene.search.FuzzyQueries;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.planner.RuntimeSearchExecutionContext;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.compute.ann.Fixed.Scope.THREAD_LOCAL;
import static org.elasticsearch.index.query.MatchQueryBuilder.ANALYZER_FIELD;

/**
 * Runtime (per-row) evaluation of full-text functions on {@code text} expressions that are not index-mapped fields,
 * where there is no Lucene index to query. Instead, each value is analyzed on the fly and the resulting token stream
 * is matched directly against the analyzed query terms.
 * <p>
 * The block-level walking (multivalue any-value semantics, null handling, per-thread scratch) is shared here through
 * a single {@code Text} evaluator. How one value's tokens are matched is Elasticsearch's to say, and comes from
 * {@link TokenStreamMatching}: {@link TokenStreamMatching.AnyTerm} for {@code match},
 * {@link TokenStreamMatching.Phrase} for {@code match_phrase}. Each value's bytes are first scanned for the query's
 * terms with {@link CandidateValues}, which can skip the analysis.
 */
public final class RuntimeSearch {

    public static final String CONTENT_FIELD = "content_field";

    private static final Similarity BOOLEAN_SIMILARITY = new BooleanSimilarity();

    /**
     * Budget in bytes for the automata that {@link #prebuildFuzzyAutomata} keeps for one compiled query. The filter
     * and the score evaluator of a {@code match} each compile their own query, so each has its own budget. The
     * automata live as long as the query runs and are only charged to the circuit breaker once an evaluator of the
     * query evaluates its first page, so the budget is small relative to the heap. It still fits 32 distinct 20-character
     * terms at {@code fuzziness: AUTO} (two edits, about 360 KB of automata each) with room to spare.
     */
    static final long PREBUILT_FUZZY_AUTOMATA_BUDGET_BYTES = ByteSizeValue.ofMb(16).getBytes();

    private RuntimeSearch() {}

    /**
     * Exact (unanalyzed) value equality, shared by the runtime full-text functions for types that a pushed-down
     * query matches as a single term: {@code keyword} for {@code match} and {@code match_phrase} (and {@code ip},
     * {@code version} etc. for {@code match}, whose query value is converted up front).
     */
    @Evaluator(extraName = "BytesRef", allNullsIsNull = false)
    static boolean processBytesRef(
        @Position int position,
        BytesRefBlock fieldBlock,
        @Fixed BytesRef queryStringBytesRef,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) BytesRef scratch
    ) {
        if (fieldBlock == null) {
            return false;
        }

        return fieldBlock.hasValue(position, queryStringBytesRef, scratch);
    }

    /**
     * Matches one row's values by analyzing them, after scanning each value's bytes with {@code candidates}: a value
     * that contains none of the query's terms is skipped, and a value that contains one as a whole token matches,
     * both without analysis. Works on any block of bytes: a runtime column, a {@code TO_TEXT} expression or an
     * external dataset.
     */
    @Evaluator(extraName = "Text", warnExceptions = { IOException.class }, allNullsIsNull = false)
    static boolean processText(
        @Position int position,
        BytesRefBlock fieldBlock,
        @Fixed TokenStreamMatching.Matcher matcher,
        @Fixed CandidateValues candidates,
        @Fixed Analyzer analyzer,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) BytesRef scratch
    ) throws IOException {
        if (fieldBlock == null) {
            return false;
        }

        final var valueCount = fieldBlock.getValueCount(position);
        final var startIndex = fieldBlock.getFirstValueIndex(position);

        for (int valueIndex = startIndex; valueIndex < startIndex + valueCount; valueIndex++) {
            boolean foundMatch;
            scratch = fieldBlock.getBytesRef(valueIndex, scratch);
            final CandidateValues.Answer held = candidates.held(scratch);
            if (held == CandidateValues.Answer.NO) {
                continue;
            }
            if (held == CandidateValues.Answer.YES) {
                // The value holds a matching term as a whole token.
                return true;
            }
            // The analyzed token stream is matched directly; queries with options (or phrase queries under a
            // non-standard analyzer, where position gaps matter) take the Lucene MemoryIndex path instead.
            try (TokenStream stream = analyzer.tokenStream(CONTENT_FIELD, scratch.utf8ToString())) {
                stream.reset();
                foundMatch = matcher.matches(stream);
                stream.end();
            }
            if (foundMatch) {
                return true;
            }
        }
        return false;
    }

    /**
     * Builds an {@link ExpressionEvaluator.Factory} for runtime {@code text} matching when the caller supplies a
     * {@link org.elasticsearch.xpack.esql.core.querydsl.query.Query} (e.g. a {@code MatchQuery} with options).
     * The query is compiled once into a Lucene {@link Query} against a synthetic
     * {@link RuntimeSearchExecutionContext}, and each row is then matched by indexing its value into a temporary
     * {@link MemoryIndex}. Like an indexed text field's {@code search_analyzer}/{@code analyzer} pair, the
     * {@code queryAnalyzer} covers the query string and the {@code valuesAnalyzer} covers the per-row values;
     * {@code null} selects the standard analyzer for either.
     */
    public static ExpressionEvaluator.Factory textEvaluatorForQuery(
        Source source,
        ExpressionEvaluator.Factory fieldEvaluator,
        org.elasticsearch.xpack.esql.core.querydsl.query.Query query,
        @Nullable NamedAnalyzer queryAnalyzer,
        @Nullable NamedAnalyzer valuesAnalyzer
    ) {
        CompiledQuery compiled = compileQuery(query, queryAnalyzer == null ? Lucene.STANDARD_ANALYZER : queryAnalyzer);
        Query luceneQuery = compiled.query();
        if (luceneQuery instanceof MatchAllDocsQuery) {
            return ConstantEvaluators.CONSTANT_TRUE_FACTORY;
        }
        if (luceneQuery instanceof MatchNoDocsQuery) {
            return ConstantEvaluators.CONSTANT_FALSE_FACTORY;
        }
        final NamedAnalyzer values = valuesAnalyzer == null ? Lucene.STANDARD_ANALYZER : valuesAnalyzer;
        // The position increment gap does not change the tokens, so the prefilter is built from the unwrapped
        // analyzer.
        return new MemoryChargingEvaluatorFactory(
            new RuntimeSearchTextWithLuceneQueryEvaluator.Factory(
                source,
                fieldEvaluator,
                withPositionIncrementGap(values),
                luceneQuery,
                CandidateValues.valuesSpellTheirTokens(values)
                    ? CandidateValues.of(luceneQuery, CONTENT_FIELD).readingTokensOf(values)
                    : CandidateValues.ANY,
                context -> new MemoryIndex(),
                context -> new BytesRef()
            ),
            compiled.ramBytes()
        );
    }

    /**
     * The scoring counterpart of {@link #textEvaluatorForQuery}: builds an {@link ExpressionEvaluator.Factory}
     * evaluating per-row scores for the same compiled Lucene query. Scores use {@link BooleanSimilarity} — a
     * matching clause scores its boost, with no corpus statistics involved — so a match query scores
     * {@code boost x matched terms} and a phrase query scores its boost. A query rewriting to match-all
     * ({@code zero_terms_query: all}) scores a constant 1.0 and match-none scores 0.0.
     */
    public static ExpressionEvaluator.Factory textScoreEvaluatorForQuery(
        Source source,
        ExpressionEvaluator.Factory fieldEvaluator,
        org.elasticsearch.xpack.esql.core.querydsl.query.Query query,
        @Nullable NamedAnalyzer queryAnalyzer,
        @Nullable NamedAnalyzer valuesAnalyzer
    ) {
        CompiledQuery compiled = compileQuery(query, queryAnalyzer == null ? Lucene.STANDARD_ANALYZER : queryAnalyzer);
        Query luceneQuery = compiled.query();
        if (luceneQuery instanceof MatchAllDocsQuery) {
            return ConstantEvaluators.constantDouble(1.0);
        }
        if (luceneQuery instanceof MatchNoDocsQuery) {
            return ConstantEvaluators.constantDouble(0.0);
        }
        return new MemoryChargingEvaluatorFactory(
            new RuntimeSearchScoreLuceneQueryEvaluator.Factory(
                source,
                fieldEvaluator,
                withPositionIncrementGap(valuesAnalyzer == null ? Lucene.STANDARD_ANALYZER : valuesAnalyzer),
                luceneQuery,
                context -> new MemoryIndex(),
                context -> new BytesRef()
            ),
            compiled.ramBytes()
        );
    }

    /**
     * Compiles an ES|QL query into a Lucene {@link Query} on {@link #CONTENT_FIELD} against a synthetic
     * {@link RuntimeSearchExecutionContext} using the given analyzer, which must be the analyzer the per-row
     * evaluator indexes with so tokenization stays consistent. Fuzzy clauses come back with their automata
     * prebuilt, see {@link #prebuildFuzzyAutomata}.
     */
    static CompiledQuery compileQuery(org.elasticsearch.xpack.esql.core.querydsl.query.Query query, NamedAnalyzer namedAnalyzer) {
        RuntimeSearchExecutionContext context = RuntimeSearchExecutionContext.create(List.of(CONTENT_FIELD), namedAnalyzer);
        Query luceneQuery;
        try {
            luceneQuery = query.toQueryBuilder().toQuery(context);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        FuzzyAutomataPrebuilder prebuilder = new FuzzyAutomataPrebuilder(PREBUILT_FUZZY_AUTOMATA_BUDGET_BYTES);
        return new CompiledQuery(prebuilder.rewrite(luceneQuery), context.getQueryConstructionMemoryUsed() + prebuilder.bytesOverEstimate);
    }

    /**
     * A compiled Lucene query and the bytes to charge the circuit breaker for holding it.
     *
     * @param ramBytes what building the query charged the {@link RuntimeSearchExecutionContext}, which is what
     *                 {@code _search} charges for the same query on an index of unknown segment count, plus the bytes
     *                 by which prebuilt fuzzy automata exceed the estimate included in that charge. It is at least the
     *                 {@link PrebuiltFuzzyQuery#ramBytesUsed} of the query's prebuilt clauses.
     */
    record CompiledQuery(Query query, long ramBytes) {}

    /**
     * Replaces each {@link FuzzyQuery} with edits in a compiled query by a {@link PrebuiltFuzzyQuery}, so the
     * automata are built once instead of on every per-row rewrite against the {@link MemoryIndex}. Equal clauses,
     * such as a repeated word, share one instance. Clauses that don't fit in what is left of
     * {@link #PREBUILT_FUZZY_AUTOMATA_BUDGET_BYTES} stay plain {@link FuzzyQuery}s and keep rebuilding their automata
     * per row. The walk covers the {@link BooleanQuery} and {@link BoostQuery} wrappers a compiled {@code match} query can
     * contain and returns the same instance for any subtree it leaves unchanged.
     */
    static Query prebuildFuzzyAutomata(Query query) {
        return prebuildFuzzyAutomata(query, PREBUILT_FUZZY_AUTOMATA_BUDGET_BYTES);
    }

    /** Like {@link #prebuildFuzzyAutomata(Query)} with an explicit budget, for tests. */
    static Query prebuildFuzzyAutomata(Query query, long budgetBytes) {
        return new FuzzyAutomataPrebuilder(budgetBytes).rewrite(query);
    }

    private static final class FuzzyAutomataPrebuilder {
        private final Map<FuzzyQuery, FuzzyQuery> prebuilt = new HashMap<>();
        private long remainingBytes;
        /** Bytes by which the prebuilt automata exceed the estimates that building the query charged for their clauses. */
        private long bytesOverEstimate;

        FuzzyAutomataPrebuilder(long budgetBytes) {
            this.remainingBytes = budgetBytes;
        }

        Query rewrite(Query query) {
            if (query instanceof FuzzyQuery fuzzy && fuzzy.getMaxEdits() > 0) {
                return prebuilt.computeIfAbsent(fuzzy, this::prebuild);
            }
            if (query instanceof BooleanQuery bool) {
                BooleanQuery.Builder builder = new BooleanQuery.Builder().setMinimumNumberShouldMatch(bool.getMinimumNumberShouldMatch());
                boolean changed = false;
                for (BooleanClause clause : bool.clauses()) {
                    Query rewritten = rewrite(clause.query());
                    changed |= rewritten != clause.query();
                    builder.add(rewritten, clause.occur());
                }
                return changed ? builder.build() : bool;
            }
            if (query instanceof BoostQuery boost) {
                Query rewritten = rewrite(boost.getQuery());
                return rewritten == boost.getQuery() ? boost : new BoostQuery(rewritten, boost.getBoost());
            }
            return query;
        }

        private FuzzyQuery prebuild(FuzzyQuery fuzzy) {
            // Skips building automata that the estimate already rules out. The estimate scales with the segment count,
            // and the per-row MemoryIndex has one segment.
            if (FuzzyQueries.estimateBytes(fuzzy, 1) > remainingBytes) {
                return fuzzy;
            }
            PrebuiltFuzzyQuery query = new PrebuiltFuzzyQuery(fuzzy);
            // The estimate charges nothing for the prefix, but the automata hold it, so they can be larger than estimated
            if (query.ramBytesUsed() > remainingBytes) {
                return fuzzy;
            }
            remainingBytes -= query.ramBytesUsed();
            bytesOverEstimate += Math.max(
                0,
                query.ramBytesUsed() - FuzzyQueries.estimateBytes(fuzzy, FuzzyQueries.DEFAULT_SEGMENT_COUNT_WHEN_UNKNOWN)
            );
            return query;
        }
    }

    /**
     * The values of a multivalued position are indexed as one document, so give the analyzer the same position
     * increment gap as an indexed text field, keeping phrases from matching across value boundaries.
     */
    private static NamedAnalyzer withPositionIncrementGap(NamedAnalyzer analyzer) {
        return new NamedAnalyzer(analyzer, TextFieldMapper.Defaults.POSITION_INCREMENT_GAP);
    }

    /**
     * Resolves the {@code analyzer} entry of a full-text function's options map into a {@link NamedAnalyzer}
     * through the evaluator context's registry lookup. Returns {@code null} when no analyzer was requested.
     * Option map values are untyped ({@code Options.populateMap} does not guarantee {@code String} for keyword
     * options), so the conversion is centralized here.
     */
    @Nullable
    public static NamedAnalyzer resolveNamedAnalyzer(Map<String, Object> options, EvaluatorMapper.ToEvaluator toEvaluator) {
        Object analyzerName = options.get(ANALYZER_FIELD.getPreferredName());
        return analyzerName == null ? null : resolveNamedAnalyzer(BytesRefs.toString(analyzerName), toEvaluator);
    }

    /**
     * Resolves an analyzer name (e.g. the values analyzer declared through {@code TO_TEXT}) into a
     * {@link NamedAnalyzer} through the evaluator context's registry lookup. Returns {@code null} for a
     * {@code null} name.
     */
    @Nullable
    public static NamedAnalyzer resolveNamedAnalyzer(@Nullable String name, EvaluatorMapper.ToEvaluator toEvaluator) {
        if (name == null) {
            return null;
        }
        Analyzer analyzer = toEvaluator.getAnalyzer(name);
        // Registry lookups return NamedAnalyzer in practice, but the interface only promises Analyzer
        return analyzer instanceof NamedAnalyzer namedAnalyzer ? namedAnalyzer : new NamedAnalyzer(name, AnalyzerScope.GLOBAL, analyzer);
    }

    @Evaluator(extraName = "TextWithLuceneQuery", warnExceptions = { IOException.class }, allNullsIsNull = false)
    static boolean processText(
        @Position int position,
        BytesRefBlock fieldBlock,
        @Fixed Analyzer analyzer,
        @Fixed Query query,
        @Fixed CandidateValues candidates,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) MemoryIndex memoryIndex,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) BytesRef scratch
    ) throws IOException {
        if (fieldBlock == null) {
            return false;
        }
        final var valueCount = fieldBlock.getValueCount(position);
        final var startIndex = fieldBlock.getFirstValueIndex(position);
        if (valueCount == 0) {
            return false;
        }
        // Scan the row's values as one document, before indexing them.
        final BytesRef read = scratch;
        switch (candidates.held(valueCount, index -> fieldBlock.getBytesRef(startIndex + index, read))) {
            case NO -> {
                return false;
            }
            case YES -> {
                // The values hold the matching tokens, so indexing them would match too.
                return true;
            }
            case MAYBE -> {
            }
        }

        // All values of the position form one document, like an indexed multivalued text field: query terms may
        // match across values, while the analyzer's position increment gap keeps phrases within a single value.
        memoryIndex.reset();
        for (int valueIndex = startIndex; valueIndex < startIndex + valueCount; valueIndex++) {
            scratch = fieldBlock.getBytesRef(valueIndex, scratch);
            memoryIndex.addField(CONTENT_FIELD, scratch.utf8ToString(), analyzer);
        }
        IndexSearcher searcher = memoryIndex.createSearcher();

        TopDocs topDocs = searcher.search(query, 1);
        return topDocs.scoreDocs.length > 0;
    }

    /**
     * The scoring counterpart of {@code TextWithLuceneQuery} above: the same one-document-per-row {@link MemoryIndex}
     * evaluation, but returning the query's {@link #BOOLEAN_SIMILARITY} score instead of whether it matched.
     */
    @Evaluator(extraName = "ScoreLuceneQuery", allNullsIsNull = false)
    static double scoreLuceneQuery(
        @Position int position,
        BytesRefBlock fieldBlock,
        @Fixed Analyzer analyzer,
        @Fixed Query query,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) MemoryIndex memoryIndex,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) BytesRef scratch
    ) {
        if (fieldBlock == null) {
            return 0.0;
        }
        final var valueCount = fieldBlock.getValueCount(position);
        final var startIndex = fieldBlock.getFirstValueIndex(position);
        if (valueCount == 0) {
            return 0.0;
        }

        memoryIndex.reset();
        for (int valueIndex = startIndex; valueIndex < startIndex + valueCount; valueIndex++) {
            scratch = fieldBlock.getBytesRef(valueIndex, scratch);
            memoryIndex.addField(CONTENT_FIELD, scratch.utf8ToString(), analyzer);
        }
        IndexSearcher searcher = memoryIndex.createSearcher();
        searcher.setSimilarity(BOOLEAN_SIMILARITY);

        try {
            TopDocs topDocs = searcher.search(query, 1);
            return topDocs.scoreDocs.length > 0 ? topDocs.scoreDocs[0].score : 0.0;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Scores 1.0 when the wrapped boolean match evaluator matched, 0.0 otherwise. Used for the runtime paths whose
     * pushed-down counterpart scores a constant under {@link #BOOLEAN_SIMILARITY}: exact (non-text) matches and
     * phrase matches, whose single clause scores its boost — 1.0 whenever options don't apply.
     */
    @Evaluator(extraName = "ScoreFromBoolean", allNullsIsNull = false)
    static double scoreFromBoolean(@Position int position, BooleanBlock matches) {
        if (matches == null || matches.isNull(position)) {
            return 0.0;
        }
        return matches.getBoolean(matches.getFirstValueIndex(position)) ? 1.0 : 0.0;
    }
}
