/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.LowerCaseFilter;
import org.apache.lucene.analysis.TokenFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.ngram.NGramTokenizer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.FuzzyQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.MultiTermQuery.RewriteMethod;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.IntsRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.CharacterRunAutomaton;
import org.apache.lucene.util.automaton.FiniteStringsIterator;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.geo.ShapeRelation;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.search.AutomatonQueries;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.time.DateMathParser;
import org.elasticsearch.common.unit.Fuzziness;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnBuilder.CollisionPolicy;
import org.elasticsearch.escf.EscfColumnCursor;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfColumnTransforms;
import org.elasticsearch.escf.LuceneBinaryColumn;
import org.elasticsearch.escf.LuceneLongColumn;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.LowercaseNormalizer;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.plain.StringBinaryIndexFieldData;
import org.elasticsearch.index.mapper.ArrayOrderBinaryDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.BatchMappingContext;
import org.elasticsearch.index.mapper.BinaryDocValuesFormat;
import org.elasticsearch.index.mapper.BinaryDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.ColumnarBinaryDocValuesField;
import org.elasticsearch.index.mapper.ColumnarNullPolicy;
import org.elasticsearch.index.mapper.ColumnarPayloadBinaryDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.CompositeSyntheticFieldLoader;
import org.elasticsearch.index.mapper.CustomDocValuesField;
import org.elasticsearch.index.mapper.DocumentParserContext;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MappingParserContext;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.index.mapper.SourceValueFetcher;
import org.elasticsearch.index.mapper.SubFieldPath;
import org.elasticsearch.index.mapper.TextFamilyFieldType;
import org.elasticsearch.index.mapper.TextSearchInfo;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromBinaryMultiSeparateCountBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromCustomBinaryBlockLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.lucene.search.FuzzyQueries;
import org.elasticsearch.lucene.search.cost.TermsQueryCostEstimator;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.wildcard.WildcardDocValuesField;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.elasticsearch.index.mapper.Mapper.IgnoreAbove.getIgnoreAboveDefaultValue;

/**
 * A {@link FieldMapper} for indexing fields with ngrams for efficient wildcard matching
 */
public class WildcardFieldMapper extends FieldMapper {

    public static final String CONTENT_TYPE = "wildcard";
    public static final short MAX_CLAUSES_IN_APPROXIMATION_QUERY = 10;
    /**
     * Maximum ngrams to use when building an approximation query
     */
    static final int MAX_NGRAMS_PER_VALUE = 8;
    /**
     * The most indexed forms a single ngram of a case-insensitive query is looked up under before it is left unconstrained. This is a
     * safety net. The index stores ngrams of {@link #NGRAM_SIZE} (3) characters, and no character currently has more than three
     * case variants that are indexed differently, so an ngram has at most 3 * 3 * 3 = 27 forms. 64 = 4 * 4 * 4 leaves room for
     * characters to gain a fourth such variant in a later Unicode or Lucene version without the limit taking effect.
     * {@code WildcardFieldMapperTests#testCaseInsensitiveNgramFormsStayWithinLimit} fails if the real maximum ever exceeds it.
     */
    static final int MAX_CASE_INSENSITIVE_NGRAM_FORMS = 64;

    // Lucene folds Unicode case for the deprecated ASCII flag too, so a query using it needs the same approximation
    @SuppressWarnings("deprecation")
    private static final int CASE_INSENSITIVE_MATCH_FLAGS = RegExp.CASE_INSENSITIVE | RegExp.ASCII_CASE_INSENSITIVE;
    private static final int WILDCARD_TERMS_EXPANSION_LIMIT = 16;
    public static final int NGRAM_SIZE = 3;

    static final NamedAnalyzer WILDCARD_ANALYZER_7_10 = new NamedAnalyzer("_wildcard_7_10", AnalyzerScope.GLOBAL, new Analyzer() {
        @Override
        public TokenStreamComponents createComponents(String fieldName) {
            Tokenizer tokenizer = new NGramTokenizer(NGRAM_SIZE, NGRAM_SIZE);
            TokenStream tok = new LowerCaseFilter(tokenizer);
            tok = new PunctuationFoldingFilter(tok);
            return new TokenStreamComponents(tokenizer::setReader, tok);
        }
    });

    @Deprecated
    // @deprecated - used for BWC with elasticsearch 7.9
    static final NamedAnalyzer WILDCARD_ANALYZER_7_9 = new NamedAnalyzer("_wildcard", AnalyzerScope.GLOBAL, new Analyzer() {
        @Override
        public TokenStreamComponents createComponents(String fieldName) {
            Tokenizer tokenizer = new NGramTokenizer(NGRAM_SIZE, NGRAM_SIZE);
            TokenStream tok = new LowerCaseFilter(tokenizer);
            return new TokenStreamComponents(tokenizer::setReader, tok);
        }
    });

    public static final class PunctuationFoldingFilter extends TokenFilter {
        private final CharTermAttribute termAtt = addAttribute(CharTermAttribute.class);

        /**
         * Create a new PunctuationFoldingFilter, that normalizes token text such that even-numbered ascii values
         * are made odd and punctuation is replaced with /
         *
         * @param in TokenStream to filter
         */
        public PunctuationFoldingFilter(TokenStream in) {
            super(in);
        }

        @Override
        public boolean incrementToken() throws IOException {
            if (input.incrementToken()) {
                normalize(termAtt.buffer(), 0, termAtt.length());
                return true;
            } else return false;
        }

        public static String normalize(String s) {
            char[] chars = s.toCharArray();
            normalize(chars, 0, chars.length);
            return new String(chars);
        }

        /**
         * Normalizes a token
         */
        public static void normalize(final char[] buffer, final int offset, final int limit) {
            assert buffer.length >= limit;
            assert 0 <= offset && offset <= buffer.length;
            for (int i = offset; i < limit;) {
                int codepoint = Character.codePointAt(buffer, i, limit);
                i += Character.toChars(normalize(codepoint), buffer, i);
            }
        }

        private static int normalize(int codepoint) {
            if (codepoint == TOKEN_START_OR_END_CHAR) {
                return codepoint;
            }
            if (Character.isLetterOrDigit(codepoint) == false) {
                // Replace non letters or digits with /
                return 47;
            }
            // All other ascii characters, normalize even numbers to prior odd.
            if (codepoint > 48 && codepoint <= 128 && codepoint % 2 == 0) {
                // Odd ascii chars in 0-9 a-z range.
                return codepoint - 1;
            } else {
                // return even ascii char or non-ascii chars
                return codepoint;
            }
        }

    }

    public static class Defaults {
        public static final FieldType FIELD_TYPE = new FieldType();
        static {
            FIELD_TYPE.setTokenized(false);
            FIELD_TYPE.setIndexOptions(IndexOptions.DOCS);
            FIELD_TYPE.setStoreTermVectorOffsets(false);
            FIELD_TYPE.setOmitNorms(true);
            FIELD_TYPE.freeze();
        }
        public static final TextSearchInfo TEXT_SEARCH_INFO = new TextSearchInfo(
            FIELD_TYPE,
            null,
            Lucene.KEYWORD_ANALYZER,
            Lucene.KEYWORD_ANALYZER
        );
    }

    public static class Builder extends FieldMapper.Builder {

        final int ignoreAboveDefault;
        final Parameter<Integer> ignoreAbove;
        final Parameter<String> nullValue = Parameter.stringParam("null_value", false, null).acceptsNull();

        final Parameter<Map<String, String>> meta = Parameter.metaParam();

        final IndexMode indexMode;
        final IndexVersion indexCreatedVersion;
        final boolean storeIgnoredFieldsInBinaryDocValues;
        final BinaryDocValuesFormat binaryFormat;

        public Builder(final String name, IndexVersion indexVersionCreated) {
            this(name, getIgnoreAboveDefaultValue(IndexMode.STANDARD, indexVersionCreated), IndexMode.STANDARD, indexVersionCreated, true);
        }

        private Builder(String name, MappingParserContext mappingParserContext) {
            this(
                name,
                mappingParserContext.getIndexSettings().getIgnoreAbove(),
                mappingParserContext.getIndexSettings().getMode(),
                mappingParserContext.indexVersionCreated(),
                mappingParserContext.getIndexSettings()
                    .getIndexVersionCreated()
                    .onOrAfter(IndexVersions.STORE_IGNORED_WILDCARD_FIELDS_IN_BINARY_DOC_VALUES)
                    && mappingParserContext.getIndexSettings().useTimeSeriesDocValuesFormat()
            );
        }

        private Builder(
            String name,
            int ignoreAboveDefault,
            IndexMode indexMode,
            IndexVersion indexCreatedVersion,
            boolean storeIgnoredFieldsInBinaryDocValues
        ) {
            super(name);
            this.ignoreAboveDefault = ignoreAboveDefault;
            this.indexMode = indexMode;
            this.indexCreatedVersion = indexCreatedVersion;
            this.storeIgnoredFieldsInBinaryDocValues = storeIgnoredFieldsInBinaryDocValues;
            if (indexMode.isStrictColumnar()) {
                // The codec stores the column, so the column is written in the payload it reads. Older indices keep their format.
                this.binaryFormat = indexCreatedVersion.onOrAfter(IndexVersions.COLUMNAR_WILDCARD_PAYLOAD)
                    ? BinaryDocValuesFormat.COLUMNAR_PAYLOAD
                    : BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL;
                assert binaryFormat != BinaryDocValuesFormat.COLUMNAR_PAYLOAD
                    || ColumnarNullPolicy.dropsNulls(indexMode, indexCreatedVersion) : "a columnar payload holds no null slots";
            } else {
                this.binaryFormat = BinaryDocValuesFormat.SEPARATE_COUNT;
            }
            this.ignoreAbove = Parameter.ignoreAboveParam(ignoreAboveDefault);
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] { ignoreAbove, nullValue, meta };
        }

        Builder ignoreAbove(int ignoreAbove) {
            this.ignoreAbove.setValue(ignoreAbove);
            return this;
        }

        Builder nullValue(String nullValue) {
            this.nullValue.setValue(nullValue);
            return this;
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        @Override
        public WildcardFieldMapper build(MapperBuilderContext context) {
            return new WildcardFieldMapper(
                leafName(),
                new WildcardFieldType(context.buildFullName(leafName()), indexCreatedVersion, meta.get(), this, binaryFormat),
                context.isSourceSynthetic(),
                builderParams(this, context),
                this
            );
        }
    }

    public static final TypeParser PARSER = createTypeParserWithLegacySupport(Builder::new);

    public static final char TOKEN_START_OR_END_CHAR = 0;
    public static final String TOKEN_START_STRING = Character.toString(TOKEN_START_OR_END_CHAR);
    public static final String TOKEN_END_STRING = TOKEN_START_STRING + TOKEN_START_STRING;

    public static final class WildcardFieldType extends MappedFieldType {

        static Analyzer lowercaseNormalizer = new LowercaseNormalizer();

        private final String nullValue;
        private final NamedAnalyzer analyzer;
        private final IgnoreAbove ignoreAbove;
        private final IndexVersion indexVersion;
        private final BinaryDocValuesFormat binaryFormat;
        private final QueryNgrams caseSensitiveNgrams = new CaseSensitiveNgrams();

        private WildcardFieldType(
            String name,
            IndexVersion version,
            Map<String, String> meta,
            Builder builder,
            BinaryDocValuesFormat binaryFormat
        ) {
            super(name, IndexType.terms(true, true), false, meta);
            this.indexVersion = version;
            if (version.onOrAfter(IndexVersions.V_7_10_0)) {
                this.analyzer = WILDCARD_ANALYZER_7_10;
            } else {
                this.analyzer = WILDCARD_ANALYZER_7_9;
            }
            this.nullValue = builder.nullValue.getValue();
            this.ignoreAbove = new IgnoreAbove(builder.ignoreAbove.getValue(), builder.indexMode, builder.indexCreatedVersion);
            this.binaryFormat = binaryFormat;
        }

        /**
         * Which framing a reader of this field's binary doc values has to decode. Strictly columnar indices keep values in document
         * order, either inline in the column ({@link BinaryDocValuesFormat#ARRAY_ORDER_INLINE_NULL}) or as the ColumNAR codec's payload
         * ({@link BinaryDocValuesFormat#COLUMNAR_PAYLOAD}), so that array order and duplicates survive a synthetic {@code _source}
         * round trip.
         */
        BinaryDocValuesFormat binaryFormat() {
            return binaryFormat;
        }

        /**
         * The field is there if the document wrote at least one slot for it, null slots included. A document whose slots are all
         * null has no binary doc value, only the companion count, so the count is what says so. See
         * {@link org.elasticsearch.index.mapper.TextFamilyFieldType#existsQuery}, which reaches the same answer for the string
         * types that share a base with each other; wildcard does not, so it states it here.
         */
        @Override
        public Query existsQuery(SearchExecutionContext context) {
            if (binaryFormat() == BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL) {
                return new FieldExistsQuery(name() + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX);
            }
            return super.existsQuery(context);
        }

        @Override
        public boolean mayExistInIndex(SearchExecutionContext context) {
            return context.fieldExistsInIndex(name());
        }

        @Override
        public TextSearchInfo getTextSearchInfo() {
            return Defaults.TEXT_SEARCH_INFO;
        }

        @Override
        public Query normalizedWildcardQuery(String value, MultiTermQuery.RewriteMethod method, SearchExecutionContext context) {
            return wildcardQuery(value, method, false, context);
        }

        @Override
        public Query wildcardQuery(String wildcardPattern, RewriteMethod method, boolean caseInsensitive, SearchExecutionContext context) {
            QueryNgrams ngrams = caseInsensitive ? new CaseInsensitiveNgrams(MAX_CASE_INSENSITIVE_NGRAM_FORMS) : caseSensitiveNgrams;
            return buildWildcardQuery(wildcardPattern, ngrams, context);
        }

        Query buildWildcardQuery(String wildcardPattern, QueryNgrams ngrams, SearchExecutionContext context) {
            boolean caseInsensitive = ngrams.caseInsensitive();
            BooleanQuery.Builder rewritten = new BooleanQuery.Builder();
            Integer numClauses = getApproxWildCardQuery(wildcardPattern, rewritten, ngrams);
            if (numClauses == null) {
                // We have no concrete characters and no length requirement, e.g. * or **, so every value matches
                return new FieldExistsQuery(name());
            }
            if (numClauses > 0) {
                // We can accelerate execution with the ngram query
                BooleanQuery approxQuery = rewritten.build();
                return BinaryDvConfirmedQuery.fromWildcardQuery(
                    approxQuery,
                    name(),
                    wildcardPattern,
                    caseInsensitive,
                    binaryFormat(),
                    breakerOf(context)
                );
            } else {
                return BinaryDvConfirmedQuery.fromWildcardQuery(
                    Queries.ALL_DOCS_INSTANCE,
                    name(),
                    wildcardPattern,
                    caseInsensitive,
                    binaryFormat(),
                    breakerOf(context)
                );
            }
        }

        /** Callers such as the field type tests build queries without a context, and so without a breaker. */
        private static CircuitBreaker breakerOf(@Nullable SearchExecutionContext context) {
            return context == null ? null : context.getCircuitBreaker();
        }

        private Integer getApproxWildCardQuery(String wildcardPattern, BooleanQuery.Builder rewritten, QueryNgrams ngrams) {
            // Break search term into tokens
            Set<QueryNgram> tokens = new LinkedHashSet<>();
            boolean matchAll = breakIntoTokens(wildcardPattern, tokens, ngrams::addTokens);
            if (matchAll) {
                // We have no concrete characters and no length requirement, e.g. * or **, so every value matches
                return null;
            }
            int clauseCount = 0;
            for (QueryNgram ngram : selectNgrams(tokens)) {
                addFormsClause(ngram, rewritten, Occur.MUST);
                clauseCount++;
            }
            return clauseCount;
        }

        /**
         * Picks the ngrams that a value is looked up by. Every one of them must be present in a
         * matching document, so any subset still finds every match.
         * <p>
         * Ngrams that leave their text unconstrained match every document and are never chosen, unless
         * nothing else is left: then one is kept, so that the caller still sees a pattern it has
         * understood. Up to {@link #MAX_NGRAMS_PER_VALUE} of the others are all used. When there are
         * more, they are spread evenly over the value, always including its first and last.
         */
        static List<QueryNgram> selectNgrams(Set<QueryNgram> ngrams) {
            List<QueryNgram> constrained = ngrams.stream().filter(ngram -> ngram.forms().isEmpty() == false).toList();
            if (constrained.isEmpty()) {
                return ngrams.isEmpty() ? List.of() : List.of(ngrams.iterator().next());
            }
            if (constrained.size() <= MAX_NGRAMS_PER_VALUE) {
                return constrained;
            }
            List<QueryNgram> selected = new ArrayList<>(MAX_NGRAMS_PER_VALUE);
            for (int i = 0; i < MAX_NGRAMS_PER_VALUE; i++) {
                selected.add(constrained.get((int) Math.round((double) i * (constrained.size() - 1) / (MAX_NGRAMS_PER_VALUE - 1))));
            }
            return selected;
        }

        private <T> boolean breakIntoTokens(String wildcardPattern, Set<T> tokens, BiConsumer<Set<T>, String> tokenizer) {
            String ngramIndexPattern = addLineEndChars(wildcardPattern);
            StringBuilder sequence = new StringBuilder();
            int numWildcardChars = 0;
            for (int i = 0; i < ngramIndexPattern.length();) {
                final int c = ngramIndexPattern.codePointAt(i);
                int length = Character.charCount(c);
                switch (c) {
                    case WildcardQuery.WILDCARD_STRING:
                        if (sequence.length() > 0) {
                            tokenizer.accept(tokens, sequence.toString());
                            sequence = new StringBuilder();
                        }
                        break;
                    case WildcardQuery.WILDCARD_CHAR:
                        if (sequence.length() > 0) {
                            tokenizer.accept(tokens, sequence.toString());
                            sequence = new StringBuilder();
                        }
                        numWildcardChars++;
                        break;
                    case WildcardQuery.WILDCARD_ESCAPE:
                        // add the next codepoint instead, if it exists
                        if (i + length < ngramIndexPattern.length()) {
                            final int nextChar = ngramIndexPattern.codePointAt(i + length);
                            length += Character.charCount(nextChar);
                            sequence.append(Character.toChars(nextChar));
                        } else {
                            sequence.append(Character.toChars(c));
                        }
                        break;

                    default:
                        sequence.append(Character.toChars(c));
                }
                i += length;
            }

            if (sequence.length() > 0) {
                tokenizer.accept(tokens, sequence.toString());
            }
            // Only a pattern with no concrete characters and no ? matches every value. Each ? needs a character, so a pattern
            // such as ??* still has a minimum length, which only the check against the stored value can enforce.
            return tokens.isEmpty() && numWildcardChars == 0;
        }

        @Override
        public Query automatonQuery(
            Supplier<Automaton> automatonSupplier,
            Supplier<CharacterRunAutomaton> characterRunAutomatonSupplier,
            @Nullable MultiTermQuery.RewriteMethod method,
            SearchExecutionContext context,
            String description
        ) {
            Automaton automaton = automatonSupplier.get();
            if (Operations.isTotal(automaton)) {
                return existsQuery(context);
            }
            // No ngram acceleration is possible for an opaque union automaton, so use existsQuery
            // as the approximation and let the doc-values scan do the real filtering.
            return BinaryDvConfirmedQuery.fromAutomaton(
                existsQuery(context),
                name(),
                automatonSupplier,
                description,
                binaryFormat(),
                breakerOf(context)
            );
        }

        @Override
        public Query regexpQuery(
            String value,
            int syntaxFlags,
            int matchFlags,
            int maxDeterminizedStates,
            RewriteMethod method,
            SearchExecutionContext context
        ) {
            if (value.length() == 0) {
                return Queries.NO_DOCS_INSTANCE;
            }

            // Check for simple "match all expressions e.g. .*
            Automaton a = AutomatonQueries.toRegexpAutomaton(
                new Term(name(), value),
                syntaxFlags,
                matchFlags,
                maxDeterminizedStates,
                breakerOf(context)
            );
            if (Operations.isTotal(a)) { // Will match all
                return existsQuery(context);
            }

            RegExp ngramRegex = new RegExp(addLineEndChars(value), syntaxFlags, matchFlags);
            QueryNgrams ngrams = (matchFlags & CASE_INSENSITIVE_MATCH_FLAGS) != 0
                ? new CaseInsensitiveNgrams(MAX_CASE_INSENSITIVE_NGRAM_FORMS)
                : caseSensitiveNgrams;

            Query approxBooleanQuery = toApproximationQuery(ngramRegex, ngrams);
            Query approxNgramQuery = rewriteBoolToNgramQuery(approxBooleanQuery, ngrams);

            // We can accelerate execution with the ngram query
            return BinaryDvConfirmedQuery.fromRegexpQuery(
                approxNgramQuery,
                name(),
                value,
                syntaxFlags,
                matchFlags,
                maxDeterminizedStates,
                binaryFormat(),
                breakerOf(context)
            );
        }

        // Convert a regular expression to a simplified query consisting of BooleanQuery and TermQuery objects
        // which captures as much of the logic as possible. Query can produce some false positives but shouldn't
        // produce any false negatives.
        // In addition to Term and BooleanQuery clauses there are MatchAllDocsQuery objects (e.g for .*) and
        // a RegExpQuery if we can't resolve to any of the above.
        // * If an expression resolves to a single MatchAllDocsQuery eg .* then a match all shortcut is possible with
        // no verification needed.
        // * If an expression resolves to a RegExpQuery eg ?? then only the verification
        // query is run.
        // * Anything else is a concrete query that should be run on the ngram index.
        // Literal text is normalized by the given ngrams, so that equivalent alternatives merge and adjacent text can be joined.
        private static Query toApproximationQuery(RegExp r, QueryNgrams ngrams) throws IllegalArgumentException {
            Query result = null;
            switch (r.kind) {
                case REGEXP_CHAR_CLASS:
                    result = createCharacterClassQuery(r, ngrams);
                    break;
                case REGEXP_UNION:
                    result = createUnionQuery(r, ngrams);
                    break;
                case REGEXP_CONCATENATION:
                    result = createConcatenationQuery(r, ngrams);
                    break;
                case REGEXP_STRING:
                    String normalizedString = ngrams.normalizeLeaf(r.s);
                    result = new TermQuery(new Term("", normalizedString));
                    break;
                case REGEXP_CHAR:
                    String cs = Character.toString(r.c);
                    String normalizedChar = ngrams.normalizeLeaf(cs);
                    result = new TermQuery(new Term("", normalizedChar));
                    break;
                case REGEXP_REPEAT:
                    // Repeat is zero or more times so zero matches = match all
                    result = Queries.ALL_DOCS_INSTANCE;
                    break;
                case REGEXP_REPEAT_MIN:
                case REGEXP_REPEAT_MINMAX:
                    if (r.min > 0) {
                        result = toApproximationQuery(r.exp1, ngrams);
                        if (result instanceof TermQuery) {
                            // Wrap the repeating expression so that it is not concatenated by a parent which concatenates
                            // plain TermQuery objects together. Boolean queries are interpreted as a black box and not
                            // concatenated.
                            BooleanQuery.Builder wrapper = new BooleanQuery.Builder();
                            wrapper.add(result, Occur.FILTER);
                            result = wrapper.build();
                        }
                    } else {
                        // Expressions like (a){0,3} match empty string or up to 3 a's.
                        result = Queries.ALL_DOCS_INSTANCE;
                    }
                    break;
                case REGEXP_ANYSTRING:
                    // optimisation for .* queries - match all and no verification stage required.
                    result = Queries.ALL_DOCS_INSTANCE;
                    break;
                // All other kinds of expression cannot be represented as a boolean or term query so return an object
                // that indicates verification is required
                case REGEXP_OPTIONAL:
                case REGEXP_INTERSECTION:
                case REGEXP_COMPLEMENT:
                case REGEXP_CHAR_RANGE:
                case REGEXP_ANYCHAR:
                case REGEXP_INTERVAL:
                case REGEXP_EMPTY:
                case REGEXP_AUTOMATON:
                    // case REGEXP_PRE_CLASS:
                    result = Queries.ALL_DOCS_INSTANCE;
                    break;
            }
            assert result != null; // All regex types are understood and translated to a query.
            return result;
        }

        private static Query createConcatenationQuery(RegExp r, QueryNgrams ngrams) {
            // Create ANDs of expressions plus collapse consecutive TermQuerys into single longer ones
            ArrayList<Query> queries = new ArrayList<>();
            findLeaves(r.exp1, org.apache.lucene.util.automaton.RegExp.Kind.REGEXP_CONCATENATION, ngrams, queries);
            findLeaves(r.exp2, org.apache.lucene.util.automaton.RegExp.Kind.REGEXP_CONCATENATION, ngrams, queries);
            BooleanQuery.Builder bAnd = new BooleanQuery.Builder();
            StringBuilder sequence = new StringBuilder();
            for (Query query : queries) {
                if (query instanceof TermQuery tq) {
                    sequence.append(tq.getTerm().text());
                } else {
                    if (sequence.length() > 0) {
                        bAnd.add(new TermQuery(new Term("", sequence.toString())), Occur.FILTER);
                        sequence = new StringBuilder();
                    }
                    bAnd.add(query, Occur.FILTER);
                }
            }
            if (sequence.length() > 0) {
                bAnd.add(new TermQuery(new Term("", sequence.toString())), Occur.FILTER);
            }
            BooleanQuery combined = bAnd.build();
            if (combined.clauses().size() > 0) {
                return combined;
            }
            // There's something in the regex we couldn't represent as a query - resort to a match all with verification
            return Queries.ALL_DOCS_INSTANCE;

        }

        private static Query createCharacterClassQuery(RegExp r, QueryNgrams ngrams) {
            // TODO: consider expanding this to allow for character ranges as well (need additional tests and performance eval)
            if (ngrams.caseInsensitive() && Arrays.equals(r.from, r.to)) {
                // Case-insensitive parsing lists every case variant of each character written, e.g. [Pp] as [PpPp]. When they all
                // normalize to one character, use it so that it can be joined with its neighbours like any other literal.
                Set<String> normalized = new HashSet<>();
                for (int c : r.from) {
                    normalized.add(ngrams.normalizeLeaf(Character.toString(c)));
                    if (normalized.size() > 1) {
                        break;
                    }
                }
                if (normalized.size() == 1) {
                    return new TermQuery(new Term("", normalized.iterator().next()));
                }
            }
            List<Query> queries = new ArrayList<>();
            if (r.from.length > MAX_CLAUSES_IN_APPROXIMATION_QUERY) {
                return Queries.ALL_DOCS_INSTANCE;
            }
            for (int i = 0; i < r.from.length; i++) {
                // only handle character classes for now not ranges
                if (r.from[i] == r.to[i]) {
                    String cs = Character.toString(r.from[i]);
                    String normalizedChar = ngrams.normalizeLeaf(cs);
                    queries.add(new TermQuery(new Term("", normalizedChar)));
                } else {
                    // immediately exit because we can't currently optimize a combination of range and classes
                    return Queries.ALL_DOCS_INSTANCE;
                }
            }
            return formQuery(queries);
        }

        private static Query createUnionQuery(RegExp r, QueryNgrams ngrams) {
            // Create an OR of clauses
            List<Query> queries = new ArrayList<>();
            findLeaves(r.exp1, org.apache.lucene.util.automaton.RegExp.Kind.REGEXP_UNION, ngrams, queries);
            findLeaves(r.exp2, org.apache.lucene.util.automaton.RegExp.Kind.REGEXP_UNION, ngrams, queries);
            return formQuery(queries);
        }

        private static Query formQuery(List<Query> queries) {
            BooleanQuery.Builder bOr = new BooleanQuery.Builder();
            HashSet<Query> uniqueClauses = new HashSet<>();
            for (Query query : queries) {
                if (uniqueClauses.add(query)) {
                    bOr.add(query, Occur.SHOULD);
                }
            }
            if (uniqueClauses.size() > 0) {
                if (uniqueClauses.size() == 1) {
                    // Fully-understood ORs that collapse to a single term should be returned minus
                    // the BooleanQuery wrapper so that they might be concatenated.
                    // Helps turn [Pp][Oo][Ww][Ee][Rr][Ss][Hh][Ee][Ll][Ll] into "powershell"
                    // Each char pair eg (P OR p) can be normalized to (p) which can be a single term
                    return uniqueClauses.iterator().next();
                } else {
                    return bOr.build();
                }
            }
            // There's something in the regex we couldn't represent as a query - resort to a match all with verification
            return Queries.ALL_DOCS_INSTANCE;
        }

        private static void findLeaves(
            RegExp exp,
            org.apache.lucene.util.automaton.RegExp.Kind kind,
            QueryNgrams ngrams,
            List<Query> queries
        ) {
            if (exp.kind == kind) {
                findLeaves(exp.exp1, kind, ngrams, queries);
                findLeaves(exp.exp2, kind, ngrams, queries);
            } else {
                queries.add(toApproximationQuery(exp, ngrams));
            }
        }

        private static String toLowerCase(String string) {
            return lowercaseNormalizer.normalize(null, string).utf8ToString();
        }

        // Takes a BooleanQuery + TermQuery tree representing query logic and rewrites using ngrams of appropriate size.
        private Query rewriteBoolToNgramQuery(Query approxQuery, QueryNgrams ngrams) {
            // TODO optimise more intelligently so we:
            // 1) favour full-length term queries eg abc over short eg a* when pruning too many clauses.
            // 2) make MAX_CLAUSES_IN_APPROXIMATION_QUERY a global cap rather than per-boolean clause.
            if (approxQuery == null) {
                return null;
            }
            if (approxQuery instanceof BooleanQuery bq) {
                BooleanQuery.Builder rewritten = new BooleanQuery.Builder();
                int clauseCount = 0;
                for (BooleanClause clause : bq) {
                    Query q = rewriteBoolToNgramQuery(clause.query(), ngrams);
                    if (q != null) {
                        if (clause.occur().equals(Occur.FILTER)) {
                            // Can't drop "should" clauses because it can elevate a sibling optional item
                            // to mandatory (shoulds with 1 clause) causing false negatives
                            // Dropping MUSTs increase false positives which are OK because are verified anyway.
                            clauseCount++;
                            if (clauseCount >= MAX_CLAUSES_IN_APPROXIMATION_QUERY) {
                                break;
                            }
                        }
                        rewritten.add(q, clause.occur());
                    }
                }
                return rewritten.build();
            }
            if (approxQuery instanceof TermQuery tq) {

                // Remove simple terms that are only string beginnings or ends.
                String s = tq.getTerm().text();
                if (s.equals(WildcardFieldMapper.TOKEN_START_STRING) || s.equals(WildcardFieldMapper.TOKEN_END_STRING)) {
                    return Queries.ALL_DOCS_INSTANCE;
                }

                // Break term into tokens
                Set<QueryNgram> tokens = new LinkedHashSet<>();
                ngrams.addTokens(tokens, s);
                BooleanQuery.Builder rewritten = new BooleanQuery.Builder();
                for (QueryNgram ngram : selectNgrams(tokens)) {
                    addFormsClause(ngram, rewritten, Occur.FILTER);
                }
                return rewritten.build();
            }
            if (approxQuery instanceof MatchAllDocsQuery) {
                return approxQuery;
            }
            throw new IllegalStateException("Invalid query type found parsing regex query:" + approxQuery);
        }

        /** Collects the folded ngrams of a fragment, without saying which of them are partial ngrams. */
        private void getNgramTokens(Set<String> tokens, String fragment) {
            if (fragment.equals(TOKEN_START_STRING) || fragment.equals(TOKEN_END_STRING)) {
                return;
            }
            if (analyzeNgrams(fragment, tokens::add) == 0 && fragment.length() > 0) {
                tokens.add(normalizeFragment(fragment));
            }
        }

        /**
         * Breaks a fragment of a query into the ngrams it is matched against. A fragment shorter than {@link #NGRAM_SIZE} is a
         * partial ngram: its text is only the start of the indexed ngrams, so it is matched by prefix and not looked up as an exact
         * term.
         */
        private void getQueryNgrams(Set<QueryNgram> ngrams, String fragment) {
            if (fragment.equals(TOKEN_START_STRING) || fragment.equals(TOKEN_END_STRING)) {
                // If a regex is a form of match-all e.g. ".*" we only produce the token start/end markers as search
                // terms which can be ignored.
                return;
            }
            if (analyzeNgrams(fragment, ngram -> ngrams.add(new QueryNgram(Set.of(ngram), false))) == 0 && fragment.length() > 0) {
                // fragment must have been less than NGRAM_SIZE - add a placeholder which may be used in a prefix query e.g. ab*
                ngrams.add(new QueryNgram(Set.of(normalizeFragment(fragment)), true));
            }
        }

        /** Passes each ngram that index analysis breaks the fragment into to the consumer, and returns how many there were. */
        private int analyzeNgrams(String fragment, Consumer<String> ngrams) {
            TokenStream tokenizer = analyzer.tokenStream(name(), fragment);
            CharTermAttribute termAtt = tokenizer.addAttribute(CharTermAttribute.class);
            int foundTokens = 0;
            try {
                tokenizer.reset();
                while (tokenizer.incrementToken()) {
                    ngrams.accept(termAtt.toString());
                    foundTokens++;
                }
                tokenizer.end();
                tokenizer.close();
            } catch (IOException ioe) {
                throw new ElasticsearchParseException("Error parsing wildcard regex pattern fragment [" + fragment + "]");
            }
            return foundTokens;
        }

        /**
         * Normalizes text the way the index analysis normalizes each ngram: lowercased and, for indices created since 7.10,
         * with punctuation folded. Both work one character at a time.
         */
        String normalizeFragment(String fragment) {
            String normalized = toLowerCase(fragment);
            return analyzer == WILDCARD_ANALYZER_7_10 ? PunctuationFoldingFilter.normalize(normalized) : normalized;
        }

        /**
         * Breaks the text of a query into the ngram tokens to look up in the ngram index, each given as the set of forms it may
         * have been indexed under.
         */
        interface QueryNgrams {
            void addTokens(Set<QueryNgram> tokens, String fragment);

            /**
             * Normalizes literal text of a regular expression before it is assembled into an approximation, so that alternatives
             * matching the same ngrams merge into one and adjacent literals can be joined into longer text.
             */
            String normalizeLeaf(String text);

            boolean caseInsensitive();
        }

        /** Each ngram of a case-sensitive query has a single form, which is how the index analysis normalizes it. */
        private final class CaseSensitiveNgrams implements QueryNgrams {
            @Override
            public void addTokens(Set<QueryNgram> tokens, String fragment) {
                getQueryNgrams(tokens, fragment);
            }

            @Override
            public String normalizeLeaf(String text) {
                return toLowerCase(text);
            }

            @Override
            public boolean caseInsensitive() {
                return false;
            }
        }

        // Only the code point and the index analyzer affect these forms. Bound the cache across all fields and
        // queries, keeping the full key in each slot so that collisions only cost another normalization.
        private static final AtomicReferenceArray<CaseForms> CASE_FORMS = new AtomicReferenceArray<>(2048);

        private record CaseForms(int codePoint, NamedAnalyzer analyzer, Set<String> forms) {}

        /**
         * The forms under which a character could have been indexed, given every character Lucene matches with it
         * case-insensitively, including itself.
         */
        Set<String> caseVariantForms(int codePoint) {
            int slot = codePoint % CASE_FORMS.length();
            CaseForms cached = CASE_FORMS.get(slot);
            if (cached != null && cached.codePoint == codePoint && cached.analyzer == analyzer) {
                return cached.forms;
            }
            var forms = new LinkedHashSet<String>();
            for (int variant : caseVariants(codePoint)) {
                forms.add(normalizeFragment(Character.toString(variant)));
            }
            // Preserve iteration order for ngram expansion. Most characters have just one indexed form.
            Set<String> result = forms.size() == 1 ? Set.of(forms.getFirst()) : Collections.unmodifiableSet(forms);
            CASE_FORMS.set(slot, new CaseForms(codePoint, analyzer, result));
            return result;
        }

        /** Every character Lucene matches with the given one case-insensitively, including itself. */
        static List<Integer> caseVariants(int codePoint) {
            List<Integer> variants = new ArrayList<>();
            FiniteStringsIterator iterator = new FiniteStringsIterator(Automata.makeCaseInsensitiveChar(codePoint));
            for (IntsRef variant = iterator.next(); variant != null; variant = iterator.next()) {
                variants.add(variant.ints[variant.offset]);
            }
            return variants;
        }

        /**
         * Breaks the text of a case-insensitive query into ngram tokens, each given as the set of forms it may have been indexed
         * under. The ngram index only lowercases, but case-insensitive verification uses Lucene's case folding, under which
         * characters that lowercase differently can still match (e.g. {@code ı} and {@code I}). So each character is expanded into
         * every character Lucene matches with it, those are normalized the way the index normalizes them, and an ngram may be
         * indexed under any combination of its characters' forms. Taking the variants from Lucene and the normalization from the
         * index analysis keeps this in step with both, without encoding any knowledge of which characters fold differently.
         */
        final class CaseInsensitiveNgrams implements QueryNgrams {
            private final int maxForms;
            // Keep each character's analysis for the duration of the query, even if its shared entry is evicted.
            private final Map<Integer, List<Integer>> variantsByCodePoint = new HashMap<>();
            private final Map<Integer, Set<String>> formsByCodePoint = new HashMap<>();
            private final Map<Integer, Integer> canonicalByCodePoint = new HashMap<>();

            CaseInsensitiveNgrams(int maxForms) {
                this.maxForms = maxForms;
            }

            private List<Integer> variants(int codePoint) {
                return variantsByCodePoint.computeIfAbsent(codePoint, WildcardFieldType::caseVariants);
            }

            private Set<String> forms(int codePoint) {
                return formsByCodePoint.computeIfAbsent(codePoint, WildcardFieldType.this::caseVariantForms);
            }

            @Override
            public boolean caseInsensitive() {
                return true;
            }

            /**
             * Replaces each character with a canonical one, so that text differing only in case, like {@code Foo} and
             * {@code foo}, becomes identical. Expanding the canonical text gives the same ngram forms as the original.
             */
            @Override
            public String normalizeLeaf(String text) {
                StringBuilder canonicalText = new StringBuilder(text.length());
                text.codePoints().forEach(codePoint -> canonicalText.appendCodePoint(canonicalCodePoint(codePoint)));
                return canonicalText.toString();
            }

            /**
             * The lowest character reachable from the given one through case variants that all have its forms. Lucene's case
             * variants are not symmetric, e.g. {@code i} matches {@code I} and {@code İ} matches {@code i} but {@code i} does not
             * match {@code İ}, so following them transitively is what gives every such character the same canonical one.
             */
            private int canonicalCodePoint(int codePoint) {
                Integer known = canonicalByCodePoint.get(codePoint);
                if (known != null) {
                    return known;
                }
                Set<String> codePointForms = forms(codePoint);
                Set<Integer> reached = new HashSet<>(List.of(codePoint));
                List<Integer> toVisit = new ArrayList<>(List.of(codePoint));
                int lowest = codePoint;
                while (toVisit.isEmpty() == false) {
                    for (int variant : variants(toVisit.removeLast())) {
                        if (reached.contains(variant) == false && forms(variant).equals(codePointForms)) {
                            reached.add(variant);
                            toVisit.add(variant);
                            lowest = Math.min(lowest, variant);
                        }
                    }
                }
                canonicalByCodePoint.put(codePoint, lowest);
                return lowest;
            }

            /**
             * Adds the forms of each ngram of the fragment. An ngram with more than {@code maxForms} forms is added with none, which
             * leaves it unconstrained so that only verification checks it.
             */
            @Override
            public void addTokens(Set<QueryNgram> tokens, String fragment) {
                if (fragment.equals(TOKEN_START_STRING) || fragment.equals(TOKEN_END_STRING)) {
                    return;
                }
                List<Set<String>> charForms = fragment.codePoints().mapToObj(this::forms).toList();
                if (charForms.size() < NGRAM_SIZE) {
                    tokens.add(new QueryNgram(ngramForms(charForms), true));
                } else {
                    for (int i = 0; i + NGRAM_SIZE <= charForms.size(); i++) {
                        tokens.add(new QueryNgram(ngramForms(charForms.subList(i, i + NGRAM_SIZE)), false));
                    }
                }
            }

            private Set<String> ngramForms(List<Set<String>> charForms) {
                long count = 1;
                for (Set<String> forms : charForms) {
                    count *= forms.size();
                }
                if (count > maxForms) {
                    // Too many forms to be worth looking up, so leave this ngram unconstrained and rely on verification
                    return Set.of();
                }
                List<String> forms = List.of("");
                for (Set<String> nextCharForms : charForms) {
                    List<String> extended = new ArrayList<>(forms.size() * nextCharForms.size());
                    for (String form : forms) {
                        for (String nextCharForm : nextCharForms) {
                            extended.add(form + nextCharForm);
                        }
                    }
                    forms = extended;
                }
                return new LinkedHashSet<>(forms);
            }
        }

        /**
         * Adds a clause matching any of the given forms of an ngram token. An empty set of forms leaves the token unconstrained.
         * Forms of one token are case variants of the same text, so they all have the same length. Full-length forms are matched
         * with a single {@link TermInSetQuery}, which unlike a disjunction counts as one clause towards the boolean clause limit.
         */
        private void addFormsClause(QueryNgram ngram, BooleanQuery.Builder bqBuilder, Occur occur) {
            Set<String> forms = ngram.forms();
            if (forms.isEmpty()) {
                bqBuilder.add(new BooleanClause(Queries.ALL_DOCS_INSTANCE, occur));
            } else if (forms.size() == 1) {
                addClause(forms.iterator().next(), ngram.partial(), bqBuilder, occur);
            } else if (ngram.partial() == false) {
                List<BytesRef> terms = forms.stream().map(BytesRef::new).toList();
                bqBuilder.add(new BooleanClause(new TermInSetQuery(name(), terms), occur));
            } else {
                BooleanQuery.Builder anyForm = new BooleanQuery.Builder();
                for (String form : forms) {
                    addClause(form, true, anyForm, Occur.SHOULD);
                }
                bqBuilder.add(new BooleanClause(anyForm.build(), occur));
            }
        }

        /**
         * An ngram of a query and all the forms that it may be indexed as.
         * <p>
         * A partial ngram is a query fragment shorter than {@link #NGRAM_SIZE}. Its text is only the start of the indexed ngrams, so
         * it is matched by prefix and not looked up as an exact term.
         */
        record QueryNgram(Set<String> forms, boolean partial) {}

        private void addClause(String token, boolean partial, BooleanQuery.Builder bqBuilder, Occur occur) {
            int tokenSize = token.codePointCount(0, token.length());
            if (tokenSize < 2 || token.equals(WildcardFieldMapper.TOKEN_END_STRING)) {
                // there's something concrete to be searched but it's too short
                // Require verification.
                bqBuilder.add(new BooleanClause(Queries.ALL_DOCS_INSTANCE, occur));
                return;
            }
            if (partial == false) {
                TermQuery tq = new TermQuery(new Term(name(), token));
                bqBuilder.add(new BooleanClause(tq, occur));
            } else {
                PrefixQuery wq = new PrefixQuery(new Term(name(), token), MultiTermQuery.CONSTANT_SCORE_REWRITE);
                bqBuilder.add(new BooleanClause(wq, occur));
            }
        }

        @Override
        public Query rangeQuery(
            Object lowerTerm,
            Object upperTerm,
            boolean includeLower,
            boolean includeUpper,
            ShapeRelation relation,
            ZoneId timeZone,
            DateMathParser parser,
            SearchExecutionContext context
        ) {
            BytesRef lower = lowerTerm == null ? null : BytesRefs.toBytesRef(lowerTerm);
            BytesRef upper = upperTerm == null ? null : BytesRefs.toBytesRef(upperTerm);
            Query accelerationQuery = null;
            if (lowerTerm != null && upperTerm != null) {
                // Long common prefixes e.g. "C:/Program Files/a,txt" to "C:/Program Files/z,txt"
                // can be accelerated by searching for all the common leading ngrams e.g. c:/, /pr, rog, gra etc
                StringBuilder commonPrefix = new StringBuilder();
                String lowerS = addLineEndChars(lower.utf8ToString());
                String upperS = addLineEndChars(upper.utf8ToString());
                for (int i = 0; i < Math.min(lowerS.length(), upperS.length());) {
                    final int cL = lowerS.codePointAt(i);
                    final int cU = upperS.codePointAt(i);
                    if (cL == cU) {
                        commonPrefix.append(Character.toChars(cL));
                    } else {
                        break;
                    }
                    int length = Character.charCount(cL);
                    i += length;
                }

                if (commonPrefix.length() > 0) {
                    Set<QueryNgram> ngrams = new LinkedHashSet<>();
                    getQueryNgrams(ngrams, commonPrefix.toString());
                    BooleanQuery.Builder bqBuilder = new BooleanQuery.Builder();
                    for (QueryNgram ngram : ngrams) {
                        String token = ngram.forms().iterator().next();
                        int tokenSize = token.codePointCount(0, token.length());
                        if (tokenSize < 2 || token.equals(WildcardFieldMapper.TOKEN_END_STRING)) {
                            continue;
                        }
                        if (ngram.partial() == false) {
                            TermQuery tq = new TermQuery(new Term(name(), token));
                            bqBuilder.add(new BooleanClause(tq, Occur.FILTER));
                        } else {
                            PrefixQuery wq = new PrefixQuery(new Term(name(), token), MultiTermQuery.CONSTANT_SCORE_REWRITE);
                            bqBuilder.add(new BooleanClause(wq, Occur.FILTER));
                        }
                    }
                    BooleanQuery bq = bqBuilder.build();
                    if (bq.clauses().size() > 0) {
                        accelerationQuery = bq;
                    }
                }
            }

            if (accelerationQuery == null) {
                return BinaryDvConfirmedQuery.fromRangeQuery(
                    Queries.ALL_DOCS_INSTANCE,
                    name(),
                    lower,
                    upper,
                    includeLower,
                    includeUpper,
                    binaryFormat(),
                    breakerOf(context)
                );
            }
            return BinaryDvConfirmedQuery.fromRangeQuery(
                accelerationQuery,
                name(),
                lower,
                upper,
                includeLower,
                includeUpper,
                binaryFormat(),
                breakerOf(context)
            );
        }

        @Override
        public Query fuzzyQuery(
            Object value,
            Fuzziness fuzziness,
            int prefixLength,
            int maxExpansions,
            boolean transpositions,
            SearchExecutionContext context,
            @Nullable MultiTermQuery.RewriteMethod rewriteMethod
        ) {
            String searchTerm = BytesRefs.toString(value);
            try {
                // The approximation query can have a prefix and any number of ngrams.
                BooleanQuery.Builder approxBuilder = new BooleanQuery.Builder();

                String postPrefixString = searchTerm;

                // Add all content prior to prefixLength as a MUST clause to the ngram index query
                if (prefixLength > 0) {
                    Set<QueryNgram> prefixNgrams = new LinkedHashSet<>();
                    // The prefix length counts code points, so must not split a character that takes two chars
                    int prefixEnd = searchTerm.offsetByCodePoints(
                        0,
                        Math.min(prefixLength, searchTerm.codePointCount(0, searchTerm.length()))
                    );
                    postPrefixString = searchTerm.substring(prefixEnd);
                    String prefixCandidate = TOKEN_START_OR_END_CHAR + searchTerm.substring(0, prefixEnd);
                    getQueryNgrams(prefixNgrams, prefixCandidate);
                    for (QueryNgram prefixNgram : prefixNgrams) {
                        addFormsClause(prefixNgram, approxBuilder, Occur.MUST);
                    }
                }
                // Tokenize all content after the prefix
                TokenStream tokenizer = analyzer.tokenStream(name(), postPrefixString);
                CharTermAttribute termAtt = tokenizer.addAttribute(CharTermAttribute.class);
                ArrayList<String> postPrefixTokens = new ArrayList<>();
                String firstToken = null;
                tokenizer.reset();
                int tokenNumber = 0;
                while (tokenizer.incrementToken()) {
                    if (tokenNumber == 0) {
                        String token = termAtt.toString();
                        if (firstToken == null) {
                            firstToken = token;
                        }
                        postPrefixTokens.add(token);
                    }
                    // Take every 3rd ngram so they are all disjoint. Our calculation for min_should_match
                    // number relies on each edit breaking at most one of them. A transposition changes two adjacent characters, which
                    // could be in two ngrams that follow each other, so with transpositions we take every 4th ngram. That leaves a
                    // character between the ngrams, so no two adjacent characters are in different ones.
                    tokenNumber++;
                    if (tokenNumber == (transpositions ? NGRAM_SIZE + 1 : NGRAM_SIZE)) {
                        tokenNumber = 0;
                    }
                }
                tokenizer.end();
                tokenizer.close();

                BooleanQuery.Builder ngramBuilder = new BooleanQuery.Builder();
                int numClauses = 0;
                for (String token : postPrefixTokens) {
                    addClause(token, false, ngramBuilder, Occur.SHOULD);
                    numClauses++;
                }

                // Approximation query
                if (numClauses > fuzziness.asDistance(searchTerm)) {
                    // Useful accelerant - set min should match based on number of permitted edits.
                    ngramBuilder.setMinimumNumberShouldMatch(numClauses - fuzziness.asDistance(searchTerm));
                    approxBuilder.add(ngramBuilder.build(), Occur.MUST);
                }

                BooleanQuery ngramQ = approxBuilder.build();

                // Verification query
                FuzzyQuery fq = FuzzyQueries.create(
                    new Term(name(), searchTerm),
                    fuzziness.asDistance(searchTerm),
                    prefixLength,
                    maxExpansions,
                    transpositions,
                    rewriteMethod,
                    context,
                    name()
                );
                if (ngramQ.clauses().size() == 0) {
                    return BinaryDvConfirmedQuery.fromFuzzyQuery(
                        Queries.ALL_DOCS_INSTANCE,
                        name(),
                        searchTerm,
                        fq,
                        binaryFormat(),
                        breakerOf(context)
                    );
                }
                return BinaryDvConfirmedQuery.fromFuzzyQuery(ngramQ, name(), searchTerm, fq, binaryFormat(), breakerOf(context));
            } catch (IOException ioe) {
                throw new ElasticsearchParseException("Error parsing wildcard field fuzzy string [" + searchTerm + "]");
            }
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public String familyTypeName() {
            return KeywordFieldMapper.CONTENT_TYPE;
        }

        @Override
        public Query termQuery(Object value, SearchExecutionContext context) {
            String searchTerm = BytesRefs.toString(value);
            // Unlike the terms of a terms query, this copy is the query's own, so no one else has charged for it.
            final BytesRef term = new BytesRef(searchTerm);
            if (context != null) {
                context.addCircuitBreakerMemory(
                    RamUsageEstimator.shallowSizeOf(term) + RamUsageEstimator.sizeOf(term.bytes),
                    ChildMemoryCircuitBreaker.CATEGORY_TERMS
                );
            }
            BooleanQuery.Builder rewritten = new BooleanQuery.Builder();
            Integer numClauses = getApproxWildCardQuery(escapeWildcardSyntax(searchTerm), rewritten, caseSensitiveNgrams);
            if (numClauses != null && numClauses > 0) {
                Query approxQuery = rewritten.build();
                return BinaryDvConfirmedQuery.fromTerms(approxQuery, name(), binaryFormat(), term);
            } else {
                return BinaryDvConfirmedQuery.fromTerms(Queries.ALL_DOCS_INSTANCE, name(), binaryFormat(), term);
            }
        }

        @Override
        public Query termsQuery(Collection<?> values, @Nullable SearchExecutionContext context) {
            final BytesRef[] terms = buildTerms(values);
            final Query approxQuery;
            if (terms.length < WILDCARD_TERMS_EXPANSION_LIMIT) {
                // If there are few terms, we can approximate each term using a BooleanQuery.
                final BooleanQuery.Builder builder = new BooleanQuery.Builder();
                for (BytesRef term : terms) {
                    final BooleanQuery.Builder rewritten = new BooleanQuery.Builder();
                    final Integer numClauses = getApproxWildCardQuery(
                        escapeWildcardSyntax(term.utf8ToString()),
                        rewritten,
                        caseSensitiveNgrams
                    );
                    if (numClauses != null && numClauses > 0) {
                        builder.add(rewritten.build(), Occur.SHOULD);
                    }
                }
                approxQuery = builder.build();
            } else {
                // If there are too many terms, we cannot rewrite approximate into a BooleanQuery as it will use too much memory.
                // Instead, we generate a TermInSetQuery. In order to match the necessary documents we need to add at least one token
                // per term, ideally we should add the token that makes the term most different from the others.
                final Set<String> tokens = new LinkedHashSet<>();
                final Set<BytesRef> tokenList = new TreeSet<>();
                for (BytesRef term : terms) {
                    // Break search term into tokens
                    final boolean matchAll = breakIntoTokens(escapeWildcardSyntax(term.utf8ToString()), tokens, this::getNgramTokens);
                    assert matchAll == false;
                    if (tokens.isEmpty() == false) {
                        // If there are tokens, we take the middle one to represent the term
                        // which is probably the most different one.
                        tokenList.add(getMiddleToken(tokens));
                    }
                    tokens.clear();
                }
                final TermInSetQuery tokensQuery = new TermInSetQuery(name(), tokenList);
                if (context != null) {
                    context.addCircuitBreakerMemory(
                        new TermsQueryCostEstimator(tokensQuery.ramBytesUsed()).estimate(),
                        ChildMemoryCircuitBreaker.CATEGORY_TERMS
                    );
                    context.markQueryMemoryPreCharged(tokensQuery);
                }
                approxQuery = tokensQuery;
            }
            final Query confirmed = BinaryDvConfirmedQuery.fromTerms(new ConstantScoreQuery(approxQuery), name(), binaryFormat(), terms);
            if (context != null && confirmed instanceof Accountable accountable) {
                context.addCircuitBreakerMemory(accountable.ramBytesUsed(), ChildMemoryCircuitBreaker.CATEGORY_TERMS);
                context.markQueryMemoryPreCharged(confirmed);
            }
            return confirmed;
        }

        private static BytesRef getMiddleToken(Set<String> tokens) {
            int mid = (tokens.size() + 1) / 2;
            Iterator<String> iterator = tokens.iterator();
            for (int i = 0; i < mid - 1; i++) {
                iterator.next();
            }
            assert iterator.hasNext();
            return BytesRefs.toBytesRef(iterator.next());
        }

        private static BytesRef[] buildTerms(Collection<?> values) {
            final Set<?> dedupe = new HashSet<>(values);
            final BytesRef[] terms = new BytesRef[dedupe.size()];
            final Iterator<?> iterator = dedupe.iterator();
            for (int i = 0; i < dedupe.size(); i++) {
                terms[i] = BytesRefs.toBytesRef(iterator.next());
            }
            return terms;
        }

        private static String escapeWildcardSyntax(String term) {
            StringBuilder result = new StringBuilder();
            for (int i = 0; i < term.length();) {
                final int c = term.codePointAt(i);
                int length = Character.charCount(c);
                // Escape any reserved characters
                if (c == WildcardQuery.WILDCARD_STRING || c == WildcardQuery.WILDCARD_CHAR || c == WildcardQuery.WILDCARD_ESCAPE) {
                    result.append("\\");
                }
                result.appendCodePoint(c);
                i += length;
            }
            return result.toString();
        }

        @Override
        public Query termQueryCaseInsensitive(Object value, SearchExecutionContext context) {
            String searchTerm = BytesRefs.toString(value);
            // an empty pattern builds an automaton that matches nothing, but an empty string has no case to fold
            if (searchTerm.isEmpty()) {
                return termQuery(value, context);
            }
            return wildcardQuery(escapeWildcardSyntax(searchTerm), MultiTermQuery.CONSTANT_SCORE_REWRITE, true, context);
        }

        @Override
        public Query prefixQuery(
            String value,
            MultiTermQuery.RewriteMethod method,
            boolean caseInsensitive,
            SearchExecutionContext context
        ) {
            return wildcardQuery(escapeWildcardSyntax(value) + "*", method, caseInsensitive, context);
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            if (hasDocValues()) {
                if (indexVersion.onOrAfter(IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES)) {
                    return new BytesRefsFromBinaryMultiSeparateCountBlockLoader(name(), binaryFormat());
                }
                return new BytesRefsFromCustomBinaryBlockLoader(name());
            }
            return null;
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            failIfNoDocValues();
            return (cache, breakerService) -> new StringBinaryIndexFieldData(
                name(),
                CoreValuesSourceType.KEYWORD,
                WildcardDocValuesField::new,
                indexVersion,
                binaryFormat()
            );
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            if (format != null) {
                throw new IllegalArgumentException("Field [" + name() + "] of type [" + typeName() + "] doesn't support formats.");
            }

            return new SourceValueFetcher(name(), context, nullValue) {
                @Override
                protected String parseSourceValue(Object value) {
                    String keywordValue = value.toString();
                    if (ignoreAbove.isIgnored(keywordValue)) {
                        return null;
                    }
                    return keywordValue;
                }
            };
        }

    }

    private static final FieldType NGRAM_FIELD_TYPE;

    static {
        FieldType ft = new FieldType(Defaults.FIELD_TYPE);
        ft.setTokenized(true);
        NGRAM_FIELD_TYPE = freezeAndDeduplicateFieldType(ft);
        assert NGRAM_FIELD_TYPE.indexOptions() == IndexOptions.DOCS;
    }
    private final String nullValue;
    private final IndexMode indexMode;
    private final IndexVersion indexVersionCreated;
    private final IgnoreAbove ignoreAbove;
    private final boolean storeIgnored;
    private final String originalName;
    private final boolean storeIgnoredFieldsInBinaryDocValues;

    private WildcardFieldMapper(
        String simpleName,
        WildcardFieldType mappedFieldType,
        boolean storeIgnored,
        BuilderParams builderParams,
        Builder builder
    ) {
        super(simpleName, mappedFieldType, builderParams);
        this.nullValue = builder.nullValue.getValue();
        this.storeIgnored = storeIgnored;
        this.indexMode = builder.indexMode;
        this.indexVersionCreated = builder.indexCreatedVersion;
        this.ignoreAbove = new IgnoreAbove(builder.ignoreAbove.getValue(), builder.indexMode, builder.indexCreatedVersion);
        this.originalName = storeIgnored ? fullPath() + TextFamilyFieldType.FALLBACK_FIELD_NAME_SUFFIX : null;
        this.storeIgnoredFieldsInBinaryDocValues = builder.storeIgnoredFieldsInBinaryDocValues;
    }

    @Override
    public Map<String, NamedAnalyzer> indexAnalyzers() {
        return Map.of(mappedFieldType.name(), fieldType().analyzer);
    }

    /** Values that have more chars than the return value of this method will
     *  be skipped at parsing time. */
    // pkg-private for testing
    IgnoreAbove ignoreAbove() {
        return ignoreAbove;
    }

    @Override
    public WildcardFieldType fieldType() {
        return (WildcardFieldType) super.fieldType();
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        final String value;
        XContentParser parser = context.parser();
        if (parser.currentToken() == XContentParser.Token.VALUE_NULL) {
            value = nullValue;
        } else {
            value = parser.textOrNull();
        }
        LuceneDocument parseDoc = context.doc();

        List<IndexableField> fields = new ArrayList<>();
        if (value != null) {
            if (ignoreAbove.isIgnored(value)) {
                context.addIgnoredField(fullPath());
                if (storeIgnored) {
                    if (storeIgnoredFieldsInBinaryDocValues) {
                        MultiValuedBinaryDocValuesField.addToBinaryFieldInDoc(
                            parseDoc,
                            originalName(),
                            new BytesRef(value),
                            MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE,
                            indexVersionCreated
                        );
                    } else {
                        parseDoc.add(new StoredField(originalName(), new BytesRef(value)));
                    }
                }
            } else {
                createFields(value, parseDoc, fields, context.isPartOfArray());
            }
        } else if (fieldType().binaryFormat() == BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL
            && ColumnarNullPolicy.keepsNullSlot(context)) {
                // In-order path: preserve the null's position. A value that tripped ignore_above (value != null) records no slot,
                // matching the legacy sort-and-dedup path where ignored values are simply dropped. A null that is not an element of
                // the field's own array has no position to preserve and is the field being absent; see keepsNullSlot.
                MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordNull(parseDoc, fieldType().name());
            }
        parseDoc.addAll(fields);
    }

    private String originalName() {
        return originalName;
    }

    void createFields(String value, LuceneDocument parseDoc, List<IndexableField> fields, boolean isPartOfArray) {
        String ngramValue = addLineEndChars(value);
        Field ngramField = new Field(fieldType().name(), ngramValue, NGRAM_FIELD_TYPE);
        fields.add(ngramField);

        BytesRef binaryValue = new BytesRef(value.getBytes(StandardCharsets.UTF_8));
        switch (fieldType().binaryFormat()) {
            // The ColumNAR codec splits a document's values apart, so the count travels in the blob; see ColumnarBinaryDocValuesField.
            case COLUMNAR_PAYLOAD -> {
                if (isPartOfArray) {
                    ColumnarBinaryDocValuesField.recordValue(
                        parseDoc,
                        fieldType().name(),
                        binaryValue,
                        MultiValuedBinaryDocValuesField.ValueOrdering.UNSORTED
                    );
                } else {
                    ColumnarBinaryDocValuesField.recordSingleValue(
                        parseDoc,
                        fieldType().name(),
                        binaryValue,
                        MultiValuedBinaryDocValuesField.ValueOrdering.UNSORTED
                    );
                }
            }
            // In-order path: values are recorded in document order, keeping duplicates, directly in the field's own binary doc-values
            // column instead of the sorted-and-deduplicated set used elsewhere.
            case ARRAY_ORDER_INLINE_NULL -> {
                if (isPartOfArray) {
                    MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordValue(parseDoc, fieldType().name(), binaryValue);
                } else {
                    MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordSingleValue(parseDoc, fieldType().name(), binaryValue);
                }
            }
            case SEPARATE_COUNT -> MultiValuedBinaryDocValuesField.addToBinaryFieldInDoc(
                parseDoc,
                fieldType().name(),
                binaryValue,
                MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE,
                indexVersionCreated
            );
            case PLAIN -> throw new IllegalStateException("wildcard field [" + fullPath() + "] is never single-valued plain");
        }
    }

    // Values held in the ngram index are encoded with special characters to denote start and end of values.
    static String addLineEndChars(String value) {
        return TOKEN_START_OR_END_CHAR + value + TOKEN_START_OR_END_CHAR + TOKEN_START_OR_END_CHAR;
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    @Override
    public boolean storesArrayValuesInOrder() {
        return fieldType().binaryFormat() != BinaryDocValuesFormat.SEPARATE_COUNT;
    }

    @Override
    public StringColumnOptions columnarStringOptions() {
        // Wildcard values are mostly all different, so surveying for a dictionary reads the column only to conclude that
        // nothing repeats often enough to name.
        return fieldType().binaryFormat() == BinaryDocValuesFormat.COLUMNAR_PAYLOAD
            ? StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            : null;
    }

    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        return storesArrayValuesInOrder() && (storeIgnored == false || storeIgnoredFieldsInBinaryDocValues);
    }

    private static EscfColumnBuilder mergeStringColumn(Recycler<BytesRef> recycler) {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.MERGE, recycler);
        b.lockScalar(EscfColumnKind.STRING);
        return b;
    }

    private static EscfColumnBuilder mergeLongColumn(Recycler<BytesRef> recycler) {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.MERGE, recycler);
        b.lockScalar(EscfColumnKind.LONG);
        return b;
    }

    private static void addOwnedBinaryColumn(
        BatchMappingContext ctx,
        EscfColumnBuilder builder,
        int docCount,
        String fieldName,
        IndexableFieldType luceneFieldType
    ) {
        final EscfColumnData data = builder.finish(docCount);
        ctx.addColumn(LuceneBinaryColumn.of(data, fieldName, luceneFieldType), data);
    }

    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        final int docCount = ctx.docCount();
        final Recycler<BytesRef> recycler = ctx.recycler();
        final boolean emitFallback = storeIgnored && storeIgnoredFieldsInBinaryDocValues && ignoreAbove.valuesPotentiallyIgnored();
        final BytesRef nullValueBytes = nullValue != null
            ? new BytesRef(nullValue.getBytes(java.nio.charset.StandardCharsets.UTF_8))
            : null;

        final ObjectTupleCursor<BytesRef> cursor = EscfColumnTransforms.utf8Cursor(source, false);

        final BytesRefBuilder ngramScratch = new BytesRefBuilder();

        // A columnar field's payload carries its own count, so it needs no companion column.
        final boolean columnar = fieldType().binaryFormat() == BinaryDocValuesFormat.COLUMNAR_PAYLOAD;

        try (
            EscfColumnBuilder terms = mergeStringColumn(recycler);
            EscfColumnBuilder binaryDvs = mergeStringColumn(recycler);
            EscfColumnBuilder dvCounts = columnar ? null : mergeLongColumn(recycler);
            EscfColumnBuilder fallback = emitFallback ? mergeStringColumn(recycler) : null;
            EscfColumnBuilder fallbackCounts = emitFallback ? mergeLongColumn(recycler) : null
        ) {
            int currentDoc = -1;
            boolean ignoredThisDoc = false;
            final BytesRefBuilder docBlob = columnar ? null : new BytesRefBuilder();
            final StringBinaryPayload.Builder payload = columnar ? new StringBinaryPayload.Builder() : null;
            int pos = 0;
            int docSlotCount = 0;
            int lastValueLength = 0;
            boolean hasNonNull = false;
            final boolean strictColumnar = indexMode.isStrictColumnar();
            final boolean dropsNulls = ColumnarNullPolicy.dropsNulls(indexMode, indexVersionCreated);
            // Follows the value cursor to each finished document, to tell whether its field was a bare null.
            final EscfColumnCursor columnCursor = strictColumnar ? source.cursor() : null;

            while (true) {
                final int nextDoc = cursor.nextDoc();
                if (nextDoc != currentDoc) {
                    if (docSlotCount > 0) {
                        // A bare null is the field being absent, matching the row path: the document keeps no slot for it. Only a
                        // null written inside the field's own array keeps its place. See keepsNullSlot.
                        final boolean bareNull = strictColumnar
                            && hasNonNull == false
                            && columnCursor.advanceTo(currentDoc)
                            && columnCursor.isNull();
                        if (columnar) {
                            // A columnar index drops nulls, so every slot of the document holds a value.
                            final BytesRef blob = payload.build();
                            binaryDvs.setString(currentDoc, blob.bytes, blob.offset, blob.length);
                            payload.reset();
                        } else if (bareNull == false) {
                            dvCounts.setLong(currentDoc, docSlotCount);
                            if (hasNonNull) {
                                final int length = docSlotCount == 1 ? lastValueLength : pos;
                                binaryDvs.setString(currentDoc, docBlob.bytes(), pos - length, length);
                            }
                        }
                        pos = 0;
                        docSlotCount = 0;
                        hasNonNull = false;
                    }
                    if (nextDoc == DocIdSetIterator.NO_MORE_DOCS) {
                        break;
                    }
                    currentDoc = nextDoc;
                    ignoredThisDoc = false;
                }

                BytesRef binaryValue = cursor.value();

                if (binaryValue == null) {
                    if (nullValueBytes != null) {
                        binaryValue = nullValueBytes;
                    } else {
                        if (dropsNulls == false) {
                            pos = MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.appendSlot(docBlob, pos, null);
                            docSlotCount++;
                        }
                        continue;
                    }
                }

                if (ignoreAbove.isIgnored(binaryValue)) {
                    if (ignoredThisDoc == false) {
                        ctx.addIgnoredFieldColumnar(currentDoc, fullPath());
                        if (fallback != null) {
                            fallback.setString(currentDoc, binaryValue);
                            fallbackCounts.setLong(currentDoc, 1L);
                        }
                        ignoredThisDoc = true;
                    } else if (fallback != null) {
                        // TODO: support multiple ignore_above-exceeded values per doc (multi-valued fallback requires
                        // SeparateCount vint-length encoding across multiple values).
                        throw new UnsupportedOperationException(
                            "mapColumnBatch: more than one ignore_above-exceeded value in field ["
                                + fullPath()
                                + "] for doc ["
                                + currentDoc
                                + "]; multi-valued synthetic-source fallback is not yet supported"
                        );
                    }
                    continue;
                }

                ngramScratch.clear();
                ngramScratch.append((byte) TOKEN_START_OR_END_CHAR);
                ngramScratch.append(binaryValue);
                ngramScratch.append((byte) TOKEN_START_OR_END_CHAR);
                ngramScratch.append((byte) TOKEN_START_OR_END_CHAR);
                terms.setString(currentDoc, ngramScratch.get());

                if (columnar) {
                    payload.appendSlot(binaryValue);
                } else {
                    pos = MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.appendSlot(docBlob, pos, binaryValue);
                }
                lastValueLength = binaryValue.length;
                docSlotCount++;
                hasNonNull = true;
            }

            if (terms.isEmpty() == false) {
                addOwnedBinaryColumn(ctx, terms, docCount, fieldType().name(), NGRAM_FIELD_TYPE);
            }
            if (binaryDvs.isEmpty() == false) {
                addOwnedBinaryColumn(ctx, binaryDvs, docCount, fieldType().name(), CustomDocValuesField.TYPE);
            }
            if (dvCounts != null && dvCounts.isEmpty() == false) {
                final EscfColumnData dvCountData = dvCounts.finish(docCount);
                ctx.addColumn(LuceneLongColumn.counts(dvCountData, fieldType().name()), dvCountData);
            }
            if (emitFallback && fallback != null && fallback.isEmpty() == false) {
                addOwnedBinaryColumn(ctx, fallback, docCount, originalName(), CustomDocValuesField.TYPE);
                final EscfColumnData fallbackCountData = fallbackCounts.finish(docCount);
                ctx.addColumn(LuceneLongColumn.counts(fallbackCountData, originalName()), fallbackCountData);
            }
        }
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        return new SyntheticSourceSupport.Native(() -> {
            var layers = new ArrayList<CompositeSyntheticFieldLoader.Layer>();
            switch (fieldType().binaryFormat()) {
                case COLUMNAR_PAYLOAD -> layers.add(new ColumnarPayloadBinaryDocValuesSyntheticFieldLoaderLayer(fullPath()));
                case ARRAY_ORDER_INLINE_NULL -> layers.add(new ArrayOrderBinaryDocValuesSyntheticFieldLoaderLayer(fullPath()));
                case SEPARATE_COUNT -> layers.add(new BinaryDocValuesSyntheticFieldLoaderLayer(fullPath(), indexVersionCreated));
                case PLAIN -> throw new IllegalStateException("wildcard field [" + fullPath() + "] is never single-valued plain");
            }
            if (ignoreAbove.valuesPotentiallyIgnored()) {
                if (storeIgnoredFieldsInBinaryDocValues) {
                    layers.add(new BinaryDocValuesSyntheticFieldLoaderLayer(originalName(), indexVersionCreated));
                } else {
                    layers.add(new CompositeSyntheticFieldLoader.StoredFieldLayer(originalName()) {
                        @Override
                        protected void writeValue(Object value, XContentBuilder b) throws IOException {
                            BytesRef r = (BytesRef) value;
                            b.utf8Value(r.bytes, r.offset, r.length);
                        }
                    });
                }
            }
            return new CompositeSyntheticFieldLoader(leafName(), fullPath(), layers);
        });
    }

}
