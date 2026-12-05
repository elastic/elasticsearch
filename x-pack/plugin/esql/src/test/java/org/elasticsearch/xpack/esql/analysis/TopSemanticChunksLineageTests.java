/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.Build;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSemanticChunks;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.ChangePoint;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Dissect;
import org.elasticsearch.xpack.esql.plan.logical.DocPreserving;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Grok;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.IpLocation;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MMR;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegisteredDomain;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UriParts;
import org.elasticsearch.xpack.esql.plan.logical.UserAgent;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.AntiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.MarkJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SemiJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.tree.EsqlNodeSubclassTests;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.loadMappingWithSemanticText;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * One query per row of the command table of {@code TOP_SEMANTIC_CHUNKS}: a call after each command between the index and the call
 * either gets a chunk column or fails with the reason. {@link #CASES} is shared with the optimizer test of the commands that keep
 * lineage. {@link #testEveryDocPreservingCommandHasACase} fails when a new {@link DocPreserving} command appears that no case
 * exercises, so whoever adds it decides what the call does after it.
 */
public class TopSemanticChunksLineageTests extends AnalyzerTestCase {

    /**
     * @param plan  the {@link DocPreserving} plan class the query exercises, or {@code null} if it exercises none
     * @param cap   the capability the query needs, or {@code null}
     * @param error text the analysis failure must contain, or {@code null} if the call gets one chunk column
     */
    public record Case(Class<? extends LogicalPlan> plan, String query, EsqlCapabilities.Cap cap, String error) {

        public boolean keepsLineage() {
            return error == null;
        }

        public boolean enabled() {
            return cap == null || cap.isEnabled();
        }
    }

    private static Case chunks(Class<? extends LogicalPlan> plan, String commands) {
        return chunks(plan, "body", commands, null);
    }

    private static Case chunks(Class<? extends LogicalPlan> plan, String argument, String commands) {
        return chunks(plan, argument, commands, null);
    }

    private static Case chunks(Class<? extends LogicalPlan> plan, String argument, String commands, EsqlCapabilities.Cap cap) {
        return new Case(plan, after(argument, commands), cap, null);
    }

    private static Case fails(Class<? extends LogicalPlan> plan, String argument, String commands, String error) {
        return new Case(plan, after(argument, commands), null, error);
    }

    private static String after(String argument, String commands) {
        return "FROM semantic_chunks | " + commands + " | EVAL c = TOP_SEMANTIC_CHUNKS(" + argument + ", \"dragons\")";
    }

    private static final String DENSE_VECTOR = "DENSE_VECTOR v = title WITH { \"inference_id\": \"text-embedding-inference-id\" }";

    /** The error for a call after a command that merges or multiplies rows, naming the command as the user wrote it. */
    private static String broken(String command, String field) {
        return "cannot be used after [" + command + "], because [" + field + "] no longer holds the field of one document";
    }

    private static final String COMPUTED = "which is computed in the query and has no stored chunks";

    /**
     * Functions of a text column return keyword, which fails type resolution before lineage is traced, so the "computed" error is
     * only reachable through columns that a command creates as text.
     */
    private static final String NOT_TEXT = "must be [text]";

    public static final List<Case> CASES = List.of(
        // Commands that keep each row tied to one document: the call gets chunks.
        chunks(Filter.class, "WHERE title IS NOT NULL"),
        chunks(OrderBy.class, "SORT title"),
        chunks(Limit.class, "LIMIT 3"),
        chunks(LimitBy.class, "LIMIT 1 BY title"),
        chunks(Project.class, "KEEP title, body"),
        chunks(Drop.class, "DROP summary"),
        chunks(Rename.class, "b", "RENAME body AS b"),
        chunks(Eval.class, "b", "EVAL b = body"),
        chunks(Dedup.class, "DEDUP"),
        chunks(Sample.class, "SAMPLE 0.5"),
        chunks(Enrich.class, "ENRICH languages ON title"),
        chunks(Dissect.class, "DISSECT title \"%{a} %{b}\""),
        chunks(Grok.class, "GROK title \"%{WORD:a}\""),
        chunks(UriParts.class, "body", "URI_PARTS p = title", EsqlCapabilities.Cap.URI_PARTS_COMMAND),
        chunks(UserAgent.class, "body", "USER_AGENT p = title", EsqlCapabilities.Cap.USER_AGENT_COMMAND),
        chunks(RegisteredDomain.class, "body", "REGISTERED_DOMAIN p = title", EsqlCapabilities.Cap.REGISTERED_DOMAIN_COMMAND),
        chunks(IpLocation.class, "body", "IP_LOCATION g = title", EsqlCapabilities.Cap.IP_LOCATION_COMMAND),
        chunks(ChangePoint.class, "EVAL n = 1, t = NOW() | CHANGE_POINT n ON t"),
        chunks(InlineStats.class, "INLINE STATS n = COUNT(*) BY title"),
        chunks(Highlight.class, "HIGHLIGHT \"dragons\" ON summary"),
        chunks(Rerank.class, "RERANK \"dragons\" ON title WITH { \"inference_id\" : \"reranking-inference-id\" }"),
        chunks(Completion.class, "COMPLETION answer = title WITH { \"inference_id\" : \"completion-inference-id\" }"),
        chunks(DenseVector.class, "body", DENSE_VECTOR, EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND),
        chunks(MMR.class, "body", DENSE_VECTOR + " | LIMIT 10 | MMR ON v LIMIT 3", EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND),
        // The left side of an IN subquery; the subquery only decides which rows survive.
        chunks(SemiJoin.class, "WHERE title IN (FROM semantic_chunks | KEEP title)"),
        chunks(AntiJoin.class, "WHERE title NOT IN (FROM semantic_chunks | KEEP title)"),
        chunks(MarkJoin.class, "WHERE title IN (FROM semantic_chunks | KEEP title) OR title IS NULL"),
        // MV_EXPAND of another field repeats each document's chunks on every expanded row.
        chunks(MvExpand.class, "MV_EXPAND title"),
        // Inside one FORK branch the column is added to that branch's own relation.
        new Case(
            Fork.class,
            "FROM semantic_chunks | FORK (EVAL c = TOP_SEMANTIC_CHUNKS(body, \"dragons\")) (EVAL c = \"none\")",
            null,
            null
        ),
        // MV_EXPAND of the field itself: the stored chunks cover every value, not the one on the row.
        fails(MvExpand.class, "body", "MV_EXPAND body", "cannot be used after MV_EXPAND of [body]"),
        // Commands that merge or multiply rows, named as the user wrote them even where the plan node is an Aggregate.
        fails(Aggregate.class, "body", "STATS n = COUNT(*) BY body", broken("STATS", "body")),
        fails(Join.class, "body", "EVAL language_code = 1 | LOOKUP JOIN languages_lookup ON language_code", broken("LOOKUP JOIN", "body")),
        fails(Fork.class, "body", "FORK (WHERE title IS NOT NULL) (WHERE title IS NULL)", broken("FORK", "body")),
        new Case(
            Fork.class,
            "FROM semantic_chunks METADATA _id, _index, _score | FORK (WHERE title IS NOT NULL) (WHERE title IS NULL) | FUSE "
                + "| EVAL c = TOP_SEMANTIC_CHUNKS(body, \"dragons\")",
            null,
            // The table says "error naming FUSE", but FUSE reads every column through FIRST, which returns keyword, so the call
            // fails type resolution before lineage is traced.
            NOT_TEXT
        ),
        new Case(
            UnionAll.class,
            "FROM semantic_chunks, (FROM semantic_chunks | WHERE title IS NOT NULL) | EVAL c = TOP_SEMANTIC_CHUNKS(body, \"dragons\")",
            null,
            broken("FROM", "body")
        ),
        // Columns that a command creates are computed, not the field.
        fails(InlineStats.class, "x", "INLINE STATS n = COUNT(*) BY x = body", COMPUTED),
        fails(Enrich.class, "description", "ENRICH books ON title", COMPUTED),
        // Functions of the field, and the keyword outputs of GROK, never reach the lineage check; see NOT_TEXT.
        fails(Eval.class, "x", "EVAL x = CONCAT(title, body)", NOT_TEXT),
        fails(InlineStats.class, "v", "INLINE STATS v = VALUES(body)", NOT_TEXT),
        fails(Grok.class, "g", "GROK title \"%{WORD:g}\"", NOT_TEXT)
    );

    /**
     * {@link LogicalPlan} classes that no query template can exercise, so the guard test does not ask for one.
     * <ul>
     *     <li>{@link TopN} and {@link TopNBy} are built by the optimizer from {@code SORT} and {@code LIMIT}.</li>
     *     <li>{@link Fetch} is inserted by the optimizer's late-materialization rules.</li>
     *     <li>{@link UnionAll} and {@link Subquery} are the plan of a {@code FROM} subquery, tested above by the error it gives.</li>
     *     <li>{@link TimeSeriesAggregate}, {@link LocalRelation} and {@link PromqlCommand} come from {@code TS}, {@code ROW}-like
     *     sources and {@code PROMQL}, which have no {@code semantic_text} field.</li>
     *     <li>{@link NestedExpand} needs a nested mapping that field caps build, which {@code semantic_chunks} does not have.
     *     {@code DocLineageTests} covers it on a hand-built plan.</li>
     * </ul>
     */
    private static final Set<Class<? extends LogicalPlan>> NOT_EXERCISABLE_FROM_QUERY_TEXT = Set.of(
        TopN.class,
        TopNBy.class,
        Fetch.class,
        UnionAll.class,
        Subquery.class,
        TimeSeriesAggregate.class,
        LocalRelation.class,
        PromqlCommand.class,
        NestedExpand.class
    );

    public TopSemanticChunksLineageTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireSnapshot() {
        assumeTrue("TOP_SEMANTIC_CHUNKS is snapshot-only", Build.current().isSnapshot());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testCommandTable() {
        for (Case testCase : CASES) {
            if (testCase.enabled() == false) {
                continue;
            }
            if (testCase.keepsLineage()) {
                LogicalPlan plan = semanticChunks().statement(testCase.query());
                assertThat(testCase.query(), chunkColumns(plan), hasSize(1));
                assertFalse(
                    testCase.query(),
                    plan.anyMatch(p -> p.expressions().stream().anyMatch(e -> e.anyMatch(TopSemanticChunks.class::isInstance)))
                );
                assertThat(testCase.query(), plan.output().stream().map(a -> a.name()).toList(), everyItem(not(startsWith("$$"))));
            } else {
                semanticChunks().error(testCase.query(), containsString(testCase.error()));
            }
        }
    }

    /**
     * A case that names a plan class has to contain it, before analysis (commands such as {@code RENAME} are gone after it) or
     * after (commands such as {@code IP_LOCATION} are only resolved then); otherwise it claims to cover a command it does not use.
     */
    public void testCasesExerciseTheClassTheyClaim() {
        TestAnalyzer analyzer = semanticChunks();
        for (Case testCase : CASES) {
            if (testCase.plan() == null || testCase.enabled() == false) {
                continue;
            }
            LogicalPlan parsed = analyzer.resolveViewsAndInSubqueries(
                EsqlTestUtils.TEST_PARSER.createStatement(testCase.query(), false).plan()
            );
            boolean found = parsed.anyMatch(testCase.plan()::isInstance)
                || (testCase.keepsLineage() && semanticChunks().statement(testCase.query()).anyMatch(testCase.plan()::isInstance));
            assertTrue(testCase.query() + " has no " + testCase.plan().getSimpleName(), found);
        }
    }

    public void testEveryDocPreservingCommandHasACase() throws IOException {
        Set<String> uncovered = new TreeSet<>();
        for (Class<? extends DocPreserving> command : EsqlNodeSubclassTests.subclassesOf(DocPreserving.class)) {
            boolean covered = CASES.stream().anyMatch(c -> c.plan() != null && c.plan().isAssignableFrom(command))
                || NOT_EXERCISABLE_FROM_QUERY_TEXT.stream().anyMatch(c -> c.isAssignableFrom(command));
            if (covered == false) {
                uncovered.add(command.getName());
            }
        }
        assertThat(
            "DocPreserving commands with no case in CASES; add one saying what TOP_SEMANTIC_CHUNKS does after it, or list the class in "
                + "NOT_EXERCISABLE_FROM_QUERY_TEXT with the reason",
            uncovered,
            empty()
        );
    }

    /** The shared analyzer: {@code body} is {@code semantic_text}, {@code summary} is {@code text}, {@code title} is {@code keyword}. */
    public static TestAnalyzer semanticChunks(TestAnalyzer analyzer) {
        return analyzer.addIndex(loadMappingWithSemanticText("mapping-semantic_chunks.json", "semantic_chunks"))
            .addLanguagesLookup()
            .addEnrichPolicy("match", "languages", "language_code", "languages_idx", "mapping-languages.json")
            .addEnrichPolicy("match", "books", "book_no", "books_idx", "mapping-books.json")
            .addAnalysisTestsInferenceResolution();
    }

    private TestAnalyzer semanticChunks() {
        return semanticChunks(analyzer().minimumTransportVersion(minimumVersionAtLeast(SemanticChunksEsField.ESQL_TOP_SEMANTIC_CHUNKS)));
    }

    private static List<FieldAttribute> chunkColumns(LogicalPlan plan) {
        List<FieldAttribute> columns = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relation -> {
            for (var attribute : relation.output()) {
                if (attribute instanceof FieldAttribute field && field.field() instanceof SemanticChunksEsField) {
                    columns.add(field);
                }
            }
        });
        return columns;
    }
}
