/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.First;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.ChangePoint;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Dissect;
import org.elasticsearch.xpack.esql.plan.logical.DocPreserving;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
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
import org.elasticsearch.xpack.esql.plan.logical.fuse.FuseScoreEval;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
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

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.loadMappingWithSemanticText;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * What {@code TOP_SNIPPETS} does on a {@code semantic_text} field after each command between the index and the call, for each value
 * of its {@code type} option. {@code lexical} always keeps the lexical snippets, without a warning. {@code semantic} returns the
 * stored chunks, or fails naming why it cannot. {@code auto} returns the chunks, or falls back to lexical snippets, with a
 * warning only where the column holds a {@code semantic_text} field. {@link #CASES} says which of the two each command gives, and
 * is shared with the optimizer test of the commands that return chunks. {@link #testEveryDocPreservingCommandHasACase} fails when a
 * new {@link DocPreserving} command appears that no case exercises, so whoever adds it decides what the call does after it.
 */
public class TopSnippetsChunksLineageTests extends AnalyzerTestCase {

    /**
     * Why a call cannot return stored chunks.
     *
     * @param reason the reason, as it ends the error and the warning
     * @param warns  whether {@code auto} warns when it falls back, which it does only if the column holds a {@code semantic_text}
     *               field
     */
    public record Fallback(String reason, boolean warns) {}

    /**
     * One query with a {@code TOP_SNIPPETS} call at {@code before + call + after}.
     *
     * @param plan     the {@link DocPreserving} plan class the query exercises, or {@code null} if it exercises none
     * @param argument the call's first argument as written, which names the field in the error and the warning
     * @param cap      the capability the query needs, or {@code null}
     * @param fallback why {@code semantic} fails and {@code auto} stays lexical, or {@code null} if the call returns chunks
     */
    public record Case(
        Class<? extends LogicalPlan> plan,
        String before,
        String argument,
        String after,
        EsqlCapabilities.Cap cap,
        Fallback fallback
    ) {

        public String query(String options) {
            return before + "TOP_SNIPPETS(" + argument + ", \"dragons\"" + options + ")" + after;
        }

        /** The 1-based column of the call, which is where the error and the warning point. */
        int column() {
            return before.length() + 1;
        }

        public boolean returnsChunks() {
            return fallback == null;
        }

        public boolean enabled() {
            return cap == null || cap.isEnabled();
        }
    }

    private static final String LEXICAL = ", {\"type\": \"lexical\"}";
    public static final String SEMANTIC = ", {\"type\": \"semantic\"}";
    private static final String AUTO = ", {\"type\": \"auto\"}";

    private static Case chunks(Class<? extends LogicalPlan> plan, String commands) {
        return chunks(plan, "body", commands, null);
    }

    private static Case chunks(Class<? extends LogicalPlan> plan, String argument, String commands) {
        return chunks(plan, argument, commands, null);
    }

    private static Case chunks(Class<? extends LogicalPlan> plan, String argument, String commands, EsqlCapabilities.Cap cap) {
        return new Case(plan, afterCommands(commands), argument, "", cap, null);
    }

    private static Case lexical(Class<? extends LogicalPlan> plan, String argument, String commands, String reason, boolean warns) {
        return new Case(plan, afterCommands(commands), argument, "", null, new Fallback(reason, warns));
    }

    private static String afterCommands(String commands) {
        return "FROM semantic_chunks | " + commands + " | EVAL c = ";
    }

    private static final String DENSE_VECTOR = "DENSE_VECTOR v = title WITH { \"inference_id\": \"text-embedding-inference-id\" }";

    private static final String FORK_THEN_FUSE = "FROM semantic_chunks METADATA _id, _index, _score "
        + "| FORK (WHERE title IS NOT NULL) (WHERE title IS NULL) | LIMIT 10 | FUSE";

    /** The reason for a call after a command that merges or multiplies rows, naming the command as the user wrote it. */
    private static String broken(String command) {
        return "[" + command + "] no longer maps each row to one document. Call it before [" + command + "]";
    }

    private static final String COMPUTED = "it is computed in the query";

    private static final String NOT_SEMANTIC_TEXT = "it is not a semantic_text field";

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
        chunks(
            Decision.class,
            "body",
            "DECISION d = PREDICATE(\"Is it about dragons?\") ON title WITH { \"inference_id\" : \"decision-inference-id\" }",
            EsqlCapabilities.Cap.DECISION_COMMAND
        ),
        chunks(DenseVector.class, "body", DENSE_VECTOR, EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND),
        chunks(MMR.class, "body", DENSE_VECTOR + " | LIMIT 10 | MMR ON v LIMIT 3", EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND),
        // FILLNULL keeps every row and every document, and a column it does not fill is still the field.
        chunks(FillNull.class, "FILLNULL \"\" ON title"),
        chunks(FillNull.class, "FILLNULL NULL ON body"),
        // The left side of an IN subquery; the subquery only decides which rows survive.
        chunks(SemiJoin.class, "WHERE title IN (FROM semantic_chunks | KEEP title)"),
        chunks(AntiJoin.class, "WHERE title NOT IN (FROM semantic_chunks | KEEP title)"),
        chunks(MarkJoin.class, "WHERE title IN (FROM semantic_chunks | KEEP title) OR title IS NULL"),
        // MV_EXPAND of another field repeats each document's chunks on every expanded row.
        chunks(MvExpand.class, "MV_EXPAND title"),
        // Inside one FORK branch the column is added to that branch's own relation.
        new Case(Fork.class, "FROM semantic_chunks | FORK (EVAL c = ", "body", ") (EVAL c = \"none\")", null, null),
        // After a FORK each branch gets a column of its own, which the FORK merges by name. FUSE by the document keeps one copy
        // per document through FIRST, as it keeps every other column, also past a RENAME.
        chunks(Fork.class, "FORK (WHERE title IS NOT NULL) (WHERE title IS NULL)"),
        new Case(Fork.class, FORK_THEN_FUSE + " | EVAL c = ", "body", "", null, null),
        new Case(Fork.class, FORK_THEN_FUSE + " | RENAME body AS b | EVAL c = ", "b", "", null, null),
        // MV_EXPAND of the field itself: the stored chunks cover every value, not the one on the row.
        lexical(
            MvExpand.class,
            "body",
            "MV_EXPAND body",
            "MV_EXPAND splits the values of one document over several rows. Call it before MV_EXPAND",
            true
        ),
        // Commands that merge or multiply rows, named as the user wrote them even where the plan node is an Aggregate.
        lexical(Aggregate.class, "body", "STATS n = COUNT(*) BY body", broken("STATS"), true),
        lexical(Join.class, "body", "EVAL language_code = 1 | LOOKUP JOIN languages_lookup ON language_code", broken("LOOKUP JOIN"), true),
        // FUSE by another key can put several documents in one group. Its FIRST keeps the field of one of them, so it warns.
        new Case(Fork.class, FORK_THEN_FUSE + " KEY BY title | EVAL c = ", "body", "", null, new Fallback(broken("FUSE"), true)),
        // After a FORK every branch must give the chunks: the reason of the first one that can't names it.
        lexical(
            Fork.class,
            "body",
            "FORK (MV_EXPAND body) (WHERE title IS NULL)",
            "in the [FORK] branch [fork1], MV_EXPAND splits the values of one document over several rows. Call it before MV_EXPAND",
            true
        ),
        lexical(
            Fork.class,
            "body",
            "FORK (WHERE title IS NULL) (FILLNULL \"\" ON body)",
            "in the [FORK] branch [fork2], " + COMPUTED,
            true
        ),
        lexical(
            Fork.class,
            "body",
            "FORK (DROP body | RENAME summary AS body) (WHERE title IS NULL)",
            "the [FORK] branches read different fields, [summary] and [body]",
            true
        ),
        new Case(
            UnionAll.class,
            "FROM semantic_chunks, (FROM semantic_chunks | WHERE title IS NOT NULL) | EVAL c = ",
            "body",
            "",
            null,
            new Fallback(broken("FROM"), true)
        ),
        // INLINE STATS keeps every row, so a grouping key that directly copies the field, x = body, still holds the field.
        chunks(InlineStats.class, "x", "INLINE STATS n = COUNT(*) BY x = body"),
        // Columns that a command creates are computed, not the field; they read no mapped field.
        lexical(InlineStats.class, "v", "INLINE STATS v = VALUES(body)", COMPUTED, false),
        lexical(Enrich.class, "description", "ENRICH books ON title", COMPUTED, false),
        lexical(Eval.class, "x", "EVAL x = CONCAT(title, body)", COMPUTED, false),
        lexical(Grok.class, "g", "GROK title \"%{WORD:g}\"", COMPUTED, false),
        // FILLNULL of the field itself, by name or through ON *, fills it: the column keeps the field's id but is no longer the field.
        lexical(FillNull.class, "body", "FILLNULL \"\" ON body", COMPUTED, true),
        lexical(FillNull.class, "body", "FILLNULL \"\" ON *", COMPUTED, true),
        // Fields that are not semantic_text at all.
        lexical(null, "summary", "KEEP title, summary", NOT_SEMANTIC_TEXT, false),
        lexical(null, "title", "KEEP title, summary", NOT_SEMANTIC_TEXT, false)
    );

    /**
     * {@link LogicalPlan} classes that no query template can exercise, so the guard test does not ask for one.
     * <ul>
     *     <li>{@link TopN} and {@link TopNBy} are built by the optimizer from {@code SORT} and {@code LIMIT}.</li>
     *     <li>{@link Fetch} is inserted by the optimizer's late-materialization rules.</li>
     *     <li>{@link UnionAll} and {@link Subquery} are the plan of a {@code FROM} subquery, tested above by the reason it gives.</li>
     *     <li>{@link TimeSeriesAggregate}, {@link LocalRelation} and {@link PromqlCommand} come from {@code TS}, {@code ROW}-like
     *     sources and {@code PROMQL}, which have no {@code semantic_text} field.</li>
     *     <li>{@link NestedExpand} needs a nested mapping that field caps build, which {@code semantic_chunks} does not have.
     *     {@code DocLineageTests} covers it on a hand-built plan.</li>
     *     <li>{@link DatasetNestedExpand} expands a list of structs of a dataset, which has no {@code semantic_text} field.</li>
     *     <li>{@link FuseScoreEval} is the step of {@code FUSE} that scores each row again, under the aggregation of the same
     *     {@code FUSE}, so no call can come right after it. The {@code FUSE} cases above cover a call after both.</li>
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
        NestedExpand.class,
        DatasetNestedExpand.class,
        FuseScoreEval.class
    );

    public TopSnippetsChunksLineageTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireSemanticChunksCapability() {
        assumeTrue("requires capability fn_top_snippets_semantic_chunks", chunksAreAvailable());
    }

    /** Whether this build has the {@code type} option, which is what makes {@code TOP_SNIPPETS} return chunks. */
    public static boolean chunksAreAvailable() {
        return EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false).capabilities().contains("fn_top_snippets_semantic_chunks");
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    /** {@code lexical} keeps the lexical snippets after every command, whatever the field, and never warns. */
    public void testLexicalKeepsTheLexicalSnippets() {
        for (Case testCase : enabledCases()) {
            String query = testCase.query(LEXICAL);
            LogicalPlan plan = semanticChunks().statement(query);
            assertLexicalCall(query, plan);
            assertWarnings();
        }
    }

    /** {@code semantic} returns the chunks where lineage allows, and otherwise fails at the call with the reason. */
    public void testSemanticReturnsChunksOrFailsWithTheReason() {
        for (Case testCase : enabledCases()) {
            String query = testCase.query(SEMANTIC);
            if (testCase.returnsChunks()) {
                assertChunkColumn(query, semanticChunks().statement(query));
            } else {
                semanticChunks().statementError(
                    query,
                    containsString(
                        "line 1:"
                            + testCase.column()
                            + ": [TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of ["
                            + testCase.argument()
                            + "]: "
                            + testCase.fallback().reason()
                            + "."
                    )
                );
            }
            assertWarnings();
        }
    }

    /** {@code auto}, written out or by default, returns what {@code semantic} does, or else lexical snippets with a warning. */
    public void testAutoReturnsChunksOrFallsBackToLexical() {
        for (Case testCase : enabledCases()) {
            for (String options : List.of("", AUTO)) {
                String query = testCase.query(options);
                LogicalPlan plan = semanticChunks().statement(query);
                if (testCase.returnsChunks()) {
                    assertChunkColumn(query, plan);
                    assertWarnings();
                    continue;
                }
                assertLexicalCall(query, plan);
                if (testCase.fallback().warns()) {
                    assertWarnings(
                        "Line 1:"
                            + testCase.column()
                            + ": [TOP_SNIPPETS] returns lexical snippets instead of the stored chunks of ["
                            + testCase.argument()
                            + "]: "
                            + testCase.fallback().reason()
                            + "."
                    );
                } else {
                    assertWarnings();
                }
            }
        }
    }

    /**
     * A case that names a plan class has to contain it, before analysis (commands such as {@code RENAME} are gone after it) or
     * after (commands such as {@code IP_LOCATION} are only resolved then); otherwise it claims to cover a command it does not use.
     */
    public void testCasesExerciseTheClassTheyClaim() {
        TestAnalyzer analyzer = semanticChunks();
        for (Case testCase : enabledCases()) {
            if (testCase.plan() == null) {
                continue;
            }
            LogicalPlan parsed = analyzer.resolveViewsAndInSubqueries(
                EsqlTestUtils.TEST_PARSER.createStatement(testCase.query(""), false).plan()
            );
            boolean found = parsed.anyMatch(testCase.plan()::isInstance)
                || (testCase.returnsChunks() && semanticChunks().statement(testCase.query("")).anyMatch(testCase.plan()::isInstance));
            assertTrue(testCase.query("") + " has no " + testCase.plan().getSimpleName(), found);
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
            "DocPreserving commands with no case in CASES; add one saying what TOP_SNIPPETS does after it, or list the class in "
                + "NOT_EXERCISABLE_FROM_QUERY_TEXT with the reason",
            uncovered,
            empty()
        );
    }

    private List<Case> enabledCases() {
        return CASES.stream().filter(Case::enabled).toList();
    }

    /** The call stays, without its {@code type}, and no chunk column was added. */
    private static void assertLexicalCall(String query, LogicalPlan plan) {
        assertThat(query, chunkColumns(plan), empty());
        List<TopSnippets> calls = new ArrayList<>();
        plan.forEachDown(node -> node.forEachExpression(TopSnippets.class, calls::add));
        assertThat(query, calls, hasSize(1));
        TopSnippets call = calls.getFirst();
        if (call.children().size() > 2) {
            assertFalse(query, ((MapExpression) call.children().get(2)).containsKey("type"));
        }
    }

    /**
     * The call is gone and the visible {@code c} reads the chunks, which are hidden from the query's output. A call over one
     * relation reads its one chunk column, see {@link #assertOneChunkColumn}. A call after a {@code FORK} reads what the
     * {@code FORK} merges from a column in each branch, see {@link #assertMergedChunkColumns}.
     */
    private static void assertChunkColumn(String query, LogicalPlan plan) {
        assertFalse(query, plan.anyMatch(p -> p.expressions().stream().anyMatch(e -> e.anyMatch(TopSnippets.class::isInstance))));
        assertThat(query, plan.output().stream().map(a -> a.name()).toList(), everyItem(not(startsWith("$$"))));
        List<FieldAttribute> chunks = chunkColumns(plan);
        assertThat(query, chunks, not(empty()));
        assertThat(query, plan.output().stream().filter(a -> a.name().equals("c")).toList(), hasSize(1));

        List<Eval> readers = new ArrayList<>();
        plan.forEachDown(Eval.class, eval -> {
            for (Alias alias : eval.fields()) {
                if (alias.name().equals("c") && alias.child() instanceof Attribute) {
                    readers.add(eval);
                }
            }
        });
        assertThat(query + " must define c as a read of a column", readers, hasSize(1));
        Eval reader = readers.getFirst();
        Alias c = reader.fields().stream().filter(a -> a.name().equals("c")).findFirst().orElseThrow();
        Attribute read = (Attribute) c.child();
        if (chunks.stream().anyMatch(chunk -> chunk.id().equals(read.id()))) {
            assertOneChunkColumn(query, plan, chunks, reader, c);
        } else {
            assertMergedChunkColumns(query, plan, chunks, reader, read);
        }
    }

    /**
     * {@code c} reads the one chunk column. The column is the stored {@code body} field of the relation it sits in, and that
     * relation is the one the call's rows come from: below the {@code EVAL} that defines {@code c}, and in the {@code FORK} branch
     * that holds the call. A rewrite that adds the column but leaves {@code c} as a null or reads another column fails here.
     */
    private static void assertOneChunkColumn(String query, LogicalPlan plan, List<FieldAttribute> chunks, Eval reader, Alias c) {
        assertThat(query, chunks, hasSize(1));
        FieldAttribute chunk = chunks.getFirst();
        EsRelation relation = relationOutputting(plan, chunk);
        assertTrue(query + " must read the chunk column from the relation that holds it", reader.child().anyMatch(n -> n == relation));
        if (plan.anyMatch(Fork.class::isInstance) == false) {
            assertThat(query, plan.output().stream().filter(a -> a.name().equals("c")).findFirst().orElseThrow().id(), equalTo(c.id()));
        }
        plan.forEachDown(Fork.class, fork -> {
            List<LogicalPlan> branches = fork.children().stream().filter(b -> b.anyMatch(n -> n == relation)).toList();
            assertThat(query + " must hold the chunk column in the branch that calls it", branches, hasSize(1));
            assertTrue(query, branches.getFirst().anyMatch(n -> n == reader));
        });
        assertIsTheBodyOf(query, chunk, relation);
    }

    /**
     * Every branch of these queries reads {@code body}, so each has a chunk column of its own, on its own relation, with one name
     * and one config. The {@code FORK} outputs that name as a hidden reference, and {@code c} reads that reference, or after
     * {@code FUSE} the copy {@code FUSE} keeps of it: a hidden alias of the {@code FUSE} aggregation that takes any value of the
     * reference. A rewrite that adds the column to only one branch, or names the columns apart, fails here.
     */
    private static void assertMergedChunkColumns(String query, LogicalPlan plan, List<FieldAttribute> chunks, Eval reader, Attribute read) {
        List<Fork> forks = plan.collect(Fork.class);
        assertThat(query, forks, hasSize(1));
        Fork fork = forks.getFirst();
        assertTrue(query + " must call it after the FORK", reader.child().anyMatch(n -> n == fork));
        assertThat(query + " must add a column to every branch", chunks, hasSize(fork.children().size()));
        for (LogicalPlan branch : fork.children()) {
            assertThat(query, chunkColumns(branch), hasSize(1));
            FieldAttribute chunk = chunkColumns(branch).getFirst();
            assertIsTheBodyOf(query, chunk, relationOutputting(branch, chunk));
            assertTrue(query, chunk.synthetic());
        }
        assertThat(query + " must name every branch column alike", chunks.stream().map(Attribute::name).distinct().toList(), hasSize(1));
        assertThat(query, chunks.stream().map(FieldAttribute::id).distinct().toList(), hasSize(chunks.size()));
        assertThat(
            query + " must give every branch one config",
            chunks.stream().map(FieldAttribute::field).distinct().toList(),
            hasSize(1)
        );

        String name = chunks.getFirst().name();
        List<Attribute> merged = fork.output().stream().filter(a -> a.name().equals(name)).toList();
        assertThat(query + " must merge the branch columns", merged, hasSize(1));
        Attribute forked = merged.getFirst();
        assertTrue(query, forked.synthetic());
        if (read.id().equals(forked.id())) {
            return;
        }
        List<Aggregate> fuse = plan.collect(Aggregate.class, aggregate -> aggregate.outputSet().contains(read));
        assertThat(query + " must read the FORK column or what FUSE keeps of it", fuse, hasSize(1));
        assertThat(query, fuse.getFirst().child(), instanceOf(FuseScoreEval.class));
        Alias kept = (Alias) fuse.getFirst().aggregates().stream().filter(a -> a.id().equals(read.id())).findFirst().orElseThrow();
        assertTrue(query, kept.synthetic());
        assertThat(query, kept.name(), equalTo(name));
        First first = (First) kept.child();
        assertThat(query, ((Attribute) first.field()).id(), equalTo(forked.id()));
    }

    /** The stored field the column is derived from: the mapped body of the same relation, not a sibling field. */
    private static void assertIsTheBodyOf(String query, FieldAttribute chunk, EsRelation relation) {
        FieldAttribute body = relation.output()
            .stream()
            .filter(a -> a instanceof FieldAttribute f && f.synthetic() == false && f.fieldName().string().equals("body"))
            .map(FieldAttribute.class::cast)
            .findFirst()
            .orElseThrow();
        assertThat(query, chunk.fieldName(), equalTo(body.fieldName()));
        assertThat(query, chunk.parentName(), equalTo(body.parentName()));
        assertThat(query, chunk.field().getName(), equalTo(body.field().getName()));
        assertThat(query, chunk.field().getProperties(), equalTo(body.field().getProperties()));
        SemanticChunksEsField field = (SemanticChunksEsField) chunk.field();
        assertThat(query, field.getName(), equalTo("body"));
        assertThat(query, field.queryText(), equalTo("dragons"));
    }

    private static EsRelation relationOutputting(LogicalPlan plan, FieldAttribute column) {
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relation -> {
            if (relation.output().stream().anyMatch(a -> a.id().equals(column.id()))) {
                relations.add(relation);
            }
        });
        assertThat(relations, hasSize(1));
        return relations.getFirst();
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
        return semanticChunks(analyzer().minimumTransportVersion(minimumVersionAtLeast(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN)));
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
