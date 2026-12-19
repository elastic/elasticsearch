/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.antlr.v4.runtime.ParserRuleContext;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.parser.EsqlBaseParser;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.junit.Before;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * Every processing command of the grammar, placed between {@code FROM} and {@code NESTED_EXPAND} on a dataset, either runs
 * on element rows once the expansion moves into the scan, or is refused. A command the grammar gains fails
 * {@link #testEveryCommandIsClassified} until it is given a place here.
 * <p>
 * Where a short query over {@code ds} can show it, {@link #testProbedCommands} runs the command and checks what happens.
 * The others need an enrich policy, an inference endpoint, a time series index or a development build, and are only
 * classified.
 */
public class DatasetExpansionCommandWalkTests extends AbstractLogicalPlanOptimizerTests {

    private enum Place {
        /** Runs one row at a time, so it can run on element rows. */
        ALLOWED,
        /** Only when a LIMIT of at most the same number comes right after the expansion. */
        ALLOWED_WITH_A_LIMIT_AFTER,
        /** The query is refused with a message naming the command, or fails analysis. */
        REFUSED
    }

    /**
     * Each command, by its grammar rule: where it may stand, and a command to try before the expansion, or null when none can
     * be tried over {@code ds} in a unit test.
     */
    private record Command(Place before, String probe, String message) {}

    private static final String CANNOT_RUN_BEFORE = "cannot run before [NESTED_EXPAND items]";

    private static final Map<String, Command> COMMANDS = Map.ofEntries(
        Map.entry("evalCommand", new Command(Place.ALLOWED, "EVAL x = CONCAT(id, \"a\")", null)),
        Map.entry("whereCommand", new Command(Place.ALLOWED, "WHERE id == \"1\"", null)),
        Map.entry("keepCommand", new Command(Place.ALLOWED, "KEEP id, items", null)),
        Map.entry("dropCommand", new Command(Place.ALLOWED, "DROP events", null)),
        Map.entry("renameCommand", new Command(Place.ALLOWED, "RENAME id AS x", null)),
        Map.entry("dissectCommand", new Command(Place.ALLOWED, "DISSECT id \"%{a} %{b}\"", null)),
        Map.entry("grokCommand", new Command(Place.ALLOWED, "GROK id \"%{WORD:a}\"", null)),
        Map.entry("uriPartsCommand", new Command(Place.ALLOWED, "URI_PARTS u = id", null)),
        Map.entry("registeredDomainCommand", new Command(Place.ALLOWED, "REGISTERED_DOMAIN d = id", null)),
        Map.entry("userAgentCommand", new Command(Place.ALLOWED, null, null)),
        Map.entry("ipLocationCommand", new Command(Place.ALLOWED, null, null)),
        Map.entry("limitCommand", new Command(Place.ALLOWED_WITH_A_LIMIT_AFTER, "LIMIT 2", "[LIMIT 2] " + CANNOT_RUN_BEFORE)),
        Map.entry("statsCommand", new Command(Place.REFUSED, "STATS c = COUNT(*) BY id", "Unknown column [items]")),
        Map.entry("sortCommand", new Command(Place.REFUSED, "SORT id", CANNOT_RUN_BEFORE)),
        Map.entry("enrichCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("mvExpandCommand", new Command(Place.REFUSED, "MV_EXPAND id", "[MV_EXPAND id] " + CANNOT_RUN_BEFORE)),
        Map.entry("joinCommand", new Command(Place.REFUSED, "LOOKUP JOIN ne_lookup ON id", CANNOT_RUN_BEFORE)),
        Map.entry("changePointCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("completionCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("sampleCommand", new Command(Place.REFUSED, "SAMPLE 0.5", "[SAMPLE 0.5] " + CANNOT_RUN_BEFORE)),
        Map.entry("forkCommand", new Command(Place.REFUSED, "FORK (WHERE id == \"1\") (WHERE id == \"2\")", "NESTED_EXPAND")),
        Map.entry("rerankCommand", new Command(Place.REFUSED, null, null)),
        Map.entry(
            "inlineStatsCommand",
            new Command(Place.REFUSED, "INLINE STATS c = COUNT(*) BY id", "cannot follow [INLINE STATS c = COUNT(*) BY id]")
        ),
        Map.entry("fuseCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("metricsInfoCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("tsInfoCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("tsCollapseCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("mmrCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("highlightCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("denseVectorCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("describeCommand", new Command(Place.REFUSED, null, null)),
        Map.entry("fillNullCommand", new Command(Place.ALLOWED, "FILLNULL \"x\" ON id", null)),
        Map.entry("lookupCommand", new Command(Place.REFUSED, null, null)),
        // DEDUP groups by every column, and the list cannot be grouped
        Map.entry("dedupCommand", new Command(Place.REFUSED, "DEDUP", "cannot group by on [unsupported] type for grouping [items]")),
        Map.entry("intoCommand", new Command(Place.REFUSED, null, null)),
        Map.entry(
            "nestedExpandCommand",
            new Command(Place.REFUSED, "NESTED_EXPAND events", "a query can expand one column of a dataset, not both [events] and [items]")
        )
    );

    public DatasetExpansionCommandWalkTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    /** The grammar's processing commands are the rules {@code processingCommand} chooses between. */
    public void testEveryCommandIsClassified() {
        TreeSet<String> grammar = new TreeSet<>();
        for (Method method : EsqlBaseParser.ProcessingCommandContext.class.getMethods()) {
            if (method.getDeclaringClass() == EsqlBaseParser.ProcessingCommandContext.class
                && method.getParameterCount() == 0
                && ParserRuleContext.class.isAssignableFrom(method.getReturnType())) {
                grammar.add(method.getName());
            }
        }
        assertThat(grammar, not(empty()));
        assertThat(
            "classify each new command: does it run on element rows, or must the query be refused",
            grammar,
            equalTo(new TreeSet<>(COMMANDS.keySet()))
        );
    }

    public void testProbedCommands() {
        Map<String, String> wrong = new TreeMap<>();
        COMMANDS.forEach((rule, command) -> {
            if (command.probe() == null) {
                return;
            }
            String query = "FROM ds | " + command.probe() + " | NESTED_EXPAND items";
            String outcome = outcome(query);
            String expected = switch (command.before()) {
                case ALLOWED -> "accepted";
                case ALLOWED_WITH_A_LIMIT_AFTER, REFUSED -> "refused";
            };
            if (outcome.startsWith(expected) == false) {
                wrong.put(rule, query + " -> " + outcome);
            } else if (command.message() != null && outcome.contains(command.message()) == false) {
                wrong.put(rule, query + " -> " + outcome + " (expected the message to contain [" + command.message() + "])");
            }
        });
        assertThat(wrong, equalTo(Map.of()));
    }

    /** A limit before the expansion is accepted when a limit of no more rows follows the expansion right away. */
    public void testLimitBeforeWithALimitAfter() {
        assertThat(outcome("FROM ds | LIMIT 2 | NESTED_EXPAND items | LIMIT 2"), equalTo("accepted"));
    }

    /** {@code accepted} when the coordinator keeps the expansion, {@code refused: } and the message, or {@code error: }. */
    private String outcome(String query) {
        try {
            LogicalPlan optimized = new LogicalPlanOptimizer(logicalOptimizerCtx).optimize(analyze(query));
            List<DatasetNestedExpand> expansions = new ArrayList<>(optimized.collect(DatasetNestedExpand.class));
            return expansions.isEmpty() ? "accepted without an expansion" : "accepted";
        } catch (VerificationException e) {
            return "refused: " + e.getMessage();
        } catch (RuntimeException e) {
            return "error: " + e;
        }
    }

    private LogicalPlan analyze(String query) {
        TransportVersion version = minimumVersion.supports(DatasetNestedExpand.VERSION) ? minimumVersion : DatasetNestedExpand.VERSION;
        return AnalyzerNestedExpandDatasetTests.analyze(query, version);
    }
}
