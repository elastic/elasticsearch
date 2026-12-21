/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.rest.generative;

import org.apache.http.HttpEntity;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.generator.AllowedGeneratorFailureException;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.EsqlQueryGenerator;
import org.elasticsearch.xpack.esql.generator.LookupIdx;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator;
import org.elasticsearch.xpack.esql.generator.command.source.FromGenerator;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Differential generative test for {@code INTO}: every step of a random pipeline is run as a plain query, then again with
 * {@code | INTO target}, which writes its rows to a new, dynamically mapped index of a random mode, and the target is read back
 * with {@code FROM target}. The rows that are read back must be the rows that the plain query returned, and the statistics that
 * {@code INTO} returns must account for every one of them.
 * <p>
 * Dynamic mapping does not keep exactly what the query produced, so the comparison normalizes both sides like
 * {@link CrossIndexModeGenerativeRestRunner} does, and adds the rules of the round trip: doubles are mapped as {@code float},
 * strings of every kind (dates, ips and versions included) come back from a sorted keyword without duplicates, and a column
 * that only held nulls is not mapped. Columns that the destination does not take (metadata other than {@code _id}, unsupported
 * types) are dropped from both sides, and types that do not come back as they were written (spatial, unsigned long, the
 * aggregate types, a double column long enough to be mapped as a quantized {@code dense_vector}) are compared by presence only.
 * <p>
 * Pipelines that are not deterministic (sampling, a limit without a sort, {@code NOW()}, ...) are not compared, by the gate of
 * the cross-index-mode test. A write that the destination refuses for reasons that dynamic mapping makes inevitable (two rows
 * that map a field to different shapes, two rows with the same id) is skipped and counted. Any other failure of the write or
 * of the read fails the test.
 */
public abstract class IntoGenerativeRestRunner extends GenerativeRestTest {

    private static final Logger logger = LogManager.getLogger(IntoGenerativeRestRunner.class);

    /** The pipelines of a run: fewer than the plain generative test runs, since every step runs three queries and creates an index. */
    static final int INTO_ITERATIONS = Integer.parseInt(System.getProperty("tests.into.generative.iterations", "40"));

    /** The index modes of a target. Not time series, which needs dimensions and a routing path. */
    private static final List<String> MODES = List.of("standard", "lookup", "columnar");
    /** The modes that need a {@code @timestamp} in every row, for the queries that return one. */
    private static final List<String> TIMESTAMP_MODES = List.of("logsdb", "logsdb_columnar");

    /** The types whose values dynamic mapping does not keep in a form that compares: their columns are compared by presence only. */
    private static final Set<String> PRESENCE_ONLY_TYPES = Set.of(
        "geo_point",
        "cartesian_point",
        "geo_shape",
        "cartesian_shape",
        "flattened",
        "unsigned_long",
        "aggregate_metric_double",
        "dense_vector",
        "tdigest",
        "histogram",
        "exponential_histogram",
        "date_range",
        "double_range"
    );

    /** The types that come back from a keyword, so their multi-values are sorted and deduplicated on both sides. */
    private static final Set<String> STRING_LIKE_TYPES = Set.of("keyword", "text", "ip", "version", "wildcard", "date", "date_nanos");

    /**
     * What INTO or a dynamically mapped destination rightly refuses of a random pipeline. Any other failure of the write fails
     * the test.
     */
    private static final List<Pattern> ALLOWED_INTO_FAILURES = List.of(
        Pattern.compile("failed to parse field"),
        Pattern.compile("mapper_parsing_exception|document_parsing_exception|strict_dynamic_mapping_exception"),
        Pattern.compile("can't merge|mapping update|Could not dynamically add mapping|object mapping|Limit of total fields"),
        Pattern.compile("version_conflict_engine_exception|version conflict"),
        Pattern.compile("timestamp field \\[@timestamp\\] is missing"),
        Pattern.compile("INTO currently only supports"),
        Pattern.compile("INTO cannot write"),
        Pattern.compile("INTO column \\[_id\\] must be of type")
    );

    private int targets = 0;
    private int compared = 0;
    private int skippedNondeterministic = 0;
    private int skippedRefused = 0;
    private boolean deterministic = true;

    @Before
    public void requiresInto() throws IOException {
        assumeTrue("INTO command required", RestEsqlTestCase.hasCapabilities(client(), List.of("into_command")));
        // INTO writes with batch indexing, and test clusters randomly start with the setting off
        updateClusterSettings(Settings.builder().put("indices.batch_indexing", true).build());
    }

    @Override
    public void test() throws IOException {
        List<String> indices = availableIndices();
        List<LookupIdx> lookupIndices = lookupIndices();
        Collection<CsvTestsDataLoader.EnrichConfig> policies = CsvTestsDataLoader.ENRICH_POLICIES.values();
        Set<String> viewNames = CsvTestsDataLoader.VIEW_CONFIGS.keySet();
        CommandGenerator.QuerySchema mappingInfo = new CommandGenerator.QuerySchema(indices, lookupIndices, policies, viewNames);

        for (int i = 0; i < INTO_ITERATIONS; i++) {
            var exec = executor();
            try {
                EsqlQueryGenerator.generatePipeline(
                    MAX_DEPTH,
                    sourceCommand(),
                    mappingInfo,
                    exec,
                    requiresTimeSeries(),
                    this,
                    rootGenerationContext()
                );
            } catch (Exception e) {
                if (e instanceof AllowedGeneratorFailureException == false && isAllowedError(e.getMessage()) == false) {
                    String previousQuery = exec.previousResult == null ? null : exec.previousResult.query();
                    throw new AssertionError(
                        "Generative tests, error generating new command\n" + failureReport(previousQuery, e.getMessage()),
                        e
                    );
                }
            }
        }
        logger.info(
            "INTO generative run: compared [{}] steps, skipped [{}] nondeterministic and [{}] refused by the destination",
            compared,
            skippedNondeterministic,
            skippedRefused
        );
        assertTrue("the run compared nothing, so it tested nothing", compared > 0);
    }

    /** Not approximated: two runs of an approximated query do not return the same rows, so there is nothing to compare. */
    @Override
    protected CommandGenerator sourceCommand() {
        return new FromGenerator() {
            @Override
            protected String randomQueryApproximationSettings() {
                return "";
            }
        };
    }

    @Override
    protected QueryExecuted runCommand(QueryExecuted prev, CommandGenerator.CommandDescription current) {
        if (prev == null) {
            deterministic = true;
        }
        QueryExecuted ref = prev == null
            ? execute(current.commandString(), 0)
            : execute(prev.query() + current.commandString(), prev.depth());
        deterministic = CrossIndexModeGenerativeRestRunner.updateDeterminismGate(deterministic, current, ref, prev);
        if (ref.exception() != null || ref.result() == null || ref.outputSchema() == null) {
            return ref;
        }
        if (deterministic == false) {
            skippedNondeterministic++;
            return ref;
        }
        try {
            roundTrip(current, ref);
        } catch (IOException e) {
            throw new AssertionError(failureReport(ref.query(), e.getMessage()), e);
        }
        return ref;
    }

    /** Writes the rows of {@code ref} to a new target, and checks the statistics and what is read back. */
    private void roundTrip(CommandGenerator.CommandDescription current, QueryExecuted ref) throws IOException {
        List<Column> written = new ArrayList<>();
        List<String> dropped = new ArrayList<>();
        for (Column column : ref.outputSchema()) {
            if (writable(column)) {
                written.add(column);
            } else {
                dropped.add(column.name());
            }
        }
        if (written.isEmpty()) {
            return;
        }
        String mode = randomMode(written);
        String target = "into_target_" + (targets++);
        try {
            createIndex(target, targetSettings(mode), """
                {"dynamic": true, "date_detection": false, "numeric_detection": false}
                """);
        } catch (Exception e) {
            // A mode that this cluster does not know: the step is written to a standard index instead
            logger.info("could not create a [{}] target ({}), using standard", mode, e.getMessage());
            mode = "standard";
            createIndex(target, targetSettings(mode), """
                {"dynamic": true, "date_detection": false, "numeric_detection": false}
                """);
        }
        try {
            StringBuilder producer = new StringBuilder(ref.query());
            if (dropped.isEmpty() == false) {
                producer.append(" | DROP ");
                for (int i = 0; i < dropped.size(); i++) {
                    producer.append(i == 0 ? "" : ", ").append('`').append(dropped.get(i).replace("`", "``")).append('`');
                }
            }
            // The plain query stops at the implicit limit, and the write does not, so the limit is spelled out. The gate has
            // already ruled out the queries that the limit cuts short.
            producer.append(" | LIMIT 1000");
            QueryExecuted into = execute(producer + " | INTO " + target, ref.depth());
            if (into.exception() != null) {
                String message = into.exception().getMessage();
                if (isAllowedError(message) || ALLOWED_INTO_FAILURES.stream().anyMatch(p -> p.matcher(message).find())) {
                    skippedRefused++;
                    logger.info("INTO [{}] refused {}: {}", mode, ref.query(), shortReason(into.exception()));
                    return;
                }
                throw new AssertionError(
                    "INTO failed where the plain query succeeded\n  mode: " + mode + "\n" + failureReport(into.query(), message)
                );
            }
            compared++;
            checkStats(into, ref.result().size(), mode);

            boolean hasId = written.stream().anyMatch(c -> c.name().equals("_id"));
            QueryExecuted back = execute("FROM " + target + (hasId ? " METADATA _id" : "") + " | LIMIT 1000", ref.depth());
            if (back.exception() != null) {
                throw new AssertionError(
                    "reading the INTO target back failed\n  mode: "
                        + mode
                        + "\n"
                        + failureReport(back.query(), back.exception().getMessage())
                );
            }
            compareRows(current, ref, written, back, mode);
        } finally {
            deleteIndex(target);
        }
    }

    /** The reason in the body of a REST error, which is otherwise a screen of JSON and stack trace. */
    private static String shortReason(Exception e) {
        if (e instanceof ResponseException response && response.getResponse().getEntity() != null) {
            try {
                HttpEntity entity = response.getResponse().getEntity();
                XContentType type = XContentType.fromMediaType(entity.getContentType().getValue());
                Map<String, Object> body = EsqlTestUtils.entityToMap(entity, type);
                Object error = body.get("error");
                if (error instanceof Map<?, ?> map && map.get("reason") != null) {
                    return map.get("reason").toString();
                }
            } catch (Exception ignored) {
                // The message will do
            }
        }
        return e.getMessage().lines().findFirst().orElse(e.getMessage());
    }

    private static Settings targetSettings(String mode) {
        Settings.Builder settings = Settings.builder().put("index.number_of_replicas", 0);
        if (mode.equals("standard") == false) {
            settings.put("index.mode", mode);
        }
        if (mode.equals("lookup")) {
            settings.put("index.number_of_shards", 1);
        }
        return settings.build();
    }

    private static String randomMode(List<Column> written) {
        boolean hasTimestamp = written.stream().anyMatch(c -> c.name().equals("@timestamp") && c.type().equals("date"));
        List<String> modes = new ArrayList<>(MODES);
        if (hasTimestamp) {
            modes.addAll(TIMESTAMP_MODES);
        }
        return randomFrom(modes);
    }

    /** Metadata columns other than {@code _id} and those of unsupported types are not written, so both sides drop them. */
    private static boolean writable(Column column) {
        if (column.name().equals("_id")) {
            return true;
        }
        return column.name().startsWith("_") == false && column.type().equals("unsupported") == false;
    }

    /** The statistics must account for every row of the plain query: all created, none refused. */
    private static void checkStats(QueryExecuted into, int rows, String mode) {
        List<String> names = into.outputSchema().stream().map(Column::name).toList();
        assertEquals(
            "INTO returns its statistics\n  query: " + into.query(),
            List.of("total", "created", "updated", "version_conflicts", "failures", "failure_details"),
            names
        );
        assertEquals("one statistics row\n  query: " + into.query(), 1, into.result().size());
        List<Object> stats = into.result().get(0);
        String context = "\n  mode: " + mode + "\n  stats: " + stats + "\n  query: " + into.query();
        assertEquals("total" + context, rows, ((Number) stats.get(0)).intValue());
        assertEquals("created" + context, rows, ((Number) stats.get(1)).intValue());
        assertEquals("updated" + context, 0, ((Number) stats.get(2)).intValue());
        assertEquals("version_conflicts" + context, 0, ((Number) stats.get(3)).intValue());
        assertEquals("failures" + context, 0, ((Number) stats.get(4)).intValue());
        assertNull("failure_details" + context, stats.get(5));
    }

    /**
     * The rows that are read back must be the rows that were written, in any order, once both sides are normalized for what
     * dynamic mapping does to values: see the comment of the class.
     */
    private void compareRows(
        CommandGenerator.CommandDescription current,
        QueryExecuted ref,
        List<Column> written,
        QueryExecuted back,
        String mode
    ) {
        List<Column> backSchema = back.outputSchema();
        String context = "\n  mode: " + mode + "\n  reference query: " + ref.query() + "\n  read-back query: " + back.query();

        // Every column that is read back was written, or is below one that was: the keyword that dynamic mapping adds to a
        // string, or a field of a value that is written as an object, such as the latitude of a point
        Set<String> writtenNames = new HashSet<>();
        for (Column column : written) {
            writtenNames.add(column.name());
        }
        for (Column column : backSchema) {
            // What FROM returns for an index without fields, which is what a write of nulls only leaves
            if (column.name().equals("<no-fields>")) {
                continue;
            }
            if (isOrIsBelow(column.name(), writtenNames) == false) {
                fail("the target holds a column [" + column.name() + "] that was never written" + context);
            }
        }

        // The rows, with the written columns only and in their order. A column that the target did not map only held nulls.
        int[] refIndex = new int[written.size()];
        int[] backIndex = new int[written.size()];
        List<Column> compareSchema = new ArrayList<>(written.size());
        for (int i = 0; i < written.size(); i++) {
            Column column = written.get(i);
            refIndex[i] = indexOf(ref.outputSchema(), column.name());
            backIndex[i] = indexOf(backSchema, column.name());
            // A double column with enough values in a row is dynamically mapped as a dense_vector, which quantizes what it
            // stores, so it is compared by presence only
            String type = backIndex[i] >= 0 && backSchema.get(backIndex[i]).type().equals("dense_vector") ? "dense_vector" : column.type();
            if (isBelowAnObject(column, written)) {
                // Two columns of the query, and one field of the document: a flattened column [a] with a key [b] is written as the
                // object [a], so its value for [b] is in the field [a.b], together with the value of a column named [a.b]
                type = "flattened";
            }
            compareSchema.add(new Column(column.name(), compareType(type), column.originalTypes()));
            // A value that is written as an object comes back as its fields, and not under the name of the column
            if (backIndex[i] < 0 && PRESENCE_ONLY_TYPES.contains(column.type().toLowerCase(Locale.ROOT)) == false) {
                for (List<Object> row : ref.result()) {
                    if (row.get(refIndex[i]) != null) {
                        fail("column [" + column.name() + "] was written but is missing from the target" + context);
                    }
                }
            }
        }
        List<List<Object>> refRows = project(ref.result(), refIndex, compareSchema, true);
        List<List<Object>> backRows = project(back.result(), backIndex, compareSchema, false);
        assertEquals("row count read back" + context, refRows.size(), backRows.size());

        List<List<String>> refCells = CrossIndexModeGenerativeRestRunner.toCanonicalCells(refRows, compareSchema);
        List<List<String>> backCells = CrossIndexModeGenerativeRestRunner.toCanonicalCells(backRows, compareSchema);
        List<String> refCanon = new ArrayList<>(refCells.size());
        List<String> backCanon = new ArrayList<>(backCells.size());
        refCells.forEach(cells -> refCanon.add(String.join(" | ", cells)));
        backCells.forEach(cells -> backCanon.add(String.join(" | ", cells)));
        Collections.sort(refCanon);
        Collections.sort(backCanon);
        if (refCanon.equals(backCanon)
            || CrossIndexModeGenerativeRestRunner.rowsMatchWithinRoundingTolerance(refCells, backCells, compareSchema)) {
            return;
        }
        for (int row = 0; row < refCanon.size(); row++) {
            if (refCanon.get(row).equals(backCanon.get(row)) == false) {
                fail(
                    "INTO round trip divergence at sorted row "
                        + row
                        + " in ["
                        + current.commandName()
                        + "]:\n  written:   "
                        + refCanon.get(row)
                        + "\n  read back: "
                        + backCanon.get(row)
                        + "\n  columns: "
                        + compareSchema.stream().map(c -> c.name() + ":" + c.type()).toList()
                        + context
                );
            }
        }
    }

    /** The compared columns of each row. On the reference side, doubles are narrowed to the float that they were mapped as. */
    private static List<List<Object>> project(List<List<Object>> rows, int[] indices, List<Column> schema, boolean reference) {
        List<List<Object>> projected = new ArrayList<>(rows.size());
        for (List<Object> row : rows) {
            List<Object> cells = new ArrayList<>(indices.length);
            for (int i = 0; i < indices.length; i++) {
                Object value = indices[i] < 0 ? null : row.get(indices[i]);
                if (value instanceof List<?> values) {
                    // Strings come back from a keyword, which keeps each value once, and a list of one value is indexed like
                    // the value
                    List<Object> kept = schema.get(i).type().equals("keyword")
                        ? new ArrayList<>(new LinkedHashSet<>(values))
                        : new ArrayList<>(values);
                    value = kept.size() == 1 ? kept.get(0) : kept;
                }
                if (reference && schema.get(i).type().equals("double")) {
                    value = narrowToFloat(value);
                }
                cells.add(value);
            }
            projected.add(cells);
        }
        return projected;
    }

    private static Object narrowToFloat(Object value) {
        if (value instanceof Number number) {
            return (double) (float) number.doubleValue();
        }
        if (value instanceof List<?> values) {
            List<Object> narrowed = new ArrayList<>(values.size());
            values.forEach(v -> narrowed.add(narrowToFloat(v)));
            return narrowed;
        }
        return value;
    }

    /** The type that a written column is compared as: what dynamic mapping made of its values. */
    private static String compareType(String type) {
        String lower = type.toLowerCase(Locale.ROOT);
        if (PRESENCE_ONLY_TYPES.contains(lower)) {
            // Compared by presence only, like the spatial columns of the cross-index-mode test
            return "geo_point";
        }
        if (STRING_LIKE_TYPES.contains(lower)) {
            return "keyword";
        }
        return lower;
    }

    /** Whether {@code column} is named like a field of another written column, whose values are written as objects. */
    private static boolean isBelowAnObject(Column column, List<Column> written) {
        for (Column other : written) {
            if (column.name().startsWith(other.name() + ".") && PRESENCE_ONLY_TYPES.contains(other.type().toLowerCase(Locale.ROOT))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isOrIsBelow(String name, Set<String> columns) {
        for (int dot = name.length(); dot > 0; dot = name.lastIndexOf('.', dot - 1)) {
            if (columns.contains(name.substring(0, dot))) {
                return true;
            }
        }
        return false;
    }

    private static int indexOf(List<Column> schema, String name) {
        for (int i = 0; i < schema.size(); i++) {
            if (schema.get(i).name().equals(name)) {
                return i;
            }
        }
        return -1;
    }
}
