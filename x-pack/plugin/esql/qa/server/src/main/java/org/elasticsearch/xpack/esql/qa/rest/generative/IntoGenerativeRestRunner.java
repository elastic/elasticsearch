/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.rest.generative;

import org.apache.http.HttpEntity;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.generator.AllowedGeneratorFailureException;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.EsqlQueryGenerator;
import org.elasticsearch.xpack.esql.generator.GenerativeFeature;
import org.elasticsearch.xpack.esql.generator.LookupIdx;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator;
import org.elasticsearch.xpack.esql.generator.command.source.FromGenerator;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.ToIntFunction;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Differential generative test for {@code INTO}: every step of a random pipeline is run as a plain query, then again with
 * {@code | INTO target} writing its rows to a fresh, dynamically mapped index of a random mode, and the target is read
 * back with {@code FROM target}. The rows read back must be the rows the plain query returned, and the statistics row
 * {@code INTO} answers with must account for every one of them.
 */
public abstract class IntoGenerativeRestRunner extends PerFeatureGenerativeRestTest {

    private static final Logger logger = LogManager.getLogger(IntoGenerativeRestRunner.class);

    /** Every step runs three queries and builds an index, so a run has half the pipelines of the plain generative test. */
    static final int INTO_ITERATIONS = Integer.getInteger("tests.into.generative.iterations", ITERATIONS / 2);

    /** Time series needs dimensions and a routing path, so it is out. */
    private static final List<IndexMode> MODES = List.of(
        IndexMode.STANDARD,
        IndexMode.LOOKUP,
        IndexMode.COLUMNAR,
        IndexMode.VECTORDB_DOCUMENT,
        IndexMode.VECTORDB_COLUMNAR
    );
    private static final List<IndexMode> TIMESTAMP_MODES = List.of(IndexMode.LOGSDB, IndexMode.LOGSDB_COLUMNAR);
    private static final Set<IndexMode> LOGSDB_MODES = Set.copyOf(TIMESTAMP_MODES);

    /** Types whose values do not survive dynamic mapping in a comparable form; such columns are compared by presence only. */
    private static final Set<DataType> PRESENCE_ONLY_TYPES = Set.of(
        DataType.GEO_POINT,
        DataType.CARTESIAN_POINT,
        DataType.GEO_SHAPE,
        DataType.CARTESIAN_SHAPE,
        DataType.FLATTENED,
        DataType.UNSIGNED_LONG,
        DataType.AGGREGATE_METRIC_DOUBLE,
        DataType.DENSE_VECTOR,
        DataType.TDIGEST,
        DataType.HISTOGRAM,
        DataType.EXPONENTIAL_HISTOGRAM,
        DataType.DATE_RANGE,
        DataType.DOUBLE_RANGE
    );

    /** Types that come back from a keyword, so multi-values are sorted and de-duplicated on both sides. */
    private static final Set<DataType> STRING_LIKE_TYPES = Set.of(
        DataType.KEYWORD,
        DataType.TEXT,
        DataType.IP,
        DataType.VERSION,
        DataType.DATETIME,
        DataType.DATE_NANOS
    );

    /**
     * Refusals a dynamically mapped destination can legitimately produce for a random pipeline: two rows mapping a field to
     * different shapes, an ID collision, a time series index without a timestamp, or a pipeline that ends in an unbounded
     * {@code SORT}. Anything else that stops the write is a failure of the test.
     */
    private static final List<Pattern> ALLOWED_INTO_FAILURES = Stream.of(
        "failed to parse field",
        "mapper_parsing_exception|document_parsing_exception|strict_dynamic_mapping_exception",
        "can't merge|mapping update|Could not dynamically add mapping|object mapping|Limit of total fields",
        "version conflict, document already exists",
        "timestamp field \\[@timestamp\\] is missing",
        "INTO cannot be preceded by an unbounded SORT",
        "INTO column \\[_id\\] must be of type"
    ).map(Pattern::compile).toList();

    /** A FORK, or a subquery in FROM: the shapes that INTO writes through a merge of branches. */
    private static final Pattern BRANCHING = Pattern.compile("\\|\\s*fork\\b|\\(\\s*from\\b", Pattern.CASE_INSENSITIVE);

    /**
     * Calls whose result differs from one run to the next: random draws and the clock; {@code FIRST} and {@code LAST} (which also
     * match {@code MV_FIRST} and {@code MV_LAST}), because two runs can break ties for the first or last value of a group differently;
     * the functions that turn the order of a multi-value into a result, as the order of {@code VALUES} is not guaranteed; and the
     * approximate aggregations ({@code MEDIAN}, {@code PERCENTILE}, {@code MEDIAN_ABSOLUTE_DEVIATION}), which can return other
     * numbers when run twice against the same data.
     */
    private static final List<String> NONDETERMINISTIC_CALLS = List.of(
        "NOW(",
        "RANDOM(",
        "SAMPLE(",
        "SCORE(",
        "FIRST(",
        "LAST(",
        "MV_SLICE(",
        "MV_CONCAT(",
        "MV_ZIP(",
        "MV_DIFFERENCE(",
        "MEDIAN(",
        "PERCENTILE(",
        "MEDIAN_ABSOLUTE_DEVIATION("
    );

    /** Commands that sample, or that label the row of a tie in their sort key ({@code CHANGE_POINT}) differently from one run to the next. */
    private static final Set<String> NONDETERMINISTIC_COMMANDS = Set.of("sample", "change_point");

    /** The row counts at which the implicit limit of a plain query, or the truncation of a time series aggregation, may have cut it. */
    private static final Set<Integer> IMPLICIT_LIMITS = Set.of(1000, 10_000);

    private static final Pattern SAMPLES_OR_TRUNCATES = Pattern.compile("\\b(SAMPLE|LIMIT)\\b", Pattern.CASE_INSENSITIVE);

    protected IntoGenerativeRestRunner(GenerativeFeature feature) {
        super(feature);
    }

    private int targets = 0;
    private int compared = 0;
    private int comparedBranching = 0;
    private int skippedNondeterministic = 0;
    private int skippedRefused = 0;
    private boolean deterministic = true;

    @Before
    public void requiresInto() throws IOException {
        assumeFalse("INTO does not support EQL as a source yet", isFeatureEnabled(GenerativeFeature.EQL));
        assumeFalse("INTO does not support external datasets as a source yet", isFeatureEnabled(GenerativeFeature.PARQUET_DATASET));
        assumeFalse(
            "the analyzer rejects INTO with unmapped_fields=\"load_all\", which it says is not supported yet",
            isFeatureEnabled(GenerativeFeature.UNMAPPED_FIELDS_LOAD_ALL)
        );
        assumeTrue("INTO is behind the esql_into feature flag", RestEsqlTestCase.hasCapabilities(client(), List.of("into_command")));
    }

    @Override
    public void test() throws IOException {
        List<String> indices = availableIndices();
        List<LookupIdx> lookupIndices = lookupIndices();
        Collection<CsvTestsDataLoader.EnrichConfig> policies = CsvTestsDataLoader.ENRICH_POLICIES.values();
        Set<String> viewNames = CsvTestsDataLoader.VIEW_CONFIGS.keySet();
        CommandGenerator.QuerySchema mappingInfo = new CommandGenerator.QuerySchema(indices, lookupIndices, policies, viewNames);

        IntStream.range(0, INTO_ITERATIONS).forEach(i -> generatePipeline(mappingInfo));
        logger.info(
            "INTO generative run: compared [{}] steps, [{}] of them with a FORK or a subquery, skipped [{}] nondeterministic and [{}] "
                + "refused by the destination",
            compared,
            comparedBranching,
            skippedNondeterministic,
            skippedRefused
        );
        assertTrue("the run compared nothing, so it tested nothing", compared > 0);
    }

    private void generatePipeline(CommandGenerator.QuerySchema mappingInfo) {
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

    @Override
    protected QueryExecuted runCommand(QueryExecuted prev, CommandGenerator.CommandDescription current) {
        // INTO refuses approximation, and an estimate could not be compared with an exact read-back anyway.
        deterministic = prev == null ? FromGenerator.hasApproximationSettings(current.commandString()) == false : deterministic;
        QueryExecuted ref = prev == null
            ? execute(current.commandString(), 0)
            : execute(prev.query() + current.commandString(), prev.depth());
        deterministic = updateDeterminismGate(deterministic, current, ref, prev);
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

    /**
     * Whether the rows of the plain query can be compared with the rows written by running it again. Unlike the cross-index-mode
     * test, both runs read the same index, so only what differs from one run to the next closes the gate: random draws, the clock,
     * and a truncation that may keep other rows on a tie (sampling, unsorted limits, {@code NOW()}, ...). Differences in multi-value
     * order or in what a physical layout returns for {@code FORK}, {@code DEDUP} or {@code HIGHLIGHT} do not matter, and the rows are
     * compared as multisets. The gate latches to {@code false} for the rest of the pipeline.
     */
    static boolean updateDeterminismGate(
        boolean currentGate,
        CommandGenerator.CommandDescription current,
        QueryExecuted refResult,
        QueryExecuted prevRef
    ) {
        String cmdText = current.commandString().toUpperCase(Locale.ROOT);
        String commandName = current.commandName();
        // A FORK, or a FROM with subqueries, holds whole branches in its text, and a branch can sample or truncate rows without a SORT.
        boolean branchesSampleOrTruncate = Set.of("fork", "from").contains(commandName) && SAMPLES_OR_TRUNCATES.matcher(cmdText).find();
        // A subquery in FROM can hold any command, including one of the nondeterministic ones.
        boolean branchesHoldNondeterministicCommand = "from".equals(commandName)
            && NONDETERMINISTIC_COMMANDS.stream().anyMatch(command -> cmdText.contains(command.toUpperCase(Locale.ROOT)));
        boolean truncatedRows = Set.of("limit", "limit_by").contains(commandName)
            && prevRef != null
            && prevRef.result() != null
            && refResult.result() != null
            && refResult.result().size() < prevRef.result().size();
        return currentGate
            && NONDETERMINISTIC_CALLS.stream().noneMatch(cmdText::contains)
            && NONDETERMINISTIC_COMMANDS.contains(commandName) == false
            && branchesSampleOrTruncate == false
            && branchesHoldNondeterministicCommand == false
            && truncatedRows == false
            // The implicit LIMIT 1000 may have kept an arbitrary 1000 rows, and so may the 10000 rows that a time series aggregation
            // returns by default (INTO itself is not truncated, so it would write more).
            && (refResult.result() == null || IMPLICIT_LIMITS.contains(refResult.result().size()) == false);
    }

    /** Writes the rows of {@code ref} to a fresh target and checks the statistics row and what is read back. */
    private void roundTrip(CommandGenerator.CommandDescription current, QueryExecuted ref) throws IOException {
        Map<Boolean, List<Column>> byWritable = ref.outputSchema().stream().collect(Collectors.partitioningBy(c -> writable(c)));
        List<Column> written = byWritable.get(true);
        if (written.isEmpty()) {
            return;
        }
        IndexMode mode = randomMode(written);
        String target = "into_target_" + (targets++);
        createIndex(target, targetSettings(mode), """
            {"dynamic": true, "date_detection": false, "numeric_detection": false}
            """);
        try {
            String dropColumns = byWritable.get(false)
                .stream()
                .map(c -> "`" + c.name().replace("`", "``") + "`")
                .collect(Collectors.joining(", "));
            String producer = ref.query() + (dropColumns.isEmpty() ? "" : " | DROP " + dropColumns);
            QueryExecuted into = execute(producer + " | INTO " + target, ref.depth());
            if (into.exception() != null) {
                String message = into.exception().getMessage();
                if (isAllowedError(message) || ALLOWED_INTO_FAILURES.stream().anyMatch(p -> p.matcher(message).find())) {
                    skippedRefused++;
                    logger.info("INTO [{}] refused {}: {}", mode, ref.query(), shortReason(into.exception()));
                    return;
                }
                throw new AssertionError(
                    Strings.format(
                        "INTO failed where the plain query succeeded\n  mode: %s\n%s",
                        mode.getName(),
                        failureReport(into.query(), message)
                    )
                );
            }
            long totalWritten = ((Number) into.result().get(0).get(0)).longValue();
            if (totalWritten != ref.result().size()) {
                // Tell INTO apart from the plain query: does the producer alone return the rows?
                QueryExecuted withoutInto = execute(producer, ref.depth());
                throw new AssertionError(
                    Strings.format(
                        "INTO wrote [%d] rows, the plain query returned [%d], and the same query without INTO returned [%s]\n"
                            + "  mode: %s\n  query: %s",
                        totalWritten,
                        ref.result().size(),
                        withoutInto.result() == null ? "an error: " + withoutInto.exception() : withoutInto.result().size(),
                        mode.getName(),
                        into.query()
                    )
                );
            }
            compared++;
            if (BRANCHING.matcher(ref.query()).find()) {
                comparedBranching++;
            }
            checkStats(into, ref.result().size(), mode);
            if (totalWritten == 0) {
                // Nothing was written, so nothing is mapped, and reading an index without fields back only answers with a placeholder
                // column.
                return;
            }

            // One row more than was reported, so that a destination that holds extra documents shows in the row count.
            boolean hasId = written.stream().anyMatch(c -> c.name().equals(IdFieldMapper.NAME));
            QueryExecuted back = execute(
                "FROM " + target + (hasId ? " METADATA " + IdFieldMapper.NAME : "") + " | LIMIT " + (totalWritten + 1),
                ref.depth()
            );
            if (back.exception() != null
                && back.exception().getMessage().contains("missing references [<no-fields>")
                && allNull(ref, written)) {
                // Nothing was mapped, since every value was null, and FROM on an index that holds documents but no
                // fields trips an ES|QL planner check in every index mode. That has nothing to do with INTO.
                logger.info("skipping the read-back of field-less [{}] target for {}", mode, ref.query());
                return;
            }
            if (back.exception() != null) {
                throw new AssertionError(
                    Strings.format(
                        "reading the INTO target back failed\n  mode: %s\n%s",
                        mode.getName(),
                        failureReport(back.query(), back.exception().getMessage())
                    )
                );
            }
            compareRows(current, ref, written, back, mode);
        } finally {
            deleteIndex(target);
        }
    }

    /** The reason out of a REST error body, which is otherwise a screenful of JSON (or binary) and stack trace. */
    private static String shortReason(Exception e) {
        if (e instanceof ResponseException response && response.getResponse().getEntity() != null) {
            try {
                HttpEntity entity = response.getResponse().getEntity();
                XContentType type = XContentType.fromMediaType(entity.getContentType().getValue());
                Object error = EsqlTestUtils.entityToMap(entity, type).get("error");
                if (error instanceof Map<?, ?> map && map.get("reason") != null) {
                    return map.get("reason").toString();
                }
            } catch (Exception ignored) {
                // Fall through to the message.
            }
        }
        return e.getMessage().lines().findFirst().orElse(e.getMessage());
    }

    private static boolean allNull(QueryExecuted ref, List<Column> columns) {
        return columns.stream()
            .map(column -> indexOf(ref.outputSchema(), column.name()))
            .allMatch(index -> ref.result().stream().allMatch(row -> row.get(index) == null));
    }

    /** The settings of a target index with the given {@code index.mode}; {@code standard} is the default and sets nothing. */
    private static Settings targetSettings(IndexMode mode) {
        Settings.Builder settings = Settings.builder().put("index.number_of_replicas", 0);
        if (mode != IndexMode.STANDARD) {
            settings.put("index.mode", mode.getName());
        }
        if (mode == IndexMode.LOOKUP) {
            settings.put("index.number_of_shards", 1);
        }
        return settings.build();
    }

    /** A random mode for the target; the ones that need a {@code @timestamp} only when the rows have one. */
    private static IndexMode randomMode(List<Column> written) {
        boolean hasTimestamp = written.stream().anyMatch(c -> c.name().equals("@timestamp") && dataType(c) == DataType.DATETIME);
        return randomFrom(hasTimestamp ? Stream.concat(MODES.stream(), TIMESTAMP_MODES.stream()).toList() : MODES);
    }

    /**
     * Columns named like metadata other than {@code _id} (which include {@code _index}, but also the {@code _timeseries} of PROMQL and
     * the {@code _sequence} of EQL) and unsupported types are not written, so the query drops them and the comparison leaves them out.
     */
    private static boolean writable(Column column) {
        return column.name().equals(IdFieldMapper.NAME)
            || (column.name().startsWith("_") == false && dataType(column) != DataType.UNSUPPORTED);
    }

    private static void checkStats(QueryExecuted into, int rows, IndexMode mode) {
        List<String> names = into.outputSchema().stream().map(Column::name).toList();
        assertEquals(
            "INTO answers with its statistics row\n  query: " + into.query(),
            List.of("total", "created", "updated", "version_conflicts", "failures", "failure_details"),
            names
        );
        assertEquals("one statistics row\n  query: " + into.query(), 1, into.result().size());
        List<Object> stats = into.result().get(0);
        String context = Strings.format("\n  mode: %s\n  stats: %s\n  query: %s", mode.getName(), stats, into.query());
        assertEquals("total" + context, rows, ((Number) stats.get(0)).intValue());
        assertEquals("created" + context, rows, ((Number) stats.get(1)).intValue());
        assertEquals("updated" + context, 0, ((Number) stats.get(2)).intValue());
        assertEquals("version_conflicts" + context, 0, ((Number) stats.get(3)).intValue());
        assertEquals("failures" + context, 0, ((Number) stats.get(4)).intValue());
        assertNull("failure_details" + context, stats.get(5));
    }

    /**
     * The rows read back must be the rows written, as a multiset. What the destination keeps is not exactly what the query
     * produced, by design of dynamic mapping, so both sides are normalized the way {@link CrossIndexModeGenerativeRestRunner} does,
     * with the round-trip rules added: doubles are mapped as {@code float}, strings of every flavour (dates, IPs, versions included)
     * come back from a sorted, de-duplicated keyword, and a column that only ever held nulls is never mapped. Columns the destination
     * cannot take (metadata other than {@code _id}, unsupported types) are dropped from both sides, and types that cannot round-trip
     * at all (spatial, unsigned long, exotic aggregates, a double column long enough to be mapped as a quantized
     * {@code dense_vector}) are compared only by presence.
     */
    private void compareRows(
        CommandGenerator.CommandDescription current,
        QueryExecuted ref,
        List<Column> written,
        QueryExecuted back,
        IndexMode mode
    ) {
        List<Column> backSchema = back.outputSchema();
        String context = Strings.format(
            "\n  mode: %s\n  reference query: %s\n  read-back query: %s",
            mode.getName(),
            ref.query(),
            back.query()
        );

        Set<String> writtenNames = written.stream().map(Column::name).collect(Collectors.toSet());
        backSchema.stream()
            .map(Column::name)
            .filter(name -> writtenNames.contains(name) == false)
            // Dynamic mapping adds a keyword multi-field to every string.
            .filter(name -> (name.endsWith(".keyword") && writtenNames.contains(name.substring(0, name.length() - 8))) == false)
            // The logsdb modes add host.name to the default mapping, which reads back as a column of nulls.
            .filter(name -> (LOGSDB_MODES.contains(mode) && name.equals("host.name")) == false)
            .findFirst()
            .ifPresent(name -> fail(Strings.format("the target holds a column [%s] that was never written%s", name, context)));

        // A row without an ID gets one from the destination, so the IDs cannot be compared row by row: each ID that the query set has
        // to be read back, and the other columns are compared without them.
        int refId = indexOf(ref.outputSchema(), IdFieldMapper.NAME);
        boolean idsAreGenerated = refId >= 0 && ref.result().stream().anyMatch(row -> row.get(refId) == null);
        if (idsAreGenerated) {
            int backId = indexOf(backSchema, IdFieldMapper.NAME);
            Set<Object> readBackIds = back.result().stream().map(row -> row.get(backId)).collect(Collectors.toSet());
            ref.result()
                .stream()
                .map(row -> row.get(refId))
                .filter(id -> id != null && readBackIds.contains(id) == false)
                .findFirst()
                .ifPresent(id -> fail(Strings.format("the ID [%s] was set by the query but is not in the target%s", id, context)));
        }
        List<Column> compared = idsAreGenerated
            ? written.stream().filter(c -> c.name().equals(IdFieldMapper.NAME) == false).toList()
            : written;

        // Rows restricted to the compared columns, in that order; a column the target never mapped only ever held nulls.
        List<ComparedColumn> columns = compared.stream().map(column -> {
            int backIndex = indexOf(backSchema, column.name());
            // A double column whose rows hold enough values (32 in the vectordb modes, 128 elsewhere) is dynamically
            // mapped as a dense_vector, which quantizes what it stores; such a column is compared by presence only.
            boolean mappedAsVector = backIndex >= 0 && dataType(backSchema.get(backIndex)) == DataType.DENSE_VECTOR;
            DataType type = mappedAsVector ? DataType.DENSE_VECTOR : dataType(column);
            return new ComparedColumn(
                column,
                indexOf(ref.outputSchema(), column.name()),
                backIndex,
                compareType(type),
                PRESENCE_ONLY_TYPES.contains(type)
            );
        }).toList();
        List<Column> compareSchema = columns.stream().map(ComparedColumn::asCompareColumn).toList();
        columns.stream()
            .filter(c -> c.backIndex() < 0)
            .filter(c -> ref.result().stream().anyMatch(row -> row.get(c.refIndex()) != null))
            .findFirst()
            .ifPresent(c -> fail(Strings.format("column [%s] was written but is missing from the target%s", c.column().name(), context)));
        List<List<Object>> refRows = project(ref.result(), columns, ComparedColumn::refIndex, true);
        List<List<Object>> backRows = project(back.result(), columns, ComparedColumn::backIndex, false);
        assertEquals("row count read back" + context, refRows.size(), backRows.size());

        List<List<String>> refCells = CrossIndexModeGenerativeRestRunner.toCanonicalCells(refRows, compareSchema);
        List<List<String>> backCells = CrossIndexModeGenerativeRestRunner.toCanonicalCells(backRows, compareSchema);
        List<String> refCanon = refCells.stream().map(cells -> String.join(" | ", cells)).sorted().toList();
        List<String> backCanon = backCells.stream().map(cells -> String.join(" | ", cells)).sorted().toList();
        if (refCanon.equals(backCanon)
            || CrossIndexModeGenerativeRestRunner.rowsMatchWithinRoundingTolerance(refCells, backCells, compareSchema)) {
            return;
        }
        IntStream.range(0, refCanon.size())
            .filter(row -> refCanon.get(row).equals(backCanon.get(row)) == false)
            .findFirst()
            .ifPresent(
                row -> fail(
                    Strings.format(
                        "INTO round trip divergence at sorted row %d in [%s]:\n  written:   %s\n  read back: %s\n  columns: %s%s",
                        row,
                        current.commandName(),
                        refCanon.get(row),
                        backCanon.get(row),
                        compareSchema.stream().map(c -> c.name() + ":" + c.type()).toList(),
                        context
                    )
                )
            );
    }

    /**
     * A written column that is compared: where it is in the plain query's result and in the read-back (-1 if the target never mapped
     * it, so it only ever held nulls), the type its values are compared as, and whether only the presence of its values is compared.
     */
    private record ComparedColumn(Column column, int refIndex, int backIndex, DataType type, boolean presenceOnly) {
        Column asCompareColumn() {
            return new Column(column.name(), type.typeName().toLowerCase(Locale.ROOT), column.originalTypes());
        }
    }

    /** Picks the compared columns out of each row; on the reference side, doubles are narrowed to the float they were mapped as. */
    private static List<List<Object>> project(
        List<List<Object>> rows,
        List<ComparedColumn> columns,
        ToIntFunction<ComparedColumn> position,
        boolean reference
    ) {
        return rows.stream().map(row -> columns.stream().map(c -> cell(row, position.applyAsInt(c), c, reference)).toList()).toList();
    }

    private static Object cell(List<Object> row, int index, ComparedColumn column, boolean reference) {
        Object value = index < 0 ? null : row.get(index);
        if (column.presenceOnly()) {
            return value == null ? null : "present";
        }
        DataType type = column.type();
        if (value instanceof List<?> values) {
            // Strings come back from a keyword, which keeps one copy of each value; and a one-element list is
            // the same document as a scalar once indexed.
            List<Object> kept = new ArrayList<>(type == DataType.KEYWORD ? new LinkedHashSet<>(values) : values);
            value = kept.size() == 1 ? kept.get(0) : kept;
        }
        return reference && type == DataType.DOUBLE ? narrowToFloat(value) : value;
    }

    /**
     * A double is mapped as a float. One that does not fit is not finite as a float, which the destination cannot index: it
     * refuses the row, or, where {@code ignore_malformed} is on as in the logsdb modes, drops the value. Either way it reads back
     * as null.
     */
    @Nullable
    private static Object narrowToFloat(Object value) {
        if (value instanceof Number number) {
            float narrowed = (float) number.doubleValue();
            return Float.isFinite(narrowed) ? Double.valueOf(narrowed) : null;
        }
        if (value instanceof List<?> values) {
            List<Object> narrowed = values.stream().map(IntoGenerativeRestRunner::narrowToFloat).filter(Objects::nonNull).toList();
            return narrowed.isEmpty() ? null : narrowed.size() == 1 ? narrowed.get(0) : narrowed;
        }
        return value;
    }

    /** The type the comparison treats a written column as: what dynamic mapping turned it into, as far as values go. */
    private static DataType compareType(DataType type) {
        // The values of a presence-only column are replaced by a marker string before they are compared.
        return PRESENCE_ONLY_TYPES.contains(type) || STRING_LIKE_TYPES.contains(type) ? DataType.KEYWORD : type;
    }

    /** The type of a column, which the REST response gives as a name; an unknown name means the test needs to learn about a type. */
    private static DataType dataType(Column column) {
        DataType type = DataType.fromTypeName(column.type());
        if (type == null) {
            throw new AssertionError("column [" + column.name() + "] has the unknown type [" + column.type() + "]");
        }
        return type;
    }

    /** The position of the column called {@code name}, or -1 if there is none. */
    private static int indexOf(List<Column> schema, String name) {
        return schema.stream().map(Column::name).toList().indexOf(name);
    }
}
