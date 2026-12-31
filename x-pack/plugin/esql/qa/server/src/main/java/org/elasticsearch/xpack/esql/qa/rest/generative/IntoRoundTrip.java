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
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator;
import org.elasticsearch.xpack.esql.generator.command.pipe.SubqueryJoinGenerator;
import org.elasticsearch.xpack.esql.generator.command.source.FromGenerator;

import java.io.IOException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.MAX_DIMS_COUNT;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.MIN_DIMS_FOR_DYNAMIC_FLOAT_MAPPING;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.MIN_DIMS_FOR_DYNAMIC_FLOAT_MAPPING_VECTORDB;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.elasticsearch.test.ESTestCase.randomIntBetween;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

/**
 * The differential check of {@code INTO} that a generative test runs on some of the steps of its pipelines: the step is run as a
 * plain query, then again with {@code | INTO target} writing its rows to a fresh, dynamically mapped index of a random mode, and the
 * target is read back with {@code FROM target}. The rows read back must be the rows the plain query returned, and the statistics row
 * {@code INTO} answers with must account for every one of them.
 */
final class IntoRoundTrip {

    private static final Logger logger = LogManager.getLogger(IntoRoundTrip.class);

    /**
     * One step in this many is round-tripped, as a round trip runs three more queries and builds an index. 10 is about as often as
     * {@code rarely()}.
     */
    static final int ONE_STEP_IN = 10;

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

    /** The types whose values are written as objects, so that a column named like one of their fields shares a field with them. */
    private static final Set<DataType> WRITTEN_AS_OBJECTS = Set.of(
        DataType.GEO_POINT,
        DataType.FLATTENED,
        DataType.AGGREGATE_METRIC_DOUBLE,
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
     * What a round trip was asked to write: a query with the rows, the columns it writes, and the mode of the target.
     *
     * @param mayBeCut whether {@code INTO} may have written rows that are not among those of {@code ref}, because a limit cut them.
     *                 A refusal can then be explained by a row that is not there, so the column the refusal is about is enough.
     */
    record Attempt(QueryExecuted ref, List<Column> written, IndexMode mode, boolean mayBeCut) {}

    /** Whether the destination's {@code error} is one of the refusals that the rows of the {@code attempt} explain. */
    static boolean refusalIsExplained(String error, Attempt attempt) {
        return REFUSALS.stream().anyMatch(refusal -> refusal.explains(error, attempt));
    }

    /**
     * INTO's own rule, not the destination's: a query cannot write to an index that it also reads. The target is created before the
     * write, so a wildcard source such as {@code FROM *} reads it. This is not a refusal to write, so it counts separately.
     */
    private static final Pattern DESTINATION_IS_READ = Pattern.compile("INTO destination \\[[^\\]]+] is also read by the query");
    private static final Pattern SOURCE_COMMANDS = Pattern.compile("\\b(?:from|ts)\\s+", Pattern.CASE_INSENSITIVE);

    /**
     * A way a dynamically mapped destination can legitimately refuse a write: the error it answers with, and a check that the rows
     * themselves explain it. An error that matches but that the rows do not explain is a failure of the test, so that a regression
     * that makes writes fail with the same error cannot hide behind it.
     */
    private record Refusal(Pattern message, BiPredicate<Matcher, Attempt> explainedByRows) {
        Refusal(String message, Predicate<Attempt> explainedByRows) {
            this(Pattern.compile(message), (match, attempt) -> explainedByRows.test(attempt));
        }

        /** A refusal whose {@code message} names the field it is about in its first group, which the rows of that field explain. */
        static Refusal ofField(String message, BiPredicate<String, Attempt> explainedByField) {
            return new Refusal(Pattern.compile(message), (match, attempt) -> explainedByField.test(match.group(1), attempt));
        }

        boolean explains(String error, Attempt attempt) {
            Matcher match = message.matcher(error);
            return match.find() && explainedByRows.test(match, attempt);
        }
    }

    private static final List<Refusal> REFUSALS = List.of(
        // A column and a dotted child of it (such as languages and languages.byte) cannot both be mapped: one is a value and the other
        // an object.
        new Refusal(
            "failed to parse field|mapper_parsing_exception|document_parsing_exception|can't merge|mapping update|object mapping",
            attempt -> hasDottedConflict(attempt.written())
        ),
        // Dynamic mapping types a whole number as long, which cannot take an unsigned long above Long.MAX_VALUE.
        Refusal.ofField("failed to parse field \\[([^\\]]+)] of type \\[long]", IntoRoundTrip::hasUnsignedLongOutOfLongRange),
        // Dynamic mapping types a fraction as float, which cannot take a double that is out of its range.
        new Refusal("failed to parse field \\[[^\\]]+] of type \\[float]", attempt -> hasDouble(attempt, IntoRoundTrip::outOfFloatRange)),
        // A double multi-value is dynamically mapped as a dense_vector once it has at least 32 values (vectordb index modes) or 128
        // values (other modes). The default cosine similarity of dense_vector cannot take an all-zero vector.
        new Refusal(
            "similarity does not support vectors with zero magnitude",
            attempt -> hasDouble(attempt, value -> isZeroVector(value, attempt.mode()))
        ),
        // A flattened value is written as an object, and dynamic mapping types each of its keys by the first row that has it. A later
        // row can hold an object under a key that was mapped as a value, or the other way around.
        new Refusal(
            "failed to parse field|mapper_parsing_exception|document_parsing_exception|can't merge|mapping update|object mapping",
            attempt -> hasFlattened(attempt.written())
        ),
        new Refusal("version conflict, document already exists", IntoRoundTrip::hasDuplicateIds),
        new Refusal(
            "timestamp field \\[@timestamp\\] is missing",
            attempt -> LOGSDB_MODES.contains(attempt.mode()) && hasNullTimestamp(attempt)
        ),
        // The timestamp of a logsdb index has one value, and an aggregation such as TOP can leave several in a column of that name.
        new Refusal(
            "data stream timestamp field \\[@timestamp\\] encountered multiple values",
            attempt -> LOGSDB_MODES.contains(attempt.mode()) && hasMultiValuedTimestamp(attempt)
        ),
        new Refusal("INTO column \\[_id\\] must be of type", IntoRoundTrip::idIsNotAString)
    );

    /** The fewest writes that reached the destination for which the share of refusals is checked, and the most refusals tolerated. */
    private static final int MIN_WRITES_FOR_REFUSAL_BOUND = 20;
    private static final int MAX_REFUSED_PERCENT = 50;

    /** The row counts at which the implicit limit of a plain query, or the truncation of a time series aggregation, may have cut it. */
    private static final Set<Integer> IMPLICIT_LIMITS = Set.of(1000, 10_000);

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

    /**
     * The most rows one write takes: the largest explicit {@code LIMIT} a query can ask for (the default of
     * {@code esql.query.result_truncation_max_size}), which is also what a result can be read back with. A write this large is
     * checked only by its statistics, as the limit may have kept arbitrary rows of a larger result.
     * <p>
     * The producer of every write ends in this {@code LIMIT}, for two reasons:
     * <ul>
     * <li>The implicit limit of the plain query does not apply to {@code INTO}, which would write every row a wildcard source
     * matches. Hundreds of thousands of rows in one shard are more than a test cluster can take: it runs with assertions on, the
     * translog then remembers every operation it wrote, and the node runs out of heap. That is a bulk indexing matter, and changing
     * it is out of scope here.</li>
     * <li>{@code INTO} refuses a pipeline that ends in an unbounded {@code SORT}, and a {@code LIMIT} bounds it. Without one, about
     * four in five of the steps that {@code INTO} refused were this.</li>
     * </ul>
     */
    private static final int MAX_RESULT_ROWS = 10_000;

    /** The column that {@code FROM} returns for an index that maps no field. */
    private static final String NO_FIELDS = "<no-fields>";

    private static final Pattern SAMPLES_OR_TRUNCATES = Pattern.compile("\\b(SAMPLE|LIMIT)\\b", Pattern.CASE_INSENSITIVE);

    /**
     * A negated full-text function. Over indices that do not all map its field, two runs of the same query can return different
     * rows: {@code FROM unmapped_source_includes,unmap* | WHERE NOT MATCH(agent, "return")} mostly returns the rows of the indices
     * without the field too, and once in a few hundred runs only the rows that have the field.
     */
    private static final Pattern NEGATED_FULL_TEXT = Pattern.compile("\\bNOT\\s+(MATCH|MATCH_PHRASE|MULTI_MATCH|QSTR|KQL|KNN)\\s*\\(");

    private final GenerativeRestTest test;
    private final int oneStepIn;
    private int targets = 0;
    private boolean deterministic = true;
    private int writesAtDestination = 0;
    private int refused = 0;
    private int refusedByRule = 0;
    private int compared = 0;

    IntoRoundTrip(GenerativeRestTest test) {
        this(test, ONE_STEP_IN);
    }

    /** @param oneStepIn how many steps there are for each one that is round-tripped: 1 for every step */
    IntoRoundTrip(GenerativeRestTest test, int oneStepIn) {
        this.test = test;
        this.oneStepIn = oneStepIn;
    }

    /** The round trips whose rows were compared so far. */
    int compared() {
        return compared;
    }

    /**
     * Called with the result of every step, after the plain query ran: tracks whether the pipeline so far is deterministic and, for
     * some of the steps that are, round-trips the rows through {@code INTO}.
     *
     * @param prev the result of the previous step, or {@code null} for the source command
     */
    void afterStep(@Nullable QueryExecuted prev, CommandGenerator.CommandDescription current, QueryExecuted ref) throws IOException {
        // INTO refuses approximation, and an estimate could not be compared with an exact read-back anyway.
        deterministic = prev == null ? FromGenerator.hasApproximationSettings(current.commandString()) == false : deterministic;
        deterministic = updateDeterminismGate(deterministic, current, ref, prev);
        if (deterministic
            && ref.exception() == null
            && ref.result() != null
            && ref.outputSchema() != null
            && randomIntBetween(1, oneStepIn) == 1) {
            roundTrip(current, ref);
        }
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
        // A FORK, a FROM with subqueries, or a JOIN on a subquery holds whole branches in its text, and a branch can sample or truncate
        // rows without a SORT. The subquery of a JOIN always ends in an unsorted LIMIT.
        boolean branchesSampleOrTruncate = Set.of("fork", "from", SubqueryJoinGenerator.SUBQUERY_JOIN).contains(commandName)
            && SAMPLES_OR_TRUNCATES.matcher(cmdText).find();
        // A subquery in FROM or JOIN can hold any command, including one of the nondeterministic ones.
        boolean branchesHoldNondeterministicCommand = Set.of("from", SubqueryJoinGenerator.SUBQUERY_JOIN).contains(commandName)
            && NONDETERMINISTIC_COMMANDS.stream().anyMatch(command -> cmdText.contains(command.toUpperCase(Locale.ROOT)));
        // An explicit limit keeps arbitrary rows if it cuts any. The previous result may itself have been cut by the implicit limit, so
        // when it has a size at which that could be, there is no telling what this limit leaves out.
        boolean truncatedRows = Set.of("limit", "limit_by").contains(commandName)
            && (prevRef == null
                || prevRef.result() == null
                || refResult.result() == null
                || IMPLICIT_LIMITS.contains(prevRef.result().size())
                || refResult.result().size() < prevRef.result().size());
        return currentGate
            && NONDETERMINISTIC_CALLS.stream().noneMatch(cmdText::contains)
            && NEGATED_FULL_TEXT.matcher(cmdText).find() == false
            && NONDETERMINISTIC_COMMANDS.contains(commandName) == false
            && branchesSampleOrTruncate == false
            && branchesHoldNondeterministicCommand == false
            && truncatedRows == false;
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
        test.createIntoTarget(target, targetSettings(mode), """
            {"dynamic": true, "date_detection": false, "numeric_detection": false}
            """);
        try {
            String dropColumns = byWritable.get(false)
                .stream()
                .map(c -> "`" + c.name().replace("`", "``") + "`")
                .collect(Collectors.joining(", "));
            String producer = ref.query() + (dropColumns.isEmpty() ? "" : " | DROP " + dropColumns) + " | LIMIT " + MAX_RESULT_ROWS;
            QueryExecuted into = test.execute(producer + " | INTO " + target, ref.depth());
            if (into.exception() != null) {
                String message = into.exception().getMessage();
                if (DESTINATION_IS_READ.matcher(message).find() && sourcesMatch(ref.query(), target)) {
                    refusedByRule++;
                    return;
                }
                writesAtDestination++;
                if (GenerativeRestTest.isAllowedError(message) || refusalIsExplained(message, attempt(ref, producer, written, mode))) {
                    refused++;
                    logger.info("INTO [{}] refused {}: {}", mode, ref.query(), shortReason(into.exception()));
                    return;
                }
                throw new AssertionError(
                    Strings.format(
                        "INTO failed where the plain query succeeded, and nothing in the rows explains it\n  mode: %s\n%s",
                        mode.getName(),
                        test.failureReport(into.query(), message)
                    )
                );
            }
            writesAtDestination++;
            long totalWritten = ((Number) into.result().get(0).get(0)).longValue();
            if (totalWritten > MAX_RESULT_ROWS) {
                // Past the limit nothing else counts the rows, so a write that reports more than it can hold fails here.
                fail(
                    Strings.format(
                        "INTO reports [%d] rows, more than the [%d] its LIMIT allows\n  mode: %s\n  query: %s",
                        totalWritten,
                        MAX_RESULT_ROWS,
                        mode.getName(),
                        into.query()
                    )
                );
            }
            checkStats(into, (int) totalWritten, mode);
            if (totalWritten == MAX_RESULT_ROWS) {
                // The write was cut at the limit, so which rows were kept is arbitrary, and one row more than was written cannot be
                // asked for. How many there are can still be counted, on both sides.
                checkCountAtTheLimit("the query that INTO ran", producer, mode, ref.depth());
                checkCountAtTheLimit("the INTO target", "FROM " + target, mode, ref.depth());
                return;
            }
            // The plain query carries the implicit limit while INTO does not, so the rows to compare with are asked for explicitly,
            // one more than were written so that a write that lost rows (or invented them) shows in the count.
            QueryExecuted reference = test.execute(ref.query() + " | LIMIT " + (totalWritten + 1), ref.depth());
            if (reference.exception() != null && GenerativeRestTest.isAllowedError(reference.exception().getMessage())) {
                // One of the errors that a generated query is allowed to fail with, which the limit that asks for all the rows can
                // bring out: there is nothing to compare the write with.
                logger.info("INTO [{}] not compared, as {} fails: {}", mode, reference.query(), shortReason(reference.exception()));
                return;
            }
            if (reference.exception() != null) {
                throw new AssertionError(
                    Strings.format(
                        "the plain query failed when asked for all the rows INTO wrote\n  mode: %s\n%s",
                        mode.getName(),
                        test.failureReport(reference.query(), reference.exception().getMessage())
                    )
                );
            }
            if (totalWritten != reference.result().size()) {
                // Tell INTO apart from the plain query: does the producer alone return the rows?
                QueryExecuted withoutInto = test.execute(producer, ref.depth());
                throw new AssertionError(
                    Strings.format(
                        "INTO wrote [%d] rows, the plain query returned [%d], and the same query without INTO returned [%s]\n"
                            + "  mode: %s\n  query: %s",
                        totalWritten,
                        reference.result().size(),
                        withoutInto.result() == null ? "an error: " + withoutInto.exception() : withoutInto.result().size(),
                        mode.getName(),
                        into.query()
                    )
                );
            }
            compared++;
            if (totalWritten == 0) {
                // Nothing was written, so nothing is mapped, and reading an index without fields back only answers with a placeholder
                // column.
                return;
            }

            // One row more than was reported, so that a destination that holds extra documents shows in the row count.
            boolean hasId = written.stream().anyMatch(c -> c.name().equals(IdFieldMapper.NAME));
            QueryExecuted back = test.execute(
                "FROM " + target + (hasId ? " METADATA " + IdFieldMapper.NAME : "") + " | LIMIT " + (totalWritten + 1),
                ref.depth()
            );
            if (back.exception() != null) {
                throw new AssertionError(
                    Strings.format(
                        "reading the INTO target back failed\n  mode: %s\n%s",
                        mode.getName(),
                        test.failureReport(back.query(), back.exception().getMessage())
                    )
                );
            }
            compareRows(current, reference, written, back, mode, producer);
        } finally {
            test.deleteIntoTarget(target);
        }
    }

    /**
     * The rows that a refusal is explained with. Those of the plain query do when its implicit limit did not cut them. When it may
     * have, {@code INTO} wrote rows that are not among them, so the query that {@code INTO} ran is run again for all of its rows.
     */
    private Attempt attempt(QueryExecuted ref, String producer, List<Column> written, IndexMode mode) {
        if (IMPLICIT_LIMITS.contains(ref.result().size()) == false) {
            return new Attempt(ref, written, mode, false);
        }
        QueryExecuted all = test.execute(producer, ref.depth());
        if (all.exception() != null || all.result() == null || all.outputSchema() == null) {
            return new Attempt(ref, written, mode, true);
        }
        // At the limit of the producer, the rows that INTO kept may still be other rows than these.
        return new Attempt(all, written, mode, all.result().size() >= MAX_RESULT_ROWS);
    }

    /** Checks that {@code query} has as many rows as a write that was cut at the limit reports. */
    private void checkCountAtTheLimit(String what, String query, IndexMode mode, int depth) {
        QueryExecuted count = test.execute(query + " | STATS c = COUNT(*)", depth);
        if (count.exception() != null && GenerativeRestTest.isAllowedError(count.exception().getMessage())) {
            logger.info("INTO [{}] not counted, as {} fails: {}", mode, count.query(), shortReason(count.exception()));
            return;
        }
        if (count.exception() != null) {
            throw new AssertionError(
                Strings.format(
                    "counting the rows of %s failed\n  mode: %s\n%s",
                    what,
                    mode.getName(),
                    test.failureReport(count.query(), count.exception().getMessage())
                )
            );
        }
        assertEquals(
            Strings.format("rows of %s, for a write at the limit\n  mode: %s\n  query: %s", what, mode.getName(), count.query()),
            (long) MAX_RESULT_ROWS,
            ((Number) count.result().get(0).get(0)).longValue()
        );
    }

    /**
     * Fails if the destination refused too many of the writes that reached it, which would leave a run that checks little while it
     * passes.
     */
    void assertRefusalsBounded() {
        logger.info(
            "INTO round trips: [{}] compared, [{}] refused by the destination out of [{}] writes, [{}] stopped because the query reads "
                + "its target",
            compared,
            refused,
            writesAtDestination,
            refusedByRule
        );
        assertBounded(refused, writesAtDestination);
    }

    static void assertBounded(int refused, int writes) {
        if (writes >= MIN_WRITES_FOR_REFUSAL_BOUND && refused * 100 > writes * MAX_REFUSED_PERCENT) {
            fail(
                Strings.format(
                    "the destination refused [%d] of [%d] INTO writes, more than [%d] percent, so the run checks too little",
                    refused,
                    writes,
                    MAX_REFUSED_PERCENT
                )
            );
        }
    }

    /** Whether a source of the query, a {@code FROM} or {@code TS} (also of a subquery), has a pattern that matches the index. */
    static boolean sourcesMatch(String query, String index) {
        return SOURCE_COMMANDS.matcher(query)
            .results()
            .flatMap(source -> indexPatterns(query, source.end()).stream())
            .anyMatch(pattern -> Regex.simpleMatch(pattern, index));
    }

    /**
     * The index patterns in the list of sources that starts at {@code start}. A source can be a subquery in parentheses, as in
     * {@code FROM (FROM employees),*}: it is skipped, as its own sources are a list of their own, and the patterns after it count.
     */
    private static List<String> indexPatterns(String query, int start) {
        List<String> patterns = new ArrayList<>();
        StringBuilder pattern = new StringBuilder();
        int depth = 0;
        for (int i = start; i < query.length(); i++) {
            char c = query.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                if (depth == 0) {
                    // The end of the subquery that this list is in.
                    break;
                }
                depth--;
            } else if (depth == 0) {
                if (c == ',') {
                    patterns.add(pattern.toString());
                    pattern.setLength(0);
                } else if (c == '|') {
                    break;
                } else if (Character.isWhitespace(c)) {
                    if (pattern.isEmpty() == false && nextIsComma(query, i) == false) {
                        // What follows is not a source: METADATA, or the end of the command.
                        break;
                    }
                } else {
                    pattern.append(c);
                }
            }
        }
        patterns.add(pattern.toString());
        return patterns;
    }

    private static boolean nextIsComma(String query, int from) {
        for (int i = from; i < query.length(); i++) {
            if (Character.isWhitespace(query.charAt(i)) == false) {
                return query.charAt(i) == ',';
            }
        }
        return false;
    }

    /** Whether a written column is also the prefix of a dotted written column, such as {@code languages} and {@code languages.byte}. */
    private static boolean hasDottedConflict(List<Column> written) {
        Set<String> names = written.stream().map(Column::name).collect(Collectors.toSet());
        return names.stream().anyMatch(name -> names.stream().anyMatch(other -> other.startsWith(name + ".")));
    }

    /** Whether {@code field} is a written unsigned long column that holds a value above {@code Long.MAX_VALUE}. */
    private static boolean hasUnsignedLongOutOfLongRange(String field, Attempt attempt) {
        List<Column> schema = attempt.ref().outputSchema();
        int index = indexOf(schema, field);
        if (index < 0 || attempt.written().contains(schema.get(index)) == false || dataType(schema.get(index)) != DataType.UNSIGNED_LONG) {
            return false;
        }
        return attempt.mayBeCut() || attempt.ref().result().stream().anyMatch(row -> outOfLongRange(row.get(index)));
    }

    private static boolean outOfLongRange(Object value) {
        if (value instanceof List<?> values) {
            return values.stream().anyMatch(IntoRoundTrip::outOfLongRange);
        }
        if (value instanceof BigInteger big) {
            return big.bitLength() > 63;
        }
        return (value instanceof Double || value instanceof Float) && ((Number) value).doubleValue() >= 0x1p63;
    }

    private static boolean hasFlattened(List<Column> written) {
        return written.stream().anyMatch(column -> dataType(column) == DataType.FLATTENED);
    }

    /** Whether a written double column exists and a row of it satisfies {@code explains}, or a limit may have cut such a row. */
    private static boolean hasDouble(Attempt attempt, Predicate<Object> explains) {
        List<Column> schema = attempt.ref().outputSchema();
        List<Integer> doubles = IntStream.range(0, schema.size())
            .filter(i -> attempt.written().contains(schema.get(i)) && dataType(schema.get(i)) == DataType.DOUBLE)
            .boxed()
            .toList();
        return doubles.isEmpty() == false
            && (attempt.mayBeCut()
                || attempt.ref().result().stream().anyMatch(row -> doubles.stream().anyMatch(i -> explains.test(row.get(i)))));
    }

    /**
     * A zero vector is a multi-value whose elements are all zero, so its magnitude is zero and cosine similarity rejects it. The
     * cast to float is deliberate: dense_vector stores floats, so a tiny double such as 1e-50 is non-zero as a double but is
     * parsed as 0f.
     */
    private static boolean isZeroVector(Object value, IndexMode mode) {
        int minDims = mode.isVectorDb() ? MIN_DIMS_FOR_DYNAMIC_FLOAT_MAPPING_VECTORDB : MIN_DIMS_FOR_DYNAMIC_FLOAT_MAPPING;
        return value instanceof List<?> values
            && values.size() >= minDims
            && values.size() <= MAX_DIMS_COUNT
            && values.stream().allMatch(v -> v instanceof Number number && (float) number.doubleValue() == 0f);
    }

    private static boolean outOfFloatRange(Object value) {
        if (value instanceof List<?> values) {
            return values.stream().anyMatch(IntoRoundTrip::outOfFloatRange);
        }
        return value instanceof Number number && Double.isFinite(number.doubleValue()) && Float.isInfinite((float) number.doubleValue());
    }

    private static boolean hasDuplicateIds(Attempt attempt) {
        int id = indexOf(attempt.ref().outputSchema(), IdFieldMapper.NAME);
        if (id < 0) {
            return false;
        }
        if (attempt.mayBeCut()) {
            return true;
        }
        List<Object> ids = attempt.ref().result().stream().map(row -> row.get(id)).filter(Objects::nonNull).toList();
        return ids.size() != new HashSet<>(ids).size();
    }

    private static boolean hasNullTimestamp(Attempt attempt) {
        QueryExecuted ref = attempt.ref();
        int timestamp = indexOf(ref.outputSchema(), "@timestamp");
        return timestamp >= 0 && (attempt.mayBeCut() || ref.result().stream().anyMatch(row -> row.get(timestamp) == null));
    }

    private static boolean hasMultiValuedTimestamp(Attempt attempt) {
        QueryExecuted ref = attempt.ref();
        int timestamp = indexOf(ref.outputSchema(), "@timestamp");
        return timestamp >= 0
            && (attempt.mayBeCut()
                || ref.result().stream().anyMatch(row -> row.get(timestamp) instanceof List<?> values && values.size() > 1));
    }

    private static boolean idIsNotAString(Attempt attempt) {
        return attempt.written()
            .stream()
            .filter(column -> column.name().equals(IdFieldMapper.NAME))
            .anyMatch(column -> dataType(column) != DataType.KEYWORD && dataType(column) != DataType.TEXT);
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

    /** The settings of a target index with the given {@code index.mode}; {@code standard} is the default and sets nothing. */
    private static Settings targetSettings(IndexMode mode) {
        // The replica count is left alone: serverless searches the replica, so a target without one cannot be read back.
        Settings.Builder settings = Settings.builder();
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
        IndexMode mode,
        String producer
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
            // A column below a written one is the keyword multi-field that dynamic mapping adds to every string, or a field of a
            // value that is written as an object, such as the latitude of a point.
            .filter(name -> isOrIsBelow(name, writtenNames) == false)
            // What FROM returns for an index without fields, which is what a write of nulls only leaves.
            .filter(name -> name.equals(NO_FIELDS) == false)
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
                // A value that is written as an object reads back as its fields, and not under the name of the column
                backIndex >= 0 ? List.of(backIndex) : indicesBelow(backSchema, column.name()),
                compareType(type),
                comparison(column, type, written, mode)
            );
        }).toList();
        List<Column> compareSchema = columns.stream().map(ComparedColumn::asCompareColumn).toList();
        columns.stream()
            .filter(c -> c.comparison() == Comparison.VALUE && c.backIndex() < 0)
            .filter(c -> ref.result().stream().anyMatch(row -> row.get(c.refIndex()) != null))
            .findFirst()
            .ifPresent(c -> fail(Strings.format("column [%s] was written but is missing from the target%s", c.column().name(), context)));
        List<List<Object>> refRows = project(ref.result(), columns, true);
        List<List<Object>> backRows = project(back.result(), columns, false);
        assertEquals("row count read back" + context, refRows.size(), backRows.size());

        List<List<String>> refCells = CrossIndexModeGenerativeRestRunner.toCanonicalCells(refRows, compareSchema);
        List<List<String>> backCells = CrossIndexModeGenerativeRestRunner.toCanonicalCells(backRows, compareSchema);
        List<String> refCanon = refCells.stream().map(cells -> String.join(" | ", cells)).sorted().toList();
        List<String> backCanon = backCells.stream().map(cells -> String.join(" | ", cells)).sorted().toList();
        if (refCanon.equals(backCanon)
            || CrossIndexModeGenerativeRestRunner.rowsMatchWithinRoundingTolerance(refCells, backCells, compareSchema)) {
            return;
        }
        // Tell INTO apart from the plain query: the write runs the query again, without the columns that are not written.
        String withoutInto = rowsWithoutInto(producer, ref, columns, compareSchema, refCanon, backCanon);
        IntStream.range(0, refCanon.size())
            .filter(row -> refCanon.get(row).equals(backCanon.get(row)) == false)
            .findFirst()
            .ifPresent(
                row -> fail(
                    Strings.format(
                        "INTO round trip divergence at sorted row %d in [%s]:\n  written:   %s\n  read back: %s\n  columns: %s\n"
                            + "  the query that INTO ran returns, without INTO: %s%s",
                        row,
                        current.commandName(),
                        refCanon.get(row),
                        backCanon.get(row),
                        compareSchema.stream().map(c -> c.name() + ":" + c.type()).toList(),
                        withoutInto,
                        context
                    )
                )
            );
    }

    /** Which side of a divergence the rows of the {@code producer} match, when it is run without {@code INTO}. */
    private String rowsWithoutInto(
        String producer,
        QueryExecuted ref,
        List<ComparedColumn> columns,
        List<Column> compareSchema,
        List<String> refCanon,
        List<String> backCanon
    ) {
        QueryExecuted withoutInto = test.execute(producer, ref.depth());
        if (withoutInto.result() == null) {
            return "an error: " + withoutInto.exception();
        }
        // Put the rows in the order of the plain query's columns, as the producer dropped some of them.
        List<Integer> positions = ref.outputSchema().stream().map(c -> indexOf(withoutInto.outputSchema(), c.name())).toList();
        List<List<Object>> aligned = new ArrayList<>();
        for (List<Object> row : withoutInto.result()) {
            List<Object> alignedRow = new ArrayList<>();
            for (int position : positions) {
                alignedRow.add(position < 0 ? null : row.get(position));
            }
            aligned.add(alignedRow);
        }
        List<String> canon = CrossIndexModeGenerativeRestRunner.toCanonicalCells(project(aligned, columns, true), compareSchema)
            .stream()
            .map(cells -> String.join(" | ", cells))
            .sorted()
            .toList();
        return canon.equals(refCanon) ? "the written rows" : canon.equals(backCanon) ? "the rows read back" : "other rows";
    }

    /** How the values of a written column are compared with what is read back. */
    enum Comparison {
        VALUE,
        /** Only whether there is a value, for the types that dynamic mapping does not keep in a form that compares. */
        PRESENCE,
        /**
         * Not at all, for a column that is named like a field of a written column whose values are objects, and for that column. They
         * are two columns of the query and one field of the document: a flattened column {@code a} with a key {@code b} is written as
         * the object {@code a}, so its value for {@code b} is in the field {@code a.b}, together with the value of the column
         * {@code a.b}. So a row where {@code a} is null and {@code a.b} is not reads back with a value below {@code a}.
         * <p>
         * Also for a column that is named like the keyword multi-field of a written string, such as {@code author.keyword} next to
         * {@code author}; the string itself is still compared.
         */
        NONE
    }

    /**
     * How a column is compared in a target of the given mode. Dynamic mapping types a whole number as long, which cannot take an
     * unsigned long above {@code Long.MAX_VALUE}. The logsdb modes ignore malformed values, so there the row is written without the
     * value instead of being refused, and whether the value reads back depends on how large it is.
     */
    static Comparison comparison(Column column, DataType type, List<Column> written, IndexMode mode) {
        if (LOGSDB_MODES.contains(mode) && type == DataType.UNSIGNED_LONG) {
            return Comparison.NONE;
        }
        return comparison(column, type, written);
    }

    static Comparison comparison(Column column, DataType type, List<Column> written) {
        boolean belowAnObject = written.stream()
            .anyMatch(other -> column.name().startsWith(other.name() + ".") && WRITTEN_AS_OBJECTS.contains(dataType(other)));
        boolean anObjectAboveAColumn = WRITTEN_AS_OBJECTS.contains(dataType(column))
            && written.stream().anyMatch(other -> other.name().startsWith(column.name() + "."));
        // Dynamic mapping gives every string a keyword multi-field, so a column named like it shares the field: where the column is
        // null, the field reads back with the value of the string. A write where it is not null is refused, as a dotted conflict.
        boolean multiFieldOfAString = written.stream()
            .anyMatch(other -> column.name().equals(other.name() + ".keyword") && STRING_LIKE_TYPES.contains(dataType(other)));
        if (belowAnObject || anObjectAboveAColumn || multiFieldOfAString) {
            return Comparison.NONE;
        }
        return PRESENCE_ONLY_TYPES.contains(type) ? Comparison.PRESENCE : Comparison.VALUE;
    }

    /** Whether {@code name} is one of the {@code columns}, or a path below one of them. */
    static boolean isOrIsBelow(String name, Set<String> columns) {
        for (int dot = name.length(); dot > 0; dot = name.lastIndexOf('.', dot - 1)) {
            if (columns.contains(name.substring(0, dot))) {
                return true;
            }
        }
        return false;
    }

    /** The positions of the columns of {@code schema} that are below {@code name}. */
    private static List<Integer> indicesBelow(List<Column> schema, String name) {
        return IntStream.range(0, schema.size()).filter(i -> schema.get(i).name().startsWith(name + ".")).boxed().toList();
    }

    /**
     * A written column that is compared: where it is in the plain query's result and in the read-back (-1 if the target never mapped
     * it, so it only ever held nulls), the columns of the read-back that hold its values (itself, or its fields when its values are
     * written as objects), the type its values are compared as, and how they are compared.
     */
    private record ComparedColumn(
        Column column,
        int refIndex,
        int backIndex,
        List<Integer> backValues,
        DataType type,
        Comparison comparison
    ) {
        Column asCompareColumn() {
            return new Column(column.name(), type.typeName().toLowerCase(Locale.ROOT), column.originalTypes());
        }
    }

    /** Picks the compared columns out of each row; on the reference side, doubles are narrowed to the float they were mapped as. */
    private static List<List<Object>> project(List<List<Object>> rows, List<ComparedColumn> columns, boolean reference) {
        return rows.stream().map(row -> columns.stream().map(c -> cell(row, c, reference)).toList()).toList();
    }

    private static Object cell(List<Object> row, ComparedColumn column, boolean reference) {
        if (column.comparison() == Comparison.NONE) {
            return null;
        }
        if (column.comparison() == Comparison.PRESENCE) {
            boolean present = reference
                ? row.get(column.refIndex()) != null
                : column.backValues().stream().anyMatch(index -> row.get(index) != null);
            return present ? "present" : null;
        }
        int index = reference ? column.refIndex() : column.backIndex();
        Object value = index < 0 ? null : row.get(index);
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
            List<Object> narrowed = values.stream().map(IntoRoundTrip::narrowToFloat).filter(Objects::nonNull).toList();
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
