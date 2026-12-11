/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.LongFunction;
import java.util.function.LongUnaryOperator;
import java.util.stream.Collectors;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.matchesPattern;

/**
 * {@code STATS ... BY} an int, long or date key whose equal values are adjacent, like the field an index is sorted on: the hash
 * finds the runs of equal keys and the aggregators combine a run at a time. That is only about speed, so an index sorted on the
 * key and an identical one whose documents arrive in no order, which hashes row by row, must answer every query the same way, and
 * the profile must show which path ran.
 */
public class RunAwareGroupingIT extends AbstractEsqlIntegTestCase {

    private static final String QUERY_TEMPLATE = "FROM %s | STATS c = COUNT(*), cv = COUNT(v), s = SUM(v), a = AVG(v) BY k | SORT k";

    private static final String BUCKET_QUERY_TEMPLATE =
        "FROM %s | STATS c = COUNT(*), cv = COUNT(v), s = SUM(v), a = AVG(v) BY k = BUCKET(k, 1 hour) | SORT k";

    /** A hash that took the runs path for at least one page. */
    private static final String RUNS_TAKEN = ".*runPages=[1-9][0-9]*, rowByRowPages=[0-9]+.*";

    public void testSortedAndUnsortedIndexAgree() {
        createIndices();
        final int docs = between(500, 3000);
        final List<Object[]> sources = new ArrayList<>();
        int key = 0;
        for (int doc = 0; doc < docs; doc++) {
            if (randomInt(30) == 0) {
                key += between(1, 4);
            }
            // Large values, so the sum of a long run leaves the int range.
            sources.add(
                new Object[] { key, randomBoolean() ? randomIntBetween(Integer.MAX_VALUE - 1000, Integer.MAX_VALUE) : randomInt() }
            );
        }
        index("sorted", sources);
        index("plain", shuffled(sources));

        final List<List<Object>> expected = runQuery("plain");
        assertThat(expected.isEmpty(), equalTo(false));
        assertThat(runQuery("sorted"), equalTo(expected));
        assertThat(operatorsOf("sorted"), hasItem(matchesPattern(".*runPages=[1-9][0-9]*, rowByRowPages=[0-9]+.*")));
    }

    /** Keys that are all different have no run to combine: the page is hashed row by row, and the profile says so. */
    public void testUniqueKeysFallBack() {
        createIndices();
        final int docs = between(200, 1000);
        final List<Object[]> sources = new ArrayList<>();
        for (int doc = 0; doc < docs; doc++) {
            sources.add(new Object[] { doc, randomInt(1000) });
        }
        index("sorted", sources);
        index("plain", shuffled(sources));

        final List<List<Object>> expected = runQuery("plain");
        assertThat(runQuery("sorted"), equalTo(expected));
        assertThat(operatorsOf("sorted"), hasItem(matchesPattern(".*runPages=0, rowByRowPages=[1-9][0-9]*.*")));
    }

    /**
     * A long key takes the runs path like an int key. Both the sorted index and the one in no order must return what the documents
     * add up to, which the test computes itself, so that it does not depend on which path either index takes.
     */
    public void testLongKeyOnASortedIndex() {
        createIndices("long");
        final int docs = between(500, 3000);
        final List<Object[]> sources = new ArrayList<>();
        long key = randomLongBetween(Long.MIN_VALUE / 2, Long.MAX_VALUE / 2);
        for (int doc = 0; doc < docs; doc++) {
            if (randomInt(30) == 0) {
                key += between(1, 3);
            }
            sources.add(
                new Object[] { key, randomBoolean() ? randomIntBetween(Integer.MAX_VALUE - 1000, Integer.MAX_VALUE) : randomInt() }
            );
        }
        index("sorted_long", sources);
        index("plain_long", shuffled(sources));

        final List<List<Object>> expected = expectedRows(sources, group -> group, Long::valueOf);
        assertThat(expected.isEmpty(), equalTo(false));
        assertThat(runQuery(QUERY_TEMPLATE, "plain_long"), equalTo(expected));
        assertThat(runQuery(QUERY_TEMPLATE, "sorted_long"), equalTo(expected));
        assertThat(operatorsOf(QUERY_TEMPLATE, "sorted_long"), hasItem(matchesPattern(RUNS_TAKEN)));
    }

    /** Unique long keys are hashed row by row. */
    public void testUniqueLongKeysFallBack() {
        createIndices("long");
        final int docs = between(200, 1000);
        final List<Object[]> sources = new ArrayList<>();
        final long start = randomLongBetween(Long.MIN_VALUE / 2, Long.MAX_VALUE / 2);
        for (int doc = 0; doc < docs; doc++) {
            sources.add(new Object[] { start + doc, randomInt(1000) });
        }
        index("sorted_long", sources);
        index("plain_long", shuffled(sources));

        final List<List<Object>> expected = expectedRows(sources, group -> group, Long::valueOf);
        assertThat(runQuery(QUERY_TEMPLATE, "sorted_long"), equalTo(expected));
        assertThat(runQuery(QUERY_TEMPLATE, "plain_long"), equalTo(expected));
        assertThat(operatorsOf(QUERY_TEMPLATE, "sorted_long"), hasItem(matchesPattern(".*runPages=0, rowByRowPages=[1-9][0-9]*.*")));
    }

    /**
     * A date is a long, and a {@code BUCKET} of it is the shape the runs are for: an index sorted on the timestamp, so that the
     * documents of one bucket are adjacent. Both the sorted index and the one in no order must return what the documents add up to,
     * which the test computes itself, so that it does not depend on which path either index takes.
     */
    public void testDateKeyAndBucket() {
        createIndices("date");
        final int docs = between(500, 3000);
        final List<Object[]> sources = new ArrayList<>();
        long timestamp = 1_700_000_000_000L + randomLongBetween(0, 1_000_000_000L);
        for (int doc = 0; doc < docs; doc++) {
            // About 30 documents per timestamp, far above the average run of 4 rows the runs path needs, and a few minutes
            // between the timestamps so that an hour holds many of them.
            timestamp += randomInt(30) == 0 ? randomLongBetween(1, 60_000L) : 0;
            sources.add(new Object[] { timestamp, randomIntBetween(Integer.MAX_VALUE - 1000, Integer.MAX_VALUE) });
        }
        index("sorted_date", sources);
        index("plain_date", shuffled(sources));

        final long hour = 3_600_000L;
        final List<List<Object>> expectedByTimestamp = expectedRows(sources, group -> group, EsqlDataTypeConverter::dateTimeToString);
        final List<List<Object>> expectedByHour = expectedRows(
            sources,
            group -> Math.floorDiv(group, hour) * hour,
            EsqlDataTypeConverter::dateTimeToString
        );
        for (var query : List.of(Map.entry(QUERY_TEMPLATE, expectedByTimestamp), Map.entry(BUCKET_QUERY_TEMPLATE, expectedByHour))) {
            final String template = query.getKey();
            final List<List<Object>> expected = query.getValue();
            assertThat(template, expected.isEmpty(), equalTo(false));
            assertThat(template, runQuery(template, "plain_date"), equalTo(expected));
            assertThat(template, runQuery(template, "sorted_date"), equalTo(expected));
            assertThat(template, operatorsOf(template, "sorted_date"), hasItem(matchesPattern(RUNS_TAKEN)));
        }
    }

    /** A key that goes missing has no run, and a missing value has no sum: both take the other paths and still agree. */
    public void testMissingKeysAndValues() {
        createIndices();
        final int docs = between(200, 1000);
        final List<Object[]> sources = new ArrayList<>();
        int key = 0;
        for (int doc = 0; doc < docs; doc++) {
            if (randomInt(20) == 0) {
                key += between(1, 3);
            }
            sources.add(new Object[] { randomInt(15) == 0 ? null : key, randomInt(5) == 0 ? null : randomInt(1000) });
        }
        index("sorted", sources);
        index("plain", shuffled(sources));

        assertThat(runQuery("sorted"), equalTo(runQuery("plain")));
    }

    /**
     * The rows {@link #QUERY_TEMPLATE} returns for documents whose key is a long and whose value is an int, grouped by
     * {@code groupOf} of the key: {@code c}, {@code cv}, {@code s}, {@code a} and the group, in ascending order of the group.
     * Computed here, so that a check against it does not rely on any index taking one path or the other.
     */
    private static List<List<Object>> expectedRows(List<Object[]> sources, LongUnaryOperator groupOf, LongFunction<Object> groupValue) {
        final Map<Long, long[]> groups = new TreeMap<>();
        for (Object[] source : sources) {
            final long[] countAndSum = groups.computeIfAbsent(groupOf.applyAsLong((Long) source[0]), group -> new long[2]);
            countAndSum[0]++;
            countAndSum[1] += ((Number) source[1]).longValue();
        }
        final List<List<Object>> rows = new ArrayList<>();
        for (var group : groups.entrySet()) {
            final long count = group.getValue()[0];
            final long sum = group.getValue()[1];
            rows.add(List.of(count, count, sum, (double) sum / count, groupValue.apply(group.getKey())));
        }
        return rows;
    }

    private List<List<Object>> runQuery(String index) {
        return runQuery(QUERY_TEMPLATE, index);
    }

    private List<List<Object>> runQuery(String template, String index) {
        try (EsqlQueryResponse response = run(EsqlQueryRequest.syncEsqlQueryRequest(String.format(Locale.ROOT, template, index)))) {
            return getValuesList(response).stream().map(row -> (List<Object>) new ArrayList<>(row)).toList();
        }
    }

    private static List<Object[]> shuffled(List<Object[]> sources) {
        final List<Object[]> copy = new ArrayList<>(sources);
        Collections.shuffle(copy, random());
        return copy;
    }

    private List<String> operatorsOf(String index) {
        return operatorsOf(QUERY_TEMPLATE, index);
    }

    private List<String> operatorsOf(String template, String index) {
        final EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(String.format(Locale.ROOT, template, index));
        request.profile(true);
        try (EsqlQueryResponse response = run(request)) {
            return operatorsOf(response);
        }
    }

    private static List<String> operatorsOf(EsqlQueryResponse response) {
        return response.profile()
            .drivers()
            .stream()
            .flatMap(driver -> driver.operators().stream())
            .map(operator -> operator.operator())
            .collect(Collectors.toList());
    }

    private Settings.Builder sortedOn(String field) {
        return Settings.builder()
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), field)
            .put(IndexSortConfig.INDEX_SORT_ORDER_SETTING.getKey(), "asc")
            .put("index.number_of_shards", between(1, 2));
    }

    /** Creates {@code sorted} and {@code plain}, with an integer key. */
    private void createIndices() {
        createIndexPair("sorted", "plain", "integer");
    }

    /** Creates {@code sorted_<type>} and {@code plain_<type>}, with a key of that type. */
    private void createIndices(String type) {
        createIndexPair("sorted_" + type, "plain_" + type, type);
    }

    /** One index sorted on the key and one with the same mapping whose documents arrive in no order. */
    private void createIndexPair(String sorted, String plain, String keyType) {
        assertAcked(prepareCreate(sorted).setSettings(sortedOn("k")).setMapping("k", "type=" + keyType, "v", "type=integer"));
        assertAcked(
            prepareCreate(plain).setSettings(Settings.builder().put("index.number_of_shards", between(1, 2)))
                .setMapping("k", "type=" + keyType, "v", "type=integer")
        );
    }

    private void index(String index, List<Object[]> sources) {
        for (Object[] source : sources) {
            final var builder = prepareIndex(index);
            final List<Object> fields = new ArrayList<>();
            if (source[0] != null) {
                fields.add("k");
                fields.add(source[0]);
            }
            if (source[1] != null) {
                fields.add("v");
                fields.add(source[1]);
            }
            builder.setSource(fields.toArray()).get();
        }
        indicesAdmin().prepareRefresh(index).get();
    }
}
