/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.tests.util.LuceneTestCase.SuppressCodecs;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.xcontent.XContentType;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.IntPredicate;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;

@SuppressCodecs("*")
public class ColumnarStringCompressionEsqlIT extends AbstractEsqlIntegTestCase {

    private static final String CONFIGURED = "configured";
    private static final String PLAIN = "plain";
    private static final int DOCS = 3000;

    @Override
    protected Settings.Builder setRandomIndexSettings(Random random, Settings.Builder builder) {
        return super.setRandomIndexSettings(random, builder).remove(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey());
    }

    public void testProjectionAndFilteringOverConfiguredStringFieldsMatchTheDefaults() {
        assumeTrue("requires the columnar string compression settings to be available", IndexSettings.columnarStringCompressionAvailable());
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        create(
            CONFIGURED,
            mode,
            Settings.builder()
                .put("index.columnar.string.compression.chunk_size", "4kb")
                .put("index.columnar.string.compression.level", between(1, 9))
                .build()
        );
        create(PLAIN, mode, Settings.EMPTY);
        for (int from = 0; from < DOCS; from += 500) {
            for (String index : List.of(CONFIGURED, PLAIN)) {
                final BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
                for (int id = from; id < from + 500; id++) {
                    bulk.add(prepareIndex(index).setId(Integer.toString(id)).setSource(source(id), XContentType.JSON));
                }
                assertNoFailures(bulk.get());
            }
        }

        final List<List<Object>> projected = new ArrayList<>();
        for (int id = 0; id < DOCS; id++) {
            projected.add(List.of(id, host(id)));
        }
        for (String index : List.of(CONFIGURED, PLAIN)) {
            assertThat("projection over " + index, rows("FROM " + index + " | SORT n | KEEP n, host | LIMIT " + DOCS), equalTo(projected));
            assertThat(
                "text column over " + index,
                rows("FROM " + index + " | WHERE n < 100 | SORT n | KEEP msg | LIMIT 100").size(),
                equalTo(100)
            );
            assertThat(
                "filter on a keyword over " + index,
                rows("FROM " + index + " | WHERE host == \"h03\" | STATS c = COUNT(*)"),
                equalTo(List.of(List.of(count(id -> host(id).equals("h03")))))
            );
            assertThat(
                "filter on a multi-valued keyword over " + index,
                rows("FROM " + index + " | WHERE MV_CONTAINS(tag, \"t1\") | STATS c = COUNT(*)"),
                equalTo(List.of(List.of(count(id -> tags(id).contains("t1")))))
            );
            assertThat(
                "filter on a function of a keyword over " + index,
                rows("FROM " + index + " | WHERE STARTS_WITH(host, \"unique-\") | STATS c = COUNT(*)"),
                equalTo(List.of(List.of(count(id -> host(id).startsWith("unique-")))))
            );
        }
    }

    private void create(String index, IndexMode mode, Settings configured) {
        final String mapping = """
            {"properties":{
              "@timestamp":{"type":"date"},
              "n":{"type":"integer"},
              "host":{"type":"keyword"},
              "tag":{"type":"keyword"},
              "msg":{"type":"text","index":false}
            }}""";
        assertAcked(
            prepareCreate(index).setSettings(
                Settings.builder()
                    .put(configured)
                    .put(IndexSettings.MODE.getKey(), mode.getName())
                    .put("index.number_of_shards", between(1, 2))
                    .put("index.number_of_replicas", 0)
            ).setMapping(mapping)
        );
    }

    private static String host(int id) {
        return id % 5 < 2 ? "unique-" + id + "-" + "x".repeat(40) : Strings.format("h%02d", id % 20);
    }

    private static List<String> tags(int id) {
        return id % 3 == 0 ? List.of("t0", "t1") : List.of("t" + (id % 4));
    }

    private static String source(int id) {
        final String tags = tags(id).stream().map(tag -> "\"" + tag + "\"").toList().toString();
        return "{\"@timestamp\":"
            + (1_700_000_000_000L + id)
            + ",\"n\":"
            + id
            + ",\"host\":\""
            + host(id)
            + "\",\"tag\":"
            + tags
            + ",\"msg\":\""
            + message(id)
            + "\"}";
    }

    private static String message(int id) {
        return ("m" + id + " ").repeat(1 + id % 50);
    }

    private static long count(IntPredicate predicate) {
        long count = 0;
        for (int id = 0; id < DOCS; id++) {
            if (predicate.test(id)) {
                count++;
            }
        }
        return count;
    }

    private List<List<Object>> rows(String query) {
        try (EsqlQueryResponse response = run(query)) {
            return getValuesList(response);
        }
    }
}
