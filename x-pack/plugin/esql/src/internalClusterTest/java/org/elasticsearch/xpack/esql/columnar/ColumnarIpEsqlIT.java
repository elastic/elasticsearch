/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.columnar;

import org.apache.lucene.tests.util.LuceneTestCase.SuppressCodecs;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Random;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;

/**
 * ES|QL over an {@code ip} field the ColumNAR codec stores answers what it answers over the same documents in the
 * binary doc values older indices use: loading the values, filtering on them and aggregating them.
 */
// The production per-field codec, so the ip is a ColumNAR column. ESIntegTestCase otherwise picks a codec that bypasses it.
@SuppressCodecs("*")
public class ColumnarIpEsqlIT extends AbstractEsqlIntegTestCase {

    private static final String COLUMNAR = "columnar_ip";
    private static final String BINARY = "binary_ip";

    private static final List<String> POOL = List.of(
        "10.0.0.1",
        "10.0.0.2",
        "10.1.2.3",
        "172.16.0.9",
        "192.168.1.1",
        "192.168.1.200",
        "8.8.8.8",
        "255.255.255.255",
        "2001:db8::1",
        "2001:db8::ffff",
        "fe80::1",
        "ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe"
    );

    @Override
    protected boolean forbidPrivateIndexSettings() {
        // The baseline index is created at an older IndexVersion.
        return false;
    }

    @Override
    protected Settings.Builder setRandomIndexSettings(Random random, Settings.Builder builder) {
        return super.setRandomIndexSettings(random, builder).remove(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey());
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    public void testAgreesWithBinaryDocValues() {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final boolean singleValued = randomBoolean();
        final boolean indexed = randomBoolean();
        final String mapping = "{\"properties\":{\"@timestamp\":{\"type\":\"date\"},\"id\":{\"type\":\"keyword\"},"
            + "\"k\":{\"type\":\"keyword\"},\"ip\":{\"type\":\"ip\",\"index\":"
            + indexed
            + (singleValued ? ",\"multi_value\":false" : "")
            + "}}}";
        for (String index : List.of(COLUMNAR, BINARY)) {
            final Settings.Builder settings = Settings.builder()
                .put(IndexSettings.MODE.getKey(), mode.getName())
                .put("index.number_of_shards", between(1, 3))
                .put("index.number_of_replicas", 0);
            if (index.equals(BINARY)) {
                settings.put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_IP_FIELD));
            }
            assertAcked(prepareCreate(index).setSettings(settings).setMapping(mapping));
        }

        final int numDocs = between(1, 500);
        for (int from = 0; from < numDocs;) {
            final int to = Math.min(numDocs, from + between(1, 200));
            final BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            for (int d = from; d < to; d++) {
                final String source = source(d, singleValued);
                for (String index : List.of(COLUMNAR, BINARY)) {
                    bulk.add(prepareIndex(index).setId(Integer.toString(d)).setSource(source, XContentType.JSON));
                }
            }
            assertNoFailures(bulk.get());
            from = to;
        }
        if (randomBoolean()) {
            indicesAdmin().prepareForceMerge(COLUMNAR, BINARY).setMaxNumSegments(1).get();
            indicesAdmin().prepareRefresh(COLUMNAR, BINARY).get();
        }

        for (String ip : List.of(randomFrom(POOL), randomFrom(POOL), "9.9.9.9", "::1")) {
            assertSameResults(String.format(Locale.ROOT, """
                | WHERE ip == "%s"
                | KEEP id
                | SORT id
                | LIMIT 1000""", ip));
        }
        assertSameResults("""
            | WHERE CIDR_MATCH(ip, "10.0.0.0/8")
            | KEEP id
            | SORT id
            | LIMIT 1000""");
        assertSameResults("""
            | WHERE CIDR_MATCH(ip, "2001:db8::/32", "192.168.0.0/16")
            | KEEP id
            | SORT id
            | LIMIT 1000""");
        assertSameResults("""
            | WHERE ip >= TO_IP("10.0.0.2") AND ip < TO_IP("192.168.1.1")
            | KEEP id
            | SORT id
            | LIMIT 1000""");
        assertSameResults("""
            | WHERE ip IN ("10.0.0.1", "8.8.8.8", "9.9.9.9")
            | KEEP id
            | SORT id
            | LIMIT 1000""");
        assertSameResults("""
            | STATS c = COUNT_DISTINCT(ip), mn = MIN(ip), mx = MAX(ip) BY k
            | SORT k
            | LIMIT 100""");
        assertSameResults("""
            | STATS c = COUNT(*) BY ip
            | SORT ip
            | LIMIT 100""");
        assertSameResults("""
            | KEEP id, ip
            | SORT id
            | LIMIT 1000""");
        assertSameResults("""
            | SORT ip, id
            | KEEP id, ip
            | LIMIT 50""");
        // Documents holding only nulls have no value, so they are null here. The payload keeps no null slots, so IS NULL and
        // IS NOT NULL, which are pushed down to an exists query, agree with the older layout.
        assertSameResults("""
            | WHERE ip IS NULL
            | KEEP id
            | SORT id
            | LIMIT 1000""");
        assertSameResults("""
            | WHERE ip IS NOT NULL
            | KEEP id
            | SORT id
            | LIMIT 1000""");
        // Multi-value functions take shortcuts on blocks that say their values are sorted, so these catch a block of values in
        // array order that claims to be sorted. MV_COUNT counts no null elements.
        assertSameResults("""
            | EVAL mn = MV_MIN(ip), mx = MV_MAX(ip), sorted = MV_SORT(ip), n = MV_COUNT(ip)
            | KEEP id, mn, mx, sorted, n
            | SORT id
            | LIMIT 1000""");
        assertSameResults("""
            | EVAL mn = MV_MIN(ip), mx = MV_MAX(ip)
            | STATS cmn = COUNT_DISTINCT(mn), cmx = COUNT_DISTINCT(mx) BY k
            | SORT k
            | LIMIT 100""");
    }

    private static String source(int doc, boolean singleValued) {
        final StringBuilder source = new StringBuilder("{\"@timestamp\":\"2024-01-01T00:00:00Z\",\"id\":\"").append(
            String.format(Locale.ROOT, "%05d", doc)
        ).append("\",\"k\":\"k").append(doc % 7).append('"');
        if (rarely()) {
            return source.append('}').toString();
        }
        source.append(",\"ip\":");
        if (rarely()) {
            // Nothing but nulls: the document has no value, though the field appears in its source.
            source.append(randomFrom("null", "[null]", "[null, null]"));
        } else if (singleValued) {
            source.append('"').append(randomFrom(POOL)).append('"');
        } else {
            final int count = between(1, 4);
            final List<String> values = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                values.add(rarely() ? null : '"' + randomFrom(POOL) + '"');
            }
            source.append(values);
        }
        return source.append('}').toString();
    }

    private void assertSameResults(String query) {
        assertEquals(query, rows(BINARY, query), rows(COLUMNAR, query));
    }

    private List<List<Object>> rows(String index, String query) {
        final List<List<Object>> rows = new ArrayList<>();
        try (EsqlQueryResponse response = run("FROM " + index + "\n" + query)) {
            for (Iterator<Iterator<Object>> it = response.values(); it.hasNext();) {
                final List<Object> row = new ArrayList<>();
                it.next().forEachRemaining(row::add);
                rows.add(row);
            }
        }
        return rows;
    }
}
