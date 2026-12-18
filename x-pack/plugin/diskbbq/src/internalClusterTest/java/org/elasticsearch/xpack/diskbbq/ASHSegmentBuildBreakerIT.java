/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.diskbbq;

import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorSimilarity;
import org.elasticsearch.index.mapper.vectors.DenseVectorMappingBuilder;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.junit.Before;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.license.DiskBBQLicensingIT.enableLicensing;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Flushes of ASH segments reserve their projection training memory on the {@code segment_build} circuit breaker. A flush the
 * breaker refuses must still complete, with a projection that needs no training, and must leave nothing reserved.
 */
@LuceneTestCase.SuppressCodecs("*")
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class ASHSegmentBuildBreakerIT extends ESIntegTestCase {

    private static final String INDEX = "ash-segment-build-breaker";
    private static final String FIELD = "vector";
    // above 511 dimensions ASH reduces the dimensionality, which is the path that trains a projection
    private static final int DIMS = 1024;
    // a segment needs at least twice the reduced dimensionality (512 here) of vectors for ASH to learn a projection
    private static final int DOCS = 1200;

    private static final String LIMIT_SETTING = "breaker." + DiskBBQPlugin.SEGMENT_BUILD_CIRCUIT_BREAKER_NAME + ".limit";

    @Before
    public void requireAsh() {
        assumeTrue("ash requires its feature flag", DenseVectorFieldMapper.BBQIVFIndexOptions.ASH_QUANTIZATION_FEATURE_FLAG.isEnabled());
    }

    @Before
    public void resetLicensing() {
        enableLicensing();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(LocalStateDiskBBQ.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put("indices.breaker.total.use_real_memory", false)
            .build();
    }

    public void testFlushWithRoomInTheBreakerTrainsWithoutTripping() throws Exception {
        createIndex();
        indexAndFlush();

        assertThat(segmentBuildStats().getTrippedCount(), equalTo(0L));
        assertSearchable();
        // the flush learned its own W and started the shard's sum, which stays reserved until the shard's store closes
        assertAcked(indicesAdmin().prepareDelete(INDEX));
        assertBusy(() -> assertThat(segmentBuildStats().getEstimated(), equalTo(0L)));
    }

    public void testFlushThatTheBreakerRefusesCompletesAndReleasesItsReservation() throws Exception {
        assertAcked(
            clusterAdmin().prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .setPersistentSettings(Settings.builder().put(LIMIT_SETTING, "1b"))
        );
        createIndex();
        indexAndFlush();

        CircuitBreakerStats stats = segmentBuildStats();
        assertThat(stats.getTrippedCount(), greaterThan(0L));
        assertThat(stats.getEstimated(), equalTo(0L));
        assertSearchable();
    }

    private void createIndex() throws IOException {
        XContentBuilder mapping = XContentFactory.jsonBuilder().startObject().startObject("properties").startObject(FIELD);
        new DenseVectorMappingBuilder().dims(DIMS)
            .index(true)
            .similarity(VectorSimilarity.DOT_PRODUCT)
            .indexOptions(Map.of("type", "bbq_disk", "quantization_type", "ash"))
            .build(mapping);
        mapping.endObject().endObject().endObject();
        assertAcked(
            prepareCreate(INDEX).setSettings(
                indexSettings(1, 0).put("index.shard.check_on_startup", "false")
                    .put("index.refresh_interval", "-1")
                    .put("index.dense_vector.experimental_features", true)
            ).setMapping(mapping)
        );
        ensureGreen(INDEX);
    }

    private void indexAndFlush() {
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < DOCS; i++) {
            bulk.add(prepareIndex(INDEX).setId(Integer.toString(i)).setSource(FIELD, VectorTestUtils.randomNormalizedFloatVector(DIMS)));
        }
        BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        assertNoFailures(indicesAdmin().prepareFlush(INDEX).setForce(true).get());
        assertNoFailures(indicesAdmin().prepareRefresh(INDEX).get());
    }

    private static void assertSearchable() {
        float[] query = VectorTestUtils.randomNormalizedFloatVector(DIMS);
        assertResponse(
            prepareSearch(INDEX).setKnnSearch(List.of(new KnnSearchBuilder(FIELD, query, 10, 100, 100f, null, null))).setSize(10),
            response -> assertHitCount(response, 10L)
        );
    }

    private static CircuitBreakerStats segmentBuildStats() {
        AllCircuitBreakerStats all = clusterAdmin().prepareNodesStats().setBreaker(true).get().getNodes().get(0).getBreaker();
        CircuitBreakerStats stats = all.getStats(DiskBBQPlugin.SEGMENT_BUILD_CIRCUIT_BREAKER_NAME);
        assertThat("segment_build breaker is registered", stats, notNullValue());
        return stats;
    }
}
