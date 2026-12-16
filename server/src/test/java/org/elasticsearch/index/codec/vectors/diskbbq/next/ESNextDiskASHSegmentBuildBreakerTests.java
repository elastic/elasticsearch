/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq.next;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.TopKnnCollector;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.ash.AshProjectionMatrix;
import org.elasticsearch.index.codec.vectors.diskbbq.AshConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfFlushConfigSource;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfMergeConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.store.ShardCodecStateDirectory;
import org.elasticsearch.indices.breaker.BreakerSettings;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.search.vectors.IVFKnnSearchStrategy;
import org.elasticsearch.search.vectors.QueryTransformCache;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.elasticsearch.test.LambdaMatchers.transformedMatch;
import static org.elasticsearch.test.hamcrest.OptionalMatchers.isEmpty;
import static org.hamcrest.Matchers.arrayWithSize;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.in;

/**
 * Flushes and merges of ASH segments when the segment build circuit breaker refuses the memory of training a projection:
 * they complete, with a projection that needs no training.
 */
public class ESNextDiskASHSegmentBuildBreakerTests extends ESTestCase {

    private static final String FIELD = "f";
    private static final int DIMS = 128;
    // enough vectors for a flush to learn a projection that the shard may share: the default training factor times DIMS
    private static final int SHAREABLE_SAMPLE = IvfSegmentConfig.AshConfig.DEFAULT_FLUSH_TRAINING_FACTOR * DIMS;

    private static final String SEGMENT_BUILD_BREAKER_NAME = "segment_build";

    static CircuitBreaker segmentBuildBreaker(long limitBytes) {
        Settings settings = Settings.builder().put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false).build();
        // the breaker is defined by the DiskBBQ plugin, so tests register it the way a plugin does
        BreakerSettings breakerSettings = new BreakerSettings(
            SEGMENT_BUILD_BREAKER_NAME,
            limitBytes,
            1.0,
            CircuitBreaker.Type.MEMORY,
            CircuitBreaker.Durability.TRANSIENT
        );
        return new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            settings,
            List.of(breakerSettings),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        ).getBreaker(SEGMENT_BUILD_BREAKER_NAME);
    }

    /** A breaker with room for any training of these tests' segments. */
    private static CircuitBreaker roomyBreaker() {
        return segmentBuildBreaker(1024L * 1024 * 1024);
    }

    /** A breaker that refuses any reservation. */
    private static CircuitBreaker breakerSaysNo() {
        return segmentBuildBreaker(1);
    }

    private static IndexWriterConfig writerConfig(CircuitBreaker breaker) {
        IndexWriterConfig iwc = newIndexWriterConfig();
        iwc.setCodec(
            TestUtil.alwaysKnnVectorsFormat(
                new ESNextDiskASHVectorsFormat(
                    AshConfigResolver.fixed(IvfSegmentConfig.AshConfig.defaults()),
                    ESNextDiskASHVectorsFormat.MIN_VECTORS_PER_CLUSTER,
                    ESNextDiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                    DenseVectorFieldMapper.ElementType.FLOAT,
                    false,
                    null,
                    1,
                    null,
                    -1,
                    null,
                    IvfFlushConfigSource.empty(),
                    IvfMergeConfigResolver.useCodecDefault(),
                    false,
                    breaker
                )
            )
        );
        // a segment per commit, merged only when forced to
        iwc.setMergePolicy(newLogMergePolicy(100));
        iwc.setMaxBufferedDocs(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        iwc.setRAMBufferSizeMB(256);
        return iwc;
    }

    /** A shard's directory over {@code raw}, but will not close the wrapped directory. */
    private static Directory keepOpenDirectory(Directory raw) {
        return ShardCodecStateDirectory.wrap(new FilterDirectory(raw) {
            @Override
            public void close() {}
        });
    }

    private static void flush(IndexWriter w, int docs) throws IOException {
        for (int i = 0; i < docs; i++) {
            Document doc = new Document();
            doc.add(new KnnFloatVectorField(FIELD, VectorTestUtils.randomFloatVector(DIMS), VectorSimilarityFunction.EUCLIDEAN));
            w.addDocument(doc);
        }
        w.commit();
    }

    private static List<AshProjectionMatrix.Header> projectionHeaders(DirectoryReader reader) throws IOException {
        List<AshProjectionMatrix.Header> headers = new ArrayList<>();
        for (LeafReaderContext ctx : reader.leaves()) {
            FieldInfo fieldInfo = ctx.reader().getFieldInfos().fieldInfo(FIELD);
            headers.add(ESNextDiskASHVectorsFormatTests.ashReader(ctx.reader(), FIELD).getProjectionMatrixHeader(fieldInfo));
        }
        return headers;
    }

    private static Set<UUID> ids(List<AshProjectionMatrix.Header> headers) {
        return headers.stream().map(AshProjectionMatrix.Header::id).collect(Collectors.toSet());
    }

    private static void assertSearchable(DirectoryReader reader) throws IOException {
        int k = 10;
        for (LeafReaderContext ctx : reader.leaves()) {
            LeafReader leaf = ctx.reader();
            IVFKnnSearchStrategy strategy = new IVFKnnSearchStrategy(1.0f, k, k, null, QueryTransformCache.NONE);
            TopKnnCollector collector = new TopKnnCollector(k, Integer.MAX_VALUE, strategy);
            leaf.searchNearestVectors(
                FIELD,
                VectorTestUtils.randomFloatVector(DIMS),
                collector,
                AcceptDocs.fromLiveDocs(leaf.getLiveDocs(), leaf.maxDoc())
            );
            assertThat(collector.topDocs().scoreDocs, arrayWithSize(Math.min(k, leaf.maxDoc())));
        }
    }

    public void testFlushLearnsAProjectionWhenTheBreakerHasRoom() throws IOException {
        CircuitBreaker breaker = roomyBreaker();
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, writerConfig(breaker))) {
            flush(w, randomIntBetween(500, 1000));
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertThat(projectionHeaders(reader).get(0).kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(breaker.getTrippedCount(), equalTo(0L));
    }

    public void testFlushUsesTheSeededProjectionWhenTheBreakerRefusesTraining() throws IOException {
        CircuitBreaker breaker = breakerSaysNo();
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, writerConfig(breaker))) {
            flush(w, randomIntBetween(500, 1000));
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertThat(projectionHeaders(reader).get(0).kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
                assertSearchable(reader);
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(breaker.getTrippedCount(), greaterThan(0L));
    }

    public void testFlushKeepsTheShardsProjectionWhenTheBreakerRefusesToCheckItOrTrainAnother() throws IOException {
        try (Directory raw = newDirectory()) {
            Directory dir = keepOpenDirectory(raw);
            UUID shared;
            try (IndexWriter w = new IndexWriter(dir, writerConfig(roomyBreaker()))) {
                flush(w, SHAREABLE_SAMPLE + randomIntBetween(0, 500));
                try (DirectoryReader reader = DirectoryReader.open(w)) {
                    AshProjectionMatrix.Header header = projectionHeaders(reader).get(0);
                    assertThat(header.kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
                    shared = header.id();
                }
            }

            CircuitBreaker breaker = breakerSaysNo();
            try (IndexWriter w = new IndexWriter(dir, writerConfig(breaker))) {
                flush(w, randomIntBetween(500, 1000));
                try (DirectoryReader reader = DirectoryReader.open(w)) {
                    List<AshProjectionMatrix.Header> headers = projectionHeaders(reader);
                    assertThat(headers, hasSize(2));
                    assertThat("the flush keeps the shard's projection", headers.get(1).id(), equalTo(shared));
                    assertSearchable(reader);
                }
            }
            assertThat(breaker.getUsed(), equalTo(0L));
            assertThat(breaker.getTrippedCount(), greaterThan(0L));
        }
    }

    public void testMergeKeepsAnInputProjectionWhenTheBreakerRefusesTraining() throws IOException {
        try (Directory raw = newDirectory()) {
            Directory dir = keepOpenDirectory(raw);
            Set<UUID> inputs;
            try (IndexWriter w = new IndexWriter(dir, writerConfig(roomyBreaker()))) {
                flush(w, SHAREABLE_SAMPLE + randomIntBetween(0, 500));
                flush(w, SHAREABLE_SAMPLE + randomIntBetween(0, 500));
                try (DirectoryReader reader = DirectoryReader.open(w)) {
                    List<AshProjectionMatrix.Header> headers = projectionHeaders(reader);
                    assertThat(headers, hasSize(2));
                    assertThat(
                        headers,
                        everyItem(transformedMatch(AshProjectionMatrix.Header::kind, equalTo(AshProjectionMatrix.Kind.LEARNED)))
                    );
                    inputs = ids(headers);
                }
            }

            CircuitBreaker breaker = breakerSaysNo();
            try (IndexWriter w = new IndexWriter(dir, writerConfig(breaker))) {
                w.forceMerge(1);
                try (DirectoryReader reader = DirectoryReader.open(w)) {
                    List<AshProjectionMatrix.Header> headers = projectionHeaders(reader);
                    assertThat(headers, hasSize(1));
                    assertThat(headers.get(0).kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
                    assertThat("the merge keeps an input's projection", headers.get(0).id(), in(inputs));
                    assertSearchable(reader);
                }
            }
            assertThat(breaker.getUsed(), equalTo(0L));
            assertThat(breaker.getTrippedCount(), greaterThan(0L));
        }
    }

    public void testMergeWithoutAnyProjectionToKeepUsesTheSeededProjection() throws IOException {
        // The inputs are small enough to be flat, so they have no projection to keep, and the merge of both is not.
        // The flat threshold is 3 vectors per cluster, of the smallest cluster size.
        int flatVectors = 3 * ESNextDiskASHVectorsFormat.MIN_VECTORS_PER_CLUSTER;
        int perInput = flatVectors / 2 + 4;
        try (Directory raw = newDirectory()) {
            Directory dir = keepOpenDirectory(raw);
            try (IndexWriter w = new IndexWriter(dir, writerConfig(roomyBreaker()))) {
                flush(w, perInput);
                flush(w, perInput);
            }

            CircuitBreaker breaker = breakerSaysNo();
            try (IndexWriter w = new IndexWriter(dir, writerConfig(breaker))) {
                w.forceMerge(1);
                try (DirectoryReader reader = DirectoryReader.open(w)) {
                    List<AshProjectionMatrix.Header> headers = projectionHeaders(reader);
                    assertThat(headers, hasSize(1));
                    assertThat(headers.get(0).kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
                    assertSearchable(reader);
                }
            }
            assertThat(breaker.getUsed(), equalTo(0L));
            assertThat(breaker.getTrippedCount(), greaterThan(0L));
        }
    }

    /** Flushes summing their samples hold them on the breaker until a merge learns the shard's W from their sum. */
    public void testMergeReleasesTheSumItLearnsFrom() throws IOException {
        CircuitBreaker breaker = roomyBreaker();
        try (Directory raw = newDirectory()) {
            Directory dir = keepOpenDirectory(raw);
            try (IndexWriter w = new IndexWriter(dir, writerConfig(breaker))) {
                // each learns its own W, but from too few vectors to share it, so their sum completes the sample
                flush(w, SHAREABLE_SAMPLE / 2 + randomIntBetween(1, 100));
                assertThat("the sum so far", breaker.getUsed(), greaterThan(0L));
                flush(w, SHAREABLE_SAMPLE / 2 + randomIntBetween(1, 100));
                assertThat("the pending sum", breaker.getUsed(), greaterThan(0L));
                w.forceMerge(1);
                assertThat(breaker.getUsed(), equalTo(0L));
            }
        }
        assertThat(breaker.getTrippedCount(), equalTo(0L));
    }

    /**
     * Once the breaker refuses a field's sum, its flushes train without one, reserving nothing, until the shard goes
     * inactive, after which a flush starts a new sum.
     */
    public void testRefusedSumIsNotRetriedUntilTheTransientStateIsReleased() throws IOException {
        long limit = 256L * 1024 * 1024;
        CircuitBreaker breaker = segmentBuildBreaker(limit);
        // more than half the breaker used by others, so the sum is refused but the flushes' training fits
        long others = limit / 2 + 1;
        breaker.addEstimateBytesAndMaybeBreak(others, "others");
        ShardCodecStateDirectory dir = (ShardCodecStateDirectory) ShardCodecStateDirectory.wrap(newDirectory());
        try (IndexWriter w = new IndexWriter(dir, writerConfig(breaker))) {
            AshProjectionRegistry registry = AshProjectionRegistry.of(dir);
            int nDims = IvfSegmentConfig.AshConfig.defaults().projectedDims(DIMS);
            for (int i = 0; i < randomIntBetween(1, 3); i++) {
                flush(w, SHAREABLE_SAMPLE / 4 + randomIntBetween(1, 100));
                assertThat("the sum is refused", breaker.getUsed(), equalTo(others));
                assertThat(registry.accumulator(FIELD, DIMS, nDims, SHAREABLE_SAMPLE, breaker), isEmpty());
            }
            breaker.addWithoutBreaking(-others);
            dir.releaseTransientState();
            flush(w, SHAREABLE_SAMPLE / 4 + randomIntBetween(1, 100));
            assertThat("a new sum", breaker.getUsed(), greaterThan(0L));
        } finally {
            dir.close();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(breaker.getTrippedCount(), equalTo(0L));
    }

    /**
     * The sum a shard's flushes hold on the breaker is released when the shard goes inactive, after which a flush starts a
     * new one, and when its directory closes.
     */
    public void testReleasingTheShardsTransientStateReleasesTheSum() throws IOException {
        CircuitBreaker breaker = roomyBreaker();
        ShardCodecStateDirectory dir = (ShardCodecStateDirectory) ShardCodecStateDirectory.wrap(newDirectory());
        try (IndexWriter w = new IndexWriter(dir, writerConfig(breaker))) {
            flush(w, SHAREABLE_SAMPLE / 2 + randomIntBetween(1, 100));
            assertThat("the sum so far", breaker.getUsed(), greaterThan(0L));
            if (randomBoolean()) {
                dir.releaseTransientState();
                assertThat("released on going inactive", breaker.getUsed(), equalTo(0L));
                flush(w, SHAREABLE_SAMPLE / 2 + randomIntBetween(1, 100));
                assertThat("a new sum", breaker.getUsed(), greaterThan(0L));
            }
        } finally {
            dir.close();
        }
        assertThat("released on close", breaker.getUsed(), equalTo(0L));
    }
}
