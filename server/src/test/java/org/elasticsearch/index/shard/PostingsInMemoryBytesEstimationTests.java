/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.shard;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentReader;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.MergePolicyConfig;
import org.elasticsearch.index.codec.TrackingPostingsInMemoryBytesCodec;
import org.elasticsearch.index.codec.estimator.PostingsReaderHeapEstimator;
import org.elasticsearch.index.engine.Engine;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

public class PostingsInMemoryBytesEstimationTests extends IndexShardTestCase {

    @Override
    protected Settings nodeSettings() {
        return Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
    }

    public void testShardFieldStatsIncludeTrackedTermBytesAndReaderOverhead() throws IOException {
        Settings settings = Settings.builder()
            .put(MergePolicyConfig.INDEX_MERGE_ENABLED, false)
            .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
            .build();
        IndexShard shard = newShard(true, settings);
        try {
            recoverShardFromStore(shard);
            int numSegments = randomIntBetween(1, 3);
            for (int segment = 0; segment < numSegments; segment++) {
                for (int doc = 0; doc < randomIntBetween(1, 10); doc++) {
                    indexDoc(shard, "_doc", segment + "_" + doc, """
                        {
                            "f1": "foo",
                            "f2": "bar"
                        }
                        """);
                }
                shard.refresh("test");
            }
            ShardFieldStats stats = shard.getShardFieldStats();
            assertThat(stats.numSegments(), equalTo(numSegments));
            assertPostingsInMemoryBytes(shard, stats);
        } finally {
            closeShards(shard);
        }
    }

    private static void assertPostingsInMemoryBytes(IndexShard shard, ShardFieldStats stats) throws IOException {
        long trackedTermBytes = 0;
        long estimatedBytes = 0;
        try (Engine.Searcher searcher = shard.acquireSearcher("test")) {
            for (LeafReaderContext leaf : searcher.getLeafContexts()) {
                SegmentReader segmentReader = Lucene.segmentReader(leaf.reader());
                String tracked = segmentReader.getSegmentInfo().info.getAttribute(
                    TrackingPostingsInMemoryBytesCodec.IN_MEMORY_POSTINGS_BYTES_KEY
                );
                assertNotNull("a stateless engine writes every segment with the tracking codec", tracked);
                trackedTermBytes += Long.parseLong(tracked);
                estimatedBytes += PostingsReaderHeapEstimator.estimateBytes(segmentReader);
            }
        }
        assertThat(trackedTermBytes, greaterThan(0L));
        assertThat(estimatedBytes, greaterThan(trackedTermBytes));
        assertThat(stats.postingsInMemoryBytes(), equalTo(estimatedBytes));
    }
}
