/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.downsample;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.elasticsearch.test.ESTestCase;

import static org.elasticsearch.action.downsample.DownsampleConfig.generateDownsampleIndexName;
import static org.hamcrest.Matchers.is;

public class DonwsampleConfigTests extends ESTestCase {

    public void testGenerateDownsampleIndexName() {
        {
            String indexName = "test";
            IndexMetadata indexMeta = IndexMetadata.builder(indexName).settings(indexSettings(IndexVersion.current(), 1, 0)).build();
            assertThat(generateDownsampleIndexName("downsample-", indexMeta, new DateHistogramInterval("1h")), is("downsample-1h-test"));
        }

        {
            String downsampledIndex = "downsample-1h-test";
            IndexMetadata indexMeta = IndexMetadata.builder(downsampledIndex)
                .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_DOWNSAMPLE_ORIGIN_NAME_KEY, "test"))
                .build();
            assertThat(generateDownsampleIndexName("downsample-", indexMeta, new DateHistogramInterval("8h")), is("downsample-8h-test"));
        }

        {
            // test origin takes higher precedence than the configured source setting
            String downsampledIndex = "downsample-1h-test";
            IndexMetadata indexMeta = IndexMetadata.builder(downsampledIndex)
                .settings(
                    indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_DOWNSAMPLE_ORIGIN_NAME_KEY, "test")
                        .put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_NAME_KEY, "downsample-1s-test")
                )
                .build();
            assertThat(generateDownsampleIndexName("downsample-", indexMeta, new DateHistogramInterval("8h")), is("downsample-8h-test"));
        }
    }

    public void testIsTargetOfSource() {
        Index source = new Index("source", randomUUID());
        IndexMetadata.DownsampleTaskStatus status = randomFrom(
            IndexMetadata.DownsampleTaskStatus.STARTED,
            IndexMetadata.DownsampleTaskStatus.SUCCESS
        );

        // The target records this source
        assertTrue(DownsampleConfig.isTargetOfSource(downsampleTarget("target", status, source.getName(), source.getUUID()), source));

        // The target records a different source: another name, or the same name but another uuid (e.g. the index was recreated)
        assertFalse(DownsampleConfig.isTargetOfSource(downsampleTarget("target", status, "another-source", source.getUUID()), source));
        assertFalse(DownsampleConfig.isTargetOfSource(downsampleTarget("target", status, source.getName(), randomUUID()), source));
        assertFalse(DownsampleConfig.isTargetOfSource(downsampleTarget("target", status, "another-source", randomUUID()), source));
    }

    public void testIsTargetOfSourceWhenSourceIsNotRecorded() {
        Index source = new Index("source", randomUUID());
        IndexMetadata.DownsampleTaskStatus status = randomFrom(
            IndexMetadata.DownsampleTaskStatus.STARTED,
            IndexMetadata.DownsampleTaskStatus.SUCCESS
        );

        // We cannot tell that the target was created for this source, so we do not consider it to be of the source
        assertFalse(DownsampleConfig.isTargetOfSource(downsampleTarget("target", status, null, null), source));
        assertFalse(DownsampleConfig.isTargetOfSource(downsampleTarget("target", status, "another-source", null), source));
        assertFalse(DownsampleConfig.isTargetOfSource(downsampleTarget("target", status, null, randomUUID()), source));
    }

    public void testIsTargetOfSourceWhenTargetIsNotADownsampleIndex() {
        Index source = new Index("source", randomUUID());
        IndexMetadata plainIndex = IndexMetadata.builder("target").settings(indexSettings(IndexVersion.current(), 1, 0)).build();
        assertFalse(DownsampleConfig.isTargetOfSource(plainIndex, source));
    }

    public void testIsTargetOfSourceWhenTargetIsTheSourceItself() {
        // An index that was already downsampled, is asked to be downsampled with the same interval. The generated target name is the name
        // of the index itself, but it records the index it was downsampled from, so it is not a target of itself.
        IndexMetadata downsampledIndex = downsampleTarget(
            "downsample-5m-origin",
            IndexMetadata.DownsampleTaskStatus.SUCCESS,
            "origin",
            randomUUID()
        );
        assertFalse(DownsampleConfig.isTargetOfSource(downsampledIndex, downsampledIndex.getIndex()));
    }

    private static IndexMetadata downsampleTarget(
        String name,
        IndexMetadata.DownsampleTaskStatus status,
        String recordedSourceName,
        String recordedSourceUuid
    ) {
        Settings.Builder settings = indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_DOWNSAMPLE_STATUS_KEY, status);
        if (recordedSourceName != null) {
            settings.put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_NAME_KEY, recordedSourceName);
        }
        if (recordedSourceUuid != null) {
            settings.put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID_KEY, recordedSourceUuid);
        }
        return IndexMetadata.builder(name).settings(settings).build();
    }
}
