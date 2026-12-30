/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index;

import org.apache.lucene.document.Document;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LogByteSizeMergePolicy;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.tests.index.BaseMergePolicyTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.StringHelper;
import org.apache.lucene.util.Version;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.index.engine.ShuffleForcedMergePolicy;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.index.IndexSettingsTests.newIndexMeta;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class MergePolicyConfigTests extends ESTestCase {
    protected final ShardId shardId = new ShardId("index", "_na_", 1);

    public void testCompoundFileSettings() throws IOException {
        assertCompoundThreshold(Settings.EMPTY, 1.0, ByteSizeValue.ofGb(1));
        assertCompoundThreshold(build(true), 1.0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build(0.5), 0.5, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build(1.0), 1.0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build("true"), 1.0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build("True"), 1.0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build("False"), 0.0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build("false"), 0.0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build(false), 0.0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build(0), 0.0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build(0.0), 0.0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build(0.0), 0.0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build("100MB"), 1.0, ByteSizeValue.ofMb(100));
        assertCompoundThreshold(build(" 1gb"), 1.0, ByteSizeValue.ofGb(1));
        assertCompoundThreshold(build(" 1gb "), 1.0, ByteSizeValue.ofGb(1));
        assertCompoundThreshold(build("1k"), 1.0, ByteSizeValue.ofKb(1));
        assertCompoundThreshold(build("1t"), 1.0, ByteSizeValue.ofTb(1));
        assertCompoundThreshold(build(" 0"), 0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build(" 0 "), 0, ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertCompoundThreshold(build("0MB"), 1.0, ByteSizeValue.ofBytes(0));
        assertCompoundThreshold(build("0B"), 1.0, ByteSizeValue.ofBytes(0));
    }

    private void assertCompoundThreshold(Settings settings, double noCFSRatio, ByteSizeValue maxCFSSize) {
        MergePolicy mp = new MergePolicyConfig(logger, indexSettings(settings)).getMergePolicy(randomBoolean());
        assertThat(mp.getNoCFSRatio(), equalTo(noCFSRatio));
        assertThat(mp.getMaxCFSSegmentSizeMB(), equalTo(maxCFSSize.getMbFrac()));
    }

    private static IndexSettings indexSettings(Settings settings) {
        return indexSettings(settings, Settings.EMPTY);
    }

    private static IndexSettings indexSettings(Settings indexSettings, Settings nodeSettings) {
        return new IndexSettings(newIndexMeta("test", indexSettings), nodeSettings);
    }

    public void testNoMerges() {
        MergePolicyConfig mp = new MergePolicyConfig(
            logger,
            indexSettings(Settings.builder().put(MergePolicyConfig.INDEX_MERGE_ENABLED, false).build())
        );
        assertTrue(mp.getMergePolicy(randomBoolean()) instanceof NoMergePolicy);
    }

    public void testUpdateSettings() throws IOException {
        IndexSettings indexSettings = indexSettings(Settings.EMPTY);
        assertThat(indexSettings.getMergePolicy(randomBoolean()).getNoCFSRatio(), equalTo(1.0));
        assertThat(indexSettings.getMergePolicy(randomBoolean()).getMaxCFSSegmentSizeMB(), equalTo(1024d));
        indexSettings = indexSettings(build(0.9));
        assertThat((indexSettings.getMergePolicy(randomBoolean())).getNoCFSRatio(), equalTo(0.9));
        assertThat(
            indexSettings.getMergePolicy(randomBoolean()).getMaxCFSSegmentSizeMB(),
            equalTo(ByteSizeValue.ofBytes(Long.MAX_VALUE).getMbFrac())
        );
        indexSettings.updateIndexMetadata(newIndexMeta("index", build(0.1)));
        assertThat((indexSettings.getMergePolicy(randomBoolean())).getNoCFSRatio(), equalTo(0.1));
        assertThat(
            indexSettings.getMergePolicy(randomBoolean()).getMaxCFSSegmentSizeMB(),
            equalTo(ByteSizeValue.ofBytes(Long.MAX_VALUE).getMbFrac())
        );
        indexSettings.updateIndexMetadata(newIndexMeta("index", build(0.0)));
        assertThat((indexSettings.getMergePolicy(randomBoolean())).getNoCFSRatio(), equalTo(0.0));
        assertThat(
            indexSettings.getMergePolicy(randomBoolean()).getMaxCFSSegmentSizeMB(),
            equalTo(ByteSizeValue.ofBytes(Long.MAX_VALUE).getMbFrac())
        );
        indexSettings.updateIndexMetadata(newIndexMeta("index", build("true")));
        assertThat((indexSettings.getMergePolicy(randomBoolean())).getNoCFSRatio(), equalTo(1.0));
        assertThat(
            indexSettings.getMergePolicy(randomBoolean()).getMaxCFSSegmentSizeMB(),
            equalTo(ByteSizeValue.ofBytes(Long.MAX_VALUE).getMbFrac())
        );
        indexSettings.updateIndexMetadata(newIndexMeta("index", build("false")));
        assertThat((indexSettings.getMergePolicy(randomBoolean())).getNoCFSRatio(), equalTo(0.0));
        assertThat(
            indexSettings.getMergePolicy(randomBoolean()).getMaxCFSSegmentSizeMB(),
            equalTo(ByteSizeValue.ofBytes(Long.MAX_VALUE).getMbFrac())
        );
        indexSettings.updateIndexMetadata(newIndexMeta("index", build("100mb")));
        assertThat((indexSettings.getMergePolicy(randomBoolean())).getNoCFSRatio(), equalTo(1.0));
        assertThat(indexSettings.getMergePolicy(randomBoolean()).getMaxCFSSegmentSizeMB(), equalTo(100d));
        indexSettings.updateIndexMetadata(
            newIndexMeta("index", Settings.builder().put(MergePolicyConfig.INDEX_MERGE_POLICY_TYPE_SETTING.getKey(), "tiered").build())
        );
        assertThat(indexSettings.getMergePolicy(randomBoolean()), Matchers.instanceOf(TieredMergePolicy.class));
        indexSettings.updateIndexMetadata(
            newIndexMeta("index", Settings.builder().put(MergePolicyConfig.INDEX_MERGE_POLICY_TYPE_SETTING.getKey(), "time_based").build())
        );
        assertThat(indexSettings.getMergePolicy(randomBoolean()), Matchers.instanceOf(LogByteSizeMergePolicy.class));
    }

    public void testTieredMergePolicySettingsUpdate() {
        IndexSettings indexSettings = indexSettings(Settings.EMPTY);
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getForceMergeDeletesPctAllowed(),
            MergePolicyConfig.DEFAULT_EXPUNGE_DELETES_ALLOWED,
            0.0d
        );

        indexSettings.updateIndexMetadata(
            newIndexMeta(
                "index",
                Settings.builder()
                    .put(
                        MergePolicyConfig.INDEX_MERGE_POLICY_EXPUNGE_DELETES_ALLOWED_SETTING.getKey(),
                        MergePolicyConfig.DEFAULT_EXPUNGE_DELETES_ALLOWED + 1.0d
                    )
                    .build()
            )
        );
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getForceMergeDeletesPctAllowed(),
            MergePolicyConfig.DEFAULT_EXPUNGE_DELETES_ALLOWED + 1.0d,
            0.0d
        );

        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getFloorSegmentMB(),
            MergePolicyConfig.DEFAULT_FLOOR_SEGMENT.getMbFrac(),
            0
        );
        assertEquals(
            ((LogByteSizeMergePolicy) indexSettings.getMergePolicy(true)).getMinMergeMB(),
            MergePolicyConfig.DEFAULT_FLOOR_SEGMENT.getMbFrac(),
            0
        );
        indexSettings.updateIndexMetadata(
            newIndexMeta(
                "index",
                Settings.builder()
                    .put(
                        MergePolicyConfig.INDEX_MERGE_POLICY_FLOOR_SEGMENT_SETTING.getKey(),
                        ByteSizeValue.of(MergePolicyConfig.DEFAULT_FLOOR_SEGMENT.getMb() + 1, ByteSizeUnit.MB)
                    )
                    .build()
            )
        );
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getFloorSegmentMB(),
            ByteSizeValue.of(MergePolicyConfig.DEFAULT_FLOOR_SEGMENT.getMb() + 1, ByteSizeUnit.MB).getMbFrac(),
            0.001
        );
        assertEquals(
            ((LogByteSizeMergePolicy) indexSettings.getMergePolicy(true)).getMinMergeMB(),
            ByteSizeValue.of(MergePolicyConfig.DEFAULT_FLOOR_SEGMENT.getMb() + 1, ByteSizeUnit.MB).getMbFrac(),
            0.001
        );

        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getMaxMergeAtOnce(),
            MergePolicyConfig.DEFAULT_MAX_MERGE_AT_ONCE
        );
        indexSettings.updateIndexMetadata(
            newIndexMeta(
                "index",
                Settings.builder()
                    .put(
                        MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGE_AT_ONCE_SETTING.getKey(),
                        MergePolicyConfig.DEFAULT_MAX_MERGE_AT_ONCE - 1
                    )
                    .build()
            )
        );
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getMaxMergeAtOnce(),
            MergePolicyConfig.DEFAULT_MAX_MERGE_AT_ONCE - 1
        );

        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getMaxMergedSegmentMB(),
            MergePolicyConfig.DEFAULT_MAX_MERGED_SEGMENT.getMbFrac(),
            0.0001
        );
        assertEquals(
            ((LogByteSizeMergePolicy) indexSettings.getMergePolicy(true)).getMaxMergeMB(),
            MergePolicyConfig.DEFAULT_MAX_TIME_BASED_MERGED_SEGMENT.getMbFrac(),
            0.0001
        );
        indexSettings.updateIndexMetadata(
            newIndexMeta(
                "index",
                Settings.builder()
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGED_SEGMENT_SETTING.getKey(), ByteSizeValue.ofGb(8))
                    .build()
            )
        );
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getMaxMergedSegmentMB(),
            ByteSizeValue.ofGb(8).getMbFrac(),
            0.0001
        );
        assertEquals(
            ((LogByteSizeMergePolicy) indexSettings.getMergePolicy(true)).getMaxMergeMB(),
            ByteSizeValue.ofGb(8).getMbFrac(),
            0.0001
        );

        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getSegmentsPerTier(),
            MergePolicyConfig.DEFAULT_SEGMENTS_PER_TIER,
            0
        );
        indexSettings.updateIndexMetadata(
            newIndexMeta(
                "index",
                Settings.builder()
                    .put(
                        MergePolicyConfig.INDEX_MERGE_POLICY_SEGMENTS_PER_TIER_SETTING.getKey(),
                        MergePolicyConfig.DEFAULT_SEGMENTS_PER_TIER + 1
                    )
                    .build()
            )
        );
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getSegmentsPerTier(),
            MergePolicyConfig.DEFAULT_SEGMENTS_PER_TIER + 1,
            0
        );

        assertEquals(
            ((LogByteSizeMergePolicy) indexSettings.getMergePolicy(true)).getMergeFactor(),
            MergePolicyConfig.DEFAULT_MERGE_FACTOR,
            0
        );
        indexSettings.updateIndexMetadata(
            newIndexMeta(
                "index",
                Settings.builder()
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_MERGE_FACTOR_SETTING.getKey(), MergePolicyConfig.DEFAULT_MERGE_FACTOR + 1)
                    .build()
            )
        );

        assertEquals(
            ((LogByteSizeMergePolicy) indexSettings.getMergePolicy(true)).getMergeFactor(),
            MergePolicyConfig.DEFAULT_MERGE_FACTOR + 1,
            0
        );

        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getDeletesPctAllowed(),
            MergePolicyConfig.DEFAULT_DELETES_PCT_ALLOWED,
            0
        );
        indexSettings.updateIndexMetadata(
            newIndexMeta(
                "index",
                Settings.builder().put(MergePolicyConfig.INDEX_MERGE_POLICY_DELETES_PCT_ALLOWED_SETTING.getKey(), 22).build()
            )
        );
        assertEquals(((TieredMergePolicy) indexSettings.getMergePolicy(false)).getDeletesPctAllowed(), 22, 0);

        IllegalArgumentException exc = expectThrows(
            IllegalArgumentException.class,
            () -> indexSettings.updateIndexMetadata(
                newIndexMeta(
                    "index",
                    Settings.builder().put(MergePolicyConfig.INDEX_MERGE_POLICY_DELETES_PCT_ALLOWED_SETTING.getKey(), 53).build()
                )
            )
        );
        final Throwable cause = exc.getCause();
        assertThat(cause.getMessage(), containsString("must be <= 50.0"));
        indexSettings.updateIndexMetadata(newIndexMeta("index", Settings.EMPTY)); // see if defaults are restored
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getForceMergeDeletesPctAllowed(),
            MergePolicyConfig.DEFAULT_EXPUNGE_DELETES_ALLOWED,
            0.0d
        );
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getFloorSegmentMB(),
            ByteSizeValue.of(MergePolicyConfig.DEFAULT_FLOOR_SEGMENT.getMb(), ByteSizeUnit.MB).getMbFrac(),
            0.00
        );
        assertEquals(
            ((LogByteSizeMergePolicy) indexSettings.getMergePolicy(true)).getMinMergeMB(),
            ByteSizeValue.of(MergePolicyConfig.DEFAULT_FLOOR_SEGMENT.getMb(), ByteSizeUnit.MB).getMbFrac(),
            0.00
        );
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getMaxMergeAtOnce(),
            MergePolicyConfig.DEFAULT_MAX_MERGE_AT_ONCE
        );
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getMaxMergedSegmentMB(),
            MergePolicyConfig.DEFAULT_MAX_MERGED_SEGMENT.getMbFrac(),
            0.0001
        );
        assertEquals(
            ((LogByteSizeMergePolicy) indexSettings.getMergePolicy(true)).getMaxMergeMB(),
            MergePolicyConfig.DEFAULT_MAX_TIME_BASED_MERGED_SEGMENT.getMbFrac(),
            0.0001
        );
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getSegmentsPerTier(),
            MergePolicyConfig.DEFAULT_SEGMENTS_PER_TIER,
            0
        );
        assertEquals(
            ((LogByteSizeMergePolicy) indexSettings.getMergePolicy(true)).getMergeFactor(),
            MergePolicyConfig.DEFAULT_MERGE_FACTOR,
            0
        );
        assertEquals(
            ((TieredMergePolicy) indexSettings.getMergePolicy(false)).getDeletesPctAllowed(),
            MergePolicyConfig.DEFAULT_DELETES_PCT_ALLOWED,
            0
        );
    }

    public Settings build(String value) {
        return Settings.builder().put(MergePolicyConfig.INDEX_COMPOUND_FORMAT_SETTING.getKey(), value).build();
    }

    public Settings build(double value) {
        return Settings.builder().put(MergePolicyConfig.INDEX_COMPOUND_FORMAT_SETTING.getKey(), value).build();
    }

    public Settings build(int value) {
        return Settings.builder().put(MergePolicyConfig.INDEX_COMPOUND_FORMAT_SETTING.getKey(), value).build();
    }

    public Settings build(boolean value) {
        return Settings.builder().put(MergePolicyConfig.INDEX_COMPOUND_FORMAT_SETTING.getKey(), value).build();
    }

    public void testCompoundFileConfiguredByByteSize() throws IOException {
        for (boolean isTimeSeriesIndex : new boolean[] { false, true }) {
            try (Directory dir = newDirectory()) {
                // index.compound_format: 1gb, the merge will use a compound file
                MergePolicy mp = new MergePolicyConfig(logger, indexSettings(Settings.EMPTY)).getMergePolicy(isTimeSeriesIndex);
                try (IndexWriter w = new IndexWriter(dir, new IndexWriterConfig(null).setMergePolicy(mp))) {
                    w.addDocument(new Document());
                    w.flush();
                    w.addDocument(new Document());
                    w.forceMerge(1);
                }
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    LeafReader leaf = getOnlyLeafReader(reader);
                    SegmentCommitInfo sci = ((SegmentReader) leaf).getSegmentInfo();
                    assertEquals(IndexWriter.SOURCE_MERGE, sci.info.getDiagnostics().get(IndexWriter.SOURCE));
                    assertTrue(sci.info.getUseCompoundFile());
                }
            }

            // index.compound_format: 1b, the merge will not use a compound file
            try (Directory dir = newDirectory()) {
                MergePolicy mp = new MergePolicyConfig(logger, indexSettings(build("1b"))).getMergePolicy(isTimeSeriesIndex);
                try (IndexWriter w = new IndexWriter(dir, new IndexWriterConfig(null).setMergePolicy(mp))) {
                    w.addDocument(new Document());
                    w.flush();
                    w.addDocument(new Document());
                    w.forceMerge(1);
                }
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    LeafReader leaf = getOnlyLeafReader(reader);
                    SegmentCommitInfo sci = ((SegmentReader) leaf).getSegmentInfo();
                    assertEquals(IndexWriter.SOURCE_MERGE, sci.info.getDiagnostics().get(IndexWriter.SOURCE));
                    assertFalse(sci.info.getUseCompoundFile());
                }
            }
        }
    }

    public void testDefaultMaxMergedSegment() {
        var indexSettings = indexSettings(Settings.EMPTY);
        {
            TieredMergePolicy tieredPolicy = (TieredMergePolicy) new MergePolicyConfig(logger, indexSettings).getMergePolicy(false);
            assertEquals(MergePolicyConfig.DEFAULT_MAX_MERGED_SEGMENT.getMbFrac(), tieredPolicy.getMaxMergedSegmentMB(), 0.0d);
        }
        {
            LogByteSizeMergePolicy timePolicy = (LogByteSizeMergePolicy) new MergePolicyConfig(logger, indexSettings).getMergePolicy(true);
            assertEquals(MergePolicyConfig.DEFAULT_MAX_TIME_BASED_MERGED_SEGMENT.getMbFrac(), timePolicy.getMaxMergeMB(), 0.0d);
        }
    }

    public void testDefaultMaxMergedSegmentWithNodeOverrides() {
        var maxMergedSegmentSize = ByteSizeValue.ofBytes(randomLongBetween(1L, Long.MAX_VALUE));
        {
            var indexSettings = indexSettings(
                Settings.EMPTY,
                Settings.builder().put(MergePolicyConfig.DEFAULT_MAX_MERGED_SEGMENT_SETTING.getKey(), maxMergedSegmentSize).build()
            );
            TieredMergePolicy tieredPolicy = (TieredMergePolicy) new MergePolicyConfig(logger, indexSettings).getMergePolicy(false);
            assertEquals(maxMergedSegmentSize.getMbFrac(), tieredPolicy.getMaxMergedSegmentMB(), 0.0d);
        }
        {
            var indexSettings = indexSettings(
                Settings.EMPTY,
                Settings.builder()
                    .put(MergePolicyConfig.DEFAULT_MAX_TIME_BASED_MERGED_SEGMENT_SETTING.getKey(), maxMergedSegmentSize)
                    .build()
            );
            LogByteSizeMergePolicy timePolicy = (LogByteSizeMergePolicy) new MergePolicyConfig(logger, indexSettings).getMergePolicy(true);
            assertEquals(maxMergedSegmentSize.getMbFrac(), timePolicy.getMaxMergeMB(), 0.0d);
        }
    }

    public void testTimeBasedForcedDeletesMergesHonorsMaxMergeSizeAndCalibration() throws IOException {
        // 6 segments * 500 MB on disk with 20% deletes => 400 MB live each.
        SegmentInfos infos = makeSegmentInfos(
            new SegmentSpec("_0", 100, 20, 500L << 20),
            new SegmentSpec("_1", 100, 20, 500L << 20),
            new SegmentSpec("_2", 100, 20, 500L << 20),
            new SegmentSpec("_3", 100, 20, 500L << 20),
            new SegmentSpec("_4", 100, 20, 500L << 20),
            new SegmentSpec("_5", 100, 20, 500L << 20)
        );
        var context = new BaseMergePolicyTestCase.MockMergeContext(SegmentCommitInfo::getDelCount);

        IndexSettings settings = indexSettings(
            Settings.builder()
                .put(MergePolicyConfig.INDEX_MERGE_POLICY_TYPE_SETTING.getKey(), "time_based")
                .put(MergePolicyConfig.INDEX_MERGE_POLICY_MERGE_FACTOR_SETTING.getKey(), 10)
                .put(MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGED_SEGMENT_SETTING.getKey(), "900mb")
                .build()
        );
        MergePolicy rawPolicy = settings.getMergePolicy(true);
        assertThat(rawPolicy, instanceOf(LogByteSizeMergePolicy.class));
        LogByteSizeMergePolicy policy = (LogByteSizeMergePolicy) rawPolicy;

        // calibrateSizeByDeletes = true (default): 400 MB + 400 MB <= 900 MB => 3 pairs.
        assertTrue(policy.getCalibrateSizeByDeletes());
        assertMergeGroups(policy.findForcedDeletesMerges(infos, context), List.of("_0", "_1"), List.of("_2", "_3"), List.of("_4", "_5"));

        // calibrateSizeByDeletes = false: 500 MB + 500 MB > 900 MB => 6 singletons.
        policy.setCalibrateSizeByDeletes(false);
        assertMergeGroups(
            policy.findForcedDeletesMerges(infos, context),
            List.of("_0"),
            List.of("_1"),
            List.of("_2"),
            List.of("_3"),
            List.of("_4"),
            List.of("_5")
        );

        // Dynamic max_merged_segment = 1500mb: 3 * 400 MB = 1200 MB <= 1500 MB => 2 triples.
        policy.setCalibrateSizeByDeletes(true);
        settings.updateIndexMetadata(
            newIndexMeta(
                "index",
                Settings.builder()
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_TYPE_SETTING.getKey(), "time_based")
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_MERGE_FACTOR_SETTING.getKey(), 10)
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGED_SEGMENT_SETTING.getKey(), "1500mb")
                    .build()
            )
        );
        assertMergeGroups(policy.findForcedDeletesMerges(infos, context), List.of("_0", "_1", "_2"), List.of("_3", "_4", "_5"));

        // Regression control: when max_merged_segment = 3000mb, all 6 * 400 MB = 2400 MB merge into 1 OneMerge.
        settings.updateIndexMetadata(
            newIndexMeta(
                "index",
                Settings.builder()
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_TYPE_SETTING.getKey(), "time_based")
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_MERGE_FACTOR_SETTING.getKey(), 10)
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGED_SEGMENT_SETTING.getKey(), "3000mb")
                    .build()
            )
        );
        assertMergeGroups(policy.findForcedDeletesMerges(infos, context), List.of("_0", "_1", "_2", "_3", "_4", "_5"));

        // Dynamic merge_factor = 2 under generous byte/doc budgets splits into 3 pairs; verify membership via ShuffleForcedMergePolicy.
        settings.updateIndexMetadata(
            newIndexMeta(
                "index",
                Settings.builder()
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_TYPE_SETTING.getKey(), "time_based")
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_MERGE_FACTOR_SETTING.getKey(), 2)
                    .put(MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGED_SEGMENT_SETTING.getKey(), "3000mb")
                    .build()
            )
        );
        MergePolicy shuffledPolicy = new ShuffleForcedMergePolicy(settings.getMergePolicy(true));
        assertMergeGroupSets(
            shuffledPolicy.findForcedDeletesMerges(infos, context),
            Set.of("_0", "_1"),
            Set.of("_2", "_3"),
            Set.of("_4", "_5")
        );
    }

    public void testTimeBasedForcedDeletesMergesOversizedSegmentGetsSingleton() throws IOException {
        // Live sizes: [300 MB, 1500 MB, 1500 MB, 300 MB] (80% live of [375 MB, 1875 MB, 1875 MB, 375 MB]).
        SegmentInfos infos = makeSegmentInfos(
            new SegmentSpec("_0", 100, 20, 375L << 20),
            new SegmentSpec("_1", 100, 20, 1875L << 20),
            new SegmentSpec("_2", 100, 20, 1875L << 20),
            new SegmentSpec("_3", 100, 20, 375L << 20)
        );
        var context = new BaseMergePolicyTestCase.MockMergeContext(SegmentCommitInfo::getDelCount);

        IndexSettings settings = indexSettings(
            Settings.builder()
                .put(MergePolicyConfig.INDEX_MERGE_POLICY_TYPE_SETTING.getKey(), "time_based")
                .put(MergePolicyConfig.INDEX_MERGE_POLICY_MERGE_FACTOR_SETTING.getKey(), 10)
                .put(MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGED_SEGMENT_SETTING.getKey(), "1000mb")
                .build()
        );
        MergePolicy policy = settings.getMergePolicy(true);
        assertMergeGroups(policy.findForcedDeletesMerges(infos, context), List.of("_0"), List.of("_1"), List.of("_2"), List.of("_3"));
    }

    public void testTimeBasedForcedDeletesMergesMaxMergeDocsAndBoundaries() throws IOException {
        var context = new BaseMergePolicyTestCase.MockMergeContext(SegmentCommitInfo::getDelCount);

        // maxMergeDocs grouping, zero-delete boundary, oversized docs singleton, and 100% deleted segment.
        IndexSettings settings = indexSettings(
            Settings.builder()
                .put(MergePolicyConfig.INDEX_MERGE_POLICY_TYPE_SETTING.getKey(), "time_based")
                .put(MergePolicyConfig.INDEX_MERGE_POLICY_MERGE_FACTOR_SETTING.getKey(), 10)
                .put(MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGED_SEGMENT_SETTING.getKey(), "5000mb")
                .build()
        );
        LogByteSizeMergePolicy policy = (LogByteSizeMergePolicy) settings.getMergePolicy(true);
        policy.setMaxMergeDocs(100);

        // _0: 60 live docs, _1: 40 live docs (sum 100) | _2: 50 live docs (110 > 100 -> new group) |
        // _3: 0 deletes (flushes [_2]) | _4: 100% deleted (0 live docs) + _5: 120 live docs (>100 -> flushes [_4]) |
        // _6: 10 live docs (exceeds 100 when combined with _5 -> flushes [_5], starts [_6])
        SegmentInfos infos = makeSegmentInfos(
            new SegmentSpec("_0", 80, 20, 100L << 20),
            new SegmentSpec("_1", 50, 10, 100L << 20),
            new SegmentSpec("_2", 60, 10, 100L << 20),
            new SegmentSpec("_3", 50, 0, 100L << 20),
            new SegmentSpec("_4", 50, 50, 100L << 20),
            new SegmentSpec("_5", 130, 10, 100L << 20),
            new SegmentSpec("_6", 20, 10, 100L << 20)
        );
        assertMergeGroups(
            policy.findForcedDeletesMerges(infos, context),
            List.of("_0", "_1"),
            List.of("_2"),
            List.of("_4"),
            List.of("_5"),
            List.of("_6")
        );

        // Uncalibrated sizes (1L << 61) + (1L << 61) + (1L << 62) would overflow long if summed;
        // subtraction against Long.MAX_VALUE keeps [_0, _1] together and splits [_2].
        policy.setCalibrateSizeByDeletes(false);
        policy.setMaxMergeDocs(Integer.MAX_VALUE);
        policy.setMaxMergeMB(Double.MAX_VALUE);
        SegmentInfos hugeInfos = makeSegmentInfos(
            new SegmentSpec("_0", 100, 10, 1L << 61),
            new SegmentSpec("_1", 100, 10, 1L << 61),
            new SegmentSpec("_2", 100, 10, 1L << 62)
        );
        assertMergeGroups(policy.findForcedDeletesMerges(hugeInfos, context), List.of("_0", "_1"), List.of("_2"));
    }

    @SafeVarargs
    private static void assertMergeGroups(MergePolicy.MergeSpecification spec, List<String>... expectedGroups) {
        assertNotNull(spec);
        assertEquals(expectedGroups.length, spec.merges.size());
        for (int i = 0; i < expectedGroups.length; i++) {
            List<String> actual = spec.merges.get(i).segments.stream().map(sci -> sci.info.name).toList();
            assertEquals("mismatch at merge group " + i, expectedGroups[i], actual);
        }
    }

    @SafeVarargs
    private static void assertMergeGroupSets(MergePolicy.MergeSpecification spec, Set<String>... expectedGroups) {
        assertNotNull(spec);
        assertEquals(expectedGroups.length, spec.merges.size());
        for (int i = 0; i < expectedGroups.length; i++) {
            Set<String> actual = spec.merges.get(i).segments.stream().map(sci -> sci.info.name).collect(Collectors.toSet());
            assertEquals("mismatch at merge group " + i, expectedGroups[i], actual);
        }
    }

    private record SegmentSpec(String name, int maxDoc, int delCount, long sizeBytes) {}

    private static final Directory FAKE_SIZE_DIRECTORY = new FilterDirectory(new ByteBuffersDirectory()) {
        @Override
        public long fileLength(String name) {
            if (name.endsWith(".fake") == false) {
                return 0L;
            }
            return Long.parseLong(name.substring(name.lastIndexOf('_') + 1, name.indexOf('.')));
        }
    };

    private static SegmentInfos makeSegmentInfos(SegmentSpec... specs) {
        SegmentInfos infos = new SegmentInfos(Version.LATEST.major);
        for (SegmentSpec spec : specs) {
            SegmentInfo info = new SegmentInfo(
                FAKE_SIZE_DIRECTORY,
                Version.LATEST,
                Version.LATEST,
                spec.name(),
                spec.maxDoc(),
                false,
                false,
                TestUtil.getDefaultCodec(),
                Collections.emptyMap(),
                StringHelper.randomId(),
                Collections.emptyMap(),
                null
            );
            info.setFiles(Collections.singleton(spec.name() + "_" + spec.sizeBytes() + ".fake"));
            infos.add(new SegmentCommitInfo(info, spec.delCount(), 0, 0L, 0L, 0L, StringHelper.randomId()));
        }
        return infos;
    }
}
