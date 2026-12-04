/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.MergePolicyConfig;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.InternalSettingsPlugin;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;

import java.util.Collection;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.STATELESS_GENERATIONAL_FILES_COMPACTION_RATIO;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.not;

/// Verifies that the generational files of an older batched compound commit are copied forward only when the compaction ratio lets
/// them, that later commits reference the copy, and that the older blob is deleted once a node recovers from such a commit.
public class GenerationalFilesCompactionIT extends AbstractStatelessPluginIntegTestCase {

    /// A ratio that no blob of this test satisfies
    private static final double NEVER_COMPACT_RATIO = 1_000_000d;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        // Registers the setting that disables merges
        return CollectionUtils.appendToCopy(super.nodePlugins(), InternalSettingsPlugin.class);
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings()
            // Speed up the deletion of unreferenced blobs
            .put(StatelessClusterConsistencyService.DELAYED_CLUSTER_CONSISTENCY_INTERVAL_SETTING.getKey(), TimeValue.timeValueMillis(100));
    }

    public void testGenerationalFilesAreCompactedWhenTheRatioIsSatisfied() throws Exception {
        startMasterOnlyNode();
        final var indexNode = startIndexNode();
        final var indexName = randomIdentifier();
        createIndex(
            indexName,
            indexSettings(1, 0)
                // Only flushes create commits, and segments are never merged away
                .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                .put(IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING.getKey(), ByteSizeValue.ofGb(1L))
                .put(MergePolicyConfig.INDEX_MERGE_ENABLED, false)
                .build()
        );
        final var indexShard = findIndexShard(indexName);
        final var shardId = indexShard.shardId();
        final var primaryTerm = indexShard.getOperationPrimaryTerm();
        final var blobContainer = IndexDirectory.unwrapDirectory(indexShard.store().directory())
            .getBlobStoreCacheDirectory()
            .getBlobContainer(primaryTerm);
        updateClusterSettings(Settings.builder().put(STATELESS_GENERATIONAL_FILES_COMPACTION_RATIO.getKey(), NEVER_COMPACT_RATIO));

        // Segments _0 and _1, each stored in its own blob
        executeBulk(
            bulk -> IntStream.range(0, 100).forEach(i -> bulk.add(prepareIndex(indexName).setId(id(i)).setSource("segment", "_0")))
        );
        flush(indexName);
        executeBulk(
            bulk -> IntStream.range(100, 200).forEach(i -> bulk.add(prepareIndex(indexName).setId(id(i)).setSource("segment", "_1")))
        );
        flush(indexName);

        // Deleting a document of segment _1 soft-deletes it, which writes the first generation of its doc values files. The commit
        // only stores those, as the segment holding the tombstone is fully deleted and dropped.
        executeBulk(bulk -> bulk.add(client().prepareDelete(indexName, id(100))));
        flush(indexName);
        var commit = latestUploadedCommit(indexNode, indexShard);
        final var generationalFilesOfSegment1 = generationalFilesOfSegment(commit, "_1");
        assertThat(generationalFilesOfSegment1, not(empty()));
        assertThat(commit.internalFiles(), hasItems(generationalFilesOfSegment1.toArray(String[]::new)));
        final var blobStoringGenerationalFilesOfSegment1 = commit.primaryTermAndGeneration();
        final var blobNameStoringGenerationalFilesOfSegment1 = BccBlob.blobNameFromGeneration(
            blobStoringGenerationalFilesOfSegment1.generation()
        );

        // Deleting a document of segment _0 writes its doc values files in a new blob. That commit references the previous blob only
        // through the generational files of segment _1, but the ratio does not let them be copied forward.
        executeBulk(bulk -> bulk.add(client().prepareDelete(indexName, id(0))));
        flush(indexName);
        commit = latestUploadedCommit(indexNode, indexShard);
        assertThat(blobsReferencedThroughNonGenerationalFiles(commit), not(hasItem(blobStoringGenerationalFilesOfSegment1)));
        assertThat(commit.internalFiles(), not(hasItems(generationalFilesOfSegment1.toArray(String[]::new))));
        for (String generationalFile : generationalFilesOfSegment1) {
            assertThat(blobStoring(commit, generationalFile), equalTo(blobStoringGenerationalFilesOfSegment1));
        }

        // Once the ratio allows it, the next commit copies the generational files of segment _1 forward and references the copies,
        // while the indexing node keeps reading them from the blob that first stored them
        updateClusterSettings(Settings.builder().put(STATELESS_GENERATIONAL_FILES_COMPACTION_RATIO.getKey(), 0.0d));
        executeBulk(bulk -> bulk.add(client().prepareDelete(indexName, id(1))));
        flush(indexName);
        commit = latestUploadedCommit(indexNode, indexShard);
        final var compactedBlob = commit.primaryTermAndGeneration();
        assertThat(commit.internalFiles(), hasItems(generationalFilesOfSegment1.toArray(String[]::new)));
        final var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        for (String generationalFile : generationalFilesOfSegment1) {
            assertThat(blobStoring(commit, generationalFile), equalTo(compactedBlob));
            assertThat(
                commitService.getBlobLocation(shardId, generationalFile).getBatchedCompoundCommitTermAndGeneration(),
                equalTo(blobStoringGenerationalFilesOfSegment1)
            );
        }
        assertThat(blobContainer.listBlobs(OperationPurpose.INDICES).keySet(), hasItem(blobNameStoringGenerationalFilesOfSegment1));

        // A node recovering the shard reads the generational files from the copy, and the blob that first stored them is deleted
        // once nothing references it anymore
        internalCluster().restartNode(indexNode);
        ensureGreen(indexName);
        final var recoveredCommitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        for (String generationalFile : generationalFilesOfSegment1) {
            assertThat(
                recoveredCommitService.getBlobLocation(shardId, generationalFile).getBatchedCompoundCommitTermAndGeneration(),
                equalTo(compactedBlob)
            );
        }
        // Indexing speeds up the consistency check that precedes blob deletions
        indexDocs(indexName, 1);
        assertBusy(
            () -> assertThat(
                blobContainer.listBlobs(OperationPurpose.INDICES).keySet(),
                not(hasItem(blobNameStoringGenerationalFilesOfSegment1))
            )
        );
    }

    private static String id(int i) {
        return Integer.toString(i);
    }

    private static void executeBulk(Consumer<BulkRequestBuilder> consumer) {
        var bulkRequest = client().prepareBulk();
        consumer.accept(bulkRequest);
        assertNoFailures(bulkRequest.get());
    }

    /// Waits for the last commit of the shard to be uploaded and returns it
    private static StatelessCompoundCommit latestUploadedCommit(String indexNode, IndexShard indexShard) throws Exception {
        final var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        final long generation = indexShard.commitStats().getGeneration();
        assertBusy(() -> {
            final var latestUploadedBcc = commitService.getLatestUploadedBcc(indexShard.shardId());
            assertThat(latestUploadedBcc, not(equalTo(null)));
            assertThat(latestUploadedBcc.lastCompoundCommit().generation(), equalTo(generation));
        });
        final var commit = commitService.getLatestUploadedBcc(indexShard.shardId()).lastCompoundCommit();
        // Each flush creates one commit that is uploaded in its own blob
        assertThat(
            commit.primaryTermAndGeneration(),
            equalTo(new PrimaryTermAndGeneration(indexShard.getOperationPrimaryTerm(), generation))
        );
        return commit;
    }

    private static Set<String> generationalFilesOfSegment(StatelessCompoundCommit commit, String segmentName) {
        return commit.commitFiles()
            .keySet()
            .stream()
            .filter(fileName -> fileName.startsWith(segmentName + '_') && StatelessCompoundCommit.isGenerationalFile(fileName))
            .collect(Collectors.toUnmodifiableSet());
    }

    private static Set<PrimaryTermAndGeneration> blobsReferencedThroughNonGenerationalFiles(StatelessCompoundCommit commit) {
        return commit.commitFiles()
            .entrySet()
            .stream()
            .filter(entry -> StatelessCompoundCommit.isGenerationalFile(entry.getKey()) == false)
            .map(entry -> entry.getValue().getBatchedCompoundCommitTermAndGeneration())
            .collect(Collectors.toUnmodifiableSet());
    }

    private static PrimaryTermAndGeneration blobStoring(StatelessCompoundCommit commit, String fileName) {
        return commit.commitFiles().get(fileName).getBatchedCompoundCommitTermAndGeneration();
    }
}
