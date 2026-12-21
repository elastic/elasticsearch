/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.FilterMergePolicy;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.Bits;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.store.InputStreamIndexInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.snapshots.blobstore.SlicedInputStream;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.node.Node;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.metrics.Sum;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.action.PrefetchMergeBlobRequest;
import org.elasticsearch.xpack.stateless.action.TransportPrefetchMergeBlobAction;
import org.elasticsearch.xpack.stateless.engine.MergedSegmentListener;
import org.elasticsearch.xpack.stateless.engine.MergedSegmentWarmer;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;
import org.junit.After;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.index.query.QueryBuilders.matchAllQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.stateless.StatelessPlugin.MERGE_BLOBS_ENABLED;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.matchesPattern;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/// A merged segment can be uploaded in a merge blob before its merge is published. The commit that publishes the merge then references
/// the files of the segment in the merge blob, instead of copying them in the BCC. The tests check that it works, for merges that are
/// published and for merges that are aborted after the upload, whatever the number of search shards is.
///
/// After each step, the tests check that the merge blobs are in the object store, that the latest BCC references them and does not
/// contain the files of the merged segments, and that the documents have the expected ids and values. The documents are read with searches
/// if the index has search shards, and from the index shard if it has none. In the latter case, the tests also check that no search node
/// is registered on the merge blobs.
///
/// Merge blobs are not uploaded in production yet, so the test does it. [TestMergeBlobUploader] stands for the uploader of the merged
/// segments, with the steps that it will have: upload the blob, register it in the commit service, and ask the search shards to prefetch
/// it. [TestMergedSegmentWarmer] stands for the release of the merge blob of an aborted merge. The merges are chosen by a [MergePlan],
/// which says how many segments each merge merges, and which merges are aborted, and when.
///
/// TODO(merge-blobs) Remove [TestMergeBlobUploader], and the release of the merge blobs in [TestMergedSegmentWarmer], once they are done
/// in production.
public class MergeBlobLifecycleIT extends AbstractStatelessPluginIntegTestCase {

    private static final Logger LOGGER = LogManager.getLogger(MergeBlobLifecycleIT.class);

    // the merge blobs that were uploaded, by blob name, with the names of the files of the merged segment
    private static final Map<String, Set<String>> UPLOADED = new ConcurrentHashMap<>();
    // the merge blobs of the merges that were aborted after their upload
    private static final Set<String> ABORTED = ConcurrentHashMap.newKeySet();
    // the merge blobs whose prefetch by the search nodes completed, and whose search nodes were released
    private static final Set<String> PREFETCHED = ConcurrentHashMap.newKeySet();
    // the names of the segments that a merge that was not aborted merged into another segment
    private static final Set<String> MERGED_AWAY = ConcurrentHashMap.newKeySet();
    // the running merges, by the name of the merge blob of their merged segment
    private static final Map<String, MergePolicy.OneMerge> MERGES_BY_BLOB_NAME = new ConcurrentHashMap<>();
    // the merges planned for the next forced merge, and by the names of their source segments, the ones that were planned
    private static final AtomicReference<MergePlan> PLANNED = new AtomicReference<>();
    private static final Map<String, PlannedMerge> PLANNED_BY_SOURCE_SEGMENT = new ConcurrentHashMap<>();

    /// When a merge is aborted, once its merge blob is uploaded: the segment of an aborted merge is discarded
    private enum AbortPoint {
        // The merge is not aborted
        NEVER,
        // The merge goes on without waiting for the search nodes to prefetch the merge blob, then it is aborted: the search nodes are
        // still registered on the merge blob when it is released, and are released from it after
        BEFORE_PREFETCH_COMPLETES,
        // The merge waits for the prefetch to complete and for the search nodes to be released from the merge blob, then it is aborted
        AFTER_PREFETCH
    }

    // the size of a merge that merges all the segments that are not merging
    private static final int ALL_SEGMENTS = -1;

    /// @param size       the number of segments that the merge merges, or [#ALL_SEGMENTS]
    /// @param abortPoint when the merge is aborted, if it is
    private record PlannedMerge(int size, AbortPoint abortPoint) {
        boolean aborted() {
            return abortPoint != AbortPoint.NEVER;
        }
    }

    /// The merge of the merged segment whose merge blob has the name, if the plan planned it
    private static PlannedMerge plannedMerge(String blobName) {
        final var merge = MERGES_BY_BLOB_NAME.get(blobName);
        return merge == null ? null : PLANNED_BY_SOURCE_SEGMENT.get(merge.segments.getFirst().info.name);
    }

    /// The merges that the next forced merge runs, and no other merge runs, as the plan is the only way a merge is selected. The segments
    /// of each merge are chosen randomly, among the ones that are not merging, with the seed.
    private record MergePlan(List<PlannedMerge> merges, long seed) {}

    @After
    public void resetStaticState() {
        UPLOADED.clear();
        ABORTED.clear();
        PREFETCHED.clear();
        MERGED_AWAY.clear();
        MERGES_BY_BLOB_NAME.clear();
        PLANNED.set(null);
        PLANNED_BY_SOURCE_SEGMENT.clear();
    }

    @Override
    protected boolean injectMergeBlobs() {
        // the merge blobs are uploaded for real in this test suite
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(MergeBlobLifecyclePlugin.class);
        return plugins;
    }

    /// The plugin that selects the merges, uploads the merge blobs of the merged segments and releases the ones of the merges that are
    /// aborted.
    public static class MergeBlobLifecyclePlugin extends TestUtils.StatelessPluginWithTrialLicense {

        private final String nodeName;

        public MergeBlobLifecyclePlugin(Settings settings) {
            super(settings);
            this.nodeName = Node.NODE_NAME_SETTING.get(settings);
        }

        @Override
        public List<ActionHandler> getActions() {
            final var actions = new ArrayList<>(super.getActions());
            // not registered in production yet, as the indexing shards do not send the requests yet
            actions.add(new ActionHandler(TransportPrefetchMergeBlobAction.TYPE, TransportPrefetchMergeBlobAction.class));
            return actions;
        }

        @Override
        protected MergePolicy getMergePolicy(EngineConfig engineConfig) {
            return new FilterMergePolicy(super.getMergePolicy(engineConfig)) {
                @Override
                public MergeSpecification findMerges(MergeTrigger mergeTrigger, SegmentInfos segmentInfos, MergeContext mergeContext) {
                    return null;
                }

                @Override
                public MergeSpecification findFullFlushMerges(MergeTrigger mergeTrigger, SegmentInfos segmentInfos, MergeContext context) {
                    return null;
                }

                @Override
                public MergeSpecification findForcedDeletesMerges(SegmentInfos segmentInfos, MergeContext mergeContext) {
                    return null;
                }

                @Override
                public MergeSpecification findForcedMerges(
                    SegmentInfos segmentInfos,
                    int maxSegmentCount,
                    Map<SegmentCommitInfo, Boolean> segmentsToMerge,
                    MergeContext mergeContext
                ) {
                    return planMerges(segmentInfos, mergeContext);
                }
            };
        }

        private static MergePolicy.MergeSpecification planMerges(SegmentInfos segmentInfos, MergePolicy.MergeContext mergeContext) {
            final var plan = PLANNED.getAndSet(null);
            if (plan == null) {
                return null;
            }
            final List<SegmentCommitInfo> candidates = segmentInfos.asList()
                .stream()
                .filter(segment -> mergeContext.getMergingSegments().contains(segment) == false)
                .toList();
            final var shuffled = new ArrayList<>(candidates);
            Collections.shuffle(shuffled, new Random(plan.seed()));
            final var specification = new MergePolicy.MergeSpecification();
            int next = 0;
            for (PlannedMerge planned : plan.merges()) {
                final int size = planned.size() == ALL_SEGMENTS ? shuffled.size() - next : planned.size();
                assert size >= 2 && next + size <= shuffled.size() : "not enough segments for " + plan + " in " + candidates;
                final var chosen = new ArrayList<>(shuffled.subList(next, next + size));
                next += size;
                chosen.sort(Comparator.comparingInt(candidates::indexOf));
                chosen.forEach(segment -> PLANNED_BY_SOURCE_SEGMENT.put(segment.info.name, planned));
                specification.add(new MergePolicy.OneMerge(chosen));
            }
            return specification.merges.isEmpty() ? null : specification;
        }

        @Override
        protected IndexWriter.IndexReaderWarmer mergedSegmentWarmer(ShardId shardId) {
            return mergeBlobsEnabled()
                ? new TestMergedSegmentWarmer(shardId, new TestMergeBlobUploader(shardId, nodeName), nodeName)
                : null;
        }
    }

    /// The warmer that aborts the merges that the plan aborts, once their merge blob is uploaded (and, if the plan says so, once the
    /// search nodes prefetched it), and that releases the merge blob of a merge that is aborted.
    private static final class TestMergedSegmentWarmer extends MergedSegmentWarmer {

        private final ShardId shardId;
        private final String nodeName;

        TestMergedSegmentWarmer(ShardId shardId, MergedSegmentListener listener, String nodeName) {
            super(shardId, listener);
            this.shardId = shardId;
            this.nodeName = nodeName;
        }

        @Override
        public void onMergeStarted(SegmentCommitInfo mergedSegment, MergePolicy.OneMerge merge) {
            super.onMergeStarted(mergedSegment, merge);
            MERGES_BY_BLOB_NAME.put(MergeBlob.blobName(mergedSegment.info.getId()), merge);
        }

        @Override
        public void warm(LeafReader reader) throws IOException {
            // MergedSegmentWarmer waits for TestMergeBlobUploader, which uploads the merge blob and, depending on the abort point,
            // waits for the search nodes to prefetch it
            super.warm(reader);
            final var blobName = MergeBlob.blobName(Lucene.segmentReader(reader).getSegmentInfo().info.getId());
            final var planned = plannedMerge(blobName);
            if (planned != null && planned.aborted()) {
                ABORTED.add(blobName);
                MERGES_BY_BLOB_NAME.get(blobName).setAborted();
            }
        }

        // TODO(merge-blobs) IndexEngine will release the merge blob of a merge that finishes without publishing its segment. This only
        // knows the merges that are aborted: the version in production must be given both booleans of OneMerge#mergeFinished, which
        // IndexEngine#mergeFinished has, and release the merge blob if the merge was not successful or if its segment was dropped, as
        // neither is always an aborted merge.
        @Override
        public void onMergeFinished(SegmentCommitInfo mergedSegment, MergePolicy.OneMerge merge) {
            try {
                super.onMergeFinished(mergedSegment, merge);
            } finally {
                MERGES_BY_BLOB_NAME.remove(MergeBlob.blobName(mergedSegment.info.getId()));
                if (merge.isAborted() == false) {
                    merge.segments.forEach(source -> MERGED_AWAY.add(source.info.name));
                }
                if (merge.isAborted()) {
                    internalCluster().getInstance(StatelessCommitService.class, nodeName)
                        .releaseUncommittedMergeBlob(shardId, mergedSegment.info.getId());
                }
            }
        }
    }

    /// Uploads the merge blob of each merged segment, then tells the commit service about it and asks the search shards to prefetch it,
    /// and completes the listener so that the merge goes on.
    private static final class TestMergeBlobUploader implements MergedSegmentListener {

        private final ShardId shardId;
        private final String nodeName;

        TestMergeBlobUploader(ShardId shardId, String nodeName) {
            this.shardId = shardId;
            this.nodeName = nodeName;
        }

        @Override
        public void onNewSegmentMerged(SegmentReader segment, BooleanSupplier isAborted, ActionListener<Void> listener) {
            final MergeBlobToUpload toUpload;
            try {
                toUpload = buildMergeBlobToUpload(segment);
            } catch (Exception e) {
                listener.onFailure(e);
                return;
            }
            // the merge thread must not write blobs
            internalCluster().getInstance(ThreadPool.class, nodeName).generic().execute(() -> upload(toUpload, listener));
        }

        /// The merge blob of a merged segment, whose files are read from the directory when the blob is uploaded
        private record MergeBlobToUpload(MergeBlobHeader header, IndexDirectory directory) {
            MergeBlob blob() {
                return header.blob();
            }
        }

        /// The merge blob of the segment: the header, then the files of the segment back to back, smallest file first
        private MergeBlobToUpload buildMergeBlobToUpload(SegmentReader segment) throws IOException {
            final var segmentInfo = segment.getSegmentInfo().info;
            final var indexDirectory = IndexDirectory.unwrapDirectory(segment.directory());
            final var files = new TreeSet<InternalFile>();
            for (String file : segmentInfo.files()) {
                files.add(new InternalFile(file, indexDirectory.fileLength(file)));
            }
            final var shard = internalCluster().getInstance(IndicesService.class, nodeName).getShardOrNull(shardId);
            final var blob = new MergeBlob(MergeBlob.blobName(segmentInfo.getId()), shard.getOperationPrimaryTerm());
            final var header = MergeBlobHeader.create(shardId, blob, List.copyOf(files), InternalFilesReplicatedRanges.EMPTY, null);
            return new MergeBlobToUpload(header, indexDirectory);
        }

        private void upload(MergeBlobToUpload toUpload, ActionListener<Void> listener) {
            final var objectStoreService = getObjectStoreService(nodeName);
            final var source = new TestMergeBlobUploadSource(shardId, toUpload.header(), toUpload.directory());
            objectStoreService.uploadMergeBlob(
                objectStoreService.getProjectBlobContainer(shardId, toUpload.blob().primaryTerm()),
                source,
                ActionListener.runAfter(ActionListener.wrap(timing -> afterUpload(toUpload, listener), listener::onFailure), source::decRef)
            );
        }

        private void afterUpload(MergeBlobToUpload toUpload, ActionListener<Void> mergeListener) {
            // completed once, whether the merge waits for the prefetch of the merge blob or not
            final var listener = ActionListener.assertOnce(mergeListener);
            final var routingTable = internalCluster().clusterService(nodeName).state().routingTable().shardRoutingTable(shardId);
            final Set<String> searchNodes = routingTable.assignedUnpromotableShards()
                .stream()
                .filter(ShardRouting::assignedToNode)
                .map(ShardRouting::currentNodeId)
                .collect(Collectors.toUnmodifiableSet());
            final var commitService = internalCluster().getInstance(StatelessCommitService.class, nodeName);
            final var reference = commitService.getSafe(shardId)
                .createBlobReference(toUpload.blob(), toUpload.header().fileLocations(), searchNodes);
            UPLOADED.put(toUpload.blob().blobName(), Set.copyOf(toUpload.header().fileLocations().keySet()));
            if (searchNodes.isEmpty()) {
                listener.onResponse(null);
                return;
            }
            final var planned = plannedMerge(toUpload.blob().blobName());
            final boolean waitForPrefetch = planned == null || planned.abortPoint() != AbortPoint.BEFORE_PREFETCH_COMPLETES;
            prefetch(routingTable, toUpload, ActionListener.running(() -> {
                // the search nodes use the merge blob again once a commit that references it is notified to them. It can be after the
                // merge was aborted and its merge blob was released, which must not matter
                reference.releaseSearchNodes(searchNodes);
                PREFETCHED.add(toUpload.blob().blobName());
                if (waitForPrefetch) {
                    listener.onResponse(null);
                }
            }));
            if (waitForPrefetch == false) {
                // the merge goes on, and is aborted, without waiting for the search nodes to prefetch the merge blob
                listener.onResponse(null);
            }
        }

        /// The prefetch is best-effort: whether it succeeded or not, the merge goes on
        private void prefetch(IndexShardRoutingTable routingTable, MergeBlobToUpload toUpload, ActionListener<Void> listener) {
            final var request = new PrefetchMergeBlobRequest(routingTable, toUpload.blob(), toUpload.header().blobLength(), null);
            internalCluster().client(nodeName)
                .execute(TransportPrefetchMergeBlobAction.TYPE, request, ActionListener.wrap(response -> listener.onResponse(null), e -> {
                    LOGGER.warn("prefetch of [" + toUpload.blob() + "] failed", e);
                    listener.onResponse(null);
                }));
        }
    }

    /// The source of a merge blob: its header, which is in memory, then the files of the merged segment, which are read from the directory
    /// when the blob is read, so the content of the blob is never in memory. The files must stay readable while the blob is uploaded,
    /// which the listener of the merged segment guarantees as it is only completed once the upload is done.
    private static final class TestMergeBlobUploadSource extends AbstractRefCounted implements BlobUploadSource {
        private static final int COPY_BUFFER_SIZE = 16 * 1024;

        private final ShardId shardId;
        private final MergeBlobHeader header;
        private final BytesReference headerBytes;
        private final IndexDirectory directory;

        TestMergeBlobUploadSource(ShardId shardId, MergeBlobHeader header, IndexDirectory directory) {
            assert header.replicatedRanges().dataSizeInBytes() == 0L : "replicated bytes are not supported";
            this.shardId = shardId;
            this.header = header;
            this.directory = directory;
            final var output = new BytesStreamOutput();
            try {
                header.writeToBlob(output);
            } catch (IOException e) {
                throw new AssertionError("writing to memory does not fail", e);
            }
            this.headerBytes = output.bytes();
            assert headerBytes.length() == header.headerSizeInBytes() : headerBytes.length() + " vs " + header.headerSizeInBytes();
        }

        @Override
        protected void closeInternal() {}

        @Override
        public ShardId shardId() {
            return shardId;
        }

        @Override
        public Blob blob() {
            return header.blob();
        }

        @Override
        public long length() {
            return header.blobLength();
        }

        /// A slice for the header, then one for each file. A file is opened when its slice is, and the slice is opened again if the stream
        /// is reset
        @Override
        public InputStream openStream() {
            return new SlicedInputStream(1 + header.files().size()) {
                @Override
                protected InputStream openSlice(int slice) throws IOException {
                    return slice == 0 ? headerBytes.streamInput() : openFile(header.files().get(slice - 1));
                }
            };
        }

        private InputStream openFile(InternalFile file) throws IOException {
            final var input = directory.openInput(file.name(), IOContext.READONCE);
            return new FilterInputStream(new InputStreamIndexInput(input, file.length())) {
                @Override
                public void close() throws IOException {
                    try {
                        super.close();
                    } finally {
                        input.close();
                    }
                }
            };
        }

        @Override
        public boolean supportsRangedStreams() {
            return false;
        }

        @Override
        public InputStream openRangedStream(long offset, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void getBytesByRange(long offset, long length, OutputStream output) throws IOException {
            if (tryIncRef() == false) {
                throw new AlreadyClosedException("the source of [" + header.blob() + "] is closed");
            }
            try {
                final long end = offset + length;
                if (offset < headerBytes.length()) {
                    final int from = Math.toIntExact(offset);
                    headerBytes.slice(from, Math.toIntExact(Math.min(end, headerBytes.length())) - from).writeTo(output);
                }
                long fileStart = header.contentOffset();
                for (InternalFile file : header.files()) {
                    final long from = Math.max(offset, fileStart);
                    final long to = Math.min(end, fileStart + file.length());
                    if (from < to) {
                        copyFile(file, from - fileStart, to - from, output);
                    }
                    fileStart += file.length();
                }
            } finally {
                decRef();
            }
        }

        private void copyFile(InternalFile file, long position, long length, OutputStream output) throws IOException {
            try (var input = directory.openInput(file.name(), IOContext.READONCE)) {
                input.seek(position);
                final byte[] buffer = new byte[Math.toIntExact(Math.min(length, COPY_BUFFER_SIZE))];
                for (long remaining = length; remaining > 0;) {
                    final int read = Math.toIntExact(Math.min(remaining, buffer.length));
                    input.readBytes(buffer, 0, read);
                    output.write(buffer, 0, read);
                    remaining -= read;
                }
            }
        }
    }

    /// Merged segments that are uploaded in merge blobs are referenced by the commits, and the searches see all the documents. Merges
    /// alternate with new segments that are not merged, so the BCCs store files and reference merge blobs, and the second merges can
    /// merge segments that were merged by the first ones, whose merge blobs then stop being referenced. The documents of the merged
    /// segments, and of the other ones, are updated and deleted, which creates generational files for these segments.
    public void testMergedSegmentsAreReferencedFromMergeBlobs() throws Exception {
        assumeTrue("merge blobs are not enabled", MERGE_BLOBS_ENABLED);
        final var shardState = startShard(Settings.EMPTY);
        final var live = new HashMap<String, Long>();

        alternateMergesAndNewSegments(shardState, live);

        // only the merge blob of the final merge is referenced
        assertThat(expectedMergeBlobs(), hasSize(1));
        assertLatestBccReferences(shardState, expectedMergeBlobs());
        assertDocuments(shardState, live);
        // TODO(merge-blobs) The other merge blobs are not released here: the BCC of the final merge can also store older commits, which
        // reference them, and a search node reports the BCCs that it uses, not the commits or the merge blobs. They are released when
        // each BCC has a single commit, see testObsoleteMergeBlobsAreReleased. Search nodes should report the merge blobs that they use.
    }

    /// Merge blobs that no commit references anymore are not retained: after a final merge of all the segments, which are merged
    /// segments for the most part, the merge blobs of the merged segments are released. Each BCC has a single commit: a BCC that stores
    /// older commits keeps the merge blobs that they reference in use as long as a search node uses the BCC.
    public void testObsoleteMergeBlobsAreReleased() throws Exception {
        assumeTrue("merge blobs are not enabled", MERGE_BLOBS_ENABLED);
        final var shardState = startShard(
            Settings.builder().put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1).build()
        );
        final var live = new HashMap<String, Long>();

        final var obsoleteMergeBlobs = alternateMergesAndNewSegments(shardState, live);

        assertThat(expectedMergeBlobs(), hasSize(1));
        assertLatestBccReferences(shardState, expectedMergeBlobs());
        assertMergeBlobsAreNotRetained(shardState, obsoleteMergeBlobs);
        assertDocuments(shardState, live);
    }

    /// A merge that is aborted once its merge blob is uploaded, before or after the search nodes prefetched it, is discarded: no commit
    /// references its merge blob, the commit service does not retain the merge blob anymore, the merges that are not aborted are
    /// published, and the searches see all the documents.
    public void testAbortedMergesAreNotPublished() throws Exception {
        assumeTrue("merge blobs are not enabled", MERGE_BLOBS_ENABLED);
        final var shardState = startShard(Settings.EMPTY);
        final var live = new HashMap<String, Long>();

        final int numMerges = randomIntBetween(1, 3);
        createSegments(shardState.index(), live, randomIntBetween(3 * numMerges, 3 * numMerges + 3));
        final var merges = randomPlannedMerges(numMerges, true);
        forceMerge(shardState.index(), merges);
        // the commit that publishes the merges that are not aborted also adds a new segment
        bulkIndex(shardState.index(), live, newIds(randomIntBetween(10, 50)));
        safeFlush(shardState.index());

        assertThat(UPLOADED.keySet(), hasSize(numMerges));
        final var aborted = Set.copyOf(ABORTED);
        assertThat(aborted, hasSize((int) merges.merges().stream().filter(PlannedMerge::aborted).count()));
        final var published = new HashSet<>(UPLOADED.keySet());
        published.removeAll(aborted);
        if (shardState.numReplicas() > 0) {
            // the search nodes responded, including for the merges that were aborted before: the merge blobs of these merges were
            // released while the search nodes were still registered on them
            assertBusy(() -> assertThat(Set.copyOf(PREFETCHED), equalTo(Set.copyOf(UPLOADED.keySet()))));
        }

        assertLatestBccReferences(shardState, published);
        assertLatestBccStoresNewFiles(shardState);
        // the BCC does not have the files of the segments of the aborted merges either, and the commit service no longer retains their
        // merge blobs
        assertBusy(() -> {
            final var retention = shardState.commitService().describeBlobRetention(shardState.shardId());
            for (String blobName : aborted) {
                assertThat(retention, not(containsString(blobName)));
            }
            for (String blobName : published) {
                assertThat(retention, containsString(blobName));
            }
        });
        assertDocuments(shardState, live);

        // the shard goes on: documents are updated, deleted and added
        changeDocuments(shardState.index(), live);
        bulkIndex(shardState.index(), live, newIds(randomIntBetween(10, 50)));
        safeFlush(shardState.index());
        assertLatestBccReferences(shardState, published);
        assertDocuments(shardState, live);
    }

    // TODO(merge-blobs) Add a test for a merge that succeeds but whose merged segment is dropped, as all its documents were deleted while
    // the merge ran: its merge blob must be released like the one of an aborted merge. The merge can be held in the warmer once its merge
    // blob is uploaded, while the test deletes all the documents of the source segments and flushes. The segment is dropped when the merge
    // goes on: the merge is not aborted, so this needs the booleans of OneMerge#mergeFinished (see TestMergedSegmentWarmer).

    private record TestShardState(String index, String indexNode, int numReplicas, ShardId shardId, StatelessCommitService commitService) {}

    /// Starts an index node and 0 to 2 search nodes, and creates an index of one shard that only refreshes when the test says so
    private TestShardState startShard(Settings extraNodeSettings) {
        final String indexNode = startMasterAndIndexNode(
            Settings.builder().put(disableIndexingDiskAndMemoryControllersNodeSettings()).put(extraNodeSettings).build()
        );
        final int numReplicas = randomIntBetween(0, 2);
        startSearchNodes(numReplicas);
        final String index = randomIdentifier();
        createIndex(
            index,
            indexSettings(1, numReplicas).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build()
        );
        ensureGreen(index);
        return new TestShardState(
            index,
            indexNode,
            numReplicas,
            findIndexShard(index).shardId(),
            internalCluster().getInstance(StatelessCommitService.class, indexNode)
        );
    }

    private static MergePlan randomPlannedMerges(int numMerges, boolean withAborts) {
        final var merges = new ArrayList<PlannedMerge>();
        // at least a merge is aborted, and maybe all of them are, before or after the search nodes prefetched their merge blob
        final var aborted = withAborts
            ? new HashSet<>(randomSubsetOf(randomIntBetween(1, numMerges), IntStream.range(0, numMerges).boxed().toList()))
            : Set.<Integer>of();
        for (int i = 0; i < numMerges; i++) {
            final var abortPoint = aborted.contains(i)
                ? randomFrom(AbortPoint.BEFORE_PREFETCH_COMPLETES, AbortPoint.AFTER_PREFETCH)
                : AbortPoint.NEVER;
            merges.add(new PlannedMerge(randomIntBetween(2, 3), abortPoint));
        }
        return new MergePlan(merges, randomLong());
    }

    /// Creates segments, then runs two rounds of merges, then a final merge. Each round of merges is followed by new segments that are not
    /// merged, so the BCCs store files and reference merge blobs. The segments of the second merges are chosen among all the segments, so
    /// they can be segments that the first merges merged. The final merge merges all the segments, and is followed by one more new
    /// segment. Documents are updated and deleted after each of the two rounds of merges, which creates generational files.
    ///
    /// @return the merge blobs that were uploaded before the final merge: none of them is referenced by the latest commit
    private Set<String> alternateMergesAndNewSegments(TestShardState shardState, Map<String, Long> live) throws Exception {
        final int numFirstMerges = randomIntBetween(1, 2);
        final int numSecondMerges = randomIntBetween(1, 2);
        createSegments(shardState.index(), live, randomIntBetween(3 * numFirstMerges, 3 * numFirstMerges + 2));
        mergeAndCreateSegments(shardState, live, randomPlannedMerges(numFirstMerges, false), 3 * numSecondMerges);
        changeDocuments(shardState.index(), live);
        assertLatestBccReferences(shardState, expectedMergeBlobs());
        assertDocuments(shardState, live);

        // new merges, which can merge the segments that the first merges merged, then segments that are not merged
        mergeAndCreateSegments(shardState, live, randomPlannedMerges(numSecondMerges, false), randomIntBetween(1, 3));
        changeDocuments(shardState.index(), live);
        assertLatestBccReferences(shardState, expectedMergeBlobs());
        assertDocuments(shardState, live);

        // a final merge of all the segments
        final var obsoleteMergeBlobs = Set.copyOf(UPLOADED.keySet());
        final var finalMerge = new MergePlan(List.of(new PlannedMerge(ALL_SEGMENTS, AbortPoint.NEVER)), randomLong());
        mergeAndCreateSegments(shardState, live, finalMerge, 1);
        return obsoleteMergeBlobs;
    }

    /// Runs the merges, which the commit of the first new segment publishes, then creates the new segments, which each have a commit.
    /// So there are BCCs that store the files of the new segments and reference the merge blobs of the merged segments.
    private void mergeAndCreateSegments(TestShardState shardState, Map<String, Long> live, MergePlan merges, int numNewSegments)
        throws Exception {
        final int numUploaded = UPLOADED.size();
        forceMerge(shardState.index(), merges);
        createSegments(shardState.index(), live, numNewSegments);
        assertThat(UPLOADED.keySet(), hasSize(numUploaded + merges.merges().size()));
        assertMergeBlobsAreInTheObjectStore(shardState, Set.copyOf(UPLOADED.keySet()));
        assertLatestBccReferences(shardState, expectedMergeBlobs());
        assertLatestBccStoresNewFiles(shardState);
        assertDocuments(shardState, live);
    }

    /// The merge blobs that the latest commit references: the ones of the merged segments that were published and that no merge merged
    private static Set<String> expectedMergeBlobs() {
        return UPLOADED.entrySet()
            .stream()
            .filter(uploaded -> ABORTED.contains(uploaded.getKey()) == false)
            .filter(uploaded -> MERGED_AWAY.contains(IndexFileNames.parseSegmentName(uploaded.getValue().iterator().next())) == false)
            .map(Map.Entry::getKey)
            .collect(Collectors.toUnmodifiableSet());
    }

    /// The commit service does not retain the merge blobs anymore, as no commit references them
    private static void assertMergeBlobsAreNotRetained(TestShardState shardState, Set<String> mergeBlobNames) throws Exception {
        assertBusy(() -> {
            final var retention = shardState.commitService().describeBlobRetention(shardState.shardId()).lines().toList();
            for (String blobName : mergeBlobNames) {
                if (expectedMergeBlobs().contains(blobName) == false) {
                    assertFalse(
                        blobName + " is still retained: " + retention,
                        retention.stream().anyMatch(line -> line.trim().startsWith("MergeBlob[") && line.contains(blobName))
                    );
                }
            }
        });
    }

    private static void forceMerge(String index, MergePlan merges) {
        PLANNED.set(merges);
        // no flush: the merged segments are published by the next commit
        assertNoFailures(safeGet(indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).setFlush(false).execute()));
        assertThat("the planned merges ran", PLANNED.get(), nullValue());
    }

    private int idCounter = 0;

    private List<String> newIds(int numDocs) {
        final var ids = new ArrayList<String>();
        for (int i = 0; i < numDocs; i++) {
            ids.add("doc-" + idCounter++);
        }
        return ids;
    }

    /// Indexes the documents, which updates the ones that already exist
    private void bulkIndex(String index, Map<String, Long> live, Collection<String> ids) {
        final var bulk = client().prepareBulk();
        final var values = new HashMap<String, Long>();
        for (String id : ids) {
            final long value = randomLongBetween(0, 1_000_000);
            values.put(id, value);
            bulk.add(client().prepareIndex(index).setId(id).setSource("value", value));
        }
        assertNoFailures(safeGet(bulk.execute()));
        live.putAll(values);
    }

    private void bulkDelete(String index, Map<String, Long> live, Collection<String> ids) {
        final var bulk = client().prepareBulk();
        for (String id : ids) {
            bulk.add(client().prepareDelete(index, id));
        }
        assertNoFailures(safeGet(bulk.execute()));
        live.keySet().removeAll(ids);
    }

    /// Creates segments, each with its own commit. The documents of the previous segments are sometimes updated and deleted before, which
    /// creates generational files for these segments, that the merges then drop for the segments that they merge.
    private void createSegments(String index, Map<String, Long> live, int numSegments) {
        for (int i = 0; i < numSegments; i++) {
            bulkIndex(index, live, newIds(randomIntBetween(20, 60)));
            if (i > 0 && randomBoolean()) {
                bulkIndex(index, live, randomSubsetOf(randomIntBetween(1, 5), live.keySet()));
                bulkDelete(index, live, randomSubsetOf(randomIntBetween(1, 5), live.keySet()));
            }
            safeFlush(index);
        }
    }

    /// Updates and deletes random documents, so some of the segments, merged or not, get generational files, and commits them
    private void changeDocuments(String index, Map<String, Long> live) {
        bulkIndex(index, live, randomSubsetOf(randomIntBetween(1, live.size() / 4 + 1), live.keySet()));
        bulkDelete(index, live, randomSubsetOf(randomIntBetween(1, live.size() / 4 + 1), live.keySet()));
        safeFlush(index);
    }

    private static void assertMergeBlobsAreInTheObjectStore(TestShardState shardState, Set<String> blobNames) throws IOException {
        final long primaryTerm = findIndexShard(shardState.index()).getOperationPrimaryTerm();
        final var container = getObjectStoreService(shardState.indexNode()).getProjectBlobContainer(shardState.shardId(), primaryTerm);
        for (String blobName : blobNames) {
            assertTrue(blobName + " is in the object store", container.blobExists(OperationPurpose.INDICES, blobName));
        }
    }

    /// The latest BCC references exactly the given merge blobs, and does not store the files of their merged segments
    private static void assertLatestBccReferences(TestShardState shardState, Set<String> mergeBlobNames) throws Exception {
        assertBusy(() -> {
            final var bcc = shardState.commitService().getLatestUploadedBcc(shardState.shardId());
            assertNotNull(bcc);
            final Set<String> referenced = bcc.lastCompoundCommit()
                .commitFiles()
                .values()
                .stream()
                .map(BlobLocation::blob)
                .filter(MergeBlob.class::isInstance)
                .map(Blob::blobName)
                .collect(Collectors.toUnmodifiableSet());
            assertThat(referenced, equalTo(mergeBlobNames));
            for (String blobName : mergeBlobNames) {
                assertThat(Sets.intersection(bcc.getAllInternalFiles(), UPLOADED.get(blobName)), empty());
            }
            if (shardState.numReplicas() == 0) {
                assertNotRetainedBySearchNodes(shardState, mergeBlobNames);
            }
        });
    }

    /// The latest BCC stores the files of a segment that is not a merged one, as well as it references merge blobs
    private static void assertLatestBccStoresNewFiles(TestShardState shardState) throws Exception {
        assertBusy(() -> {
            final var bcc = shardState.commitService().getLatestUploadedBcc(shardState.shardId());
            assertNotNull(bcc);
            final var storedFiles = bcc.getAllInternalFiles()
                .stream()
                .filter(file -> file.startsWith(IndexFileNames.SEGMENTS) == false)
                .collect(Collectors.toUnmodifiableSet());
            assertThat(storedFiles, not(empty()));
        });
    }

    /// Without search shard, no search node retains the merge blobs, whose search nodes are none or are released
    private static void assertNotRetainedBySearchNodes(TestShardState shardState, Set<String> mergeBlobNames) {
        final var retention = shardState.commitService().describeBlobRetention(shardState.shardId()).lines().toList();
        for (String blobName : mergeBlobNames) {
            // the line of the blob itself, not the ones of the BCCs that depend on it
            final var line = retention.stream()
                .filter(l -> l.trim().startsWith("MergeBlob[") && l.contains(blobName))
                .findFirst()
                .orElseThrow(() -> new AssertionError(blobName + " is not tracked: " + retention));
            assertThat(line, matchesPattern(".*searchNodes=(\\[\\]|CLOSED) .*"));
        }
    }

    /// Searches return the given documents, with their values, read from the fields and from the doc values. The searches run on the
    /// search nodes, if there are any.
    private static void safeFlush(String index) {
        assertNoFailures(safeGet(indicesAdmin().prepareFlush(index).execute()));
    }

    private static void safeRefresh(String index) {
        assertNoFailures(safeGet(indicesAdmin().prepareRefresh(index).execute()));
    }

    /// The documents are the expected ones, with their values: searches return them, on the search nodes, if there are any. Otherwise
    /// the index shard cannot be searched, so its live documents are read, and the doc values of their `value` field are summed.
    private static void assertDocuments(TestShardState shardState, Map<String, Long> expected) throws IOException {
        if (shardState.numReplicas() > 0) {
            assertSearchResults(shardState.index(), expected);
        } else {
            assertIndexShardDocuments(shardState, expected);
        }
    }

    private static void assertIndexShardDocuments(TestShardState shardState, Map<String, Long> expected) throws IOException {
        final var shard = findIndexShard(shardState.index());
        shard.refresh("test");
        try (var searcher = shard.acquireSearcher("test")) {
            long count = 0;
            long sum = 0;
            for (LeafReaderContext leaf : searcher.getIndexReader().leaves()) {
                final var reader = leaf.reader();
                final Bits liveDocs = reader.getLiveDocs();
                // a long field is stored as sorted numeric doc values
                final SortedNumericDocValues values = DocValues.getSortedNumeric(reader, "value");
                for (int doc = 0; doc < reader.maxDoc(); doc++) {
                    if (liveDocs != null && liveDocs.get(doc) == false) {
                        continue;
                    }
                    count++;
                    if (values.advanceExact(doc)) {
                        assertThat(values.docValueCount(), equalTo(1));
                        sum += values.nextValue();
                    }
                }
            }
            assertThat(count, equalTo((long) expected.size()));
            assertThat(sum, equalTo(expected.values().stream().mapToLong(Long::longValue).sum()));
        }
    }

    private static void assertSearchResults(String index, Map<String, Long> expected) {
        safeRefresh(index);
        final var response = safeGet(
            prepareSearch(index).setQuery(matchAllQuery())
                .setSize(10_000)
                .addFetchField("value")
                .addAggregation(AggregationBuilders.sum("total").field("value"))
                .execute()
        );
        try {
            final var actual = new HashMap<String, Long>();
            for (SearchHit hit : response.getHits().getHits()) {
                actual.put(hit.getId(), ((Number) hit.field("value").getValue()).longValue());
            }
            assertThat(actual, equalTo(expected));
            final Sum total = response.getAggregations().get("total");
            assertThat((long) total.value(), equalTo(expected.values().stream().mapToLong(Long::longValue).sum()));
        } finally {
            response.decRef();
        }
    }
}
