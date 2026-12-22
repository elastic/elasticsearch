/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefIterator;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.single.shard.SingleShardRequest;
import org.elasticsearch.action.support.single.shard.TransportSingleShardAction;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.OperationRouting;
import org.elasticsearch.cluster.routing.ShardIterator;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexNumericFieldData;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.fielddata.SortedNumericLongValues;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.lucene.queries.BinaryDocValuesQueries;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.LeakTracker;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.ShardRefresher;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;
import org.elasticsearch.xpack.esql.streaming.StreamWriteNotifier;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.METADATA_SEQ;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_OFFSET_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SIZE_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_TRANSPORT_VERSION_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TOTAL_PAGES;

/**
 * Reads a batch of pages of a stored result straight from the shard holding it. The pages are returned as they were stored and are
 * decoded by the caller. Their bytes are charged to the request breaker until the response is released. Stateless clusters read from the
 * indexing shard, others from any copy.
 * <p>
 * The stream index is not refreshed while a stream runs, so the pages of a running stream are not visible to a search. When a read
 * finds no page and the result has not ended, a request that allows it refreshes the shard and reads again. If that read is still
 * empty, a request with a wait timeout waits for a write of the stream and refreshes again, see {@link WaitingPageReader}.
 * <p>
 * A page read must follow a consistent (realtime) read of the stream metadata, see
 * {@code SystemIndexStreamReader#getStreamMetadata}. Without it a read cannot tell a missing stream, a running stream and a finished
 * stream apart, as all of them look like a read without pages.
 */
public class TransportReadStreamPagesAction extends TransportSingleShardAction<
    TransportReadStreamPagesAction.Request,
    TransportReadStreamPagesAction.Response> {

    public static final String NAME = "indices:data/read/esql/stream/pages";
    public static final ActionType<Response> TYPE = new ActionType<>(NAME);

    static final String BREAKER_LABEL = "esql_stored_result_pages";

    private final IndicesService indicesService;
    private final CircuitBreaker breaker;
    private final boolean stateless;
    private final WaitingPageReader waitingReader;

    @Inject
    public TransportReadStreamPagesAction(
        ClusterService clusterService,
        TransportService transportService,
        IndicesService indicesService,
        CircuitBreakerService circuitBreakerService,
        ThreadPool threadPool,
        ActionFilters actionFilters,
        ProjectResolver projectResolver,
        IndexNameExpressionResolver indexNameExpressionResolver,
        StreamWriteNotifier notifier,
        ShardRefresher refresher
    ) {
        super(
            NAME,
            threadPool,
            clusterService,
            transportService,
            actionFilters,
            projectResolver,
            indexNameExpressionResolver,
            Request::new,
            threadPool.executor(ThreadPool.Names.GET)
        );
        this.indicesService = indicesService;
        this.breaker = circuitBreakerService.getBreaker(CircuitBreaker.REQUEST);
        this.stateless = DiscoveryNode.isStateless(clusterService.getSettings());
        this.waitingReader = new WaitingPageReader(
            threadPool,
            notifier,
            refresher,
            threadPool.executor(ThreadPool.Names.GET),
            WaitingPageReader.MAX_WAITING_READS
        );
    }

    @Override
    protected Writeable.Reader<Response> getResponseReader() {
        return in -> new Response(in, breaker);
    }

    @Override
    protected void doExecute(Task task, Request request, ActionListener<Response> listener) {
        super.doExecute(task, request, failOnTrip(listener));
    }

    /**
     * Fails with the breaker trip of a response read on this node, rather than reading the same pages from another copy.
     */
    static ActionListener<Response> failOnTrip(ActionListener<Response> listener) {
        return listener.delegateFailureAndWrap((l, response) -> {
            if (response.tripped != null) {
                l.onFailure(response.tripped);
            } else {
                l.onResponse(response);
            }
        });
    }

    @Override
    protected boolean resolveIndex(Request request) {
        return false;
    }

    @Override
    protected ShardIterator shards(ProjectState project, InternalRequest request) {
        String streamId = request.request().streamId;
        // the pages of a result are routed by its id
        int shard = OperationRouting.shardId(project.metadata(), request.concreteIndex(), streamId, streamId).id();
        if (stateless) {
            // the indexing shard: search shards only see pages once they are uploaded
            return project.routingTable().shardRoutingTable(request.concreteIndex(), shard).primaryShardIt();
        }
        // any copy holds the acknowledged pages; stick to one copy per result. The prefix keeps an id starting with '_' from
        // being read as a named preference.
        return clusterService.operationRouting().getShards(project, request.concreteIndex(), shard, "result:" + streamId);
    }

    @Override
    protected void asyncShardOperation(Task task, Request request, ShardId shardId, ActionListener<Response> listener) {
        IndexShard shard = indicesService.indexServiceSafe(shardId.getIndex()).getShard(shardId.id());
        waitingReader.read(
            (CancellableTask) task,
            shardId,
            request.streamId,
            request.waitTimeout,
            request.refreshIfEmpty,
            () -> shard.state() == IndexShardState.CLOSED,
            () -> shardOperation(request, shardId),
            listener
        );
    }

    /**
     * Reads the pages from {@code fromSeq} on while they are stored and within {@code maxRows} and {@code maxBytes}.
     * The first page is read whatever its size. A page that trips the breaker fails the read.
     * The response tells whether the result ends with the last page read, or before it if there is none.
     */
    @Override
    protected Response shardOperation(Request request, ShardId shardId) throws IOException {
        IndexService indexService = indicesService.indexServiceSafe(shardId.getIndex());
        IndexShard shard = indexService.getShard(shardId.id());
        try (Engine.Searcher searcher = shard.acquireSearcher("esql_stream_results")) {
            SearchExecutionContext context = indexService.newSearchExecutionContext(
                shardId.id(),
                0,
                searcher,
                () -> 0L,
                null,
                Map.of(),
                null,
                null
            );
            PageDocumentReader reader = new PageDocumentReader(context);
            List<Run> runs = runs(searcher, context, request.streamId);
            int fromSeq = request.fromRow >= 0 ? seqForRow(reader, runs, request.fromRow) : request.fromSeq;
            List<PageDocumentLocation> locations = consecutive(findPages(reader, runs, fromSeq, fromSeq + request.maxRows - 1), fromSeq);
            if (locations.isEmpty()) {
                return new Response(List.of(), endsBefore(searcher, context, reader, runs, fromSeq), () -> {});
            }
            return readPages(searcher, context, reader, runs, locations, request);
        }
    }

    private static List<PageDocumentLocation> consecutive(List<PageDocumentLocation> locations, int fromSeq) {
        int count = 0;
        while (count < locations.size() && locations.get(count).seq == fromSeq + count) {
            count++;
        }
        return locations.subList(0, count);
    }

    /**
     * The documents of a result in each leaf. The index is sorted by result and page, so in a leaf they are one run of
     * documents in page order, the metadata document first. The run is found by bisecting the column of result ids, and a
     * position inside it with the skippers of the page fields.
     */
    private record Run(LeafReaderContext leaf, int from, int to) {}

    private static List<Run> runs(Engine.Searcher searcher, SearchExecutionContext context, String streamId) throws IOException {
        // built from the doc values format rather than the field type, which refuses doc-values-only queries when expensive
        // queries are disabled
        KeywordFieldMapper.KeywordFieldType idField = (KeywordFieldMapper.KeywordFieldType) context.getFieldType(STREAM_ID_FIELD);
        Query query = BinaryDocValuesQueries.forFormat(idField.binaryFormat()).term(STREAM_ID_FIELD, new BytesRef(streamId));
        Weight weight = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1f);
        List<Run> runs = new ArrayList<>();
        for (LeafReaderContext leaf : searcher.getLeafContexts()) {
            Scorer scorer = weight.scorer(leaf);
            if (scorer == null) {
                continue;
            }
            DocIdSetIterator it = scorer.iterator();
            int from = it.nextDoc();
            if (from == DocIdSetIterator.NO_MORE_DOCS) {
                continue;
            }
            int to = it.docIDRunEnd();
            while (it.advance(to) == to) {
                to = it.docIDRunEnd();
            }
            runs.add(new Run(leaf, from, to));
        }
        return runs;
    }

    /**
     * The first document of {@code run} from {@code from} on whose value of {@code field} is above {@code bound}, or the end of the
     * run. The value must not decrease along the run; the skipper of the field skips the blocks at or below {@code bound}.
     */
    private static int firstAbove(IndexNumericFieldData field, Run run, int from, long bound) throws IOException {
        SortedNumericLongValues values = field.load(run.leaf).getLongValues();
        DocValuesSkipper skipper = run.leaf.reader().getDocValuesSkipper(field.getFieldName());
        int doc = from;
        while (doc < run.to) {
            int blockEnd = run.to;
            if (skipper != null) {
                if (skipper.maxDocID(0) < doc) {
                    skipper.advance(doc);
                }
                if (skipper.minDocID(0) > doc) {
                    // every document of a run has a value
                    throw new IllegalStateException("page document [" + doc + "] is missing a value");
                }
                int skipTo = doc;
                for (int level = skipper.numLevels() - 1; level >= 0; level--) {
                    if (skipper.minDocID(level) <= doc && skipper.maxValue(level) <= bound) {
                        skipTo = skipper.maxDocID(level) + 1;
                        break;
                    }
                }
                if (skipTo > doc) {
                    doc = skipTo;
                    continue;
                }
                blockEnd = Math.min(run.to, skipper.maxDocID(0) + 1);
            }
            for (; doc < blockEnd; doc++) {
                if (value(values, doc) > bound) {
                    return doc;
                }
            }
        }
        return run.to;
    }

    /**
     * The live documents of the pages from {@code fromSeq} to {@code toSeq}, in page order, without their content.
     */
    private static List<PageDocumentLocation> findPages(PageDocumentReader reader, List<Run> runs, int fromSeq, int toSeq)
        throws IOException {
        List<PageDocumentLocation> locations = new ArrayList<>();
        for (Run run : runs) {
            Bits live = run.leaf.reader().getLiveDocs();
            SortedNumericLongValues seqValues = reader.seq.load(run.leaf).getLongValues();
            for (int doc = firstAbove(reader.seq, run, run.from, fromSeq - 1L); doc < run.to; doc++) {
                long seq = value(seqValues, doc);
                if (seq > toSeq) {
                    break;
                }
                if (live == null || live.get(doc)) {
                    locations.add(new PageDocumentLocation((int) seq, run.leaf.ord, doc));
                }
            }
        }
        locations.sort(Comparator.comparingInt(PageDocumentLocation::seq));
        return locations;
    }

    /**
     * Whether the result ended before page {@code fromSeq}: its metadata document says the query is done, with at most
     * {@code fromSeq} pages when it says how many, or without page {@code fromSeq} when it does not. The pages are indexed before
     * the final status, on the same shard, so a reader that sees the end sees every page before it.
     */
    private static boolean endsBefore(
        Engine.Searcher searcher,
        SearchExecutionContext context,
        PageDocumentReader reader,
        List<Run> runs,
        int fromSeq
    ) throws IOException {
        List<PageDocumentLocation> locations = findPages(reader, runs, METADATA_SEQ, METADATA_SEQ);
        if (locations.isEmpty()) {
            return false;
        }
        PageDocumentLocation metadata = locations.getFirst();
        LeafReaderContext leaf = searcher.getLeafContexts().get(metadata.leafOrd);
        SortableBinaryDocValues status = context.getForField(context.getFieldType(STREAM_STATUS), MappedFieldType.FielddataOperation.SEARCH)
            .load(leaf)
            .getBytesValues();
        if (status.advanceExact(metadata.docId) == false
            || StreamMetadata.Status.valueOf(status.nextValue().utf8ToString()) == StreamMetadata.Status.RUNNING) {
            return false;
        }
        SortedNumericLongValues totalPages = PageDocumentReader.numeric(context, STREAM_TOTAL_PAGES).load(leaf).getLongValues();
        if (totalPages.advanceExact(metadata.docId) == false) {
            return findPages(reader, runs, fromSeq, fromSeq).isEmpty();
        }
        return fromSeq >= totalPages.nextValue();
    }

    private Response readPages(
        Engine.Searcher searcher,
        SearchExecutionContext context,
        PageDocumentReader reader,
        List<Run> runs,
        List<PageDocumentLocation> locations,
        Request request
    ) throws IOException {
        List<PageDocument> pages = new ArrayList<>();
        LeafPageReader[] leafReaders = new LeafPageReader[searcher.getLeafContexts().size()];
        long charged = 0;
        try {
            long rows = 0;
            for (PageDocumentLocation location : locations) {
                if (leafReaders[location.leafOrd] == null) {
                    leafReaders[location.leafOrd] = reader.open(searcher.getLeafContexts().get(location.leafOrd));
                }
                PageDocument page = leafReaders[location.leafOrd].read(location);
                int length = page.bytes().length();
                if (pages.isEmpty() == false && (rows + page.size() > request.maxRows || charged + length > request.maxBytes)) {
                    break;
                }
                breaker.addEstimateBytesAndMaybeBreak(length, BREAKER_LABEL);
                charged += length;
                pages.add(page.detached());
                rows += page.size();
            }
            boolean resultEnded = endsBefore(searcher, context, reader, runs, pages.getLast().seq() + 1);
            long toRelease = charged;
            return new Response(pages, resultEnded, () -> breaker.addWithoutBreaking(-toRelease));
        } catch (Exception e) {
            breaker.addWithoutBreaking(-charged);
            throw e;
        }
    }

    /**
     * The page that holds {@code row}, or the page that will hold it if it is not stored yet, or 0 if the stored pages start after
     * the row. A deleted copy of a page holds the same position as the live one, so liveness does not matter here.
     */
    private static int seqForRow(PageDocumentReader reader, List<Run> runs, long row) throws IOException {
        // the last page starting at or before the row
        long seq = -1;
        long offset = -1;
        long size = 0;
        for (Run run : runs) {
            int pagesFrom = firstAbove(reader.seq, run, run.from, METADATA_SEQ);
            int doc = firstAbove(reader.offset, run, pagesFrom, row) - 1;
            if (doc < pagesFrom) {
                continue;
            }
            long pageSeq = value(reader.seq.load(run.leaf).getLongValues(), doc);
            if (pageSeq > seq) {
                seq = pageSeq;
                offset = value(reader.offset.load(run.leaf).getLongValues(), doc);
                size = value(reader.size.load(run.leaf).getLongValues(), doc);
            }
        }
        if (seq < 0) {
            return 0;
        }
        return row < offset + size ? (int) seq : (int) seq + 1;
    }

    private static long value(SortedNumericLongValues values, int doc) throws IOException {
        if (values.advanceExact(doc) == false) {
            throw new IllegalStateException("page document [" + doc + "] is missing a value");
        }
        return values.nextValue();
    }

    /**
     * Doc-values readers for the fields of a page document.
     */
    private record PageDocumentReader(
        IndexNumericFieldData seq,
        IndexNumericFieldData offset,
        IndexNumericFieldData size,
        IndexNumericFieldData version,
        IndexFieldData<?> bytes
    ) {
        PageDocumentReader(SearchExecutionContext context) {
            this(
                numeric(context, PAGE_SEQ_FIELD),
                numeric(context, PAGE_OFFSET_FIELD),
                numeric(context, PAGE_SIZE_FIELD),
                numeric(context, PAGE_TRANSPORT_VERSION_FIELD),
                context.getForField(context.getFieldType(PAGE_FIELD), MappedFieldType.FielddataOperation.SEARCH)
            );
        }

        LeafPageReader open(LeafReaderContext leaf) {
            return new LeafPageReader(
                offset.load(leaf).getLongValues(),
                size.load(leaf).getLongValues(),
                version.load(leaf).getLongValues(),
                bytes.load(leaf).getBytesValues()
            );
        }

        private static IndexNumericFieldData numeric(SearchExecutionContext context, String field) {
            return context.getForField(context.getFieldType(field), MappedFieldType.FielddataOperation.SEARCH);
        }
    }

    /**
     * Doc-values readers of a leaf, advanced forward by the pages of the leaf, which are read in increasing document order.
     */
    private static final class LeafPageReader {
        private final SortedNumericLongValues offset;
        private final SortedNumericLongValues size;
        private final SortedNumericLongValues version;
        private final SortableBinaryDocValues bytes;
        private int lastDocId = -1;

        private LeafPageReader(
            SortedNumericLongValues offset,
            SortedNumericLongValues size,
            SortedNumericLongValues version,
            SortableBinaryDocValues bytes
        ) {
            this.offset = offset;
            this.size = size;
            this.version = version;
            this.bytes = bytes;
        }

        PageDocument read(PageDocumentLocation location) throws IOException {
            assert location.docId > lastDocId : "page document [" + location.docId + "] is not after [" + lastDocId + "]";
            lastDocId = location.docId;
            return new PageDocument(
                location.seq,
                value(offset, location.docId),
                (int) value(size, location.docId),
                TransportVersion.fromId((int) value(version, location.docId)),
                new BytesArray(bytes.advanceExact(location.docId) ? bytes.nextValue() : new BytesRef())
            );
        }
    }

    private record PageDocumentLocation(int seq, int leafOrd, int docId) {}

    public record PageDocument(int seq, long offset, int size, TransportVersion version, BytesReference bytes) implements Writeable {

        // the bytes are valid until the stream is released
        PageDocument(StreamInput in) throws IOException {
            this(in.readVInt(), in.readVLong(), in.readVInt(), TransportVersion.readVersion(in), in.readSlicedBytesReference());
        }

        PageDocument detached() {
            return new PageDocument(seq, offset, size, version, copy(bytes));
        }

        private static BytesReference copy(BytesReference source) {
            byte[] copy = new byte[source.length()];
            int copied = 0;
            try {
                BytesRefIterator slices = source.iterator();
                for (BytesRef slice = slices.next(); slice != null; slice = slices.next()) {
                    System.arraycopy(slice.bytes, slice.offset, copy, copied, slice.length);
                    copied += slice.length;
                }
            } catch (IOException e) {
                throw new AssertionError(e);
            }
            return new BytesArray(copy);
        }

        public Page asPage(BlockFactory blockFactory) throws IOException {
            try (BlockStreamInput in = new BlockStreamInput(bytes.streamInput(), blockFactory)) {
                in.setTransportVersion(version);
                return new Page(in);
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(seq);
            out.writeVLong(offset);
            out.writeVInt(size);
            TransportVersion.writeVersion(version, out);
            out.writeBytesReference(bytes);
        }
    }

    /**
     * A read of the pages of a result from a given page or from the page that holds a row, up to a number of rows and bytes.
     */
    public static class Request extends SingleShardRequest<Request> {
        public static final TimeValue MAX_WAIT_TIMEOUT = GetStreamResultRequest.MAX_WAIT_TIMEOUT;

        static final TransportVersion ESQL_STREAM_READ_WAIT_TIMEOUT = TransportVersion.fromName("esql_stream_read_wait_timeout");

        private final String streamId;
        private final int fromSeq;
        private final long fromRow;
        private final int maxRows;
        private final long maxBytes;
        private final TimeValue waitTimeout;
        private final boolean refreshIfEmpty;

        public static Request fromSeq(
            String streamId,
            int fromSeq,
            int maxRows,
            long maxBytes,
            TimeValue waitTimeout,
            boolean refreshIfEmpty
        ) {
            return new Request(streamId, fromSeq, -1, maxRows, maxBytes, waitTimeout, refreshIfEmpty);
        }

        public static Request fromRow(
            String streamId,
            long fromRow,
            int maxRows,
            long maxBytes,
            TimeValue waitTimeout,
            boolean refreshIfEmpty
        ) {
            return new Request(streamId, METADATA_SEQ, fromRow, maxRows, maxBytes, waitTimeout, refreshIfEmpty);
        }

        private Request(
            String streamId,
            int fromSeq,
            long fromRow,
            int maxRows,
            long maxBytes,
            TimeValue waitTimeout,
            boolean refreshIfEmpty
        ) {
            super(EsqlStreamResultsIndexDescriptor.INDEX);
            this.streamId = streamId;
            this.fromSeq = fromSeq;
            this.fromRow = fromRow;
            this.maxRows = maxRows;
            this.maxBytes = maxBytes;
            this.waitTimeout = waitTimeout;
            this.refreshIfEmpty = refreshIfEmpty;
        }

        Request(StreamInput in) throws IOException {
            super(in);
            this.streamId = in.readString();
            this.fromSeq = Math.toIntExact(in.readZLong());
            this.fromRow = in.readZLong();
            this.maxRows = in.readVInt();
            this.maxBytes = in.readVLong();
            if (in.getTransportVersion().supports(ESQL_STREAM_READ_WAIT_TIMEOUT)) {
                this.waitTimeout = in.readTimeValue();
                this.refreshIfEmpty = in.readBoolean();
            } else {
                this.waitTimeout = TimeValue.ZERO;
                this.refreshIfEmpty = false;
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(streamId);
            out.writeZLong(fromSeq);
            out.writeZLong(fromRow);
            out.writeVInt(maxRows);
            out.writeVLong(maxBytes);
            if (out.getTransportVersion().supports(ESQL_STREAM_READ_WAIT_TIMEOUT)) {
                out.writeTimeValue(waitTimeout);
                out.writeBoolean(refreshIfEmpty);
            }
        }

        @Override
        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
            return new CancellableTask(id, type, action, "", parentTaskId, headers);
        }

        TimeValue waitTimeout() {
            return waitTimeout;
        }

        boolean refreshIfEmpty() {
            return refreshIfEmpty;
        }

        String streamId() {
            return streamId;
        }

        int fromSeq() {
            return fromSeq;
        }

        long fromRow() {
            return fromRow;
        }

        int maxRows() {
            return maxRows;
        }

        long maxBytes() {
            return maxBytes;
        }

        @Override
        public ActionRequestValidationException validate() {
            ActionRequestValidationException e = null;
            if (streamId == null) {
                e = addValidationError("[streamId] is required", e);
            }
            if (fromRow < 0 && fromSeq <= METADATA_SEQ) {
                e = addValidationError("[fromSeq] or [fromRow] must be at least 0, got [" + fromSeq + "] and [" + fromRow + "]", e);
            }
            if (fromRow >= 0 && fromSeq > METADATA_SEQ) {
                e = addValidationError("only one of [fromSeq] or [fromRow] can be set, got [" + fromSeq + "] and [" + fromRow + "]", e);
            }
            if (maxRows < 1) {
                e = addValidationError("[maxRows] must be at least 1, got [" + maxRows + "]", e);
            }
            if (maxBytes < 1) {
                e = addValidationError("[maxBytes] must be at least 1, got [" + maxBytes + "]", e);
            }
            if (waitTimeout.millis() < 0 || waitTimeout.compareTo(MAX_WAIT_TIMEOUT) > 0) {
                e = addValidationError("[waitTimeout] must be between 0 and [" + MAX_WAIT_TIMEOUT + "], got [" + waitTimeout + "]", e);
            }
            if (waitTimeout.millis() > 0 && refreshIfEmpty == false) {
                e = addValidationError("[refreshIfEmpty] must be set with a [waitTimeout], got [" + waitTimeout + "]", e);
            }
            return e;
        }
    }

    /**
     * The consecutive pages read, or none and whether the result ended before them. When there are pages, it tells whether the result
     * ends with the last one. On the shard, it holds the memory charged for the pages until it is released.
     */
    public static class Response extends ActionResponse {
        private final List<PageDocument> pages;
        private final boolean resultEnded;
        @Nullable
        private final CircuitBreakingException tripped;
        private final RefCounted refCounted;

        Response(List<PageDocument> pages, boolean resultEnded, Releasable onRelease) {
            this.pages = pages;
            this.resultEnded = resultEnded;
            this.tripped = null;
            this.refCounted = LeakTracker.wrap(AbstractRefCounted.of(onRelease::close));
        }

        /**
         * Reads a response from another node, charging each page to {@code breaker} of this node before copying its bytes, until
         * the response is released. If the page trips the breaker, it is dropped and the response holds the trip, see
         * {@link #failOnTrip}.
         */
        Response(StreamInput in, CircuitBreaker breaker) throws IOException {
            List<PageDocument> pages = new ArrayList<>();
            long charged = 0;
            CircuitBreakingException trip = null;
            try {
                for (int i = in.readVInt(); i > 0; i--) {
                    PageDocument page = new PageDocument(in);
                    if (trip != null) {
                        continue;
                    }
                    try {
                        breaker.addEstimateBytesAndMaybeBreak(page.bytes().length(), BREAKER_LABEL);
                        charged += page.bytes().length();
                        pages.add(page.detached());
                    } catch (CircuitBreakingException e) {
                        breaker.addWithoutBreaking(-charged);
                        charged = 0;
                        pages.clear();
                        trip = e;
                    }
                }
                this.resultEnded = in.readBoolean();
            } catch (Exception e) {
                breaker.addWithoutBreaking(-charged);
                throw e;
            }
            this.pages = pages;
            this.tripped = trip;
            long toRelease = charged;
            this.refCounted = LeakTracker.wrap(AbstractRefCounted.of(() -> breaker.addWithoutBreaking(-toRelease)));
        }

        @Override
        public void incRef() {
            refCounted.incRef();
        }

        @Override
        public boolean tryIncRef() {
            return refCounted.tryIncRef();
        }

        @Override
        public boolean decRef() {
            return refCounted.decRef();
        }

        @Override
        public boolean hasReferences() {
            return refCounted.hasReferences();
        }

        public List<PageDocument> pages() {
            return pages;
        }

        public boolean resultEnded() {
            return resultEnded;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeCollection(pages);
            out.writeBoolean(resultEnded);
        }
    }
}
