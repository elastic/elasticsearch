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
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionRunnable;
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
import org.elasticsearch.common.unit.ByteSizeValue;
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
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.lucene.queries.BinaryDocValuesQueries;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.LeakTracker;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;

import static org.elasticsearch.action.ValidateActions.addValidationError;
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
 * A read can wait for its page, through {@link StoredPagesService}, unless the result has ended before it. The index is never
 * refreshed on a schedule.
 */
public class TransportReadStreamPagesAction extends TransportSingleShardAction<
    TransportReadStreamPagesAction.Request,
    TransportReadStreamPagesAction.Response> {

    public static final String NAME = "indices:data/read/esql/stream/pages";
    public static final ActionType<Response> TYPE = new ActionType<>(NAME);

    static final String REFRESH_SOURCE = "esql_stored_result_read";
    static final String BREAKER_LABEL = "esql_stored_result_pages";
    static final TimeValue MAX_WAIT_TIMEOUT = TimeValue.timeValueMinutes(1);
    static final int MAX_BATCH_ROWS = 1000;
    static final long MAX_BATCH_BYTES = ByteSizeValue.ofMb(1).getBytes();
    /**
     * The seq of the metadata document of a result; its pages of rows start at {@code 0}.
     */
    static final int METADATA_SEQ = -1;

    private final IndicesService indicesService;
    private final StoredPagesService service;
    private final CircuitBreaker breaker;
    private final Executor executor;
    private final boolean stateless;

    @Inject
    public TransportReadStreamPagesAction(
        ClusterService clusterService,
        TransportService transportService,
        IndicesService indicesService,
        StoredPagesService service,
        CircuitBreakerService circuitBreakerService,
        ThreadPool threadPool,
        ActionFilters actionFilters,
        ProjectResolver projectResolver,
        IndexNameExpressionResolver indexNameExpressionResolver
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
        this.service = service;
        this.breaker = circuitBreakerService.getBreaker(CircuitBreaker.REQUEST);
        this.executor = threadPool.executor(ThreadPool.Names.GET);
        this.stateless = DiscoveryNode.isStateless(clusterService.getSettings());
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
    protected void asyncShardOperation(Request request, ShardId shardId, ActionListener<Response> listener) {
        executor.execute(
            ActionRunnable.wrap(
                listener,
                l -> service.read(shardId, request.streamId, () -> shardOperation(request, shardId), request.waitTimeout, l)
            )
        );
    }

    /**
     * Reads the pages from {@code fromSeq} on, while they are stored and within {@code maxRows} and {@code maxBytes}. The first page
     * is read whatever its size. A page that trips the breaker fails the read. The response tells whether the result ends with
     * the last page read, or before it if there is none.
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
            PageReader reader = new PageReader(context);
            List<Run> runs = runs(searcher, context, request.streamId);
            int fromSeq = request.fromRow >= 0 ? seqForRow(reader, runs, request.fromRow) : request.fromSeq;
            List<PageDoc> docs = consecutive(findPages(reader, runs, fromSeq, fromSeq + request.maxRows - 1), fromSeq);
            if (docs.isEmpty()) {
                return new Response(List.of(), endsBefore(searcher, context, reader, runs, fromSeq), () -> {});
            }
            return readPages(searcher, context, reader, runs, docs, request);
        }
    }

    private static List<PageDoc> consecutive(List<PageDoc> docs, int fromSeq) {
        int count = 0;
        while (count < docs.size() && docs.get(count).seq == fromSeq + count) {
            count++;
        }
        return docs.subList(0, count);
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
    private static List<PageDoc> findPages(PageReader reader, List<Run> runs, int fromSeq, int toSeq) throws IOException {
        List<PageDoc> docs = new ArrayList<>();
        for (Run run : runs) {
            Bits live = run.leaf.reader().getLiveDocs();
            SortedNumericLongValues seq = reader.seq.load(run.leaf).getLongValues();
            for (int doc = firstAbove(reader.seq, run, run.from, fromSeq - 1L); doc < run.to; doc++) {
                long s = value(seq, doc);
                if (s > toSeq) {
                    break;
                }
                if (live == null || live.get(doc)) {
                    docs.add(new PageDoc((int) s, run.leaf.ord, doc));
                }
            }
        }
        docs.sort(Comparator.comparingInt(PageDoc::seq));
        return docs;
    }

    /**
     * Whether the result ended before page {@code fromSeq}: its metadata document says the query is done, with at most
     * {@code fromSeq} pages when it says how many, or without page {@code fromSeq} when it does not. The pages are indexed before the final status, on the same shard, so a reader
     * that sees the end sees every page before it.
     */
    private static boolean endsBefore(
        Engine.Searcher searcher,
        SearchExecutionContext context,
        PageReader reader,
        List<Run> runs,
        int fromSeq
    ) throws IOException {
        List<PageDoc> docs = findPages(reader, runs, METADATA_SEQ, METADATA_SEQ);
        if (docs.isEmpty()) {
            return false;
        }
        PageDoc doc = docs.getFirst();
        LeafReaderContext leaf = searcher.getLeafContexts().get(doc.leaf);
        SortableBinaryDocValues status = context.getForField(context.getFieldType(STREAM_STATUS), MappedFieldType.FielddataOperation.SEARCH)
            .load(leaf)
            .getBytesValues();
        if (status.advanceExact(doc.doc) == false
            || StreamMetadata.Status.valueOf(status.nextValue().utf8ToString()) == StreamMetadata.Status.RUNNING) {
            return false;
        }
        SortedNumericLongValues pages = PageReader.numeric(context, STREAM_TOTAL_PAGES).load(leaf).getLongValues();
        if (pages.advanceExact(doc.doc) == false) {
            return findPages(reader, runs, fromSeq, fromSeq).isEmpty();
        }
        return fromSeq >= pages.nextValue();
    }

    private Response readPages(
        Engine.Searcher searcher,
        SearchExecutionContext context,
        PageReader reader,
        List<Run> runs,
        List<PageDoc> docs,
        Request request
    ) throws IOException {
        List<StoredPage> pages = new ArrayList<>();
        long charged = 0;
        try {
            long rows = 0;
            for (PageDoc doc : docs) {
                LeafPageReader leaf = new LeafPageReader(reader, searcher.getLeafContexts().get(doc.leaf));
                BytesRef bytes = leaf.page(doc.doc);
                long pageRows = leaf.rowCount(doc.doc);
                if (pages.isEmpty() == false && (rows + pageRows > request.maxRows || charged + bytes.length > request.maxBytes)) {
                    break;
                }
                breaker.addEstimateBytesAndMaybeBreak(bytes.length, BREAKER_LABEL);
                charged += bytes.length;
                pages.add(leaf.storedPage(doc, bytes));
                rows += pageRows;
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
     * The page that holds {@code row}, or the page that will hold it if it is not stored yet. Fails if the stored pages start
     * after the row, as it will never be stored. A deleted copy of a page holds the same position as the live one, so liveness
     * does not matter here.
     */
    private static int seqForRow(PageReader reader, List<Run> runs, long row) throws IOException {
        // the last page starting at or before the row
        long seq = -1;
        long firstRow = -1;
        long rowCount = 0;
        long firstStoredRow = -1;
        for (Run run : runs) {
            int pagesFrom = firstAbove(reader.seq, run, run.from, METADATA_SEQ);
            int doc = firstAbove(reader.firstRow, run, pagesFrom, row) - 1;
            if (doc < pagesFrom) {
                if (pagesFrom < run.to) {
                    long first = value(reader.firstRow.load(run.leaf).getLongValues(), pagesFrom);
                    firstStoredRow = firstStoredRow < 0 ? first : Math.min(firstStoredRow, first);
                }
                continue;
            }
            long s = value(reader.seq.load(run.leaf).getLongValues(), doc);
            if (s > seq) {
                seq = s;
                firstRow = value(reader.firstRow.load(run.leaf).getLongValues(), doc);
                rowCount = value(reader.rowCount.load(run.leaf).getLongValues(), doc);
            }
        }
        if (seq < 0) {
            if (firstStoredRow >= 0) {
                throw new IllegalArgumentException("row [" + row + "] is not stored, the stored rows start at [" + firstStoredRow + "]");
            }
            return 0;
        }
        return row < firstRow + rowCount ? (int) seq : (int) seq + 1;
    }

    /**
     * Doc-values readers for the fields of a page document.
     */
    private record PageReader(
        IndexNumericFieldData seq,
        IndexNumericFieldData firstRow,
        IndexNumericFieldData rowCount,
        IndexNumericFieldData transportVersion,
        IndexFieldData<?> page
    ) {
        PageReader(SearchExecutionContext context) {
            this(
                numeric(context, PAGE_SEQ_FIELD),
                numeric(context, PAGE_OFFSET_FIELD),
                numeric(context, PAGE_SIZE_FIELD),
                numeric(context, PAGE_TRANSPORT_VERSION_FIELD),
                context.getForField(context.getFieldType(PAGE_FIELD), MappedFieldType.FielddataOperation.SEARCH)
            );
        }

        private static IndexNumericFieldData numeric(SearchExecutionContext context, String field) {
            return context.getForField(context.getFieldType(field), MappedFieldType.FielddataOperation.SEARCH);
        }
    }

    /**
     * A page document, found before its content is read.
     */
    private record PageDoc(int seq, int leaf, int doc) {}

    /**
     * Reads the content of a page of one leaf.
     */
    private static class LeafPageReader {
        private final SortedNumericLongValues firstRow;
        private final SortedNumericLongValues rowCount;
        private final SortedNumericLongValues transportVersion;
        private final SortableBinaryDocValues page;

        LeafPageReader(PageReader reader, LeafReaderContext context) {
            firstRow = reader.firstRow.load(context).getLongValues();
            rowCount = reader.rowCount.load(context).getLongValues();
            transportVersion = reader.transportVersion.load(context).getLongValues();
            page = reader.page.load(context).getBytesValues();
        }

        BytesRef page(int doc) throws IOException {
            return page.advanceExact(doc) ? page.nextValue() : new BytesRef();
        }

        long rowCount(int doc) throws IOException {
            return value(rowCount, doc);
        }

        StoredPage storedPage(PageDoc doc, BytesRef bytes) throws IOException {
            return new StoredPage(
                doc.seq,
                value(firstRow, doc.doc),
                (int) value(rowCount, doc.doc),
                TransportVersion.fromId((int) value(transportVersion, doc.doc)),
                new BytesArray(BytesRef.deepCopyOf(bytes))
            );
        }
    }

    private static long value(SortedNumericLongValues values, int doc) throws IOException {
        if (values.advanceExact(doc) == false) {
            throw new IllegalStateException("page document [" + doc + "] is missing a value");
        }
        return values.nextValue();
    }

    /**
     * One page of rows as it was stored: its position in the result and its serialized content.
     */
    public record StoredPage(int seq, long firstRow, int rowCount, TransportVersion transportVersion, BytesReference bytes)
        implements
            Writeable {

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(seq);
            out.writeVLong(firstRow);
            out.writeVInt(rowCount);
            TransportVersion.writeVersion(transportVersion, out);
            out.writeBytesReference(bytes);
        }
    }

    /**
     * A read of the pages of a result from a given page or from the page that holds a row, up to a number of rows and bytes.
     */
    public static class Request extends SingleShardRequest<Request> {
        private final String streamId;
        private final int fromSeq;
        private final long fromRow;
        private final TimeValue waitTimeout;
        private final int maxRows;
        private final long maxBytes;

        /**
         * Reads the page if it is visible, without waiting.
         */
        public Request(String streamId, int fromSeq) {
            this(streamId, fromSeq, TimeValue.ZERO);
        }

        /**
         * Reads the page that holds {@code row}, as {@link #Request(String, int, TimeValue)} does. The page returned can start
         * before the row.
         */
        public static Request fromRow(String streamId, long row, TimeValue waitTimeout) {
            return new Request(streamId, -1, row, waitTimeout, MAX_BATCH_ROWS, MAX_BATCH_BYTES);
        }

        /**
         * Waits up to {@code waitTimeout} when the page is not stored yet. The response can still have no page: the wait ends at
         * the timeout, or as soon as a document of the result is indexed, which may not be this page.
         */
        public Request(String streamId, int fromSeq, TimeValue waitTimeout) {
            this(streamId, fromSeq, waitTimeout, MAX_BATCH_ROWS, MAX_BATCH_BYTES);
        }

        public Request(String streamId, int fromSeq, TimeValue waitTimeout, int maxRows, long maxBytes) {
            this(streamId, fromSeq, -1, waitTimeout, maxRows, maxBytes);
        }

        private Request(String streamId, int fromSeq, long fromRow, TimeValue waitTimeout, int maxRows, long maxBytes) {
            super(EsqlStreamResultsIndexDescriptor.INDEX);
            this.streamId = streamId;
            this.fromSeq = fromSeq;
            this.fromRow = fromRow;
            this.waitTimeout = waitTimeout;
            this.maxRows = maxRows;
            this.maxBytes = maxBytes;
        }

        Request(StreamInput in) throws IOException {
            super(in);
            this.streamId = in.readString();
            this.fromSeq = Math.toIntExact(in.readZLong());
            this.fromRow = in.readZLong();
            this.waitTimeout = in.readTimeValue();
            this.maxRows = in.readVInt();
            this.maxBytes = in.readVLong();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(streamId);
            out.writeZLong(fromSeq);
            out.writeZLong(fromRow);
            out.writeTimeValue(waitTimeout);
            out.writeVInt(maxRows);
            out.writeVLong(maxBytes);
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

        TimeValue waitTimeout() {
            return waitTimeout;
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
            if (waitTimeout.compareTo(MAX_WAIT_TIMEOUT) > 0) {
                e = addValidationError("[waitTimeout] must be at most [" + MAX_WAIT_TIMEOUT + "], got [" + waitTimeout + "]", e);
            }
            if (maxRows < 1) {
                e = addValidationError("[maxRows] must be at least 1, got [" + maxRows + "]", e);
            }
            if (maxBytes < 1) {
                e = addValidationError("[maxBytes] must be at least 1, got [" + maxBytes + "]", e);
            }
            return e;
        }
    }

    /**
     * The consecutive pages read, or none and whether the result ended before them. When there are pages, it tells whether the result
     * ends with the last one. On the shard, it holds the memory charged for the pages until it is released.
     */
    public static class Response extends ActionResponse {
        private final List<StoredPage> pages;
        private final boolean resultEnded;
        @Nullable
        private final CircuitBreakingException tripped;
        private final RefCounted refCounted;

        Response(List<StoredPage> pages, boolean resultEnded, Releasable onRelease) {
            this.pages = pages;
            this.resultEnded = resultEnded;
            this.tripped = null;
            this.refCounted = LeakTracker.wrap(AbstractRefCounted.of(onRelease::close));
        }

        /**
         * Reads a response from another node, charging the page to {@code breaker} of this node before copying its bytes, until
         * the response is released. If the page trips the breaker, it is dropped and the response holds the trip, see
         * {@link #failOnTrip}.
         */
        Response(StreamInput in, CircuitBreaker breaker) throws IOException {
            ChargingPageReader reader = new ChargingPageReader(breaker);
            List<StoredPage> read = new ArrayList<>();
            try {
                int count = in.readVInt();
                for (int i = 0; i < count; i++) {
                    StoredPage page = reader.read(in);
                    if (page != null) {
                        read.add(page);
                    }
                }
                this.resultEnded = in.readBoolean();
            } catch (Exception e) {
                breaker.addWithoutBreaking(-reader.charged);
                throw e;
            }
            this.pages = reader.trip == null ? read : List.of();
            this.tripped = reader.trip;
            long toRelease = reader.charged;
            this.refCounted = LeakTracker.wrap(AbstractRefCounted.of(() -> breaker.addWithoutBreaking(-toRelease)));
        }

        /**
         * Whether a read can answer with it rather than wait.
         */
        boolean answers() {
            return pages.isEmpty() == false || resultEnded;
        }

        public boolean resultEnded() {
            return resultEnded;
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

        public List<StoredPage> pages() {
            return pages;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeCollection(pages);
            out.writeBoolean(resultEnded);
        }

        /**
         * Reads a page, charging it before copying its bytes out of the stream.
         */
        private static class ChargingPageReader implements Writeable.Reader<StoredPage> {
            private final CircuitBreaker breaker;
            private long charged;
            private CircuitBreakingException trip;

            ChargingPageReader(CircuitBreaker breaker) {
                this.breaker = breaker;
            }

            @Override
            public StoredPage read(StreamInput in) throws IOException {
                int seq = in.readVInt();
                long firstRow = in.readVLong();
                int rowCount = in.readVInt();
                TransportVersion transportVersion = TransportVersion.readVersion(in);
                // valid until the stream is released
                BytesReference bytes = in.readSlicedBytesReference();
                if (trip != null) {
                    return null;
                }
                try {
                    breaker.addEstimateBytesAndMaybeBreak(bytes.length(), BREAKER_LABEL);
                } catch (CircuitBreakingException e) {
                    breaker.addWithoutBreaking(-charged);
                    charged = 0;
                    trip = e;
                    return null;
                }
                charged += bytes.length();
                return new StoredPage(seq, firstRow, rowCount, transportVersion, new BytesArray(BytesRef.deepCopyOf(bytes.toBytesRef())));
            }
        }
    }
}
