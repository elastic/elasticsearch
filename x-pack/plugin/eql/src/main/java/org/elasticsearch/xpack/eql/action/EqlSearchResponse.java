/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.eql.action;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ShardOperationFailedException;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.SimpleRefCounted;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.transport.LeakTracker;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.ql.async.QlStatusResponse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.eql.util.SearchHitUtils.qualifiedIndex;

public class EqlSearchResponse extends ActionResponse implements ToXContentObject, QlStatusResponse.AsyncStatus {

    public static final TransportVersion EQL_SEARCH_RESPONSE_SKIPPED_CLUSTERS = TransportVersion.fromName(
        "eql_search_response_skipped_clusters"
    );

    private final Hits hits;
    private final RefCounted refCounted = LeakTracker.wrap(new SimpleRefCounted());
    private final long tookInMillis;
    private final boolean isTimeout;
    private final String asyncExecutionId;
    private final boolean isRunning;
    private final boolean isPartial;
    private final List<ShardSearchFailure> shardFailures;
    private final List<EqlClusterShards> clusterShards;
    private DirectoryMetrics directoryMetrics = DirectoryMetrics.EMPTY;
    private Map<String, List<ShardSearchFailure>> skippedClusters = Map.of();
    // Request breaker charge for the fetched hits behind the events and sequences, released when this response is.
    private Releasable fetchCharge;

    public static final TransportVersion EQL_RESPONSE_CLUSTER_SHARDS = TransportVersion.fromName("eql_response_cluster_shards");
    public static final TransportVersion EQL_EXTERNAL_POINT_IN_TIME = TransportVersion.fromName("eql_external_point_in_time");

    private static final class Fields {
        static final String TOOK = "took";
        static final String TIMED_OUT = "timed_out";
        static final String ID = "id";
        static final String IS_RUNNING = "is_running";
        static final String IS_PARTIAL = "is_partial";
        static final String SHARD_FAILURES = "shard_failures";
    }

    private static final ParseField TOOK = new ParseField(Fields.TOOK);
    private static final ParseField TIMED_OUT = new ParseField(Fields.TIMED_OUT);
    private static final ParseField ID = new ParseField(Fields.ID);
    private static final ParseField IS_RUNNING = new ParseField(Fields.IS_RUNNING);
    private static final ParseField IS_PARTIAL = new ParseField(Fields.IS_PARTIAL);
    private static final ParseField SHARD_FAILURES = new ParseField(Fields.SHARD_FAILURES);

    public EqlSearchResponse(Hits hits, long tookInMillis, boolean isTimeout, List<ShardSearchFailure> shardFailures) {
        this(hits, tookInMillis, isTimeout, null, false, false, shardFailures);
    }

    public EqlSearchResponse(
        Hits hits,
        long tookInMillis,
        boolean isTimeout,
        String asyncExecutionId,
        boolean isRunning,
        boolean isPartial,
        List<ShardSearchFailure> shardFailures
    ) {
        this(hits, tookInMillis, isTimeout, asyncExecutionId, isRunning, isPartial, shardFailures, List.of());
    }

    public EqlSearchResponse(
        Hits hits,
        long tookInMillis,
        boolean isTimeout,
        List<ShardSearchFailure> shardFailures,
        List<EqlClusterShards> clusterShards
    ) {
        this(hits, tookInMillis, isTimeout, null, false, false, shardFailures, clusterShards);
    }

    public EqlSearchResponse(
        Hits hits,
        long tookInMillis,
        boolean isTimeout,
        String asyncExecutionId,
        boolean isRunning,
        boolean isPartial,
        List<ShardSearchFailure> shardFailures,
        List<EqlClusterShards> clusterShards
    ) {
        super();
        this.hits = hits == null ? Hits.EMPTY : hits;
        this.tookInMillis = tookInMillis;
        this.isTimeout = isTimeout;
        this.asyncExecutionId = asyncExecutionId;
        this.isRunning = isRunning;
        this.isPartial = isPartial;
        this.shardFailures = List.copyOf(shardFailures);
        this.clusterShards = List.copyOf(clusterShards);
    }

    public EqlSearchResponse(StreamInput in) throws IOException {
        tookInMillis = in.readVLong();
        isTimeout = in.readBoolean();
        hits = new Hits(in);
        asyncExecutionId = in.readOptionalString();
        isPartial = in.readBoolean();
        isRunning = in.readBoolean();
        shardFailures = in.readCollectionAsImmutableList(ShardSearchFailure::readShardSearchFailure);
        if (in.getTransportVersion().supports(SearchResponse.SEARCH_DIRECTORY_METRICS)) {
            directoryMetrics = new DirectoryMetrics(in);
        }
        if (in.getTransportVersion().supports(EQL_SEARCH_RESPONSE_SKIPPED_CLUSTERS)) {
            skippedClusters = in.readImmutableMap(i -> i.readCollectionAsImmutableList(ShardSearchFailure::readShardSearchFailure));
        }
        if (in.getTransportVersion().supports(EQL_RESPONSE_CLUSTER_SHARDS)) {
            clusterShards = in.readCollectionAsImmutableList(EqlClusterShards::new);
        } else {
            clusterShards = List.of();
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVLong(tookInMillis);
        out.writeBoolean(isTimeout);
        hits.writeTo(out);
        out.writeOptionalString(asyncExecutionId);
        out.writeBoolean(isPartial);
        out.writeBoolean(isRunning);
        out.writeCollection(shardFailures);
        if (out.getTransportVersion().supports(SearchResponse.SEARCH_DIRECTORY_METRICS)) {
            directoryMetrics.writeTo(out);
        }
        if (out.getTransportVersion().supports(EQL_SEARCH_RESPONSE_SKIPPED_CLUSTERS)) {
            out.writeMap(skippedClusters, StreamOutput::writeCollection);
        }
        if (out.getTransportVersion().supports(EQL_RESPONSE_CLUSTER_SHARDS)) {
            out.writeCollection(clusterShards);
        }
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        innerToXContent(builder, params);
        return builder.endObject();
    }

    private XContentBuilder innerToXContent(XContentBuilder builder, Params params) throws IOException {
        if (asyncExecutionId != null) {
            builder.field(ID.getPreferredName(), asyncExecutionId);
        }
        builder.field(IS_PARTIAL.getPreferredName(), isPartial);
        builder.field(IS_RUNNING.getPreferredName(), isRunning);
        builder.field(TOOK.getPreferredName(), tookInMillis);
        builder.field(TIMED_OUT.getPreferredName(), isTimeout);
        if (shardFailures.isEmpty() == false) {
            builder.startArray(SHARD_FAILURES.getPreferredName());
            for (ShardOperationFailedException shardFailure : ExceptionsHelper.groupBy(shardFailures)) {
                shardFailure.toXContent(builder, params);
            }
            builder.endArray();
        }
        hits.toXContent(builder, params);
        return builder;
    }

    public long took() {
        return tookInMillis;
    }

    public DirectoryMetrics directoryMetrics() {
        return directoryMetrics;
    }

    public void setDirectoryMetrics(DirectoryMetrics directoryMetrics) {
        this.directoryMetrics = directoryMetrics;
    }

    public Map<String, List<ShardSearchFailure>> skippedClusters() {
        return skippedClusters;
    }

    public void setSkippedClusters(Map<String, List<ShardSearchFailure>> skippedClusters) {
        this.skippedClusters = skippedClusters;
    }

    public void adoptFetchCharge(@Nullable Releasable charge) {
        assert fetchCharge == null : "a fetch charge was already adopted";
        fetchCharge = charge;
    }

    public boolean isTimeout() {
        return isTimeout;
    }

    public Hits hits() {
        return hits;
    }

    @Override
    public String id() {
        return asyncExecutionId;
    }

    @Override
    public boolean isRunning() {
        return isRunning;
    }

    @Override
    public boolean isPartial() {
        return isPartial;
    }

    public List<ShardSearchFailure> shardFailures() {
        return shardFailures;
    }

    public List<EqlClusterShards> clusterShards() {
        return clusterShards;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        EqlSearchResponse that = (EqlSearchResponse) o;
        return Objects.equals(hits, that.hits)
            && tookInMillis == that.tookInMillis
            && isTimeout == that.isTimeout
            && Objects.equals(asyncExecutionId, that.asyncExecutionId)
            && Objects.equals(shardFailures, that.shardFailures)
            && Objects.equals(clusterShards, that.clusterShards);
    }

    @Override
    public int hashCode() {
        return Objects.hash(hits, tookInMillis, isTimeout, asyncExecutionId, shardFailures, clusterShards);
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
        if (refCounted.decRef()) {
            releaseEventSources(hits);
            Releasables.closeExpectNoException(fetchCharge);
            fetchCharge = null;
            return true;
        }
        return false;
    }

    private static void releaseEventSources(Hits h) {
        if (h.events != null) {
            for (Event event : h.events) {
                event.releaseSource();
            }
        }
        if (h.sequences != null) {
            for (Sequence sequence : h.sequences) {
                for (Event event : sequence.events()) {
                    event.releaseSource();
                }
            }
        }
    }

    @Override
    public boolean hasReferences() {
        return refCounted.hasReferences();
    }

    @Override
    public String toString() {
        return Strings.toString(this);
    }

    // Event
    public static class Event implements Writeable, ToXContentObject {

        private static final BytesArray EMPTY_SOURCE = new BytesArray("{}".getBytes(StandardCharsets.UTF_8));

        public static final Event MISSING_EVENT = new Event("", "", EMPTY_SOURCE, null, true);

        private static final class Fields {
            static final String INDEX = GetResult._INDEX;
            static final String ID = GetResult._ID;
            static final String SOURCE = SourceFieldMapper.NAME;
            static final String FIELDS = "fields";
            static final String MISSING = "missing";
        }

        private String index;
        private final String id;
        private final ReleasableBytesReference source;
        private final Map<String, DocumentField> fetchFields;

        private final boolean missing;
        @Nullable
        private final EventDocReference docReference;

        public Event(SearchHit hit) {
            this(hit, false);
        }

        public Event(SearchHit hit, boolean withDocReference) {
            this(
                qualifiedIndex(hit),
                hit.getId(),
                hit.getSourceRef(),
                copyFetchFields(hit.getDocumentFields()),
                false,
                withDocReference ? EventDocReference.of(hit) : null
            );
        }

        /**
         * @param source pooled or heap-backed bytes for {@code _source}; normalized with refcount discipline for {@link #source()}.
         */
        public Event(String index, String id, BytesReference source, Map<String, DocumentField> fetchFields, Boolean missing) {
            this(index, id, source, fetchFields, missing, null);
        }

        public Event(
            String index,
            String id,
            BytesReference source,
            Map<String, DocumentField> fetchFields,
            Boolean missing,
            @Nullable EventDocReference docReference
        ) {
            this.index = index;
            this.id = id;
            this.source = normalizeSourceBytes(source);
            this.fetchFields = fetchFields;
            this.missing = missing != null && missing;
            this.docReference = docReference;
        }

        private static ReleasableBytesReference normalizeSourceBytes(@Nullable BytesReference src) {
            if (src == null) {
                return ReleasableBytesReference.wrap(EMPTY_SOURCE);
            }
            // Retain refcount on pooled / composite _source bytes (CCS, fetch) without copying the buffer payload.
            return ReleasableBytesReference.adopt(src);
        }

        // Detach from SearchHit's map, which is cleared on SearchHit#decRef.
        private static Map<String, DocumentField> copyFetchFields(Map<String, DocumentField> fields) {
            return Map.copyOf(fields);
        }

        private Event(StreamInput in) throws IOException {
            index = in.readString();
            id = in.readString();
            source = in.readReleasableBytesReference();
            if (in.readBoolean()) {
                fetchFields = in.readMap(DocumentField::new);
            } else {
                fetchFields = null;
            }
            missing = in.readBoolean();
            if (in.getTransportVersion().supports(EQL_EXTERNAL_POINT_IN_TIME)) {
                docReference = in.readOptionalWriteable(EventDocReference::new);
            } else {
                docReference = null;
            }
        }

        public static Event readFrom(StreamInput in) throws IOException {
            Event result = new Event(in);
            if (result.missing()) {
                result.releaseSource();
                return MISSING_EVENT;
            }
            return result;
        }

        private void releaseSource() {
            source.decRef();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(index);
            out.writeString(id);
            out.writeBytesReference(source);
            out.writeBoolean(fetchFields != null);
            if (fetchFields != null) {
                out.writeMap(fetchFields, StreamOutput::writeWriteable);
            }
            // for BWC, 8.9.1+ does not have "missing" attribute, but it considers events with an empty index "" as missing events
            // see https://github.com/elastic/elasticsearch/pull/98130
            out.writeBoolean(missing);
            if (out.getTransportVersion().supports(EQL_EXTERNAL_POINT_IN_TIME)) {
                out.writeOptionalWriteable(docReference);
            }
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(Fields.INDEX, index);
            builder.field(Fields.ID, id);
            // We have to use the deprecated version since we don't know the content type of the original source
            XContentHelper.writeRawField(Fields.SOURCE, source, builder, params);
            // ignore fields all together if they are all empty
            if (fetchFields != null
                && fetchFields.isEmpty() == false
                && fetchFields.values().stream().anyMatch(df -> df.getValues().size() > 0)) {
                builder.startObject(Fields.FIELDS);
                for (DocumentField field : fetchFields.values()) {
                    if (field.getValues().size() > 0) {
                        field.getValidValuesWriter().toXContent(builder, params);
                    }
                }
                builder.endObject();
            }
            if (missing) {
                // preserve original event structure (before introduction of missing events): avoid "missing: false" for normal events
                builder.field(Fields.MISSING, missing);
            }
            builder.endObject();
            return builder;
        }

        public void index(String index) {
            this.index = index;
        }

        public String index() {
            return index;
        }

        public String id() {
            return id;
        }

        public BytesReference source() {
            return source;
        }

        public Map<String, DocumentField> fetchFields() {
            return fetchFields;
        }

        public boolean missing() {
            return missing;
        }

        @Nullable
        public EventDocReference docReference() {
            return docReference;
        }

        @Override
        public int hashCode() {
            return Objects.hash(index, id, source, fetchFields, missing, docReference);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }

            if (obj == null || getClass() != obj.getClass()) {
                return false;
            }

            EqlSearchResponse.Event other = (EqlSearchResponse.Event) obj;
            return Objects.equals(index, other.index)
                && Objects.equals(id, other.id)
                && Objects.equals(source, other.source)
                && Objects.equals(fetchFields, other.fetchFields)
                && Objects.equals(missing, other.missing)
                && Objects.equals(docReference, other.docReference);
        }

        @Override
        public String toString() {
            return Strings.toString(this, true, true);
        }
    }

    // Sequence
    public static class Sequence implements Writeable, ToXContentObject {
        private static final class Fields {
            static final String JOIN_KEYS = "join_keys";
            static final String EVENTS = "events";
        }

        private final List<Object> joinKeys;
        private final List<Event> events;

        public Sequence(List<Object> joinKeys, List<Event> events) {
            this.joinKeys = joinKeys == null ? Collections.emptyList() : joinKeys;
            this.events = events == null ? Collections.emptyList() : events;
        }

        @SuppressWarnings("unchecked")
        public Sequence(StreamInput in) throws IOException {
            this.joinKeys = (List<Object>) in.readGenericValue();
            this.events = in.readCollectionAsList(Event::readFrom);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeGenericValue(joinKeys);
            out.writeCollection(events);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            if (joinKeys.isEmpty() == false) {
                builder.field(Fields.JOIN_KEYS, joinKeys);
            }
            if (events.isEmpty() == false) {
                builder.startArray(Fields.EVENTS);
                for (Event event : events) {
                    event.toXContent(builder, params);
                }
                builder.endArray();
            }
            builder.endObject();
            return builder;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Sequence that = (Sequence) o;
            return Objects.equals(joinKeys, that.joinKeys) && Objects.equals(events, that.events);
        }

        @Override
        public int hashCode() {
            return Objects.hash(joinKeys, events);
        }

        public List<Object> joinKeys() {
            return joinKeys;
        }

        public List<Event> events() {
            return events;
        }
    }

    public static class Hits implements Writeable, ToXContentFragment {
        public static final Hits EMPTY = new Hits(null, null, null);

        private final List<Event> events;
        private final List<Sequence> sequences;
        private final TotalHits totalHits;

        private static final class Fields {
            static final String HITS = "hits";
            static final String TOTAL = "total";
            static final String EVENTS = "events";
            static final String SEQUENCES = "sequences";
        }

        public Hits(@Nullable List<Event> events, @Nullable List<Sequence> sequences, @Nullable TotalHits totalHits) {
            this.events = events;
            this.sequences = sequences;
            this.totalHits = totalHits;
        }

        public Hits(StreamInput in) throws IOException {
            if (in.readBoolean()) {
                totalHits = Lucene.readTotalHits(in);
            } else {
                totalHits = null;
            }
            events = in.readBoolean() ? in.readCollectionAsList(Event::readFrom) : null;
            sequences = in.readBoolean() ? in.readCollectionAsList(Sequence::new) : null;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            final boolean hasTotalHits = totalHits != null;
            out.writeBoolean(hasTotalHits);
            if (hasTotalHits) {
                Lucene.writeTotalHits(out, totalHits);
            }
            if (events != null) {
                out.writeBoolean(true);
                out.writeCollection(events);
            } else {
                out.writeBoolean(false);
            }
            if (sequences != null) {
                out.writeBoolean(true);
                out.writeCollection(sequences);
            } else {
                out.writeBoolean(false);
            }
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(Fields.HITS);
            if (totalHits != null) {
                builder.startObject(Fields.TOTAL);
                builder.field("value", totalHits.value());
                builder.field("relation", totalHits.relation() == TotalHits.Relation.EQUAL_TO ? "eq" : "gte");
                builder.endObject();
            }
            if (events != null) {
                builder.startArray(Fields.EVENTS);
                for (Event event : events) {
                    event.toXContent(builder, params);
                }
                builder.endArray();
            }
            if (sequences != null) {
                builder.field(Fields.SEQUENCES, sequences);
            }
            builder.endObject();

            return builder;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Hits that = (Hits) o;
            return Objects.equals(events, that.events)
                && Objects.equals(sequences, that.sequences)
                && Objects.equals(totalHits, that.totalHits);
        }

        @Override
        public int hashCode() {
            return Objects.hash(events, sequences, totalHits);
        }

        public List<Event> events() {
            return this.events;
        }

        public List<Sequence> sequences() {
            return this.sequences;
        }

        public TotalHits totalHits() {
            return this.totalHits;
        }
    }
}
