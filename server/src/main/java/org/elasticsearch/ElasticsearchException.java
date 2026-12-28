/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.IndexFormatTooNewException;
import org.apache.lucene.index.IndexFormatTooOldException;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.LockObtainFailedException;
import org.elasticsearch.action.bulk.IndexDocFailureStoreStatus;
import org.elasticsearch.action.search.SearchContextMissingNodesException;
import org.elasticsearch.action.support.replication.ReplicationOperation;
import org.elasticsearch.action.support.replication.StaleRequestException;
import org.elasticsearch.cluster.RemoteException;
import org.elasticsearch.cluster.action.shard.NoLongerPrimaryShardException;
import org.elasticsearch.common.io.stream.NotSerializableExceptionWrapper;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RestApiVersion;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.core.UpdateForV10;
import org.elasticsearch.health.node.action.HealthNodeNotDiscoveredException;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.engine.OCCNotSupportedException;
import org.elasticsearch.index.engine.UpdateNotSupportedException;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.reindex.TaskRelocatedException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.AutoscalingMissedIndicesUpdateException;
import org.elasticsearch.indices.FailureIndexNotSupportedException;
import org.elasticsearch.indices.IndexLimitExceededException;
import org.elasticsearch.indices.recovery.RecoveryCommitTooNewException;
import org.elasticsearch.ingest.GraphStructureException;
import org.elasticsearch.persistent.NotPersistentTaskNodeException;
import org.elasticsearch.persistent.PersistentTaskNodeNotAssignedException;
import org.elasticsearch.rest.ApiNotAvailableException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.TooManyScrollContextsException;
import org.elasticsearch.search.aggregations.AggregationExecutionException;
import org.elasticsearch.search.aggregations.MultiBucketConsumerService;
import org.elasticsearch.search.aggregations.UnsupportedAggregationOnDownsampledIndex;
import org.elasticsearch.search.crossproject.InvalidProjectRoutingException;
import org.elasticsearch.search.crossproject.NoMatchingProjectException;
import org.elasticsearch.search.query.SearchTimeoutException;
import org.elasticsearch.transport.TcpTransport;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.FileSystemLoopException;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonMap;
import static java.util.Collections.unmodifiableMap;
import static org.elasticsearch.action.search.SearchContextMissingNodesException.SEARCH_CONTEXT_MISSING_NODES_EXCEPTION_VERSION;
import static org.elasticsearch.action.support.replication.ReplicationSplitHelper.STALE_REQUEST_EXCEPTION_VERSION;
import static org.elasticsearch.cluster.metadata.IndexMetadata.INDEX_UUID_NA_VALUE;
import static org.elasticsearch.cluster.metadata.MetadataCreateIndexService.INDEX_LIMIT_EXCEEDED_EXCEPTION_VERSION;
import static org.elasticsearch.common.xcontent.XContentParserUtils.ensureExpectedToken;
import static org.elasticsearch.common.xcontent.XContentParserUtils.ensureFieldName;
import static org.elasticsearch.index.SliceIndexing.SEARCH_SLICE_MISSING_EXCEPTION_VERSION;
import static org.elasticsearch.index.SliceIndexing.SLICE_MISSING_EXCEPTION_VERSION;
import static org.elasticsearch.index.engine.OCCNotSupportedException.OCC_NOT_SUPPORTED_EXCEPTION_VERSION;
import static org.elasticsearch.index.reindex.TaskRelocatedException.TASK_RELOCATED_EXCEPTION_VERSION;
import static org.elasticsearch.indices.recovery.RecoveryCancelledException.RECOVERY_CANCELLED_EXCEPTION_VERSION;
import static org.elasticsearch.search.crossproject.CrossProjectIndexExpressionsRewriter.NO_MATCHING_PROJECT_EXCEPTION_VERSION;
import static org.elasticsearch.search.crossproject.InvalidProjectRoutingException.INVALID_PROJECT_ROUTING_EXCEPTION_VERSION;
import static org.elasticsearch.snapshots.ShardRestoringException.SHARD_RESTORING_EXCEPTION_VERSION;

/**
 * A base class for all elasticsearch exceptions.
 */
public class ElasticsearchException extends RuntimeException implements ToXContentFragment, Writeable {

    /**
     * Passed in the {@link Params} of {@link #generateThrowableXContent(XContentBuilder, Params, Throwable)}
     * to control if the {@code caused_by} element should render. Unlike most parameters to {@code toXContent} methods this parameter is
     * internal only and not available as a URL parameter.
     */
    public static final String REST_EXCEPTION_SKIP_CAUSE = "rest.exception.cause.skip";
    /**
     * Passed in the {@link Params} of {@link #generateThrowableXContent(XContentBuilder, Params, Throwable)}
     * to control if the {@code stack_trace} element should render. Unlike most parameters to {@code toXContent} methods this parameter is
     * internal only and not available as a URL parameter. Use the {@code error_trace} parameter instead.
     */
    public static final String REST_EXCEPTION_SKIP_STACK_TRACE = "rest.exception.stacktrace.skip";
    public static final boolean REST_EXCEPTION_SKIP_STACK_TRACE_DEFAULT = true;
    private static final boolean REST_EXCEPTION_SKIP_CAUSE_DEFAULT = false;
    private static final String INDEX_METADATA_KEY = "es.index";
    private static final String INDEX_METADATA_KEY_UUID = "es.index_uuid";
    private static final String SHARD_METADATA_KEY = "es.shard";
    private static final String RESOURCE_METADATA_TYPE_KEY = "es.resource.type";
    private static final String RESOURCE_METADATA_ID_KEY = "es.resource.id";

    private static final String TYPE = "type";
    private static final String REASON = "reason";
    private static final String TIMED_OUT = "timed_out";
    private static final String CAUSED_BY = "caused_by";
    private static final ParseField SUPPRESSED = new ParseField("suppressed");
    public static final Throwable[] NO_ADDITIONAL_SUPPRESSED = new Throwable[0];
    public static final String STACK_TRACE = "stack_trace";
    private static final String HEADER = "header";
    private static final String ERROR = "error";
    private static final String ROOT_CAUSE = "root_cause";

    static final String TIMED_OUT_HEADER = "X-Timed-Out";
    static final String EXCEPTION_TYPE_HEADER = "X-Elastic-App-Exception";

    private static final Map<Integer, CheckedFunction<StreamInput, ? extends ElasticsearchException, IOException>> ID_TO_SUPPLIER;
    private static final Map<Class<? extends ElasticsearchException>, ElasticsearchExceptionHandle> CLASS_TO_ELASTICSEARCH_EXCEPTION_HANDLE;
    private final Map<String, List<String>> metadata = new HashMap<>();
    private final Map<String, List<String>> bodyHeaders = new HashMap<>();
    private final Map<String, List<String>> httpHeaders = new HashMap<>();

    /**
     * Construct a <code>ElasticsearchException</code> with the specified cause exception.
     */
    @SuppressWarnings("this-escape")
    public ElasticsearchException(Throwable cause) {
        super(cause);
    }

    /**
     * Construct a <code>ElasticsearchException</code> with the specified detail message.
     *
     * The message can be parameterized using <code>{}</code> as placeholders for the given
     * arguments
     *
     * @param msg  the detail message
     * @param args the arguments for the message
     */
    @SuppressWarnings("this-escape")
    public ElasticsearchException(String msg, Object... args) {
        super(LoggerMessageFormat.format(msg, args));
    }

    /**
     * Construct a <code>ElasticsearchException</code> with the specified detail message
     * and nested exception.
     *
     * The message can be parameterized using <code>{}</code> as placeholders for the given
     * arguments
     *
     * @param msg   the detail message
     * @param cause the nested exception
     * @param args  the arguments for the message
     */
    @SuppressWarnings("this-escape")
    public ElasticsearchException(String msg, Throwable cause, Object... args) {
        super(LoggerMessageFormat.format(msg, args), cause);
    }

    @SuppressWarnings("this-escape")
    public ElasticsearchException(StreamInput in) throws IOException {
        super(in.readOptionalString(), in.readException());
        readStackTrace(this, in);
        bodyHeaders.putAll(in.readMapOfLists(StreamInput::readString));
        metadata.putAll(in.readMapOfLists(StreamInput::readString));
    }

    private void maybeAddErrorHeaders() {
        if (isTimeout()) {
            // see https://www.rfc-editor.org/rfc/rfc8941.html#section-4.1.9 for booleans in structured headers
            bodyHeaders.put(TIMED_OUT_HEADER, List.of("?1"));
        }
        if (httpHeaders.containsKey(EXCEPTION_TYPE_HEADER) == false) {
            // TODO: cache unwrapping the cause? we do this in several places...
            Throwable cause = unwrapCause();
            RestStatus status = ExceptionsHelper.status(cause);
            if (status.getStatus() >= 500) {
                httpHeaders.put(EXCEPTION_TYPE_HEADER, List.of(cause.getClass().getSimpleName()));
            }
        }
    }

    /**
     * Adds a new piece of metadata with the given key.
     * If the provided key is already present, the corresponding metadata will be replaced
     */
    public void addMetadata(String key, String... values) {
        addMetadata(key, Arrays.asList(values));
    }

    /**
     * Adds a new piece of metadata with the given key.
     * If the provided key is already present, the corresponding metadata will be replaced
     */
    public void addMetadata(String key, List<String> values) {
        // we need to enforce this otherwise bw comp doesn't work properly, as "es." was the previous criteria to split headers in two sets
        if (key.startsWith("es.") == false) {
            throw new IllegalArgumentException("exception metadata must start with [es.], found [" + key + "] instead");
        }
        this.metadata.put(key, values);
    }

    /**
     * Returns a set of all metadata keys on this exception
     */
    public Set<String> getMetadataKeys() {
        return metadata.keySet();
    }

    /**
     * Returns the list of metadata values for the given key or {@code null} if no metadata for the
     * given key exists.
     */
    public List<String> getMetadata(String key) {
        return metadata.get(key);
    }

    protected Map<String, List<String>> getMetadata() {
        return metadata;
    }

    /**
     * Adds a new header with the given key that is part of the response body and http headers.
     * This method will replace existing header if a header with the same key already exists
     */
    public void addBodyHeader(String key, List<String> value) {
        // we need to enforce this otherwise bw comp doesn't work properly, as "es." was the previous criteria to split headers in two sets
        if (key.startsWith("es.")) {
            throw new IllegalArgumentException("exception headers must not start with [es.], found [" + key + "] instead");
        }
        this.bodyHeaders.put(key, value);
    }

    /**
     * Adds a new header with the given key that is part of the response body and http headers.
     * This method will replace existing header if a header with the same key already exists
     */
    public void addBodyHeader(String key, String... value) {
        addBodyHeader(key, Arrays.asList(value));
    }

    /**
     * Returns a set of all body header keys on this exception
     */
    public Set<String> getBodyHeaderKeys() {
        maybeAddErrorHeaders();
        return bodyHeaders.keySet();
    }

    /**
     * Returns the list of body header values for the given key or {@code null} if no header for the
     * given key exists.
     */
    public List<String> getBodyHeader(String key) {
        maybeAddErrorHeaders();
        return bodyHeaders.get(key);
    }

    protected Map<String, List<String>> getBodyHeaders() {
        maybeAddErrorHeaders();
        return bodyHeaders;
    }

    /**
     * Adds a new http header with the given key.
     * This method will replace existing http header if a header with the same key already exists
     */
    public void addHttpHeader(String key, List<String> value) {
        this.httpHeaders.put(key, value);
    }

    /**
     * Adds a new http header with the given key.
     * This method will replace existing http header if a header with the same key already exists
     */
    public void addHttpHeader(String key, String... value) {
        this.httpHeaders.put(key, List.of(value));
    }

    /**
     * Returns a set of all body header keys on this exception
     */
    public Set<String> getHttpHeaderKeys() {
        maybeAddErrorHeaders();
        return httpHeaders.keySet();
    }

    /**
     * Returns the list of http header values for the given key or {@code null} if no header for the
     * given key exists.
     */
    public List<String> getHttpHeader(String key) {
        maybeAddErrorHeaders();
        return httpHeaders.get(key);
    }

    protected Map<String, List<String>> getHttpHeaders() {
        maybeAddErrorHeaders();
        return httpHeaders;
    }

    /**
     * Returns the rest status code associated with this exception.
     */
    public RestStatus status() {
        Throwable cause = unwrapCause();
        if (cause == this) {
            return RestStatus.INTERNAL_SERVER_ERROR;
        } else {
            return ExceptionsHelper.status(cause);
        }
    }

    /**
     * Returns whether this exception represents a timeout.
     */
    public boolean isTimeout() {
        return false;
    }

    /**
     * Unwraps the actual cause from the exception for cases when the exception is a
     * {@link ElasticsearchWrapperException}.
     *
     * @see ExceptionsHelper#unwrapCause(Throwable)
     */
    public Throwable unwrapCause() {
        return ExceptionsHelper.unwrapCause(this);
    }

    /**
     * Return the detail message, including the message from the nested exception
     * if there is one.
     */
    public String getDetailedMessage() {
        if (getCause() != null) {
            StringBuilder sb = new StringBuilder();
            sb.append(this).append("; ");
            if (getCause() instanceof ElasticsearchException) {
                sb.append(((ElasticsearchException) getCause()).getDetailedMessage());
            } else {
                sb.append(getCause());
            }
            return sb.toString();
        } else {
            return super.toString();
        }
    }

    /**
     * Retrieve the innermost cause of this exception, if none, returns the current exception.
     */
    public Throwable getRootCause() {
        Throwable rootCause = this;
        Throwable cause = getCause();
        while (cause != null && cause != rootCause) {
            rootCause = cause;
            cause = cause.getCause();
        }
        return rootCause;
    }

    @Override
    public final void writeTo(StreamOutput out) throws IOException {
        writeTo(out, createNestingFunction(0, () -> {}));
    }

    private static Writer<Throwable> createNestingFunction(int thisLevel, Runnable nestedExceptionLimitCallback) {
        return createNestingFunction(thisLevel, nestedExceptionLimitCallback, NO_ADDITIONAL_SUPPRESSED, true);
    }

    private static Writer<Throwable> createNestingFunction(
        int thisLevel,
        Runnable nestedExceptionLimitCallback,
        Throwable[] additionalSuppressed,
        boolean includeStackTraces
    ) {
        int nextLevel = thisLevel + 1;
        return (o, t) -> {
            writeException(t.getCause(), o, nextLevel, nestedExceptionLimitCallback, NO_ADDITIONAL_SUPPRESSED, includeStackTraces);
            writeStackTraces(
                t,
                o,
                (no, nt) -> writeException(nt, no, nextLevel, nestedExceptionLimitCallback, NO_ADDITIONAL_SUPPRESSED, includeStackTraces),
                additionalSuppressed,
                includeStackTraces
            );
        };
    }

    protected void writeTo(StreamOutput out, Writer<Throwable> nestedExceptionsWriter) throws IOException {
        out.writeOptionalString(this.getMessage());
        nestedExceptionsWriter.write(out, this);
        out.writeMap(bodyHeaders, StreamOutput::writeStringCollection);
        out.writeMap(metadata, StreamOutput::writeStringCollection);
    }

    public static ElasticsearchException readException(StreamInput input, int id) throws IOException {
        CheckedFunction<StreamInput, ? extends ElasticsearchException, IOException> elasticsearchException = ID_TO_SUPPLIER.get(id);
        if (elasticsearchException == null) {
            throw new IllegalStateException("unknown exception for id: " + id);
        }
        return elasticsearchException.apply(input);
    }

    /**
     * Returns <code>true</code> iff the given class is a registered for an exception to be read.
     */
    public static boolean isRegistered(Class<? extends Throwable> exception, TransportVersion version) {
        ElasticsearchExceptionHandle elasticsearchExceptionHandle = CLASS_TO_ELASTICSEARCH_EXCEPTION_HANDLE.get(exception);
        if (elasticsearchExceptionHandle != null) {
            return version.supports(elasticsearchExceptionHandle.minimumCompatible);
        }
        return false;
    }

    static Set<Class<? extends ElasticsearchException>> getRegisteredKeys() { // for testing
        return CLASS_TO_ELASTICSEARCH_EXCEPTION_HANDLE.keySet();
    }

    /**
     * Returns the serialization id the given exception.
     */
    public static int getId(Class<? extends ElasticsearchException> exception) {
        return CLASS_TO_ELASTICSEARCH_EXCEPTION_HANDLE.get(exception).id;
    }

    @Override
    public final XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        return toXContent(builder, params, 0, NO_ADDITIONAL_SUPPRESSED);
    }

    /**
     * Equivalent to {@link org.elasticsearch.xcontent.ToXContent#toXContent(XContentBuilder, Params)} except that it limits nesting depth
     * so that it can avoid stackoverflow errors.
     *
     * @param additionalSuppressed rendered after this exception's own suppressed exceptions, see
     *                             {@link #generateThrowableXContent(XContentBuilder, Params, Throwable, Throwable[])}
     */
    protected XContentBuilder toXContent(XContentBuilder builder, Params params, int nestedLevel, Throwable[] additionalSuppressed)
        throws IOException {
        Throwable ex = ExceptionsHelper.unwrapCause(this);
        if (ex != this) {
            generateThrowableXContent(builder, params, this, nestedLevel, additionalSuppressed);
        } else {
            innerToXContent(builder, params, this, bodyHeaders, metadata, getCause(), nestedLevel, additionalSuppressed);
        }
        return builder;
    }

    protected static void innerToXContent(
        XContentBuilder builder,
        Params params,
        Throwable throwable,
        Map<String, List<String>> headers,
        Map<String, List<String>> metadata,
        Throwable cause,
        int nestedLevel
    ) throws IOException {
        innerToXContent(builder, params, throwable, headers, metadata, cause, nestedLevel, NO_ADDITIONAL_SUPPRESSED);
    }

    protected static void innerToXContent(
        XContentBuilder builder,
        Params params,
        Throwable throwable,
        Map<String, List<String>> headers,
        Map<String, List<String>> metadata,
        Throwable cause,
        int nestedLevel,
        Throwable[] additionalSuppressed
    ) throws IOException {

        if (nestedLevel > MAX_NESTED_EXCEPTION_LEVEL) {
            var terminalException = new IllegalStateException("too many nested exceptions");
            builder.field(TYPE, getExceptionName(terminalException));
            builder.field(REASON, terminalException.getMessage());
            return;
        }

        builder.field(TYPE, throwable instanceof ElasticsearchException e ? e.getExceptionName() : getExceptionName(throwable));
        builder.field(REASON, throwable.getMessage());

        // TODO: we could walk the exception chain to see if _any_ causes are timeouts?
        if (throwable instanceof ElasticsearchException exception && exception.isTimeout()) {
            builder.field(TIMED_OUT, true);
        }

        for (Map.Entry<String, List<String>> entry : metadata.entrySet()) {
            headerToXContent(builder, entry.getKey().substring("es.".length()), entry.getValue());
        }

        if (throwable instanceof ElasticsearchException exception) {
            exception.metadataToXContent(builder, params);
        }

        if (cause != null && params.paramAsBoolean(REST_EXCEPTION_SKIP_CAUSE, REST_EXCEPTION_SKIP_CAUSE_DEFAULT) == false) {
            builder.startObject(CAUSED_BY);
            generateThrowableXContent(builder, params, cause, nestedLevel + 1);
            builder.endObject();
        }

        if (headers.isEmpty() == false) {
            builder.startObject(HEADER);
            for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
                headerToXContent(builder, entry.getKey(), entry.getValue());
            }
            builder.endObject();
        }

        if (params.paramAsBoolean(REST_EXCEPTION_SKIP_STACK_TRACE, REST_EXCEPTION_SKIP_STACK_TRACE_DEFAULT) == false) {
            builder.field(STACK_TRACE, ExceptionsHelper.stackTrace(throwable, additionalSuppressed));
        }

        Throwable[] allSuppressed = throwable.getSuppressed();
        if (allSuppressed.length + additionalSuppressed.length > 0) {
            builder.startArray(SUPPRESSED.getPreferredName());
            for (Throwable suppressed : allSuppressed) {
                builder.startObject();
                generateThrowableXContent(builder, params, suppressed, nestedLevel + 1);
                builder.endObject();
            }
            for (Throwable suppressed : additionalSuppressed) {
                builder.startObject();
                generateThrowableXContent(builder, params, suppressed, nestedLevel + 1);
                builder.endObject();
            }
            builder.endArray();
        }
    }

    private static void headerToXContent(XContentBuilder builder, String key, List<String> values) throws IOException {
        if (values != null && values.isEmpty() == false) {
            if (values.size() == 1) {
                builder.field(key, values.get(0));
            } else {
                builder.startArray(key);
                for (String value : values) {
                    builder.value(value);
                }
                builder.endArray();
            }
        }
    }

    /**
     * Renders additional per exception information into the XContent
     */
    protected void metadataToXContent(XContentBuilder builder, Params params) throws IOException {}

    /**
     * Generate a {@link ElasticsearchException} from a {@link XContentParser}. This does not
     * return the original exception type (ie NodeClosedException for example) but just wraps
     * the type, the reason and the cause of the exception. It also recursively parses the
     * tree structure of the cause, returning it as a tree structure of {@link ElasticsearchException}
     * instances.
     */
    public static ElasticsearchException fromXContent(XContentParser parser) throws IOException {
        XContentParser.Token token = parser.nextToken();
        ensureExpectedToken(XContentParser.Token.FIELD_NAME, token, parser);
        return innerFromXContent(parser, false);
    }

    public static ElasticsearchException innerFromXContent(XContentParser parser, boolean parseRootCauses) throws IOException {
        XContentParser.Token token = parser.currentToken();
        ensureExpectedToken(XContentParser.Token.FIELD_NAME, token, parser);

        String type = null, reason = null, stack = null;
        ElasticsearchException cause = null;
        Map<String, List<String>> metadata = new HashMap<>();
        Map<String, List<String>> headers = new HashMap<>();
        List<ElasticsearchException> rootCauses = new ArrayList<>();
        List<ElasticsearchException> suppressed = new ArrayList<>();

        for (; token == XContentParser.Token.FIELD_NAME; token = parser.nextToken()) {
            String currentFieldName = parser.currentName();
            token = parser.nextToken();

            if (token.isValue()) {
                if (TYPE.equals(currentFieldName)) {
                    type = parser.text();
                } else if (REASON.equals(currentFieldName)) {
                    reason = parser.text();
                } else if (STACK_TRACE.equals(currentFieldName)) {
                    stack = parser.text();
                } else if (token == XContentParser.Token.VALUE_STRING) {
                    metadata.put(currentFieldName, Collections.singletonList(parser.text()));
                }
            } else if (token == XContentParser.Token.START_OBJECT) {
                if (CAUSED_BY.equals(currentFieldName)) {
                    cause = fromXContent(parser);
                } else if (HEADER.equals(currentFieldName)) {
                    while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                        if (token == XContentParser.Token.FIELD_NAME) {
                            currentFieldName = parser.currentName();
                        } else {
                            List<String> values = headers.getOrDefault(currentFieldName, new ArrayList<>());
                            if (token == XContentParser.Token.VALUE_STRING) {
                                values.add(parser.text());
                            } else if (token == XContentParser.Token.START_ARRAY) {
                                while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
                                    if (token == XContentParser.Token.VALUE_STRING) {
                                        values.add(parser.text());
                                    } else {
                                        parser.skipChildren();
                                    }
                                }
                            } else if (token == XContentParser.Token.START_OBJECT) {
                                parser.skipChildren();
                            }
                            headers.put(currentFieldName, values);
                        }
                    }
                } else {
                    // Any additional metadata object added by the metadataToXContent method is ignored
                    // and skipped, so that the parser does not fail on unknown fields. The parser only
                    // support metadata key-pairs and metadata arrays of values.
                    parser.skipChildren();
                }
            } else if (token == XContentParser.Token.START_ARRAY) {
                if (parseRootCauses && ROOT_CAUSE.equals(currentFieldName)) {
                    while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
                        rootCauses.add(fromXContent(parser));
                    }
                } else if (SUPPRESSED.match(currentFieldName, parser.getDeprecationHandler())) {
                    while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
                        suppressed.add(fromXContent(parser));
                    }
                } else {
                    // Parse the array and add each item to the corresponding list of metadata.
                    // Arrays of objects are not supported yet and just ignored and skipped.
                    List<String> values = new ArrayList<>();
                    while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
                        if (token == XContentParser.Token.VALUE_STRING) {
                            values.add(parser.text());
                        } else {
                            parser.skipChildren();
                        }
                    }
                    if (values.size() > 0) {
                        if (metadata.containsKey(currentFieldName)) {
                            values.addAll(metadata.get(currentFieldName));
                        }
                        metadata.put(currentFieldName, values);
                    }
                }
            }
        }

        ElasticsearchException e = new ElasticsearchException(buildMessage(type, reason, stack), cause);
        for (Map.Entry<String, List<String>> entry : metadata.entrySet()) {
            // subclasses can print out additional metadata through the metadataToXContent method. Simple key-value pairs will be
            // parsed back and become part of this metadata set, while objects and arrays are not supported when parsing back.
            // Those key-value pairs become part of the metadata set and inherit the "es." prefix as that is currently required
            // by addMetadata. The prefix will get stripped out when printing metadata out so it will be effectively invisible.
            // TODO move subclasses that print out simple metadata to using addMetadata directly and support also numbers and booleans.
            // TODO rename metadataToXContent and have only SearchPhaseExecutionException use it, which prints out complex objects
            e.addMetadata("es." + entry.getKey(), entry.getValue());
        }
        for (Map.Entry<String, List<String>> header : headers.entrySet()) {
            e.addBodyHeader(header.getKey(), header.getValue());
        }

        // Adds root causes as suppressed exception. This way they are not lost
        // after parsing and can be retrieved using getSuppressed() method.
        for (ElasticsearchException rootCause : rootCauses) {
            e.addSuppressed(rootCause);
        }
        for (ElasticsearchException s : suppressed) {
            e.addSuppressed(s);
        }
        return e;
    }

    /**
     * Static toXContent helper method that renders {@link org.elasticsearch.ElasticsearchException} or {@link Throwable} instances
     * as XContent, delegating the rendering to {@link #toXContent(XContentBuilder, Params)}
     * or {@link #innerToXContent(XContentBuilder, Params, Throwable, Map, Map, Throwable, int)}.
     *
     * This method is usually used when the {@link Throwable} is rendered as a part of another XContent object, and its result can
     * be parsed back using the {@link #fromXContent(XContentParser)} method.
     */
    public static void generateThrowableXContent(XContentBuilder builder, Params params, Throwable t) throws IOException {
        generateThrowableXContent(builder, params, t, 0);
    }

    /**
     * Like {@link #generateThrowableXContent(XContentBuilder, Params, Throwable)} but renders {@code additionalSuppressed} after the
     * suppressed exceptions of {@code t}, as if they had been added to it with {@link Throwable#addSuppressed}. Use this instead of
     * {@link Throwable#addSuppressed} when {@code t} may be shared by many responses, so that each response gets its own extra entries.
     */
    public static void generateThrowableXContent(XContentBuilder builder, Params params, Throwable t, Throwable[] additionalSuppressed)
        throws IOException {
        generateThrowableXContent(builder, params, t, 0, additionalSuppressed);
    }

    /**
     * Equivalent to {@link #generateThrowableXContent(XContentBuilder, Params, Throwable)} but limits nesting depth
     * so that it can avoid stackoverflow errors.
     */
    protected static void generateThrowableXContent(XContentBuilder builder, Params params, Throwable t, int nestedLevel)
        throws IOException {
        generateThrowableXContent(builder, params, t, nestedLevel, NO_ADDITIONAL_SUPPRESSED);
    }

    /**
     * Equivalent to {@link #generateThrowableXContent(XContentBuilder, Params, Throwable, Throwable[])} but limits nesting depth
     * so that it can avoid stackoverflow errors.
     */
    protected static void generateThrowableXContent(
        XContentBuilder builder,
        Params params,
        Throwable t,
        int nestedLevel,
        Throwable[] additionalSuppressed
    ) throws IOException {
        t = ExceptionsHelper.unwrapCause(t);

        if (t instanceof ElasticsearchException) {
            ((ElasticsearchException) t).toXContent(builder, params, nestedLevel, additionalSuppressed);
        } else {
            innerToXContent(builder, params, t, emptyMap(), emptyMap(), t.getCause(), nestedLevel, additionalSuppressed);
        }
    }

    /**
     * Render any exception as a xcontent, encapsulated within a field or object named "error". The level of details that are rendered
     * depends on the value of the "detailed" parameter: when it's false only a simple message based on the type and message of the
     * exception is rendered. When it's true all detail are provided including guesses root causes, cause and potentially stack
     * trace.
     *
     * This method is usually used when the {@link Exception} is rendered as a full XContent object, and its output can be parsed
     * by the {@link #failureFromXContent(XContentParser)} method.
     */
    public static XContentBuilder generateFailureXContent(XContentBuilder builder, Params params, @Nullable Exception e, boolean detailed)
        throws IOException {
        if (builder.getRestApiVersion() == RestApiVersion.V_8) {
            if (e == null) {
                return builder.field(ERROR, "unknown");
            }
            if (detailed == false) {
                return generateNonDetailedFailureXContentV8(builder, e);
            }
            // else fallthrough
        }

        if (e == null) {
            // No exception to render as an error
            builder.startObject(ERROR);
            builder.field(TYPE, "unknown");
            builder.field(REASON, "unknown");
            return builder.endObject();
        }

        if (detailed == false) {
            // just render the type & message
            Throwable t = ExceptionsHelper.unwrapCause(e);
            builder.startObject(ERROR);
            builder.field(TYPE, getExceptionName(t));
            builder.field(REASON, t.getMessage());
            return builder.endObject();
        }

        // Render the exception with all details
        final ElasticsearchException[] rootCauses = ElasticsearchException.guessRootCauses(e);
        builder.startObject(ERROR);
        {
            builder.startArray(ROOT_CAUSE);
            for (ElasticsearchException rootCause : rootCauses) {
                builder.startObject();
                rootCause.toXContent(builder, new DelegatingMapParams(singletonMap(REST_EXCEPTION_SKIP_CAUSE, "true"), params));
                builder.endObject();
            }
            builder.endArray();
        }
        generateThrowableXContent(builder, params, e);
        return builder.endObject();
    }

    @UpdateForV10(owner = UpdateForV10.Owner.CORE_INFRA)    // remove V8 API
    private static XContentBuilder generateNonDetailedFailureXContentV8(XContentBuilder builder, @Nullable Exception e) throws IOException {
        String message = "No ElasticsearchException found";
        Throwable t = e;
        for (int counter = 0; counter < 10 && t != null; counter++) {
            if (t instanceof ElasticsearchException) {
                message = t.getClass().getSimpleName() + "[" + t.getMessage() + "]";
                break;
            }
            t = t.getCause();
        }
        return builder.field(ERROR, message);
    }

    /**
     * Parses the output of {@link #generateFailureXContent(XContentBuilder, Params, Exception, boolean)}
     */
    public static ElasticsearchException failureFromXContent(XContentParser parser) throws IOException {
        XContentParser.Token token = parser.currentToken();
        ensureFieldName(parser, token, ERROR);

        token = parser.nextToken();
        if (token.isValue()) {
            return new ElasticsearchException(buildMessage("exception", parser.text(), null));
        }

        ensureExpectedToken(XContentParser.Token.START_OBJECT, token, parser);
        token = parser.nextToken();

        // Root causes are parsed in the innerFromXContent() and are added as suppressed exceptions.
        return innerFromXContent(parser, true);
    }

    /**
     * Returns the root cause of this exception or multiple if different shards caused different exceptions
     */
    public ElasticsearchException[] guessRootCauses() {
        final Throwable cause = getCause();
        if (cause instanceof ElasticsearchException ese) {
            return ese.guessRootCauses();
        }
        return new ElasticsearchException[] { this };
    }

    /**
     * Returns the root cause of this exception or multiple if different shards caused different exceptions.
     * If the given exception is not an instance of {@link org.elasticsearch.ElasticsearchException} an empty array
     * is returned.
     */
    public static ElasticsearchException[] guessRootCauses(Throwable t) {
        Throwable ex = ExceptionsHelper.unwrapCause(t);
        if (ex instanceof ElasticsearchException) {
            // ElasticsearchException knows how to guess its own root cause
            return ((ElasticsearchException) ex).guessRootCauses();
        }
        if (ex instanceof XContentParseException) {
            /*
             * We'd like to unwrap parsing exceptions to the inner-most
             * parsing exception because that is generally the most interesting
             * exception to return to the user. If that exception is caused by
             * an ElasticsearchException we'd like to keep unwrapping because
             * ElasticsearchExceptions tend to contain useful information for
             * the user.
             */
            Throwable cause = ex.getCause();
            if (cause != null) {
                if (cause instanceof XContentParseException || cause instanceof ElasticsearchException) {
                    return guessRootCauses(ex.getCause());
                }
            }
        }
        return new ElasticsearchException[] { new ElasticsearchException(ex.getMessage(), ex) {
            @Override
            protected String getExceptionName() {
                return getExceptionName(getCause());
            }
        } };
    }

    protected String getExceptionName() {
        return getExceptionName(this);
    }

    /**
     * Returns a underscore case name for the given exception. This method strips {@code Elasticsearch} prefixes from exception names.
     */
    public static String getExceptionName(Throwable ex) {
        return getExceptionName(ex.getClass());
    }

    public static String getExceptionName(Class<? extends Throwable> clazz) {
        String simpleName = clazz.getSimpleName();
        // TODO: do we really need to make the exception name in underscore casing?
        return toUnderscoreCase(simpleName, simpleName.startsWith("Elasticsearch") ? "Elasticsearch".length() : 0);
    }

    static String buildMessage(String type, String reason, String stack) {
        return "Elasticsearch exception ["
            + TYPE
            + "="
            + type
            + ", "
            + REASON
            + "="
            + reason
            + (stack == null ? "" : (", " + STACK_TRACE + "=" + stack))
            + "]";
    }

    @Override
    public String toString() {
        return (metadata.containsKey(INDEX_METADATA_KEY)
            ? (getIndex() + (metadata.containsKey(SHARD_METADATA_KEY) ? "[" + getShardId() + "] " : " "))
            : "") + super.toString().trim();
    }

    /**
     * Deserializes stacktrace elements as well as suppressed exceptions from the given output stream and
     * adds it to the given exception.
     */
    public static <T extends Throwable> T readStackTrace(T throwable, StreamInput in) throws IOException {
        throwable.setStackTrace(in.readArray(i -> {
            final String declaringClasss = i.readString();
            final String fileName = i.readOptionalString();
            final String methodName = i.readString();
            final int lineNumber = i.readVInt();
            return new StackTraceElement(declaringClasss, methodName, fileName, lineNumber);
        }, StackTraceElement[]::new));

        int numSuppressed = in.readVInt();
        for (int i = 0; i < numSuppressed; i++) {
            throwable.addSuppressed(in.readException());
        }
        return throwable;
    }

    /**
     * Serializes the given exceptions stacktrace elements as well as it's suppressed exceptions to the given output stream.
     */
    private static void writeStackTraces(
        Throwable throwable,
        StreamOutput out,
        Writer<Throwable> exceptionWriter,
        Throwable[] additionalSuppressed,
        boolean includeStackTraces
    ) throws IOException {
        if (includeStackTraces) {
            out.writeArray((o, v) -> {
                o.writeString(v.getClassName());
                o.writeOptionalString(v.getFileName());
                o.writeString(v.getMethodName());
                o.writeVInt(v.getLineNumber());
            }, throwable.getStackTrace());
        } else {
            // an empty array, without materializing the stack trace
            out.writeVInt(0);
        }
        Throwable[] suppressed = throwable.getSuppressed();
        if (additionalSuppressed.length == 0) {
            out.writeArray(exceptionWriter, suppressed);
        } else {
            out.writeVInt(suppressed.length + additionalSuppressed.length);
            for (Throwable s : suppressed) {
                exceptionWriter.write(out, s);
            }
            for (Throwable s : additionalSuppressed) {
                exceptionWriter.write(out, s);
            }
        }
    }

    /**
     * Writes the specified {@code throwable} to {@link StreamOutput} {@code output}.
     */
    public static void writeException(Throwable throwable, StreamOutput output) throws IOException {
        writeException(throwable, output, () -> {});
    }

    /**
     * Like {@link #writeException(Throwable, StreamOutput)} but writes {@code additionalSuppressed} after the suppressed exceptions of
     * {@code throwable}, as if they had been added to it with {@link Throwable#addSuppressed}. Use this instead of
     * {@link Throwable#addSuppressed} when {@code throwable} may be shared by many responses, so that each response gets its own extra
     * entries.
     */
    public static void writeException(Throwable throwable, StreamOutput output, Throwable[] additionalSuppressed) throws IOException {
        writeException(throwable, output, 0, () -> {}, additionalSuppressed, true);
    }

    /**
     * Like {@link #writeException(Throwable, StreamOutput)} but writes the {@code throwable}, its causes and its suppressed exceptions
     * as if their stack traces were empty. Reading it back gives exceptions that have no stack trace, and that are otherwise the same.
     * Use this for an exception that is kept in its serialized form only to be rendered later without its stack trace, as the stack
     * trace is most of the size of a serialized exception.
     */
    public static void writeExceptionWithoutStackTrace(Throwable throwable, StreamOutput output) throws IOException {
        writeException(throwable, output, 0, () -> {}, NO_ADDITIONAL_SUPPRESSED, false);
    }

    static void writeException(Throwable throwable, StreamOutput output, Runnable nestedExceptionLimitCallback) throws IOException {
        writeException(throwable, output, 0, nestedExceptionLimitCallback);
    }

    private static final int MAX_NESTED_EXCEPTION_LEVEL = 100;

    private static void writeException(Throwable throwable, StreamOutput output, int nestedLevel, Runnable nestedExceptionLimitCallback)
        throws IOException {
        writeException(throwable, output, nestedLevel, nestedExceptionLimitCallback, NO_ADDITIONAL_SUPPRESSED, true);
    }

    private static void writeException(
        Throwable throwable,
        StreamOutput output,
        int nestedLevel,
        Runnable nestedExceptionLimitCallback,
        Throwable[] additionalSuppressed,
        boolean includeStackTraces
    ) throws IOException {
        if (nestedLevel > MAX_NESTED_EXCEPTION_LEVEL) {
            nestedExceptionLimitCallback.run();
            writeException(new IllegalStateException("too many nested exceptions"), output);
            return;
        }

        if (throwable == null) {
            output.writeBoolean(false);
            return;
        }

        output.writeBoolean(true);

        boolean writeCause = true;
        boolean writeMessage = true;
        if (throwable instanceof CorruptIndexException cie) {
            output.writeVInt(1);
            output.writeOptionalString(cie.getOriginalMessage());
            output.writeOptionalString(cie.getResourceDescription());
            writeMessage = false;
        } else if (throwable instanceof IndexFormatTooNewException iftne) {
            output.writeVInt(2);
            output.writeOptionalString(iftne.getResourceDescription());
            output.writeInt(iftne.getVersion());
            output.writeInt(iftne.getMinVersion());
            output.writeInt(iftne.getMaxVersion());
            writeMessage = false;
            writeCause = false;
        } else if (throwable instanceof IndexFormatTooOldException t) {
            output.writeVInt(3);
            output.writeOptionalString(t.getResourceDescription());
            if (t.getVersion() == null) {
                output.writeBoolean(false);
                output.writeOptionalString(t.getReason());
            } else {
                output.writeBoolean(true);
                output.writeInt(t.getVersion());
                output.writeInt(t.getMinVersion());
                output.writeInt(t.getMaxVersion());
            }
            writeMessage = false;
            writeCause = false;
        } else if (throwable instanceof NullPointerException) {
            output.writeVInt(4);
            writeCause = false;
        } else if (throwable instanceof NumberFormatException) {
            output.writeVInt(5);
            writeCause = false;
        } else if (throwable instanceof IllegalArgumentException) {
            output.writeVInt(6);
        } else if (throwable instanceof AlreadyClosedException) {
            output.writeVInt(7);
        } else if (throwable instanceof EOFException) {
            output.writeVInt(8);
            writeCause = false;
        } else if (throwable instanceof SecurityException) {
            output.writeVInt(9);
        } else if (throwable instanceof StringIndexOutOfBoundsException) {
            output.writeVInt(10);
            writeCause = false;
        } else if (throwable instanceof ArrayIndexOutOfBoundsException) {
            output.writeVInt(11);
            writeCause = false;
        } else if (throwable instanceof FileNotFoundException) {
            output.writeVInt(12);
            writeCause = false;
        } else if (throwable instanceof FileSystemException fse) {
            output.writeVInt(13);
            if (throwable instanceof NoSuchFileException) {
                output.writeVInt(0);
            } else if (throwable instanceof NotDirectoryException) {
                output.writeVInt(1);
            } else if (throwable instanceof DirectoryNotEmptyException) {
                output.writeVInt(2);
            } else if (throwable instanceof AtomicMoveNotSupportedException) {
                output.writeVInt(3);
            } else if (throwable instanceof FileAlreadyExistsException) {
                output.writeVInt(4);
            } else if (throwable instanceof AccessDeniedException) {
                output.writeVInt(5);
            } else if (throwable instanceof FileSystemLoopException) {
                output.writeVInt(6);
            } else {
                output.writeVInt(7);
            }
            output.writeOptionalString(fse.getFile());
            output.writeOptionalString(fse.getOtherFile());
            output.writeOptionalString(fse.getReason());
            writeCause = false;
        } else if (throwable instanceof IllegalStateException) {
            output.writeVInt(14);
        } else if (throwable instanceof LockObtainFailedException) {
            output.writeVInt(15);
        } else if (throwable instanceof InterruptedException) {
            output.writeVInt(16);
            writeCause = false;
        } else if (throwable instanceof IOException) {
            output.writeVInt(17);
        } else if (throwable instanceof EsRejectedExecutionException eree) {
            output.writeVInt(18);
            output.writeBoolean(eree.isExecutorShutdown());
            writeCause = false;
        } else {
            ElasticsearchException ex;
            if (throwable instanceof ElasticsearchException ee && isRegistered(throwable.getClass(), output.getTransportVersion())) {
                ex = ee;
            } else {
                ex = new NotSerializableExceptionWrapper(throwable);
            }
            output.writeVInt(0);
            output.writeVInt(getId(ex.getClass()));
            ex.writeTo(output, createNestingFunction(nestedLevel, nestedExceptionLimitCallback, additionalSuppressed, includeStackTraces));
            return;
        }

        if (writeMessage) {
            output.writeOptionalString(throwable.getMessage());
        }
        if (writeCause) {
            writeException(
                throwable.getCause(),
                output,
                nestedLevel + 1,
                nestedExceptionLimitCallback,
                NO_ADDITIONAL_SUPPRESSED,
                includeStackTraces
            );
        }
        writeStackTraces(
            throwable,
            output,
            (o, t) -> writeException(t, o, nestedLevel + 1, nestedExceptionLimitCallback, NO_ADDITIONAL_SUPPRESSED, includeStackTraces),
            additionalSuppressed,
            includeStackTraces
        );
    }

    /**
     * Reads a {@code Throwable} from {@link StreamInput} {@code input}.
     */
    @Nullable
    @SuppressWarnings("unchecked")
    public static <T extends Throwable> T readException(StreamInput input) throws IOException {
        if (input.readBoolean()) {
            int key = input.readVInt();
            switch (key) {
                case 0:
                    int ord = input.readVInt();
                    return (T) readException(input, ord);
                case 1:
                    String msg1 = input.readOptionalString();
                    String resource1 = input.readOptionalString();
                    return (T) readStackTrace(new CorruptIndexException(msg1, resource1, readException(input)), input);
                case 2:
                    String resource2 = input.readOptionalString();
                    int version2 = input.readInt();
                    int minVersion2 = input.readInt();
                    int maxVersion2 = input.readInt();
                    return (T) readStackTrace(new IndexFormatTooNewException(resource2, version2, minVersion2, maxVersion2), input);
                case 3:
                    String resource3 = input.readOptionalString();
                    if (input.readBoolean()) {
                        int version3 = input.readInt();
                        int minVersion3 = input.readInt();
                        int maxVersion3 = input.readInt();
                        return (T) readStackTrace(new IndexFormatTooOldException(resource3, version3, minVersion3, maxVersion3), input);
                    } else {
                        String version3 = input.readOptionalString();
                        return (T) readStackTrace(new IndexFormatTooOldException(resource3, version3), input);
                    }
                case 4:
                    return (T) readStackTrace(new NullPointerException(input.readOptionalString()), input);
                case 5:
                    return (T) readStackTrace(new NumberFormatException(input.readOptionalString()), input);
                case 6:
                    return (T) readStackTrace(new IllegalArgumentException(input.readOptionalString(), readException(input)), input);
                case 7:
                    return (T) readStackTrace(new AlreadyClosedException(input.readOptionalString(), readException(input)), input);
                case 8:
                    return (T) readStackTrace(new EOFException(input.readOptionalString()), input);
                case 9:
                    return (T) readStackTrace(new SecurityException(input.readOptionalString(), readException(input)), input);
                case 10:
                    return (T) readStackTrace(new StringIndexOutOfBoundsException(input.readOptionalString()), input);
                case 11:
                    return (T) readStackTrace(new ArrayIndexOutOfBoundsException(input.readOptionalString()), input);
                case 12:
                    return (T) readStackTrace(new FileNotFoundException(input.readOptionalString()), input);
                case 13:
                    int subclass = input.readVInt();
                    String file = input.readOptionalString();
                    String other = input.readOptionalString();
                    String reason = input.readOptionalString();
                    input.readOptionalString(); // skip the msg - it's composed from file, other and reason
                    Exception exception = switch (subclass) {
                        case 0 -> new NoSuchFileException(file, other, reason);
                        case 1 -> new NotDirectoryException(file);
                        case 2 -> new DirectoryNotEmptyException(file);
                        case 3 -> new AtomicMoveNotSupportedException(file, other, reason);
                        case 4 -> new FileAlreadyExistsException(file, other, reason);
                        case 5 -> new AccessDeniedException(file, other, reason);
                        case 6 -> new FileSystemLoopException(file);
                        case 7 -> new FileSystemException(file, other, reason);
                        default -> throw new IllegalStateException("unknown FileSystemException with index " + subclass);
                    };
                    return (T) readStackTrace(exception, input);
                case 14:
                    return (T) readStackTrace(new IllegalStateException(input.readOptionalString(), readException(input)), input);
                case 15:
                    return (T) readStackTrace(new LockObtainFailedException(input.readOptionalString(), readException(input)), input);
                case 16:
                    return (T) readStackTrace(new InterruptedException(input.readOptionalString()), input);
                case 17:
                    return (T) readStackTrace(new IOException(input.readOptionalString(), readException(input)), input);
                case 18:
                    boolean isExecutorShutdown = input.readBoolean();
                    return (T) readStackTrace(new EsRejectedExecutionException(input.readOptionalString(), isExecutorShutdown), input);
                default:
                    throw new IOException("no such exception for id: " + key);
            }
        }
        return null;
    }

    /**
     * This is the list of Exceptions Elasticsearch can throw over the wire or save into a corruption marker. Each value in the enum is a
     * single exception tying the Class to an id for use of the encode side and the id back to a constructor for use on the decode side. As
     * such it's ok if the exceptions to change names so long as their constructor can still read the exception. Each exception is listed
     * in id order below. If you want to remove an exception leave a tombstone comment and mark the id as null in
     * ExceptionSerializationTests.testIds.ids.
     */
    private enum ElasticsearchExceptionHandle {
        INDEX_SHARD_SNAPSHOT_FAILED_EXCEPTION(
            org.elasticsearch.index.snapshots.IndexShardSnapshotFailedException.class,
            org.elasticsearch.index.snapshots.IndexShardSnapshotFailedException::new,
            0,
            TransportVersion.minimumCompatible()
        ),
        DFS_PHASE_EXECUTION_EXCEPTION(
            org.elasticsearch.search.dfs.DfsPhaseExecutionException.class,
            org.elasticsearch.search.dfs.DfsPhaseExecutionException::new,
            1,
            TransportVersion.minimumCompatible()
        ),
        EXECUTION_CANCELLED_EXCEPTION(
            org.elasticsearch.common.util.CancellableThreads.ExecutionCancelledException.class,
            org.elasticsearch.common.util.CancellableThreads.ExecutionCancelledException::new,
            2,
            TransportVersion.minimumCompatible()
        ),
        MASTER_NOT_DISCOVERED_EXCEPTION(
            org.elasticsearch.discovery.MasterNotDiscoveredException.class,
            org.elasticsearch.discovery.MasterNotDiscoveredException::new,
            3,
            TransportVersion.minimumCompatible()
        ),
        ELASTICSEARCH_SECURITY_EXCEPTION(
            org.elasticsearch.ElasticsearchSecurityException.class,
            org.elasticsearch.ElasticsearchSecurityException::new,
            4,
            TransportVersion.minimumCompatible()
        ),
        INDEX_SHARD_RESTORE_EXCEPTION(
            org.elasticsearch.index.snapshots.IndexShardRestoreException.class,
            org.elasticsearch.index.snapshots.IndexShardRestoreException::new,
            5,
            TransportVersion.minimumCompatible()
        ),
        INDEX_CLOSED_EXCEPTION(
            org.elasticsearch.indices.IndexClosedException.class,
            org.elasticsearch.indices.IndexClosedException::new,
            6,
            TransportVersion.minimumCompatible()
        ),
        BIND_HTTP_EXCEPTION(
            org.elasticsearch.http.BindHttpException.class,
            org.elasticsearch.http.BindHttpException::new,
            7,
            TransportVersion.minimumCompatible()
        ),
        REDUCE_SEARCH_PHASE_EXCEPTION(
            org.elasticsearch.action.search.ReduceSearchPhaseException.class,
            org.elasticsearch.action.search.ReduceSearchPhaseException::new,
            8,
            TransportVersion.minimumCompatible()
        ),
        NODE_CLOSED_EXCEPTION(
            org.elasticsearch.node.NodeClosedException.class,
            org.elasticsearch.node.NodeClosedException::new,
            9,
            TransportVersion.minimumCompatible()
        ),
        // 10 was for SnapshotFailedEngineException, never instantiated in 6.2.0+ and never thrown across clusters
        SHARD_NOT_FOUND_EXCEPTION(
            org.elasticsearch.index.shard.ShardNotFoundException.class,
            org.elasticsearch.index.shard.ShardNotFoundException::new,
            11,
            TransportVersion.minimumCompatible()
        ),
        CONNECT_TRANSPORT_EXCEPTION(
            org.elasticsearch.transport.ConnectTransportException.class,
            org.elasticsearch.transport.ConnectTransportException::new,
            12,
            TransportVersion.minimumCompatible()
        ),
        NOT_SERIALIZABLE_TRANSPORT_EXCEPTION(
            org.elasticsearch.transport.NotSerializableTransportException.class,
            org.elasticsearch.transport.NotSerializableTransportException::new,
            13,
            TransportVersion.minimumCompatible()
        ),
        RESPONSE_HANDLER_FAILURE_TRANSPORT_EXCEPTION(
            org.elasticsearch.transport.ResponseHandlerFailureTransportException.class,
            org.elasticsearch.transport.ResponseHandlerFailureTransportException::new,
            14,
            TransportVersion.minimumCompatible()
        ),
        INDEX_CREATION_EXCEPTION(
            org.elasticsearch.indices.IndexCreationException.class,
            org.elasticsearch.indices.IndexCreationException::new,
            15,
            TransportVersion.minimumCompatible()
        ),
        INDEX_NOT_FOUND_EXCEPTION(
            org.elasticsearch.index.IndexNotFoundException.class,
            org.elasticsearch.index.IndexNotFoundException::new,
            16,
            TransportVersion.minimumCompatible()
        ),
        ILLEGAL_SHARD_ROUTING_STATE_EXCEPTION(
            org.elasticsearch.cluster.routing.IllegalShardRoutingStateException.class,
            org.elasticsearch.cluster.routing.IllegalShardRoutingStateException::new,
            17,
            TransportVersion.minimumCompatible()
        ),
        BROADCAST_SHARD_OPERATION_FAILED_EXCEPTION(
            org.elasticsearch.action.support.broadcast.BroadcastShardOperationFailedException.class,
            org.elasticsearch.action.support.broadcast.BroadcastShardOperationFailedException::new,
            18,
            TransportVersion.minimumCompatible()
        ),
        RESOURCE_NOT_FOUND_EXCEPTION(
            org.elasticsearch.ResourceNotFoundException.class,
            org.elasticsearch.ResourceNotFoundException::new,
            19,
            TransportVersion.minimumCompatible()
        ),
        ACTION_TRANSPORT_EXCEPTION(
            org.elasticsearch.transport.ActionTransportException.class,
            org.elasticsearch.transport.ActionTransportException::new,
            20,
            TransportVersion.minimumCompatible()
        ),
        ELASTICSEARCH_GENERATION_EXCEPTION(
            org.elasticsearch.ElasticsearchGenerationException.class,
            org.elasticsearch.ElasticsearchGenerationException::new,
            21,
            TransportVersion.minimumCompatible()
        ),
        // 22 was CreateFailedEngineException
        INDEX_SHARD_STARTED_EXCEPTION(
            org.elasticsearch.index.shard.IndexShardStartedException.class,
            org.elasticsearch.index.shard.IndexShardStartedException::new,
            23,
            TransportVersion.minimumCompatible()
        ),
        SEARCH_CONTEXT_MISSING_EXCEPTION(
            org.elasticsearch.search.SearchContextMissingException.class,
            org.elasticsearch.search.SearchContextMissingException::new,
            24,
            TransportVersion.minimumCompatible()
        ),
        GENERAL_SCRIPT_EXCEPTION(
            org.elasticsearch.script.GeneralScriptException.class,
            org.elasticsearch.script.GeneralScriptException::new,
            25,
            TransportVersion.minimumCompatible()
        ),
        // 26 was BatchOperationException
        // 27 was SnapshotCreationException
        // 28 was DeleteFailedEngineException, deprecated in 6.0, removed in 7.0
        DOCUMENT_MISSING_EXCEPTION(
            org.elasticsearch.index.engine.DocumentMissingException.class,
            org.elasticsearch.index.engine.DocumentMissingException::new,
            29,
            TransportVersion.minimumCompatible()
        ),
        SNAPSHOT_EXCEPTION(
            org.elasticsearch.snapshots.SnapshotException.class,
            org.elasticsearch.snapshots.SnapshotException::new,
            30,
            TransportVersion.minimumCompatible()
        ),
        INVALID_ALIAS_NAME_EXCEPTION(
            org.elasticsearch.indices.InvalidAliasNameException.class,
            org.elasticsearch.indices.InvalidAliasNameException::new,
            31,
            TransportVersion.minimumCompatible()
        ),
        INVALID_INDEX_NAME_EXCEPTION(
            org.elasticsearch.indices.InvalidIndexNameException.class,
            org.elasticsearch.indices.InvalidIndexNameException::new,
            32,
            TransportVersion.minimumCompatible()
        ),
        INDEX_PRIMARY_SHARD_NOT_ALLOCATED_EXCEPTION(
            org.elasticsearch.indices.IndexPrimaryShardNotAllocatedException.class,
            org.elasticsearch.indices.IndexPrimaryShardNotAllocatedException::new,
            33,
            TransportVersion.minimumCompatible()
        ),
        TRANSPORT_EXCEPTION(
            org.elasticsearch.transport.TransportException.class,
            org.elasticsearch.transport.TransportException::new,
            34,
            TransportVersion.minimumCompatible()
        ),
        ELASTICSEARCH_PARSE_EXCEPTION(
            org.elasticsearch.ElasticsearchParseException.class,
            org.elasticsearch.ElasticsearchParseException::new,
            35,
            TransportVersion.minimumCompatible()
        ),
        SEARCH_EXCEPTION(
            org.elasticsearch.search.SearchException.class,
            org.elasticsearch.search.SearchException::new,
            36,
            TransportVersion.minimumCompatible()
        ),
        MAPPER_EXCEPTION(
            org.elasticsearch.index.mapper.MapperException.class,
            org.elasticsearch.index.mapper.MapperException::new,
            37,
            TransportVersion.minimumCompatible()
        ),
        INVALID_TYPE_NAME_EXCEPTION(
            org.elasticsearch.indices.InvalidTypeNameException.class,
            org.elasticsearch.indices.InvalidTypeNameException::new,
            38,
            TransportVersion.minimumCompatible()
        ),
        SNAPSHOT_RESTORE_EXCEPTION(
            org.elasticsearch.snapshots.SnapshotRestoreException.class,
            org.elasticsearch.snapshots.SnapshotRestoreException::new,
            39,
            TransportVersion.minimumCompatible()
        ),
        PARSING_EXCEPTION(
            org.elasticsearch.common.ParsingException.class,
            org.elasticsearch.common.ParsingException::new,
            40,
            TransportVersion.minimumCompatible()
        ),
        INDEX_SHARD_CLOSED_EXCEPTION(
            org.elasticsearch.index.shard.IndexShardClosedException.class,
            org.elasticsearch.index.shard.IndexShardClosedException::new,
            41,
            TransportVersion.minimumCompatible()
        ),
        RECOVER_FILES_RECOVERY_EXCEPTION(
            org.elasticsearch.indices.recovery.RecoverFilesRecoveryException.class,
            org.elasticsearch.indices.recovery.RecoverFilesRecoveryException::new,
            42,
            TransportVersion.minimumCompatible()
        ),
        TRUNCATED_TRANSLOG_EXCEPTION(
            org.elasticsearch.index.translog.TruncatedTranslogException.class,
            org.elasticsearch.index.translog.TruncatedTranslogException::new,
            43,
            TransportVersion.minimumCompatible()
        ),
        RECOVERY_FAILED_EXCEPTION(
            org.elasticsearch.indices.recovery.RecoveryFailedException.class,
            org.elasticsearch.indices.recovery.RecoveryFailedException::new,
            44,
            TransportVersion.minimumCompatible()
        ),
        INDEX_SHARD_RELOCATED_EXCEPTION(
            org.elasticsearch.index.shard.IndexShardRelocatedException.class,
            org.elasticsearch.index.shard.IndexShardRelocatedException::new,
            45,
            TransportVersion.minimumCompatible()
        ),
        // 46 was for NodeShouldNotConnectException, never instantiated in 5.0+
        // 47 used to be for IndexTemplateAlreadyExistsException which was deprecated in 5.1 removed in 6.0
        TRANSLOG_CORRUPTED_EXCEPTION(
            org.elasticsearch.index.translog.TranslogCorruptedException.class,
            org.elasticsearch.index.translog.TranslogCorruptedException::new,
            48,
            TransportVersion.minimumCompatible()
        ),
        CLUSTER_BLOCK_EXCEPTION(
            org.elasticsearch.cluster.block.ClusterBlockException.class,
            org.elasticsearch.cluster.block.ClusterBlockException::new,
            49,
            TransportVersion.minimumCompatible()
        ),
        FETCH_PHASE_EXECUTION_EXCEPTION(
            org.elasticsearch.search.fetch.FetchPhaseExecutionException.class,
            org.elasticsearch.search.fetch.FetchPhaseExecutionException::new,
            50,
            TransportVersion.minimumCompatible()
        ),
        // 51 used to be for IndexShardAlreadyExistsException which was deprecated in 5.1 removed in 6.0
        VERSION_CONFLICT_ENGINE_EXCEPTION(
            org.elasticsearch.index.engine.VersionConflictEngineException.class,
            org.elasticsearch.index.engine.VersionConflictEngineException::new,
            52,
            TransportVersion.minimumCompatible()
        ),
        ENGINE_EXCEPTION(
            org.elasticsearch.index.engine.EngineException.class,
            org.elasticsearch.index.engine.EngineException::new,
            53,
            TransportVersion.minimumCompatible()
        ),
        // 54 was DocumentAlreadyExistsException, which is superseded by VersionConflictEngineException
        NO_SUCH_NODE_EXCEPTION(
            org.elasticsearch.action.NoSuchNodeException.class,
            org.elasticsearch.action.NoSuchNodeException::new,
            55,
            TransportVersion.minimumCompatible()
        ),
        SETTINGS_EXCEPTION(
            org.elasticsearch.common.settings.SettingsException.class,
            org.elasticsearch.common.settings.SettingsException::new,
            56,
            TransportVersion.minimumCompatible()
        ),
        INDEX_TEMPLATE_MISSING_EXCEPTION(
            org.elasticsearch.indices.IndexTemplateMissingException.class,
            org.elasticsearch.indices.IndexTemplateMissingException::new,
            57,
            TransportVersion.minimumCompatible()
        ),
        SEND_REQUEST_TRANSPORT_EXCEPTION(
            org.elasticsearch.transport.SendRequestTransportException.class,
            org.elasticsearch.transport.SendRequestTransportException::new,
            58,
            TransportVersion.minimumCompatible()
        ),
        // 59 used to be EsRejectedExecutionException
        // 60 used to be for EarlyTerminationException
        // 61 used to be for RoutingValidationException
        NOT_SERIALIZABLE_EXCEPTION_WRAPPER(
            org.elasticsearch.common.io.stream.NotSerializableExceptionWrapper.class,
            org.elasticsearch.common.io.stream.NotSerializableExceptionWrapper::new,
            62,
            TransportVersion.minimumCompatible()
        ),
        ALIAS_FILTER_PARSING_EXCEPTION(
            org.elasticsearch.indices.AliasFilterParsingException.class,
            org.elasticsearch.indices.AliasFilterParsingException::new,
            63,
            TransportVersion.minimumCompatible()
        ),
        // 64 was DeleteByQueryFailedEngineException, which was removed in 5.0
        // 65 was for GatewayException, never instantiated in 5.0+
        INDEX_SHARD_NOT_RECOVERING_EXCEPTION(
            org.elasticsearch.index.shard.IndexShardNotRecoveringException.class,
            org.elasticsearch.index.shard.IndexShardNotRecoveringException::new,
            66,
            TransportVersion.minimumCompatible()
        ),
        HTTP_EXCEPTION(
            org.elasticsearch.http.HttpException.class,
            org.elasticsearch.http.HttpException::new,
            67,
            TransportVersion.minimumCompatible()
        ),
        ELASTICSEARCH_EXCEPTION(
            org.elasticsearch.ElasticsearchException.class,
            org.elasticsearch.ElasticsearchException::new,
            68,
            TransportVersion.minimumCompatible()
        ),
        SNAPSHOT_MISSING_EXCEPTION(
            org.elasticsearch.snapshots.SnapshotMissingException.class,
            org.elasticsearch.snapshots.SnapshotMissingException::new,
            69,
            TransportVersion.minimumCompatible()
        ),
        PRIMARY_MISSING_ACTION_EXCEPTION(
            org.elasticsearch.action.PrimaryMissingActionException.class,
            org.elasticsearch.action.PrimaryMissingActionException::new,
            70,
            TransportVersion.minimumCompatible()
        ),
        FAILED_NODE_EXCEPTION(
            org.elasticsearch.action.FailedNodeException.class,
            org.elasticsearch.action.FailedNodeException::new,
            71,
            TransportVersion.minimumCompatible()
        ),
        // 72 was SearchParseException, only used in tests after 7.11
        CONCURRENT_SNAPSHOT_EXECUTION_EXCEPTION(
            org.elasticsearch.snapshots.ConcurrentSnapshotExecutionException.class,
            org.elasticsearch.snapshots.ConcurrentSnapshotExecutionException::new,
            73,
            TransportVersion.minimumCompatible()
        ),
        BLOB_STORE_EXCEPTION(
            org.elasticsearch.common.blobstore.BlobStoreException.class,
            org.elasticsearch.common.blobstore.BlobStoreException::new,
            74,
            TransportVersion.minimumCompatible()
        ),
        INCOMPATIBLE_CLUSTER_STATE_VERSION_EXCEPTION(
            org.elasticsearch.cluster.IncompatibleClusterStateVersionException.class,
            org.elasticsearch.cluster.IncompatibleClusterStateVersionException::new,
            75,
            TransportVersion.minimumCompatible()
        ),
        RECOVERY_ENGINE_EXCEPTION(
            org.elasticsearch.index.engine.RecoveryEngineException.class,
            org.elasticsearch.index.engine.RecoveryEngineException::new,
            76,
            TransportVersion.minimumCompatible()
        ),
        UNCATEGORIZED_EXECUTION_EXCEPTION(
            org.elasticsearch.common.util.concurrent.UncategorizedExecutionException.class,
            org.elasticsearch.common.util.concurrent.UncategorizedExecutionException::new,
            77,
            TransportVersion.minimumCompatible()
        ),
        TIMESTAMP_PARSING_EXCEPTION(
            org.elasticsearch.action.TimestampParsingException.class,
            org.elasticsearch.action.TimestampParsingException::new,
            78,
            TransportVersion.minimumCompatible()
        ),
        ROUTING_MISSING_EXCEPTION(
            org.elasticsearch.action.RoutingMissingException.class,
            org.elasticsearch.action.RoutingMissingException::new,
            79,
            TransportVersion.minimumCompatible()
        ),
        // 80 was IndexFailedEngineException, deprecated in 6.0, removed in 7.0
        INDEX_SHARD_RESTORE_FAILED_EXCEPTION(
            org.elasticsearch.index.snapshots.IndexShardRestoreFailedException.class,
            org.elasticsearch.index.snapshots.IndexShardRestoreFailedException::new,
            81,
            TransportVersion.minimumCompatible()
        ),
        REPOSITORY_EXCEPTION(
            org.elasticsearch.repositories.RepositoryException.class,
            org.elasticsearch.repositories.RepositoryException::new,
            82,
            TransportVersion.minimumCompatible()
        ),
        RECEIVE_TIMEOUT_TRANSPORT_EXCEPTION(
            org.elasticsearch.transport.ReceiveTimeoutTransportException.class,
            org.elasticsearch.transport.ReceiveTimeoutTransportException::new,
            83,
            TransportVersion.minimumCompatible()
        ),
        NODE_DISCONNECTED_EXCEPTION(
            org.elasticsearch.transport.NodeDisconnectedException.class,
            org.elasticsearch.transport.NodeDisconnectedException::new,
            84,
            TransportVersion.minimumCompatible()
        ),
        // 85 used to be for AlreadyExpiredException
        AGGREGATION_EXECUTION_EXCEPTION(
            org.elasticsearch.search.aggregations.AggregationExecutionException.class,
            org.elasticsearch.search.aggregations.AggregationExecutionException::new,
            86,
            TransportVersion.minimumCompatible()
        ),
        // 87 used to be for MergeMappingException
        INVALID_INDEX_TEMPLATE_EXCEPTION(
            org.elasticsearch.indices.InvalidIndexTemplateException.class,
            org.elasticsearch.indices.InvalidIndexTemplateException::new,
            88,
            TransportVersion.minimumCompatible()
        ),
        REFRESH_FAILED_ENGINE_EXCEPTION(
            org.elasticsearch.index.engine.RefreshFailedEngineException.class,
            org.elasticsearch.index.engine.RefreshFailedEngineException::new,
            90,
            TransportVersion.minimumCompatible()
        ),
        AGGREGATION_INITIALIZATION_EXCEPTION(
            org.elasticsearch.search.aggregations.AggregationInitializationException.class,
            org.elasticsearch.search.aggregations.AggregationInitializationException::new,
            91,
            TransportVersion.minimumCompatible()
        ),
        DELAY_RECOVERY_EXCEPTION(
            org.elasticsearch.indices.recovery.DelayRecoveryException.class,
            org.elasticsearch.indices.recovery.DelayRecoveryException::new,
            92,
            TransportVersion.minimumCompatible()
        ),
        // 93 used to be for IndexWarmerMissingException
        NO_NODE_AVAILABLE_EXCEPTION(
            org.elasticsearch.client.internal.transport.NoNodeAvailableException.class,
            org.elasticsearch.client.internal.transport.NoNodeAvailableException::new,
            94,
            TransportVersion.minimumCompatible()
        ),
        INVALID_SNAPSHOT_NAME_EXCEPTION(
            org.elasticsearch.snapshots.InvalidSnapshotNameException.class,
            org.elasticsearch.snapshots.InvalidSnapshotNameException::new,
            96,
            TransportVersion.minimumCompatible()
        ),
        ILLEGAL_INDEX_SHARD_STATE_EXCEPTION(
            org.elasticsearch.index.shard.IllegalIndexShardStateException.class,
            org.elasticsearch.index.shard.IllegalIndexShardStateException::new,
            97,
            TransportVersion.minimumCompatible()
        ),
        INDEX_SHARD_SNAPSHOT_EXCEPTION(
            org.elasticsearch.index.snapshots.IndexShardSnapshotException.class,
            org.elasticsearch.index.snapshots.IndexShardSnapshotException::new,
            98,
            TransportVersion.minimumCompatible()
        ),
        INDEX_SHARD_NOT_STARTED_EXCEPTION(
            org.elasticsearch.index.shard.IndexShardNotStartedException.class,
            org.elasticsearch.index.shard.IndexShardNotStartedException::new,
            99,
            TransportVersion.minimumCompatible()
        ),
        SEARCH_PHASE_EXECUTION_EXCEPTION(
            org.elasticsearch.action.search.SearchPhaseExecutionException.class,
            org.elasticsearch.action.search.SearchPhaseExecutionException::new,
            100,
            TransportVersion.minimumCompatible()
        ),
        ACTION_NOT_FOUND_TRANSPORT_EXCEPTION(
            org.elasticsearch.transport.ActionNotFoundTransportException.class,
            org.elasticsearch.transport.ActionNotFoundTransportException::new,
            101,
            TransportVersion.minimumCompatible()
        ),
        TRANSPORT_SERIALIZATION_EXCEPTION(
            org.elasticsearch.transport.TransportSerializationException.class,
            org.elasticsearch.transport.TransportSerializationException::new,
            102,
            TransportVersion.minimumCompatible()
        ),
        REMOTE_TRANSPORT_EXCEPTION(
            org.elasticsearch.transport.RemoteTransportException.class,
            org.elasticsearch.transport.RemoteTransportException::new,
            103,
            TransportVersion.minimumCompatible()
        ),
        ENGINE_CREATION_FAILURE_EXCEPTION(
            org.elasticsearch.index.engine.EngineCreationFailureException.class,
            org.elasticsearch.index.engine.EngineCreationFailureException::new,
            104,
            TransportVersion.minimumCompatible()
        ),
        ROUTING_EXCEPTION(
            org.elasticsearch.cluster.routing.RoutingException.class,
            org.elasticsearch.cluster.routing.RoutingException::new,
            105,
            TransportVersion.minimumCompatible()
        ),
        INDEX_SHARD_RECOVERY_EXCEPTION(
            org.elasticsearch.index.shard.IndexShardRecoveryException.class,
            org.elasticsearch.index.shard.IndexShardRecoveryException::new,
            106,
            TransportVersion.minimumCompatible()
        ),
        REPOSITORY_MISSING_EXCEPTION(
            org.elasticsearch.repositories.RepositoryMissingException.class,
            org.elasticsearch.repositories.RepositoryMissingException::new,
            107,
            TransportVersion.minimumCompatible()
        ),
        DOCUMENT_SOURCE_MISSING_EXCEPTION(
            org.elasticsearch.index.engine.DocumentSourceMissingException.class,
            org.elasticsearch.index.engine.DocumentSourceMissingException::new,
            109,
            TransportVersion.minimumCompatible()
        ),
        // 110 used to be FlushNotAllowedEngineException
        NO_CLASS_SETTINGS_EXCEPTION(
            org.elasticsearch.common.settings.NoClassSettingsException.class,
            org.elasticsearch.common.settings.NoClassSettingsException::new,
            111,
            TransportVersion.minimumCompatible()
        ),
        BIND_TRANSPORT_EXCEPTION(
            org.elasticsearch.transport.BindTransportException.class,
            org.elasticsearch.transport.BindTransportException::new,
            112,
            TransportVersion.minimumCompatible()
        ),
        ALIASES_NOT_FOUND_EXCEPTION(
            org.elasticsearch.rest.action.admin.indices.AliasesNotFoundException.class,
            org.elasticsearch.rest.action.admin.indices.AliasesNotFoundException::new,
            113,
            TransportVersion.minimumCompatible()
        ),
        INDEX_SHARD_RECOVERING_EXCEPTION(
            org.elasticsearch.index.shard.IndexShardRecoveringException.class,
            org.elasticsearch.index.shard.IndexShardRecoveringException::new,
            114,
            TransportVersion.minimumCompatible()
        ),
        TRANSLOG_EXCEPTION(
            org.elasticsearch.index.translog.TranslogException.class,
            org.elasticsearch.index.translog.TranslogException::new,
            115,
            TransportVersion.minimumCompatible()
        ),
        PROCESS_CLUSTER_EVENT_TIMEOUT_EXCEPTION(
            org.elasticsearch.cluster.metadata.ProcessClusterEventTimeoutException.class,
            org.elasticsearch.cluster.metadata.ProcessClusterEventTimeoutException::new,
            116,
            TransportVersion.minimumCompatible()
        ),
        RETRY_ON_PRIMARY_EXCEPTION(
            ReplicationOperation.RetryOnPrimaryException.class,
            ReplicationOperation.RetryOnPrimaryException::new,
            117,
            TransportVersion.minimumCompatible()
        ),
        ELASTICSEARCH_TIMEOUT_EXCEPTION(
            org.elasticsearch.ElasticsearchTimeoutException.class,
            org.elasticsearch.ElasticsearchTimeoutException::new,
            118,
            TransportVersion.minimumCompatible()
        ),
        QUERY_PHASE_EXECUTION_EXCEPTION(
            org.elasticsearch.search.query.QueryPhaseExecutionException.class,
            org.elasticsearch.search.query.QueryPhaseExecutionException::new,
            119,
            TransportVersion.minimumCompatible()
        ),
        REPOSITORY_VERIFICATION_EXCEPTION(
            org.elasticsearch.repositories.RepositoryVerificationException.class,
            org.elasticsearch.repositories.RepositoryVerificationException::new,
            120,
            TransportVersion.minimumCompatible()
        ),
        INVALID_AGGREGATION_PATH_EXCEPTION(
            org.elasticsearch.search.aggregations.InvalidAggregationPathException.class,
            org.elasticsearch.search.aggregations.InvalidAggregationPathException::new,
            121,
            TransportVersion.minimumCompatible()
        ),
        // 123 used to be IndexAlreadyExistsException and was renamed
        RESOURCE_ALREADY_EXISTS_EXCEPTION(
            ResourceAlreadyExistsException.class,
            ResourceAlreadyExistsException::new,
            123,
            TransportVersion.minimumCompatible()
        ),
        // 124 used to be Script.ScriptParseException
        HTTP_REQUEST_ON_TRANSPORT_EXCEPTION(
            TcpTransport.HttpRequestOnTransportException.class,
            TcpTransport.HttpRequestOnTransportException::new,
            125,
            TransportVersion.minimumCompatible()
        ),
        MAPPER_PARSING_EXCEPTION(
            org.elasticsearch.index.mapper.MapperParsingException.class,
            org.elasticsearch.index.mapper.MapperParsingException::new,
            126,
            TransportVersion.minimumCompatible()
        ),
        // 127 used to be org.elasticsearch.search.SearchContextException
        // 128 used to be org.elasticsearch.search.builder.SearchSourceBuilderException
        // 129 was EngineClosedException
        NO_SHARD_AVAILABLE_ACTION_EXCEPTION(
            org.elasticsearch.action.NoShardAvailableActionException.class,
            org.elasticsearch.action.NoShardAvailableActionException::new,
            130,
            TransportVersion.minimumCompatible()
        ),
        UNAVAILABLE_SHARDS_EXCEPTION(
            org.elasticsearch.action.UnavailableShardsException.class,
            org.elasticsearch.action.UnavailableShardsException::new,
            131,
            TransportVersion.minimumCompatible()
        ),
        FLUSH_FAILED_ENGINE_EXCEPTION(
            org.elasticsearch.index.engine.FlushFailedEngineException.class,
            org.elasticsearch.index.engine.FlushFailedEngineException::new,
            132,
            TransportVersion.minimumCompatible()
        ),
        CIRCUIT_BREAKING_EXCEPTION(
            org.elasticsearch.common.breaker.CircuitBreakingException.class,
            org.elasticsearch.common.breaker.CircuitBreakingException::new,
            133,
            TransportVersion.minimumCompatible()
        ),
        NODE_NOT_CONNECTED_EXCEPTION(
            org.elasticsearch.transport.NodeNotConnectedException.class,
            org.elasticsearch.transport.NodeNotConnectedException::new,
            134,
            TransportVersion.minimumCompatible()
        ),
        STRICT_DYNAMIC_MAPPING_EXCEPTION(
            org.elasticsearch.index.mapper.StrictDynamicMappingException.class,
            org.elasticsearch.index.mapper.StrictDynamicMappingException::new,
            135,
            TransportVersion.minimumCompatible()
        ),
        RETRY_ON_REPLICA_EXCEPTION(
            org.elasticsearch.action.support.replication.TransportReplicationAction.RetryOnReplicaException.class,
            org.elasticsearch.action.support.replication.TransportReplicationAction.RetryOnReplicaException::new,
            136,
            TransportVersion.minimumCompatible()
        ),
        TYPE_MISSING_EXCEPTION(
            org.elasticsearch.indices.TypeMissingException.class,
            org.elasticsearch.indices.TypeMissingException::new,
            137,
            TransportVersion.minimumCompatible()
        ),
        FAILED_TO_COMMIT_CLUSTER_STATE_EXCEPTION(
            org.elasticsearch.cluster.coordination.FailedToCommitClusterStateException.class,
            org.elasticsearch.cluster.coordination.FailedToCommitClusterStateException::new,
            140,
            TransportVersion.minimumCompatible()
        ),
        QUERY_SHARD_EXCEPTION(
            org.elasticsearch.index.query.QueryShardException.class,
            org.elasticsearch.index.query.QueryShardException::new,
            141,
            TransportVersion.minimumCompatible()
        ),
        NO_LONGER_PRIMARY_SHARD_EXCEPTION(
            NoLongerPrimaryShardException.class,
            NoLongerPrimaryShardException::new,
            142,
            TransportVersion.minimumCompatible()
        ),
        SCRIPT_EXCEPTION(
            org.elasticsearch.script.ScriptException.class,
            org.elasticsearch.script.ScriptException::new,
            143,
            TransportVersion.minimumCompatible()
        ),
        NOT_MASTER_EXCEPTION(
            org.elasticsearch.cluster.NotMasterException.class,
            org.elasticsearch.cluster.NotMasterException::new,
            144,
            TransportVersion.minimumCompatible()
        ),
        STATUS_EXCEPTION(
            org.elasticsearch.ElasticsearchStatusException.class,
            org.elasticsearch.ElasticsearchStatusException::new,
            145,
            TransportVersion.minimumCompatible()
        ),
        TASK_CANCELLED_EXCEPTION(
            org.elasticsearch.tasks.TaskCancelledException.class,
            org.elasticsearch.tasks.TaskCancelledException::new,
            146,
            TransportVersion.minimumCompatible()
        ),
        SHARD_LOCK_OBTAIN_FAILED_EXCEPTION(
            org.elasticsearch.env.ShardLockObtainFailedException.class,
            org.elasticsearch.env.ShardLockObtainFailedException::new,
            147,
            TransportVersion.minimumCompatible()
        ),
        // 148 was UnknownNamedObjectException
        TOO_MANY_BUCKETS_EXCEPTION(
            MultiBucketConsumerService.TooManyBucketsException.class,
            MultiBucketConsumerService.TooManyBucketsException::new,
            149,
            TransportVersion.minimumCompatible()
        ),
        COORDINATION_STATE_REJECTED_EXCEPTION(
            org.elasticsearch.cluster.coordination.CoordinationStateRejectedException.class,
            org.elasticsearch.cluster.coordination.CoordinationStateRejectedException::new,
            150,
            TransportVersion.minimumCompatible()
        ),
        SNAPSHOT_IN_PROGRESS_EXCEPTION(
            org.elasticsearch.snapshots.SnapshotInProgressException.class,
            org.elasticsearch.snapshots.SnapshotInProgressException::new,
            151,
            TransportVersion.minimumCompatible()
        ),
        NO_SUCH_REMOTE_CLUSTER_EXCEPTION(
            org.elasticsearch.transport.NoSuchRemoteClusterException.class,
            org.elasticsearch.transport.NoSuchRemoteClusterException::new,
            152,
            TransportVersion.minimumCompatible()
        ),
        RETENTION_LEASE_ALREADY_EXISTS_EXCEPTION(
            org.elasticsearch.index.seqno.RetentionLeaseAlreadyExistsException.class,
            org.elasticsearch.index.seqno.RetentionLeaseAlreadyExistsException::new,
            153,
            TransportVersion.minimumCompatible()
        ),
        RETENTION_LEASE_NOT_FOUND_EXCEPTION(
            org.elasticsearch.index.seqno.RetentionLeaseNotFoundException.class,
            org.elasticsearch.index.seqno.RetentionLeaseNotFoundException::new,
            154,
            TransportVersion.minimumCompatible()
        ),
        SHARD_NOT_IN_PRIMARY_MODE_EXCEPTION(
            org.elasticsearch.index.shard.ShardNotInPrimaryModeException.class,
            org.elasticsearch.index.shard.ShardNotInPrimaryModeException::new,
            155,
            TransportVersion.minimumCompatible()
        ),
        RETENTION_LEASE_INVALID_RETAINING_SEQUENCE_NUMBER_EXCEPTION(
            org.elasticsearch.index.seqno.RetentionLeaseInvalidRetainingSeqNoException.class,
            org.elasticsearch.index.seqno.RetentionLeaseInvalidRetainingSeqNoException::new,
            156,
            TransportVersion.minimumCompatible()
        ),
        INGEST_PROCESSOR_EXCEPTION(
            org.elasticsearch.ingest.IngestProcessorException.class,
            org.elasticsearch.ingest.IngestProcessorException::new,
            157,
            TransportVersion.minimumCompatible()
        ),
        PEER_RECOVERY_NOT_FOUND_EXCEPTION(
            org.elasticsearch.indices.recovery.PeerRecoveryNotFound.class,
            org.elasticsearch.indices.recovery.PeerRecoveryNotFound::new,
            158,
            TransportVersion.minimumCompatible()
        ),
        NODE_HEALTH_CHECK_FAILURE_EXCEPTION(
            org.elasticsearch.cluster.coordination.NodeHealthCheckFailureException.class,
            org.elasticsearch.cluster.coordination.NodeHealthCheckFailureException::new,
            159,
            TransportVersion.minimumCompatible()
        ),
        NO_SEED_NODE_LEFT_EXCEPTION(
            org.elasticsearch.transport.NoSeedNodeLeftException.class,
            org.elasticsearch.transport.NoSeedNodeLeftException::new,
            160,
            TransportVersion.minimumCompatible()
        ),
        AUTHENTICATION_PROCESSING_ERROR(
            org.elasticsearch.ElasticsearchAuthenticationProcessingError.class,
            org.elasticsearch.ElasticsearchAuthenticationProcessingError::new,
            162,
            TransportVersion.minimumCompatible()
        ),
        REPOSITORY_CONFLICT_EXCEPTION(
            org.elasticsearch.repositories.RepositoryConflictException.class,
            org.elasticsearch.repositories.RepositoryConflictException::new,
            163,
            TransportVersion.minimumCompatible()
        ),
        DESIRED_NODES_VERSION_CONFLICT_EXCEPTION(
            org.elasticsearch.cluster.desirednodes.VersionConflictException.class,
            org.elasticsearch.cluster.desirednodes.VersionConflictException::new,
            164,
            TransportVersion.minimumCompatible()
        ),
        SNAPSHOT_NAME_ALREADY_IN_USE_EXCEPTION(
            org.elasticsearch.snapshots.SnapshotNameAlreadyInUseException.class,
            org.elasticsearch.snapshots.SnapshotNameAlreadyInUseException::new,
            165,
            TransportVersion.minimumCompatible()
        ),
        HEALTH_NODE_NOT_DISCOVERED_EXCEPTION(
            HealthNodeNotDiscoveredException.class,
            HealthNodeNotDiscoveredException::new,
            166,
            TransportVersion.minimumCompatible()
        ),
        UNSUPPORTED_AGGREGATION_ON_DOWNSAMPLED_INDEX_EXCEPTION(
            UnsupportedAggregationOnDownsampledIndex.class,
            UnsupportedAggregationOnDownsampledIndex::new,
            167,
            TransportVersion.minimumCompatible()
        ),
        DOCUMENT_PARSING_EXCEPTION(
            DocumentParsingException.class,
            DocumentParsingException::new,
            168,
            TransportVersion.minimumCompatible()
        ),
        HTTP_HEADERS_VALIDATION_EXCEPTION(
            org.elasticsearch.http.HttpHeadersValidationException.class,
            org.elasticsearch.http.HttpHeadersValidationException::new,
            169,
            TransportVersion.minimumCompatible()
        ),
        ROLE_RESTRICTION_EXCEPTION(
            ElasticsearchRoleRestrictionException.class,
            ElasticsearchRoleRestrictionException::new,
            170,
            TransportVersion.minimumCompatible()
        ),
        API_NOT_AVAILABLE_EXCEPTION(
            ApiNotAvailableException.class,
            ApiNotAvailableException::new,
            171,
            TransportVersion.minimumCompatible()
        ),
        RECOVERY_COMMIT_TOO_NEW_EXCEPTION(
            RecoveryCommitTooNewException.class,
            RecoveryCommitTooNewException::new,
            172,
            TransportVersion.minimumCompatible()
        ),
        TOO_MANY_SCROLL_CONTEXTS_NEW_EXCEPTION(
            TooManyScrollContextsException.class,
            TooManyScrollContextsException::new,
            173,
            TransportVersion.minimumCompatible()
        ),
        INVALID_BUCKET_PATH_EXCEPTION(
            AggregationExecutionException.InvalidPath.class,
            AggregationExecutionException.InvalidPath::new,
            174,
            TransportVersion.minimumCompatible()
        ),
        MISSED_INDICES_UPDATE_EXCEPTION(
            AutoscalingMissedIndicesUpdateException.class,
            AutoscalingMissedIndicesUpdateException::new,
            175,
            TransportVersion.minimumCompatible()
        ),
        SEARCH_TIMEOUT_EXCEPTION(SearchTimeoutException.class, SearchTimeoutException::new, 176, TransportVersion.minimumCompatible()),
        INGEST_GRAPH_STRUCTURE_EXCEPTION(
            GraphStructureException.class,
            GraphStructureException::new,
            177,
            TransportVersion.minimumCompatible()
        ),
        FAILURE_INDEX_NOT_SUPPORTED_EXCEPTION(
            FailureIndexNotSupportedException.class,
            FailureIndexNotSupportedException::new,
            178,
            TransportVersion.minimumCompatible()
        ),
        NOT_PERSISTENT_TASK_NODE_EXCEPTION(
            NotPersistentTaskNodeException.class,
            NotPersistentTaskNodeException::new,
            179,
            TransportVersion.minimumCompatible()
        ),
        PERSISTENT_TASK_NODE_NOT_ASSIGNED_EXCEPTION(
            PersistentTaskNodeNotAssignedException.class,
            PersistentTaskNodeNotAssignedException::new,
            180,
            TransportVersion.minimumCompatible()
        ),
        RESOURCE_ALREADY_UPLOADED_EXCEPTION(
            ResourceAlreadyUploadedException.class,
            ResourceAlreadyUploadedException::new,
            181,
            TransportVersion.minimumCompatible()
        ),
        INGEST_PIPELINE_EXCEPTION(
            org.elasticsearch.ingest.IngestPipelineException.class,
            org.elasticsearch.ingest.IngestPipelineException::new,
            182,
            TransportVersion.minimumCompatible()
        ),
        INDEX_RESPONSE_WRAPPER_EXCEPTION(
            IndexDocFailureStoreStatus.ExceptionWithFailureStoreStatus.class,
            IndexDocFailureStoreStatus.ExceptionWithFailureStoreStatus::new,
            183,
            TransportVersion.minimumCompatible()
        ),
        REMOTE_EXCEPTION(RemoteException.class, RemoteException::new, 184, TransportVersion.minimumCompatible()),
        NO_MATCHING_PROJECT_EXCEPTION(
            NoMatchingProjectException.class,
            NoMatchingProjectException::new,
            185,
            NO_MATCHING_PROJECT_EXCEPTION_VERSION
        ),
        INDEX_LIMIT_EXCEEDED_EXCEPTION(
            IndexLimitExceededException.class,
            IndexLimitExceededException::new,
            186,
            INDEX_LIMIT_EXCEEDED_EXCEPTION_VERSION
        ),
        STALE_REQUEST_EXCEPTION(StaleRequestException.class, StaleRequestException::new, 187, STALE_REQUEST_EXCEPTION_VERSION),
        SEARCH_CONTEXT_MISSING_NODES_EXCEPTION(
            SearchContextMissingNodesException.class,
            SearchContextMissingNodesException::new,
            188,
            SEARCH_CONTEXT_MISSING_NODES_EXCEPTION_VERSION
        ),
        OCC_NOT_SUPPORTED_EXCEPTION(
            OCCNotSupportedException.class,
            OCCNotSupportedException::new,
            189,
            OCC_NOT_SUPPORTED_EXCEPTION_VERSION
        ),
        UPDATE_NOT_SUPPORTED_EXCEPTION(
            UpdateNotSupportedException.class,
            UpdateNotSupportedException::new,
            190,
            OCC_NOT_SUPPORTED_EXCEPTION_VERSION
        ),
        REMOTE_VIEW_NOT_SUPPORTED_EXCEPTION(
            org.elasticsearch.action.fieldcaps.RemoteViewNotSupportedException.class,
            org.elasticsearch.action.fieldcaps.RemoteViewNotSupportedException::new,
            191,
            org.elasticsearch.action.support.IndicesOptions.INDICES_OPTIONS_RESOLVE_VIEWS
        ),
        INVALID_PROJECT_ROUTING_EXCEPTION(
            InvalidProjectRoutingException.class,
            InvalidProjectRoutingException::new,
            192,
            INVALID_PROJECT_ROUTING_EXCEPTION_VERSION
        ),
        TASK_RELOCATED_EXCEPTION(TaskRelocatedException.class, TaskRelocatedException::new, 193, TASK_RELOCATED_EXCEPTION_VERSION),
        SLICE_MISSING_EXCEPTION(
            org.elasticsearch.action.SliceMissingException.class,
            org.elasticsearch.action.SliceMissingException::new,
            194,
            SLICE_MISSING_EXCEPTION_VERSION
        ),
        REMOTE_DATASET_NOT_SUPPORTED_EXCEPTION(
            org.elasticsearch.action.fieldcaps.RemoteDatasetNotSupportedException.class,
            org.elasticsearch.action.fieldcaps.RemoteDatasetNotSupportedException::new,
            195,
            org.elasticsearch.action.support.IndicesOptions.INDICES_OPTIONS_RESOLVE_DATASETS
        ),
        REMOTE_RESOURCE_NOT_SUPPORTED_EXCEPTION(
            org.elasticsearch.action.fieldcaps.RemoteResourceNotSupportedException.class,
            org.elasticsearch.action.fieldcaps.RemoteResourceNotSupportedException::new,
            196,
            org.elasticsearch.action.support.IndicesOptions.INDICES_OPTIONS_RESOLVE_DATASETS
        ),
        RECOVERY_CANCELLED_EXCEPTION(
            org.elasticsearch.indices.recovery.RecoveryCancelledException.class,
            org.elasticsearch.indices.recovery.RecoveryCancelledException::new,
            197,
            RECOVERY_CANCELLED_EXCEPTION_VERSION
        ),
        SHARD_RESTORING_EXCEPTION(
            org.elasticsearch.snapshots.ShardRestoringException.class,
            org.elasticsearch.snapshots.ShardRestoringException::new,
            198,
            SHARD_RESTORING_EXCEPTION_VERSION
        ),
        SEARCH_SLICE_MISSING_EXCEPTION(
            org.elasticsearch.action.search.SearchSliceMissingException.class,
            org.elasticsearch.action.search.SearchSliceMissingException::new,
            199,
            SEARCH_SLICE_MISSING_EXCEPTION_VERSION
        );

        final Class<? extends ElasticsearchException> exceptionClass;
        final CheckedFunction<StreamInput, ? extends ElasticsearchException, IOException> constructor;
        final int id;
        private final TransportVersion minimumCompatible;

        <E extends ElasticsearchException> ElasticsearchExceptionHandle(
            Class<E> exceptionClass,
            CheckedFunction<StreamInput, E, IOException> constructor,
            int id,
            TransportVersion minimumCompatible
        ) {
            // We need the exceptionClass because you can't dig it out of the constructor reliably.
            this.exceptionClass = exceptionClass;
            this.constructor = constructor;

            this.id = id;
            this.minimumCompatible = minimumCompatible;
        }
    }

    /**
     * Returns an array of all registered handle IDs. These are the IDs for every registered
     * exception.
     *
     * @return an array of all registered handle IDs
     */
    static int[] ids() {
        return Arrays.stream(ElasticsearchExceptionHandle.values()).mapToInt(h -> h.id).toArray();
    }

    /**
     * Returns an array of all registered pairs of handle IDs and exception classes. These pairs are
     * provided for every registered exception.
     *
     * @return an array of all registered pairs of handle IDs and exception classes
     */
    static Tuple<Integer, Class<? extends ElasticsearchException>>[] classes() {
        @SuppressWarnings("unchecked")
        final Tuple<Integer, Class<? extends ElasticsearchException>>[] ts = Arrays.stream(ElasticsearchExceptionHandle.values())
            .map(h -> Tuple.tuple(h.id, h.exceptionClass))
            .toArray(Tuple[]::new);
        return ts;
    }

    static {
        ID_TO_SUPPLIER = unmodifiableMap(
            Arrays.stream(ElasticsearchExceptionHandle.values()).collect(Collectors.toMap(e -> e.id, e -> e.constructor))
        );
        CLASS_TO_ELASTICSEARCH_EXCEPTION_HANDLE = unmodifiableMap(
            Arrays.stream(ElasticsearchExceptionHandle.values()).collect(Collectors.toMap(e -> e.exceptionClass, e -> e))
        );
    }

    public Index getIndex() {
        List<String> index = getMetadata(INDEX_METADATA_KEY);
        if (index != null && index.isEmpty() == false) {
            List<String> index_uuid = getMetadata(INDEX_METADATA_KEY_UUID);
            return new Index(index.get(0), index_uuid.get(0));
        }

        return null;
    }

    public ShardId getShardId() {
        List<String> shard = getMetadata(SHARD_METADATA_KEY);
        if (shard != null && shard.isEmpty() == false) {
            return new ShardId(getIndex(), Integer.parseInt(shard.get(0)));
        }
        return null;
    }

    public void setIndex(Index index) {
        if (index != null) {
            addMetadata(INDEX_METADATA_KEY, index.getName());
            addMetadata(INDEX_METADATA_KEY_UUID, index.getUUID());
        }
    }

    public void setIndex(String index) {
        if (index != null) {
            setIndex(new Index(index, INDEX_UUID_NA_VALUE));
        }
    }

    public void setShard(ShardId shardId) {
        if (shardId != null) {
            setIndex(shardId.getIndex());
            addMetadata(SHARD_METADATA_KEY, Integer.toString(shardId.id()));
        }
    }

    public void setResources(String type, String... id) {
        assert type != null;
        addMetadata(RESOURCE_METADATA_ID_KEY, id);
        addMetadata(RESOURCE_METADATA_TYPE_KEY, type);
    }

    public List<String> getResourceId() {
        return getMetadata(RESOURCE_METADATA_ID_KEY);
    }

    public String getResourceType() {
        List<String> header = getMetadata(RESOURCE_METADATA_TYPE_KEY);
        if (header != null && header.isEmpty() == false) {
            assert header.size() == 1;
            return header.get(0);
        }
        return null;
    }

    // lower cases and adds underscores to transitions in a name
    private static String toUnderscoreCase(String value, final int offset) {
        StringBuilder sb = new StringBuilder();
        boolean changed = false;
        for (int i = offset; i < value.length(); i++) {
            char c = value.charAt(i);
            if (Character.isUpperCase(c)) {
                if (changed == false) {
                    // copy it over here
                    sb.append(value, offset, i);
                    changed = true;
                    if (i == offset) {
                        sb.append(Character.toLowerCase(c));
                    } else {
                        sb.append('_');
                        sb.append(Character.toLowerCase(c));
                    }
                } else {
                    sb.append('_');
                    sb.append(Character.toLowerCase(c));
                }
            } else {
                if (changed) {
                    sb.append(c);
                }
            }
        }
        if (changed == false) {
            return offset == 0 ? value : value.substring(offset);
        }
        return sb.toString();
    }

}
