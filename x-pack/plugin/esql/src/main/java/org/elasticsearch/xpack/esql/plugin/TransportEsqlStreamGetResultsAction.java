/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockFactoryProvider;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.esql.action.EsqlStreamGetResultAction;
import org.elasticsearch.xpack.esql.action.RestEsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.StoredStreamPageProducer;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;
import org.elasticsearch.xpack.esql.streaming.StreamSearchSecurity;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamReader;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamWriter;

import java.time.Instant;
import java.util.List;

/**
 * Reads a stored stream result on the node that receives the request, the counterpart of {@code TransportEsqlAsyncGetResultsAction}.
 * Unlike the async action it never forwards the request to another node: the result is read from the stream index, not from the memory of
 * the node that ran the query.
 * <p>
 * The request carries only a stream id, so the action first reads the metadata of the stream and checks that the stream exists, has not
 * expired and belongs to the caller, see {@link #findStream}. Only then does a {@link StoredStreamPageProducer} read the pages and
 * publish them to the result stream listener of the request, which writes the response, as for {@code POST /_query/stream}. The action
 * completes when everything is published.
 * <p>
 * A request with a {@code keep_alive} stores the new expiration time after that check and before the pages are read.
 * <p>
 * Streams are stored behind a feature flag: on a node that has it off, every stream is not found.
 * <p>
 * On a cluster with security the request carries no indices for {@code RBACEngine} to authorize. The engine only checks that the caller
 * has the privilege for the action on some index, see {@code RBACEngine#isStreamRelatedAction}, and the check above decides whether
 * the caller may read this stream.
 */
public class TransportEsqlStreamGetResultsAction extends TransportAction<GetStreamResultRequest, ActionResponse.Empty> {

    /** Cluster-wide cap on the number of rows in one batch of pages read from a stored result. */
    public static final Setting<Integer> STREAM_MAX_BATCH_ROWS_SETTING = Setting.intSetting(
        "esql.stream.max_batch_rows",
        1000,
        1,
        10_000,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /** Cluster-wide cap on the bytes in one batch of pages read from a stored result. */
    public static final Setting<ByteSizeValue> STREAM_MAX_BATCH_BYTES_SETTING = Setting.byteSizeSetting(
        "esql.stream.max_batch_bytes",
        ByteSizeValue.ofMb(1),
        ByteSizeValue.ofBytes(1),
        ByteSizeValue.ofMb(16),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /** Gate the settings behind {@link EsqlStreamResultsIndexDescriptor#FEATURE_FLAG} */
    public static List<Setting<?>> settings() {
        return settings(EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
    }

    static List<Setting<?>> settings(boolean resultsStored) {
        return resultsStored ? List.of(STREAM_MAX_BATCH_ROWS_SETTING, STREAM_MAX_BATCH_BYTES_SETTING) : List.of();
    }

    private final TransportService transportService;
    private final ThreadPool threadPool;
    private final Client client;
    private final ProjectResolver projectResolver;
    private final BlockFactory blockFactory;
    private final StreamSearchSecurity security;
    /** The current values of the batch settings. A change applies to the reads that start after it. */
    private volatile int maxBatchRows;
    private volatile long maxBatchBytes;
    /** Retries of a {@code keep_alive} update after a conflict, as many as async does in {@code updateExpirationTime}. */
    public static final int KEEP_ALIVE_RETRIES_ON_CONFLICT = 5;

    /** {@link RestEsqlStreamQueryAction#STREAM_MAX_KEEP_ALIVE_SETTING}, or no limit where it is not registered. */
    private volatile TimeValue maxKeepAlive = TimeValue.MINUS_ONE;

    @Inject
    public TransportEsqlStreamGetResultsAction(
        TransportService transportService,
        ActionFilters actionFilters,
        ClusterService clusterService,
        ThreadPool threadPool,
        Client client,
        ProjectResolver projectResolver,
        BlockFactoryProvider blockFactoryProvider
    ) {
        super(EsqlStreamGetResultAction.NAME, actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.transportService = transportService;
        this.threadPool = threadPool;
        this.client = client;
        this.projectResolver = projectResolver;
        this.blockFactory = blockFactoryProvider.blockFactory();
        this.security = new StreamSearchSecurity(new SecurityContext(clusterService.getSettings(), threadPool.getThreadContext()), client);
        ClusterSettings clusterSettings = clusterService.getClusterSettings();
        clusterSettings.initializeAndWatchIfRegistered(STREAM_MAX_BATCH_ROWS_SETTING, v -> maxBatchRows = v);
        clusterSettings.initializeAndWatchIfRegistered(STREAM_MAX_BATCH_BYTES_SETTING, v -> maxBatchBytes = v.getBytes());
        clusterSettings.initializeAndWatchIfRegistered(RestEsqlStreamQueryAction.STREAM_MAX_KEEP_ALIVE_SETTING, v -> maxKeepAlive = v);
    }

    @Override
    protected void doExecute(Task task, GetStreamResultRequest request, ActionListener<ActionResponse.Empty> actionListener) {
        ActionListener<ActionResponse.Empty> listener = actionListener.delegateResponse((l, e) -> {
            if (request.streamSubscriber() != null) {
                request.streamSubscriber().failBeforeStart(null, e, l);
            } else {
                l.onFailure(e);
            }
        });
        if (EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled() == false) {
            listener.onFailure(new ResourceNotFoundException(request.streamId()));
            return;
        }
        if (request.streamSubscriber() == null) {
            throw new IllegalStateException("[streamListener] is required to read a stream");
        }
        TimeValue keepAlive = request.keepAlive();
        // the keep-alive counts from here, not from the end of the lookup. Not the clock of the thread pool: it is cached and may lag by
        // its update interval, so a short keep-alive would end before it started for findStream, which reads the system clock
        long nowMillis = System.currentTimeMillis();
        Instant expiration = null;
        if (keepAlive != null) {
            // checked before the lookup, so the answer says nothing about the stream
            try {
                RestEsqlStreamQueryAction.checkMaxKeepAlive(keepAlive, maxKeepAlive);
                expiration = expiration(nowMillis, keepAlive);
            } catch (IllegalArgumentException e) {
                listener.onFailure(e);
                return;
            }
        }
        Client storeClient = new ParentTaskAssigningClient(
            EsqlStreamResultsIndexDescriptor.createSystemIndexClient(client, projectResolver.getProjectId()),
            transportService.getLocalNode(),
            task
        );
        SystemIndexStreamReader reader = new SystemIndexStreamReader(storeClient);
        // the limits only apply to reads of data pages, not to the lookup of the stream: they are fixed once the producer is created
        ActionListener<StreamMetadata> read = listener.delegateFailureAndWrap((l, metadata) -> {
            new StoredStreamPageProducer(
                (CancellableTask) task,
                request,
                metadata,
                reader,
                blockFactory,
                l,
                maxBatchRows,
                maxBatchBytes,
                threadPool::relativeTimeInMillis
            ).start();
        });
        if (expiration == null) {
            findStream(reader, request.streamId(), read.map(SystemIndexStreamReader.StoredStream::metadata));
        } else {
            updateExpiration(reader, storeClient, request.streamId(), expiration, KEEP_ALIVE_RETRIES_ON_CONFLICT, read);
        }
    }

    private static Instant expiration(long nowMillis, TimeValue keepAlive) {
        if (keepAlive.millis() > Long.MAX_VALUE - nowMillis) {
            throw new IllegalArgumentException("[keep_alive] is too large: [" + keepAlive + "]");
        }
        return Instant.ofEpochMilli(nowMillis + keepAlive.millis());
    }

    /**
     * Finds the stream as {@link #findStream} does and stores its new expiration time, on the condition that the metadata has not
     * changed since it was found. After a conflict the stream is looked up again, so a stream that was deleted or given another
     * expiration time in between, such as the tombstone of a delete, is checked again. Once no retry is left, the read fails with a
     * {@link RestStatus#CONFLICT} of its own.
     * <p>
     * The condition is on the version, not on the clock: a stream whose expiration time passes between the lookup and the update is
     * still kept, because the read found it before it expired. Nothing is removed when a stream expires, only by a write.
     */
    private void updateExpiration(
        SystemIndexStreamReader reader,
        Client storeClient,
        String id,
        Instant expiration,
        int retriesLeft,
        ActionListener<StreamMetadata> listener
    ) {
        findStream(reader, id, listener.delegateFailureAndWrap((l, found) -> {
            ActionListener<StreamMetadata> retrying = l.delegateResponse((ll, e) -> {
                if (ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException && retriesLeft > 0) {
                    ActionListener.run(ll, again -> updateExpiration(reader, storeClient, id, expiration, retriesLeft - 1, again));
                } else if (ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException) {
                    // not the conflict of the shard, and not as a cause: it names the system index and its sequence numbers
                    ll.onFailure(
                        new ElasticsearchStatusException(
                            "[keep_alive] of stream [{}] was not stored, other requests kept changing the stream",
                            RestStatus.CONFLICT,
                            id
                        )
                    );
                } else if (ExceptionsHelper.status(e) == RestStatus.NOT_FOUND) {
                    // as in findStream: the index may be gone as well
                    ll.onFailure(new ResourceNotFoundException(id));
                } else {
                    ll.onFailure(e);
                }
            });
            SystemIndexStreamWriter.updateExpiration(
                storeClient,
                id,
                expiration,
                found.seqNo(),
                found.primaryTerm(),
                retrying.delegateFailureAndWrap((ll, updated) -> {
                    if (updated == false) {
                        throw new ResourceNotFoundException(id);
                    }
                    ll.onResponse(found.metadata().withExpiration(expiration));
                })
            );
        }));
    }

    /**
     * Reads the metadata of the stream and passes it on if the stream exists, has not expired and was created by a user the current user
     * may access, see {@link StreamSearchSecurity}. Otherwise it fails with the same {@link ResourceNotFoundException} in every case, so
     * a caller cannot tell an unknown stream from one that has expired or belongs to someone else. Any other failure is passed on.
     */
    private void findStream(SystemIndexStreamReader reader, String id, ActionListener<SystemIndexStreamReader.StoredStream> listener) {
        ActionListener<SystemIndexStreamReader.StoredStream> uniform = listener.delegateResponse((l, e) -> {
            if (ExceptionsHelper.status(e) == RestStatus.NOT_FOUND) {
                l.onFailure(new ResourceNotFoundException(id));
            } else {
                l.onFailure(e);
            }
        });
        long nowMillis = System.currentTimeMillis();
        reader.getStoredStream(id, uniform.delegateFailureAndWrap((l, stored) -> {
            security.getStreamAndCheckAuthentication(id, stored.metadata(), nowMillis);
            l.onResponse(stored);
        }));
    }
}
