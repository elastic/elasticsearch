/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexReshardService;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.xpack.esql.datasources.DynamicSplitSourceRef;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.xpack.core.security.authz.IndicesAndAliasesResolverField.NO_INDEX_PLACEHOLDER;
import static org.elasticsearch.xpack.core.security.authz.IndicesAndAliasesResolverField.NO_INDICES_OR_ALIASES_ARRAY;

final class DataNodeRequest extends AbstractTransportRequest implements IndicesRequest.Replaceable {
    private static final TransportVersion REDUCE_LATE_MATERIALIZATION = TransportVersion.fromName("esql_reduce_late_materialization");
    // Retained for wire-format compatibility with nodes that send whether to retain the search contexts of the
    // now-removed remote fetch prototype. Nothing retains them anymore, so the flag is always false.
    private static final TransportVersion ESQL_REMOTE_FETCH_RETAINED_CONTEXTS = TransportVersion.fromName(
        "esql_remote_fetch_retained_contexts"
    );
    private static final TransportVersion EXTERNAL_SPLITS_IN_DATA_NODE_REQUEST = TransportVersion.fromName(
        "esql_external_splits_in_data_node_request"
    );

    private static final TransportVersion SINGLE_NODE_OPTIMIZATION = TransportVersion.fromName("esql_single_node_optimization");
    /**
     * Introduced the cluster state version the plan was made from, and a flag asking a worker behind that state to decline
     * the splits so the coordinator could hand them to another worker. Coordinators no longer send splits to such a node
     * ({@link ExternalWorkerReadiness}) and workers always wait, so {@link #ESQL_EXTERNAL_WORKER_GATING} dropped the flag.
     */
    static final TransportVersion ESQL_EXTERNAL_WORKER_READINESS = TransportVersion.fromName("esql_external_worker_readiness");
    static final TransportVersion ESQL_EXTERNAL_WORKER_GATING = TransportVersion.fromName("esql_external_worker_gating");
    private static final TransportVersion QUERY_ID_IN_DATA_NODE_REQUEST = TransportVersion.fromName("search_query_waiting");
    /**
     * Data nodes keep reader contexts for the fetch phase, see {@link #readerContextKeepAlive()}.
     */
    static final TransportVersion ESQL_FETCH_CONTEXTS = TransportVersion.fromName("esql_fetch_contexts");
    /**
     * A shard can name the reader of the query's snapshot that it reads, see {@link QuerySnapshot}.
     */
    static final TransportVersion ESQL_QUERY_SNAPSHOT = TransportVersion.fromName("esql_query_snapshot");

    private static final Logger logger = LogManager.getLogger(DataNodeRequest.class);

    private final String sessionId;
    private final TaskId queryId;
    private final Configuration configuration;
    private final String clusterAlias;
    private final Map<Index, AliasFilter> aliasFilters;
    private final PhysicalPlan plan;
    private List<Shard> shards;
    private String[] indices;
    private final IndicesOptions indicesOptions;
    private final boolean runNodeLevelReduction;
    private final boolean reductionLateMaterialization;
    private final boolean singleNodeOptimizations;
    private final List<ExternalSplit> externalSplits;
    /**
     * The cluster state version the coordinator planned from. A current worker executes the read the plan carries and does
     * not consult it; an older worker that rebinds datasets from its own state uses it to tell a state it has not applied
     * yet from a missing dataset, and waits. {@code 0} means unknown (old coordinator).
     */
    private final long requiredClusterStateVersion;
    @Nullable
    private final TimeValue readerContextKeepAlive;
    @Nullable
    private final DynamicSplitSourceRef dynamicSplitSourceRef;

    /**
     * Constructor with all parameters.
     *
     * @param readerContextKeepAlive set when the data node opens a single-session reader context per shard and keeps the
     *                               ones whose rows survive its node cut open for the fetch phase. Each one gets this
     *                               keep-alive once the data node responded, capped at its {@code search.max_keep_alive}.
     */
    DataNodeRequest(
        String sessionId,
        TaskId queryId,
        Configuration configuration,
        String clusterAlias,
        List<Shard> shards,
        Map<Index, AliasFilter> aliasFilters,
        PhysicalPlan plan,
        String[] indices,
        IndicesOptions indicesOptions,
        boolean runNodeLevelReduction,
        boolean reductionLateMaterialization,
        boolean singleNodeOptimizations,
        List<ExternalSplit> externalSplits,
        long requiredClusterStateVersion,
        @Nullable TimeValue readerContextKeepAlive,
        @Nullable DynamicSplitSourceRef dynamicSplitSourceRef
    ) {
        this.sessionId = sessionId;
        this.queryId = queryId;
        this.configuration = configuration;
        this.clusterAlias = clusterAlias;
        this.shards = shards;
        this.aliasFilters = aliasFilters;
        this.plan = plan;
        this.indices = indices;
        this.indicesOptions = indicesOptions;
        this.runNodeLevelReduction = runNodeLevelReduction;
        this.reductionLateMaterialization = reductionLateMaterialization;
        this.singleNodeOptimizations = singleNodeOptimizations;
        this.externalSplits = externalSplits != null ? List.copyOf(externalSplits) : List.of();
        this.requiredClusterStateVersion = requiredClusterStateVersion;
        this.readerContextKeepAlive = readerContextKeepAlive;
        this.dynamicSplitSourceRef = dynamicSplitSourceRef;
    }

    /**
     * Constructor with externalSplits and no cluster state version: the worker consults none. The data node keeps no fetch
     * contexts.
     */
    DataNodeRequest(
        String sessionId,
        TaskId queryId,
        Configuration configuration,
        String clusterAlias,
        List<Shard> shards,
        Map<Index, AliasFilter> aliasFilters,
        PhysicalPlan plan,
        String[] indices,
        IndicesOptions indicesOptions,
        boolean runNodeLevelReduction,
        boolean reductionLateMaterialization,
        boolean singleNodeOptimizations,
        List<ExternalSplit> externalSplits
    ) {
        this(
            sessionId,
            queryId,
            configuration,
            clusterAlias,
            shards,
            aliasFilters,
            plan,
            indices,
            indicesOptions,
            runNodeLevelReduction,
            reductionLateMaterialization,
            singleNodeOptimizations,
            externalSplits,
            0L,
            null,
            null
        );
    }

    /**
     * Constructor without external splits and without fetch contexts.
     */
    DataNodeRequest(
        String sessionId,
        TaskId queryId,
        Configuration configuration,
        String clusterAlias,
        List<Shard> shards,
        Map<Index, AliasFilter> aliasFilters,
        PhysicalPlan plan,
        String[] indices,
        IndicesOptions indicesOptions,
        boolean runNodeLevelReduction,
        boolean reductionLateMaterialization,
        boolean singleNodeOptimizations
    ) {
        this(
            sessionId,
            queryId,
            configuration,
            clusterAlias,
            shards,
            aliasFilters,
            plan,
            indices,
            indicesOptions,
            runNodeLevelReduction,
            reductionLateMaterialization,
            singleNodeOptimizations,
            List.of()
        );
    }

    DataNodeRequest(StreamInput in) throws IOException {
        this(in, null);
    }

    /**
     * @param idMapper should always be null in production! Custom mappers are only used in tests to force ID values to be the same after
     *                 serialization and deserialization, which is not the case when they are generated as usual.
     */
    DataNodeRequest(StreamInput in, PlanStreamInput.NameIdMapper idMapper) throws IOException {
        super(in);
        this.sessionId = in.readString();
        this.configuration = new Configuration(
            // TODO make EsqlConfiguration Releasable
            new BlockStreamInput(
                in,
                BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST)).build()
            )
        );
        this.clusterAlias = in.readString();
        if (in.getTransportVersion().supports(IndexReshardService.RESHARDING_SHARD_SUMMARY_IN_ESQL)) {
            this.shards = in.readCollectionAsList(Shard::new);
        } else {
            this.shards = in.readCollectionAsList(i -> new Shard(new ShardId(i), SplitShardCountSummary.UNSET));
        }
        this.aliasFilters = in.readMap(Index::new, AliasFilter::readFrom);
        PlanStreamInput pin = new PlanStreamInput(in, in.namedWriteableRegistry(), configuration, idMapper);
        this.plan = pin.readNamedWriteable(PhysicalPlan.class);
        this.indices = in.readStringArray();
        this.indicesOptions = IndicesOptions.readIndicesOptions(in);
        this.runNodeLevelReduction = in.readBoolean();
        if (in.getTransportVersion().supports(REDUCE_LATE_MATERIALIZATION)) {
            this.reductionLateMaterialization = in.readBoolean();
        } else {
            this.reductionLateMaterialization = false;
        }
        if (in.getTransportVersion().supports(ESQL_REMOTE_FETCH_RETAINED_CONTEXTS)) {
            in.readBoolean(); // discarded: nothing retains search contexts anymore
        }
        if (in.getTransportVersion().supports(SINGLE_NODE_OPTIMIZATION)) {
            this.singleNodeOptimizations = in.readBoolean();
        } else {
            this.singleNodeOptimizations = false;
        }
        if (in.getTransportVersion().supports(EXTERNAL_SPLITS_IN_DATA_NODE_REQUEST)) {
            this.externalSplits = in.readNamedWriteableCollectionAsList(ExternalSplit.class);
        } else {
            this.externalSplits = List.of();
        }
        if (in.getTransportVersion().supports(ESQL_EXTERNAL_WORKER_GATING)) {
            this.requiredClusterStateVersion = in.readVLong();
        } else if (in.getTransportVersion().supports(ESQL_EXTERNAL_WORKER_READINESS)) {
            in.readBoolean(); // the decline flag, dropped since
            this.requiredClusterStateVersion = in.readVLong();
        } else {
            // An old coordinator sends no version, so none is consulted.
            this.requiredClusterStateVersion = 0L;
        }
        if (in.getTransportVersion().supports(QUERY_ID_IN_DATA_NODE_REQUEST)) {
            this.queryId = TaskId.readFromStream(in);
        } else {
            this.queryId = TaskId.EMPTY_TASK_ID;
        }
        this.readerContextKeepAlive = in.getTransportVersion().supports(ESQL_FETCH_CONTEXTS) ? in.readOptionalTimeValue() : null;
        this.dynamicSplitSourceRef = in.getTransportVersion().supports(DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER)
            ? in.readOptionalWriteable(DynamicSplitSourceRef::readFrom)
            : null;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(sessionId);
        configuration.writeTo(out);
        out.writeString(clusterAlias);
        if (out.getTransportVersion().supports(IndexReshardService.RESHARDING_SHARD_SUMMARY_IN_ESQL)) {
            out.writeCollection(shards);
        } else {
            out.writeCollection(shards, (o, s) -> s.shardId().writeTo(o));
        }
        out.writeMap(aliasFilters);
        new PlanStreamOutput(out, configuration).writeNamedWriteable(plan);
        out.writeStringArray(indices);
        indicesOptions.writeIndicesOptions(out);
        out.writeBoolean(runNodeLevelReduction);
        if (out.getTransportVersion().supports(REDUCE_LATE_MATERIALIZATION)) {
            out.writeBoolean(reductionLateMaterialization);
        }
        if (out.getTransportVersion().supports(ESQL_REMOTE_FETCH_RETAINED_CONTEXTS)) {
            out.writeBoolean(false);
        }
        if (out.getTransportVersion().supports(SINGLE_NODE_OPTIMIZATION)) {
            out.writeBoolean(singleNodeOptimizations);
        }
        if (out.getTransportVersion().supports(EXTERNAL_SPLITS_IN_DATA_NODE_REQUEST)) {
            out.writeNamedWriteableCollection(externalSplits);
        }
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_WORKER_GATING)) {
            out.writeVLong(requiredClusterStateVersion);
        } else if (out.getTransportVersion().supports(ESQL_EXTERNAL_WORKER_READINESS)) {
            out.writeBoolean(false); // the decline flag, dropped since
            out.writeVLong(requiredClusterStateVersion);
        }
        if (out.getTransportVersion().supports(QUERY_ID_IN_DATA_NODE_REQUEST)) {
            queryId.writeTo(out);
        }
        if (out.getTransportVersion().supports(ESQL_FETCH_CONTEXTS)) {
            out.writeOptionalTimeValue(readerContextKeepAlive);
        } else if (readerContextKeepAlive != null) {
            // the plan sends documents off the node, which only fetch contexts can serve
            throw new IllegalStateException("can't ask a node on [" + out.getTransportVersion() + "] for fetch contexts");
        }
        if (out.getTransportVersion().supports(DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER)) {
            out.writeOptionalWriteable(dynamicSplitSourceRef);
        } else if (dynamicSplitSourceRef != null) {
            throw new IllegalStateException("can't ask a node on [" + out.getTransportVersion() + "] for dynamic external split pull");
        }
    }

    @Override
    public String[] indices() {
        return indices;
    }

    @Override
    public IndicesRequest indices(String... indices) {
        this.indices = indices;
        if (Arrays.equals(NO_INDICES_OR_ALIASES_ARRAY, indices) || Arrays.asList(indices).contains(NO_INDEX_PLACEHOLDER)) {
            logger.trace(() -> format("Indices empty after index resolution, also clearing shardIds %s", shards));
            this.shards = Collections.emptyList();
        }
        return this;
    }

    @Override
    public boolean includeDataStreams() {
        return true;
    }

    @Override
    public IndicesOptions indicesOptions() {
        return indicesOptions;
    }

    @Override
    public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
        if (parentTaskId.isSet() == false) {
            assert false : "DataNodeRequest must have a parent task";
            throw new IllegalStateException("DataNodeRequest must have a parent task");
        }
        return new CancellableTask(id, type, action, "", parentTaskId, headers) {
            @Override
            public String getDescription() {
                return DataNodeRequest.this.getDescription();
            }
        };
    }

    String sessionId() {
        return sessionId;
    }

    /**
     * The task of the query's coordinator in this cluster, or {@link TaskId#EMPTY_TASK_ID} if the sender does not send it.
     */
    TaskId queryId() {
        return queryId;
    }

    Configuration configuration() {
        return configuration;
    }

    QueryPragmas pragmas() {
        return configuration.pragmas();
    }

    String clusterAlias() {
        return clusterAlias;
    }

    List<Shard> shards() {
        return shards;
    }

    /**
     * Returns a map from index UUID to alias filters
     */
    Map<Index, AliasFilter> aliasFilters() {
        return aliasFilters;
    }

    PhysicalPlan plan() {
        return plan;
    }

    boolean runNodeLevelReduction() {
        return runNodeLevelReduction;
    }

    boolean reductionLateMaterialization() {
        return reductionLateMaterialization;
    }

    boolean singleNodeOptimizations() {
        return singleNodeOptimizations;
    }

    List<ExternalSplit> externalSplits() {
        return externalSplits;
    }

    /** Whether this request carries external splits and no shards: the shape the worker readiness checks apply to. */
    boolean isExternalOnly() {
        return externalSplits.isEmpty() == false && shards.isEmpty();
    }

    long requiredClusterStateVersion() {
        return requiredClusterStateVersion;
    }

    /**
     * Whether the data node keeps the reader contexts whose rows survive its node cut open for the fetch phase.
     */
    boolean keepFetchContexts() {
        return readerContextKeepAlive != null;
    }

    /**
     * Whether the data node reads every shard from the reader of the query's snapshot. The snapshot keeps those readers
     * open until the query ends, so the fetch phase can read them again without contexts of its own. The coordinator
     * names a reader for every shard of a request or for none.
     */
    boolean readsSnapshot() {
        return shards.isEmpty() == false && shards.stream().allMatch(shard -> shard.readerId() != null);
    }

    /**
     * The keep-alive of each fetch context once the data node responded. Set only when the data node keeps them.
     */
    @Nullable
    TimeValue readerContextKeepAlive() {
        return readerContextKeepAlive;
    }

    @Nullable
    DynamicSplitSourceRef dynamicSplitSourceRef() {
        return dynamicSplitSourceRef;
    }

    @Override
    public String getDescription() {
        String desc = "shards=" + shards + " plan=" + plan;
        if (externalSplits.isEmpty() == false) {
            desc += " externalSplits=" + externalSplits.size();
            desc += " requiredClusterStateVersion=" + requiredClusterStateVersion;
        }
        if (singleNodeOptimizations) {
            desc += " singleNodeOptimizations=true";
        }
        if (readerContextKeepAlive != null) {
            desc += " readerContextKeepAlive=" + readerContextKeepAlive;
        }
        if (dynamicSplitSourceRef != null) {
            desc += " dynamicSplitSourceRef=" + dynamicSplitSourceRef;
        }
        return desc;
    }

    @Override
    public String toString() {
        return "DataNodeRequest{" + getDescription() + "}";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        DataNodeRequest request = (DataNodeRequest) o;
        return sessionId.equals(request.sessionId)
            && queryId.equals(request.queryId)
            && configuration.equals(request.configuration)
            && clusterAlias.equals(request.clusterAlias)
            && shards.equals(request.shards)
            && aliasFilters.equals(request.aliasFilters)
            && plan.equals(request.plan)
            && getParentTask().equals(request.getParentTask())
            && Arrays.equals(indices, request.indices)
            && indicesOptions.equals(request.indicesOptions)
            && runNodeLevelReduction == request.runNodeLevelReduction
            && reductionLateMaterialization == request.reductionLateMaterialization
            && singleNodeOptimizations == request.singleNodeOptimizations
            && externalSplits.equals(request.externalSplits)
            && requiredClusterStateVersion == request.requiredClusterStateVersion
            && Objects.equals(readerContextKeepAlive, request.readerContextKeepAlive)
            && Objects.equals(dynamicSplitSourceRef, request.dynamicSplitSourceRef);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            sessionId,
            queryId,
            configuration,
            clusterAlias,
            shards,
            aliasFilters,
            plan,
            Arrays.hashCode(indices),
            indicesOptions,
            runNodeLevelReduction,
            reductionLateMaterialization,
            singleNodeOptimizations,
            externalSplits,
            requiredClusterStateVersion,
            readerContextKeepAlive,
            dynamicSplitSourceRef
        );
    }

    public DataNodeRequest withPlan(ExchangeSinkExec newPlan) {
        return new DataNodeRequest(
            sessionId,
            queryId,
            configuration,
            clusterAlias,
            shards,
            aliasFilters,
            newPlan,
            indices,
            indicesOptions,
            runNodeLevelReduction,
            reductionLateMaterialization,
            singleNodeOptimizations,
            externalSplits,
            requiredClusterStateVersion,
            readerContextKeepAlive,
            dynamicSplitSourceRef
        );
    }

    /**
     * @param readerId the reader of the query's snapshot to read the shard from, or {@code null} to read its latest version
     */
    public record Shard(ShardId shardId, SplitShardCountSummary splitShardCountSummary, @Nullable ShardSearchContextId readerId)
        implements
            Writeable {

        Shard(ShardId shardId, SplitShardCountSummary splitShardCountSummary) {
            this(shardId, splitShardCountSummary, null);
        }

        Shard(StreamInput in) throws IOException {
            this(
                new ShardId(in),
                new SplitShardCountSummary(in),
                in.getTransportVersion().supports(ESQL_QUERY_SNAPSHOT) ? in.readOptionalWriteable(ShardSearchContextId::new) : null
            );
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            shardId.writeTo(out);
            splitShardCountSummary.writeTo(out);
            if (out.getTransportVersion().supports(ESQL_QUERY_SNAPSHOT)) {
                out.writeOptionalWriteable(readerId);
            } else if (readerId != null) {
                throw new IllegalStateException("can't ask a node on [" + out.getTransportVersion() + "] to read a snapshot");
            }
        }
    }
}
