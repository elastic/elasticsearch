/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.enrich;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.Warnings;
import org.elasticsearch.compute.operator.lookup.EnrichQuerySourceOperator;
import org.elasticsearch.compute.operator.lookup.LookupEnrichQueryGenerator;
import org.elasticsearch.compute.operator.lookup.QueryList;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.RangeFieldMapper;
import org.elasticsearch.index.mapper.RangeType;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.ObjectPath;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.enrich.EnrichMetadata;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesRequest;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesResponse;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ClusterPrivilegeResolver;
import org.elasticsearch.xpack.core.security.support.Exceptions;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * {@link EnrichLookupService} performs enrich lookup for a given input page.
 * See {@link AbstractLookupService} for how it works where it refers to this
 * process as a {@code LEFT JOIN}. Which is mostly is.
 */
public class EnrichLookupService extends AbstractLookupService<EnrichLookupService.Request, EnrichLookupService.TransportRequest> {
    public static final String LOOKUP_ACTION_NAME = EsqlQueryAction.NAME + "/lookup";

    /**
     * A node from this version on loads a child of a map-like field without the rest of the field, for a field to extract that
     * is the read of the child.
     */
    public static final TransportVersion ESQL_ENRICH_CHILD_READS = TransportVersion.fromName("esql_enrich_child_reads");

    public EnrichLookupService(
        ClusterService clusterService,
        IndicesService indicesService,
        LookupShardContextFactory lookupShardContextFactory,
        TransportService transportService,
        IndexNameExpressionResolver indexNameExpressionResolver,
        BigArrays bigArrays,
        BlockFactory blockFactory,
        ProjectResolver projectResolver,
        PlannerSettings.Holder plannerSettings
    ) {
        super(
            LOOKUP_ACTION_NAME,
            clusterService,
            indicesService,
            lookupShardContextFactory,
            transportService,
            indexNameExpressionResolver,
            bigArrays,
            blockFactory,
            true,
            TransportRequest::readFrom,
            projectResolver,
            plannerSettings
        );
    }

    @Override
    protected TransportRequest transportRequest(EnrichLookupService.Request request, ShardId shardId) {
        return new TransportRequest(
            request.sessionId,
            shardId,
            request.inputDataType,
            request.matchType,
            request.matchField,
            request.inputPage,
            null,
            request.extractFields,
            request.source
        );
    }

    /**
     * Whether every node that can hold an enrich index loads a child of a map-like field without the rest of the field. A node
     * that does not has to be asked for the field.
     */
    public boolean loadsChildren() {
        return clusterService.state().getMinTransportVersion().supports(ESQL_ENRICH_CHILD_READS);
    }

    @Override
    protected LookupEnrichQueryGenerator queryList(
        TransportRequest request,
        SearchExecutionContext context,
        AliasFilter aliasFilter,
        Warnings warnings
    ) {
        DataType inputDataType = request.inputDataType;
        MappedFieldType fieldType = context.getFieldType(request.matchField);
        validateTypes(inputDataType, fieldType);
        int channelOffset = 0;
        return switch (request.matchType) {
            case "match", "range" -> termQueryList(fieldType, aliasFilter, channelOffset, inputDataType);
            case "geo_match" -> QueryList.geoShapeQueryList(fieldType, aliasFilter, channelOffset);
            default -> throw new EsqlIllegalArgumentException("illegal match type " + request.matchType);
        };
    }

    @Override
    protected LookupResponse createLookupResponse(
        List<Page> pages,
        BlockFactory blockFactory,
        long bytesRead,
        long cpuNanos,
        Collection<String> warnings
    ) {
        if (pages.size() != 1) {
            throw new UnsupportedOperationException("ENRICH always makes a single page of output");
        }
        return new LookupResponse(pages.getFirst(), blockFactory, bytesRead, cpuNanos, List.copyOf(warnings));
    }

    @Override
    protected LookupResponse readLookupResponse(StreamInput in, BlockFactory blockFactory, ThreadContext threadContext) throws IOException {
        return new LookupResponse(in, blockFactory, threadContext);
    }

    private static void validateTypes(@Nullable DataType inputDataType, MappedFieldType fieldType) {
        if (fieldType instanceof RangeFieldMapper.RangeFieldType rangeType && inputDataType != null) {
            // For range policy types, the ENRICH index field type will be one of a list of supported range types,
            // which need to match the input data type (eg. ip-range -> ip, date-range -> date, etc.)
            if (rangeTypesCompatible(rangeType.rangeType(), inputDataType) == false) {
                throw new EsqlIllegalArgumentException(
                    "ENRICH range and input types are incompatible: range[" + rangeType.rangeType() + "], input[" + inputDataType + "]"
                );
            }
        }
        // For match policies, the ENRICH index field will always be KEYWORD, and input type will be converted to KEYWORD.
        // For geo_match, type validation is done earlier, in the Analyzer.
    }

    private static boolean rangeTypesCompatible(RangeType rangeType, @Nullable DataType inputDataType) {
        if (inputDataType.noText() == DataType.KEYWORD) {
            // We allow runtime parsing of string types to numeric types
            return true;
        }
        return switch (rangeType) {
            case INTEGER, LONG -> inputDataType.isWholeNumber();
            case IP -> inputDataType == DataType.IP;
            case DATE -> inputDataType.isDate();
            default -> rangeType.isNumeric() == inputDataType.isNumeric();
        };
    }

    public static class Request extends AbstractLookupService.Request {
        private final String matchType;
        private final String matchField;

        Request(
            String sessionId,
            String index,
            DataType inputDataType,
            String matchType,
            String matchField,
            Page inputPage,
            List<NamedExpression> extractFields,
            Source source
        ) {
            super(sessionId, index, index, inputDataType, inputPage, extractFields, source);
            this.matchType = matchType;
            this.matchField = matchField;
        }
    }

    protected static class TransportRequest extends AbstractLookupService.TransportRequest {
        private final String matchType;
        private final String matchField;
        /**
         * For mixed clusters with nodes &lt;8.14, this will be null.
         */
        @Nullable
        final DataType inputDataType;

        TransportRequest(
            String sessionId,
            ShardId shardId,
            DataType inputDataType,
            String matchType,
            String matchField,
            Page inputPage,
            Page toRelease,
            List<NamedExpression> extractFields,
            Source source
        ) {
            super(sessionId, shardId, shardId.getIndexName(), inputPage, toRelease, extractFields, source);
            this.matchType = matchType;
            this.matchField = matchField;
            this.inputDataType = inputDataType;
        }

        static TransportRequest readFrom(StreamInput in, BlockFactory blockFactory) throws IOException {
            TaskId parentTaskId = TaskId.readFromStream(in);
            String sessionId = in.readString();
            ShardId shardId = new ShardId(in);
            DataType inputDataType = DataType.fromTypeName(in.readString());
            String matchType = in.readString();
            String matchField = in.readString();
            Page inputPage;
            try (BlockStreamInput bsi = new BlockStreamInput(in, blockFactory)) {
                inputPage = new Page(bsi);
            }
            PlanStreamInput planIn = new PlanStreamInput(in, in.namedWriteableRegistry(), null);
            List<NamedExpression> extractFields = planIn.readNamedWriteableCollectionAsList(NamedExpression.class);
            var source = Source.readFrom(planIn);
            TransportRequest result = new TransportRequest(
                sessionId,
                shardId,
                inputDataType,
                matchType,
                matchField,
                inputPage,
                inputPage,
                extractFields,
                source
            );
            result.setParentTask(parentTaskId);
            return result;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(sessionId);
            out.writeWriteable(shardId);
            out.writeString(inputDataType.typeName());
            out.writeString(matchType);
            out.writeString(matchField);
            out.writeWriteable(inputPage);
            if (out.getTransportVersion().supports(ESQL_ENRICH_CHILD_READS) == false
                && extractFields.stream().anyMatch(field -> field instanceof Alias alias && alias.child() instanceof ChildRead)) {
                // A node that cannot load a child by itself is asked for the map, see #loadsChildren
                throw new IllegalArgumentException("ENRICH with the read of a child of a field is not supported on remote node");
            }
            PlanStreamOutput planOut = new PlanStreamOutput(out, null);
            planOut.writeNamedWriteableCollection(extractFields);
            source.writeTo(planOut);
        }

        @Override
        protected String extraDescription() {
            return " ,input_type=" + inputDataType + " ,match_type=" + matchType + " ,match_field=" + matchField;
        }
    }

    static class LookupResponse extends AbstractLookupService.LookupResponse {
        // Gated behind the same transport version as the per-driver warnings feature (DriverCompletionInfo#warnings).
        private static final TransportVersion ESQL_LOOKUP_RESPONSE_WARNINGS = TransportVersion.fromName("esql_driver_warnings");

        private Page page;
        private final long bytesRead;
        private final long cpuNanos;
        private final List<String> warnings;

        LookupResponse(Page page, BlockFactory blockFactory, long bytesRead, long cpuNanos, List<String> warnings) {
            super(blockFactory);
            this.page = page;
            this.bytesRead = bytesRead;
            this.cpuNanos = cpuNanos;
            this.warnings = warnings == null ? List.of() : warnings;
        }

        LookupResponse(StreamInput in, BlockFactory blockFactory, ThreadContext threadContext) throws IOException {
            super(blockFactory);
            try (BlockStreamInput bsi = new BlockStreamInput(in, blockFactory)) {
                this.page = new Page(bsi);
            }
            this.bytesRead = in.getTransportVersion().supports(EnrichQuerySourceOperator.Status.ESQL_ENRICH_BYTES_READ)
                ? in.readVLong()
                : 0L;
            if (in.getTransportVersion().supports(ESQL_LOOKUP_RESPONSE_WARNINGS)) {
                this.warnings = in.readStringCollectionAsList();
            } else {
                // Old nodes send warnings as transport response headers; the transport layer has already
                // deposited them into the current thread's context before this constructor is called.
                // Parse the RFC 7234 warning format to extract the plain warning text.
                this.warnings = threadContext.takeResponseHeaders("Warning")
                    .stream()
                    .map(s -> HeaderWarning.decodeAndUnescape(HeaderWarning.extractWarningValueFromWarningHeader(s, false)))
                    .toList();
            }
            this.cpuNanos = in.getTransportVersion().supports(DriverCompletionInfo.ESQL_LOOKUP_CPU_NANOS) ? in.readVLong() : 0L;
        }

        @Override
        public long bytesRead() {
            return bytesRead;
        }

        @Override
        public long cpuNanos() {
            return cpuNanos;
        }

        @Override
        public List<String> warnings() {
            return warnings;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            long bytes = page.ramBytesUsedByBlocks();
            blockFactory.breaker().addEstimateBytesAndMaybeBreak(bytes, "serialize enrich lookup response");
            reservedBytes += bytes;
            page.writeTo(out);
            if (out.getTransportVersion().supports(EnrichQuerySourceOperator.Status.ESQL_ENRICH_BYTES_READ)) {
                out.writeVLong(bytesRead);
            }
            if (out.getTransportVersion().supports(ESQL_LOOKUP_RESPONSE_WARNINGS)) {
                out.writeStringCollection(warnings);
            }
            if (out.getTransportVersion().supports(DriverCompletionInfo.ESQL_LOOKUP_CPU_NANOS)) {
                out.writeVLong(cpuNanos);
            }
        }

        @Override
        protected List<Page> takePages() {
            var p = List.of(page);
            page = null;
            return p;
        }

        @Override
        protected void innerRelease() {
            if (page != null) {
                Releasables.closeExpectNoException(page::releaseBlocks);
            }
        }
    }

    @Override
    protected void sendChildRequest(
        CancellableTask parentTask,
        ActionListener<AbstractLookupService.LookupResponse> delegate,
        DiscoveryNode targetNode,
        TransportRequest transportRequest
    ) {
        ProjectMetadata project = projectResolver.getProjectMetadata(clusterService.state());
        Map<String, EnrichPolicy> policies = project.custom(EnrichMetadata.TYPE, EnrichMetadata.EMPTY).getPolicies();
        // The lookup below runs with the enrich origin rather than as the user, so restrict it to the
        // indices it exists to read: those created for a local enrich policy.
        if (isEnrichPolicyIndex(policies, project.index(transportRequest.shardId.getIndex())) == false) {
            delegate.onFailure(
                Exceptions.authorizationError(
                    "enrich lookup on index [{}] is not allowed; it is not the index of an enrich policy",
                    transportRequest.shardId.getIndexName()
                )
            );
            return;
        }
        ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
        ActionListener<AbstractLookupService.LookupResponse> listener = ContextPreservingActionListener.wrapPreservingContext(
            delegate,
            threadContext
        );
        hasEnrichPrivilege(listener.delegateFailureAndWrap((l, ignored) -> {
            // Since we just checked the needed privileges
            // we can access the index regardless of the user/role that is executing the query
            try (ThreadContext.StoredContext unused = threadContext.stashWithOrigin(ClientHelper.ENRICH_ORIGIN)) {
                super.sendChildRequest(parentTask, l, targetNode, transportRequest);
            }
        }));
    }

    /**
     * Whether {@code index} is an index that the enrich policy runner built for one of {@code policies}. The policy is read from
     * the {@code _meta} of the index's mapping rather than parsed from the index name, because the system index migration renames
     * enrich indices (appending {@link SystemIndices#UPGRADED_INDEX_SUFFIX}) but copies their mappings. The {@code .enrich-}
     * prefix is still required, so that an index outside the enrich namespace can't pass by carrying the same {@code _meta}.
     */
    static boolean isEnrichPolicyIndex(Map<String, EnrichPolicy> policies, @Nullable IndexMetadata index) {
        if (index == null || index.getIndex().getName().startsWith(EnrichPolicy.ENRICH_INDEX_NAME_BASE) == false) {
            return false;
        }
        MappingMetadata mapping = index.mapping();
        if (mapping == null) {
            return false;
        }
        Object policyName = ObjectPath.eval("_meta." + EnrichPolicy.ENRICH_POLICY_NAME_FIELD_NAME, mapping.getSourceAsMap());
        return policyName instanceof String name && policies.containsKey(name);
    }

    protected void hasEnrichPrivilege(ActionListener<Void> outListener) {
        final Settings settings = clusterService.getSettings();
        String privilegeName = ClusterPrivilegeResolver.MONITOR_ENRICH.name();
        if (privilegeName == null
            || settings.hasValue(XPackSettings.SECURITY_ENABLED.getKey()) == false
            || XPackSettings.SECURITY_ENABLED.get(settings) == false) {
            outListener.onResponse(null);
            return;
        }
        final ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
        final SecurityContext securityContext = new SecurityContext(Settings.EMPTY, threadContext);
        final User user = securityContext.getUser();
        if (user == null) {
            outListener.onFailure(new IllegalStateException("missing or unable to read authentication info on request"));
            return;
        }
        HasPrivilegesRequest request = new HasPrivilegesRequest();
        request.username(user.principal());
        request.clusterPrivileges(privilegeName);
        request.indexPrivileges(new RoleDescriptor.IndicesPrivileges[0]);
        request.applicationPrivileges(new RoleDescriptor.ApplicationResourcePrivileges[0]);
        ActionListener<HasPrivilegesResponse> listener = outListener.delegateFailureAndWrap((l, resp) -> {
            if (resp.isCompleteMatch()) {
                l.onResponse(null);
                return;
            }
            String detailed = resp.getClusterPrivileges()
                .entrySet()
                .stream()
                .filter(e -> e.getValue() == false)
                .map(e -> "privilege [" + e.getKey() + "] is missing")
                .collect(Collectors.joining(", "));
            String message = "user ["
                + user.principal()
                + "] doesn't have "
                + "sufficient privileges to perform enrich lookup: "
                + detailed;
            l.onFailure(Exceptions.authorizationError(message));
        });
        transportService.sendRequest(
            transportService.getLocalNode(),
            HasPrivilegesAction.NAME,
            request,
            TransportRequestOptions.EMPTY,
            new ActionListenerResponseHandler<>(listener, HasPrivilegesResponse::new, executor)
        );
    }
}
