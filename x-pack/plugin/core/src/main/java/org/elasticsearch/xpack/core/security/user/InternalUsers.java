/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.user;

import org.elasticsearch.action.admin.cluster.shards.TransportClusterSearchShardsAction;
import org.elasticsearch.action.admin.indices.analyze.TransportReloadAnalyzersAction;
import org.elasticsearch.action.admin.indices.close.TransportCloseIndexAction;
import org.elasticsearch.action.admin.indices.create.TransportCreateIndexAction;
import org.elasticsearch.action.admin.indices.delete.TransportDeleteIndexAction;
import org.elasticsearch.action.admin.indices.forcemerge.ForceMergeAction;
import org.elasticsearch.action.admin.indices.open.OpenIndexAction;
import org.elasticsearch.action.admin.indices.readonly.TransportAddIndexBlockAction;
import org.elasticsearch.action.admin.indices.refresh.RefreshAction;
import org.elasticsearch.action.admin.indices.rollover.LazyRolloverAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverAction;
import org.elasticsearch.action.admin.indices.segments.IndicesSegmentsAction;
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsAction;
import org.elasticsearch.action.admin.indices.settings.put.TransportUpdateSettingsAction;
import org.elasticsearch.action.admin.indices.shrink.TransportResizeAction;
import org.elasticsearch.action.admin.indices.stats.IndicesStatsAction;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.datastreams.GetDataStreamAction;
import org.elasticsearch.action.datastreams.ModifyDataStreamsAction;
import org.elasticsearch.action.downsample.DownsampleAction;
import org.elasticsearch.action.index.TransportIndexAction;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.search.TransportSearchScrollAction;
import org.elasticsearch.index.reindex.ReindexAction;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.xpack.core.XPackPlugin;
import org.elasticsearch.xpack.core.action.XPackInfoAction;
import org.elasticsearch.xpack.core.ilm.action.ILMActions;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.support.MetadataUtils;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class InternalUsers {

    /**
     * "Async Search" internal user - used to manage async search tasks and write results to the internal results system index
     */
    public static final InternalUser ASYNC_SEARCH_USER = new InternalUser(
        UsernamesField.ASYNC_SEARCH_NAME,
        new RoleDescriptor(
            UsernamesField.ASYNC_SEARCH_ROLE,
            new String[] { "cancel_task" },
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(XPackPlugin.ASYNC_RESULTS_INDEX + "*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(), },
            null,
            null,
            null,
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            null
        )
    );

    /**
     * internal user that manages the security profile index. Has no cluster permission.
     */
    public static final InternalUser SECURITY_PROFILE_USER = new InternalUser(
        UsernamesField.SECURITY_PROFILE_NAME,
        new RoleDescriptor(
            UsernamesField.SECURITY_PROFILE_ROLE,
            null,
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".security-profile", "/\\.security-profile-[0-9].*/")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build() },
            null,
            null,
            null,
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            Map.of()
        )
    );

    /**
    * "Storage" internal user - used when the indexing/storage subsystem needs to perform actions on specific indices
    * (that may not be permitted by the authenticated user)
    */
    public static final InternalUser STORAGE_USER = new InternalUser(
        UsernamesField.STORAGE_USER_NAME,
        new RoleDescriptor(
            UsernamesField.STORAGE_ROLE_NAME,
            new String[] {},
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("*")
                    .privileges(RefreshAction.NAME + "*")
                    .allowRestrictedIndices(true)
                    .build() },
            new String[] {},
            MetadataUtils.DEFAULT_RESERVED_METADATA
        )
    );

    /**
     * XPack internal user that manages xpack. Has all cluster/indices permissions for x-pack to operate excluding security permissions.
     */
    public static final InternalUser XPACK_USER = new InternalUser(
        UsernamesField.XPACK_NAME,
        new RoleDescriptor(
            UsernamesField.XPACK_ROLE,
            new String[] { "all" },
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("/@&~(\\.security.*)&~(\\.async-search.*)/")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build() },
            new String[] { "*" },
            MetadataUtils.DEFAULT_RESERVED_METADATA
        )
    );

    /**
     * internal user that manages xpack security. Has all cluster/indices permissions.
     */
    public static final InternalUser XPACK_SECURITY_USER = new InternalUser(
        UsernamesField.XPACK_SECURITY_NAME,
        new RoleDescriptor(
            UsernamesField.XPACK_SECURITY_ROLE,
            new String[] { "all" },
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder().indices("*").privileges("all").allowRestrictedIndices(true).build() },
            null,
            null,
            new String[] { "*" },
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            Map.of()
        )
    );

    /**
     * Internal user that manages the data stream lifecycle. Has all indices permissions to perform data stream lifecycle runtime tasks.
     */
    public static final InternalUser DATA_STREAM_LIFECYCLE_USER = new InternalUser(
        UsernamesField.DATA_STREAM_LIFECYCLE_NAME,
        new RoleDescriptor(
            UsernamesField.DATA_STREAM_LIFECYCLE_ROLE,
            new String[] { "manage" },
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("*")
                    .privileges(
                        filterNonNull(
                            // needed to rollover failure store
                            "manage_failure_store",
                            "delete_index",
                            RolloverAction.NAME,
                            ForceMergeAction.NAME + "*",
                            // indices stats is used by rollover, so we need to grant it here
                            IndicesStatsAction.NAME + "*",
                            TransportUpdateSettingsAction.TYPE.name(),
                            DownsampleAction.NAME,
                            TransportAddIndexBlockAction.TYPE.name(),
                            IndicesSegmentsAction.NAME,
                            ModifyDataStreamsAction.NAME,
                            TransportResizeAction.TYPE.name(),
                            // a resize creates its target, and the target may not hold more privileges than the source of the resize
                            TransportCreateIndexAction.TYPE.name()
                        )
                    )
                    .allowRestrictedIndices(false)
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(
                        // System data stream for result history of fleet actions (see Fleet#fleetActionsResultsDescriptor)
                        ".fleet-actions-results",
                        // System data streams for storing uploaded file data for Agent diagnostics and Endpoint response actions
                        ".fleet-fileds*",
                        // System data stream for kibana workflows
                        ".workflows*",
                        // System data stream for kibana saved objects change history
                        ".kibana_change_history*",
                        // System data stream for the kibana notification center
                        ".kibana-notifications*",
                        // System data stream for Context Engine session event transcripts
                        ".context-engine-session-events*",
                        // System data stream for Context Engine session memories
                        ".context-engine-session-memory*",
                        // System data stream for serverless shard recovery history
                        ".serverless-recovery-history"
                    )
                    .privileges(
                        filterNonNull(
                            // needed to rollover failure store
                            "manage_failure_store",
                            "delete_index",
                            RolloverAction.NAME,
                            ForceMergeAction.NAME + "*",
                            // indices stats is used by rollover, so we need to grant it here
                            IndicesStatsAction.NAME + "*",
                            TransportUpdateSettingsAction.TYPE.name(),
                            DownsampleAction.NAME,
                            TransportAddIndexBlockAction.TYPE.name()
                        )
                    )
                    .allowRestrictedIndices(true)
                    .build() },
            null,
            null,
            new String[] {},
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            Map.of()
        )
    );

    public static final InternalUser REINDEX_DATA_STREAM_USER = new InternalUser(
        UsernamesField.REINDEX_DATA_STREAM_NAME,
        new RoleDescriptor(
            UsernamesField.REINDEX_DATA_STREAM_ROLE,
            new String[] {},
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("*")
                    .privileges(
                        "read",
                        GetDataStreamAction.NAME,
                        RolloverAction.NAME,
                        IndicesStatsAction.NAME,
                        TransportDeleteIndexAction.TYPE.name(),
                        "indices:admin/data_stream/index/reindex",
                        "indices:admin/index/create_from_source",
                        "indices:admin/index/copy_lifecycle_index_metadata",
                        TransportAddIndexBlockAction.TYPE.name(),
                        OpenIndexAction.NAME,
                        TransportCloseIndexAction.NAME,
                        TransportCreateIndexAction.TYPE.name(),
                        TransportClusterSearchShardsAction.TYPE.name(),
                        GetSettingsAction.NAME,
                        TransportUpdateSettingsAction.TYPE.name(),
                        RefreshAction.NAME,
                        ReindexAction.NAME,
                        TransportClosePointInTimeAction.TYPE.name(),
                        TransportOpenPointInTimeAction.TYPE.name(),
                        TransportSearchAction.NAME,
                        TransportBulkAction.NAME,
                        TransportIndexAction.NAME,
                        TransportSearchScrollAction.TYPE.name(),
                        ModifyDataStreamsAction.NAME,
                        ILMActions.RETRY.name()
                    )
                    .allowRestrictedIndices(true)
                    .build() },
            null,
            null,

            new String[] {},
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            Map.of()
        )
    );

    /**
     * Internal user that can rollover an index/data stream.
     */
    public static final InternalUser LAZY_ROLLOVER_USER = new InternalUser(
        UsernamesField.LAZY_ROLLOVER_NAME,
        new RoleDescriptor(
            UsernamesField.LAZY_ROLLOVER_ROLE,
            new String[] {},
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("*")
                    .privileges(
                        filterNonNull(
                            // needed to rollover failure store
                            "manage_failure_store",
                            LazyRolloverAction.NAME
                        )
                    )
                    .allowRestrictedIndices(true)
                    .build() },
            null,
            null,
            new String[] {},
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            Map.of()
        )
    );

    /**
     * internal user that manages synonyms via the Synonyms API. Operates on the synonyms system index
     */
    public static final InternalUser SYNONYMS_USER = new InternalUser(
        UsernamesField.SYNONYMS_USER_NAME,
        new RoleDescriptor(
            UsernamesField.SYNONYMS_ROLE_NAME,
            new String[] { "monitor" },
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder().indices(".synonyms*").privileges("all").allowRestrictedIndices(true).build(),
                RoleDescriptor.IndicesPrivileges.builder().indices("*").privileges(TransportReloadAnalyzersAction.TYPE.name()).build(), },
            null,
            null,
            null,
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            Map.of()
        )
    );

    /**
     * Internal user for enrich policy execution, maintenance, and enrich-processor/ES|QL lookups.
     * Operates exclusively on the {@code .enrich-*} system indices.
     */
    public static final InternalUser ENRICH_USER = new InternalUser(
        UsernamesField.ENRICH_NAME,
        new RoleDescriptor(
            UsernamesField.ENRICH_ROLE,
            new String[] { "monitor", "manage_ingest_pipelines" },
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder().indices(".enrich-*").privileges("all").allowRestrictedIndices(true).build() },
            null,
            null,
            null,
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            Map.of()
        )
    );

    /**
     * Internal user that can manage a cross-project connections (e.g. handshake)
     * and searches (e.g. cancelling).
     */
    public static final InternalUser CROSS_PROJECT_SEARCH_USER = new InternalUser(
        UsernamesField.CROSS_PROJECT_SEARCH_USER_NAME,
        new RoleDescriptor(
            UsernamesField.CROSS_PROJECT_SEARCH_ROLE_NAME,
            new String[] {
                XPackInfoAction.REMOTE_TYPE.name(),
                RemoteClusterService.REMOTE_CLUSTER_HANDSHAKE_ACTION_NAME,
                TaskCancellationService.REMOTE_CLUSTER_BAN_PARENT_ACTION_NAME,
                TaskCancellationService.REMOTE_CLUSTER_CANCEL_CHILD_ACTION_NAME,
                "cluster:internal:data/read/esql/open_exchange",
                "cluster:internal:data/read/esql/exchange",
                "cluster:internal/remote_cluster/nodes",
                "cluster:admin/serverless/autoscaling/get_serverless_autoscaling_metrics",
                XPackInfoAction.NAME },
            null,
            null,
            null,
            null,
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            Map.of()
        )
    );

    public static final SystemUser SYSTEM_USER = SystemUser.INSTANCE;

    private static final Map<String, InternalUser> INTERNAL_USERS;

    static {
        INTERNAL_USERS = Stream.of(
            SYSTEM_USER,
            XPACK_USER,
            XPACK_SECURITY_USER,
            SECURITY_PROFILE_USER,
            ASYNC_SEARCH_USER,
            STORAGE_USER,
            DATA_STREAM_LIFECYCLE_USER,
            REINDEX_DATA_STREAM_USER,
            SYNONYMS_USER,
            LAZY_ROLLOVER_USER,
            ENRICH_USER,
            CROSS_PROJECT_SEARCH_USER
        ).collect(Collectors.toUnmodifiableMap(InternalUser::principal, Function.identity()));
    }

    public static Collection<InternalUser> get() {
        return Collections.unmodifiableCollection(INTERNAL_USERS.values());
    }

    public static InternalUser getUser(String username) {
        final var instance = INTERNAL_USERS.get(username);
        if (instance == null) {
            throw new IllegalStateException("user [" + username + "] is not internal");
        }
        return instance;
    }

    private static String[] filterNonNull(String... privileges) {
        return Arrays.stream(privileges).filter(Objects::nonNull).toArray(String[]::new);
    }
}
