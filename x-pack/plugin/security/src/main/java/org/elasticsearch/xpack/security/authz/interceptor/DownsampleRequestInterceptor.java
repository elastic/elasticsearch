/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.authz.interceptor;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.downsample.DownsampleAction;
import org.elasticsearch.action.downsample.DownsampleConfig;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AuthorizationInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.RequestInfo;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.IndexPrivilege;
import org.elasticsearch.xpack.core.security.support.Exceptions;
import org.elasticsearch.xpack.core.security.user.InternalUser;
import org.elasticsearch.xpack.security.audit.AuditTrail;
import org.elasticsearch.xpack.security.audit.AuditTrailService;

import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.elasticsearch.action.support.ContextPreservingActionListener.wrapPreservingContext;
import static org.elasticsearch.xpack.security.audit.AuditUtil.extractRequestId;

/**
 * Authorizes a downsample request beyond the source-index authorization that the transport layer already performs.
 * <p>
 * Checks, in order:
 * <ol>
 * <li><b>Internal users</b> or <b>system index as a target</b> skip all checks.</li>
 * <li><b>Target is not more privileged than the source</b>: every privilege the caller holds on the target must also be held on the
 * source. Otherwise, the caller could read the source's data through a target it is allowed to read. If the source is a backing index,
 * the target may alternatively be within the privileges of the parent data stream.</li>
 * <li><b>Target creation</b>: the target is created without index-level authorization, so if it does not exist yet the caller must
 * hold {@code create_index} on it. This check is skipped when the target already exists or when its name is exactly the one lifecycle
 * management generates for the source and the requested interval, see {@link DownsampleConfig#generateDownsampleIndexName}.</li>
 * </ol>
 * <p>
 * Lifecycle management is compatible with these checks:
 * <ul>
 * <li><b>DLM</b> downsamples as an internal user, so it is exempt.</li>
 * <li><b>ILM</b> downsamples as the user that stored the policy, who usually has no privileges on the generated target name. Since
 * the target has no privileges to exceed the source's (check 2) and its generated name is exempt from {@code create_index}
 * (check 3), ILM requests pass.</li>
 * </ul>
 */
public final class DownsampleRequestInterceptor implements RequestInterceptor {

    private final ThreadContext threadContext;
    private final AuditTrailService auditTrailService;
    private final Supplier<ProjectMetadata> projectSupplier;
    private final Predicate<String> isSystemName;

    /**
     * @param isSystemName whether a name is reserved for system indices or system data streams. Such targets are not authorized here
     *                     because the downsample action rejects them for every caller; see {@link #checkTargetCreation}.
     */
    public DownsampleRequestInterceptor(
        ThreadContext threadContext,
        AuditTrailService auditTrailService,
        Supplier<ProjectMetadata> projectSupplier,
        Predicate<String> isSystemName
    ) {
        this.threadContext = threadContext;
        this.auditTrailService = auditTrailService;
        this.projectSupplier = projectSupplier;
        this.isSystemName = isSystemName;
    }

    @Override
    public SubscribableListener<Void> intercept(
        RequestInfo requestInfo,
        AuthorizationEngine authorizationEngine,
        AuthorizationInfo authorizationInfo
    ) {
        if (requestInfo.getRequest() instanceof DownsampleAction.Request request) {
            // If the user is internal or the target index is a system index, then bypass other checks
            if (requestInfo.getAuthentication().getEffectiveSubject().getUser() instanceof InternalUser
                || isSystemName.test(request.getTargetIndex())) {
                return SubscribableListener.nullSuccess();
            }
            final AuditTrail auditTrail = auditTrailService.get();
            final SubscribableListener<Void> listener = new SubscribableListener<>();
            authorizationEngine.validateIndexPermissionsAreSubset(
                requestInfo,
                authorizationInfo,
                Map.of(request.getSourceIndex(), List.of(request.getTargetIndex())),
                wrapPreservingContext(ActionListener.wrap(authzResult -> {
                    if (authzResult.isGranted()) {
                        checkTargetCreation(requestInfo, authorizationEngine, authorizationInfo, request, auditTrail, listener);
                        return;
                    }
                    final IndexAbstraction abstraction = projectSupplier.get().getIndicesLookup().get(request.getSourceIndex());
                    DataStream parentDataStream = abstraction == null ? null : abstraction.getParentDataStream();
                    // The source inherits the privileges of its parent data stream, so the target can still be within them.
                    if (parentDataStream != null) {
                        authorizationEngine.validateIndexPermissionsAreSubset(
                            requestInfo,
                            authorizationInfo,
                            Map.of(parentDataStream.getName(), List.of(request.getTargetIndex())),
                            wrapPreservingContext(ActionListener.wrap(parentResult -> {
                                if (parentResult.isGranted()) {
                                    checkTargetCreation(requestInfo, authorizationEngine, authorizationInfo, request, auditTrail, listener);
                                } else {
                                    accessDenied(requestInfo, authorizationInfo, request, auditTrail, listener);
                                }
                            }, listener::onFailure), threadContext)
                        );
                    } else {
                        accessDenied(requestInfo, authorizationInfo, request, auditTrail, listener);
                    }
                }, listener::onFailure), threadContext)
            );
            return listener;
        } else {
            return SubscribableListener.nullSuccess();
        }
    }

    /**
     * The downsample target is created by the transport action without index-level authorization, so we verify here that the caller
     * is allowed to create it. This is not needed when the target already exists, or when the target is exactly the name lifecycle
     * management generates for this source and interval. The match must be exact: a looser one could let the caller create the
     * generated target of another index, for example {@code downsample-1h-other-source} when downsampling {@code source}, and
     * block the lifecycle of that index.
     */
    private void checkTargetCreation(
        RequestInfo requestInfo,
        AuthorizationEngine authorizationEngine,
        AuthorizationInfo authorizationInfo,
        DownsampleAction.Request request,
        AuditTrail auditTrail,
        SubscribableListener<Void> listener
    ) {
        final ProjectMetadata project = projectSupplier.get();
        final String targetIndex = request.getTargetIndex();
        if (project.getIndicesLookup().containsKey(targetIndex)) {
            listener.onResponse(null);
            return;
        }
        final IndexMetadata sourceMetadata = project.index(request.getSourceIndex());
        final String generatedName = sourceMetadata == null
            ? null
            : DownsampleConfig.generateDownsampleIndexName(sourceMetadata, request.getDownsampleConfig().getFixedInterval());
        if (targetIndex.equals(generatedName)) {
            listener.onResponse(null);
            return;
        }
        final AuthorizationEngine.PrivilegesToCheck privilegesToCheck = new AuthorizationEngine.PrivilegesToCheck(
            new String[0],
            new RoleDescriptor.IndicesPrivileges[] {
                RoleDescriptor.IndicesPrivileges.builder().indices(targetIndex).privileges(IndexPrivilege.CREATE_INDEX.name()).build() },
            new RoleDescriptor.ApplicationResourcePrivileges[0],
            false
        );
        authorizationEngine.checkPrivileges(
            authorizationInfo,
            privilegesToCheck,
            List.of(),
            wrapPreservingContext(ActionListener.wrap(result -> {
                if (result.allChecksSuccess()) {
                    listener.onResponse(null);
                } else {
                    deny(
                        requestInfo,
                        authorizationInfo,
                        request,
                        auditTrail,
                        listener,
                        "Downsampling into the new index ["
                            + targetIndex
                            + "] requires the [create_index] privilege on it"
                            + (generatedName == null ? "" : ", unless the index name is [" + generatedName + "]")
                    );
                }
            }, listener::onFailure), threadContext)
        );
    }

    private void accessDenied(
        RequestInfo requestInfo,
        AuthorizationInfo authorizationInfo,
        DownsampleAction.Request request,
        AuditTrail auditTrail,
        SubscribableListener<Void> listener
    ) {
        deny(
            requestInfo,
            authorizationInfo,
            request,
            auditTrail,
            listener,
            "Downsampling an index is not allowed when the target index has more permissions than the source index"
        );
    }

    private void deny(
        RequestInfo requestInfo,
        AuthorizationInfo authorizationInfo,
        DownsampleAction.Request request,
        AuditTrail auditTrail,
        SubscribableListener<Void> listener,
        String message
    ) {
        auditTrail.accessDenied(
            extractRequestId(threadContext),
            requestInfo.getAuthentication(),
            requestInfo.getAction(),
            request,
            authorizationInfo
        );
        listener.onFailure(Exceptions.authorizationError(message));
    }
}
