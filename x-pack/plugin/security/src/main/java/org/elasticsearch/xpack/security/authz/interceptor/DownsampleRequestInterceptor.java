/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.authz.interceptor;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.downsample.DownsampleAction;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AuthorizationInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.RequestInfo;
import org.elasticsearch.xpack.core.security.support.Exceptions;
import org.elasticsearch.xpack.core.security.user.InternalUser;
import org.elasticsearch.xpack.security.audit.AuditTrail;
import org.elasticsearch.xpack.security.audit.AuditTrailService;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.elasticsearch.action.support.ContextPreservingActionListener.wrapPreservingContext;
import static org.elasticsearch.xpack.security.audit.AuditUtil.extractRequestId;

/**
 * Rejects a downsample request when the caller has privileges on the target index that it lacks on the source index. The request
 * is authorized against the source only, so a caller could otherwise read the source's data through a target it is allowed to read.
 * This is the same rule that {@link ResizeRequestInterceptor} applies to resize requests.
 * <p>
 * Lifecycle feature downsample indices to prefixed targets. To ensure that lifecycle management can work:
 * - ILM downsamples as the user that stored the policy, who usually has no privileges on the generated prefixed
 * target name; consequently, we allow no privileges on the target.
 * - DLM uses an internal user to downsample, internal users are exempt to ensure lifecycle will work correctly.
 */
public final class DownsampleRequestInterceptor implements RequestInterceptor {

    private final ThreadContext threadContext;
    private final AuditTrailService auditTrailService;
    private final Supplier<ProjectMetadata> projectSupplier;

    public DownsampleRequestInterceptor(
        ThreadContext threadContext,
        AuditTrailService auditTrailService,
        Supplier<ProjectMetadata> projectSupplier
    ) {
        this.threadContext = threadContext;
        this.auditTrailService = auditTrailService;
        this.projectSupplier = projectSupplier;
    }

    @Override
    public SubscribableListener<Void> intercept(
        RequestInfo requestInfo,
        AuthorizationEngine authorizationEngine,
        AuthorizationInfo authorizationInfo
    ) {
        if (requestInfo.getRequest() instanceof DownsampleAction.Request request) {
            if (requestInfo.getAuthentication().getEffectiveSubject().getUser() instanceof InternalUser) {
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
                        listener.onResponse(null);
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
                                    listener.onResponse(null);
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

    private void accessDenied(
        RequestInfo requestInfo,
        AuthorizationInfo authorizationInfo,
        DownsampleAction.Request request,
        AuditTrail auditTrail,
        SubscribableListener<Void> listener
    ) {
        auditTrail.accessDenied(
            extractRequestId(threadContext),
            requestInfo.getAuthentication(),
            requestInfo.getAction(),
            request,
            authorizationInfo
        );
        listener.onFailure(
            Exceptions.authorizationError(
                "Downsampling an index is not allowed when the target index has more permissions than the source index"
            )
        );
    }
}
