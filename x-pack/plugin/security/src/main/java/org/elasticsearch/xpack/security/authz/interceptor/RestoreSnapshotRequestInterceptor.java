/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.authz.interceptor;

import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AuthorizationInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.PrivilegesCheckResult;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.PrivilegesToCheck;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.RequestInfo;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ClusterPrivilegeResolver;
import org.elasticsearch.xpack.security.audit.AuditTrailService;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.action.support.ContextPreservingActionListener.wrapPreservingContext;
import static org.elasticsearch.xpack.core.security.SecurityField.setting;
import static org.elasticsearch.xpack.core.security.support.Exceptions.authorizationError;
import static org.elasticsearch.xpack.security.audit.AuditUtil.extractRequestId;

/**
 * Restoring the security feature state replaces the security index, so it requires the {@code manage_security} cluster privilege in
 * addition to the privilege for the restore action itself. Until {@link #REQUIRE_MANAGE_SECURITY_SETTING} is enabled, a restore without
 * that privilege only emits a critical deprecation warning.
 */
public final class RestoreSnapshotRequestInterceptor implements RequestInterceptor {

    public static final Setting<Boolean> REQUIRE_MANAGE_SECURITY_SETTING = Setting.boolSetting(
        setting("authz.restore_security_feature_state.require_manage_security"),
        false,
        Setting.Property.NodeScope
    );

    private static final String MANAGE_SECURITY = ClusterPrivilegeResolver.MANAGE_SECURITY.name();
    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(RestoreSnapshotRequestInterceptor.class);

    private final String securityFeatureName;
    private final ThreadContext threadContext;
    private final AuditTrailService auditTrailService;
    private final boolean enforce;

    public RestoreSnapshotRequestInterceptor(
        Settings settings,
        String securityFeatureName,
        ThreadContext threadContext,
        AuditTrailService auditTrailService
    ) {
        this.securityFeatureName = securityFeatureName;
        this.threadContext = threadContext;
        this.auditTrailService = auditTrailService;
        this.enforce = REQUIRE_MANAGE_SECURITY_SETTING.get(settings);
    }

    @Override
    public SubscribableListener<Void> intercept(
        RequestInfo requestInfo,
        AuthorizationEngine authorizationEngine,
        AuthorizationInfo authorizationInfo
    ) {
        if (requestInfo.getRequest() instanceof RestoreSnapshotRequest request && requestsFeatureState(request, securityFeatureName)) {
            final SubscribableListener<PrivilegesCheckResult> privilegesCheck = new SubscribableListener<>();
            authorizationEngine.checkPrivileges(
                authorizationInfo,
                new PrivilegesToCheck(
                    new String[] { MANAGE_SECURITY },
                    new RoleDescriptor.IndicesPrivileges[0],
                    new RoleDescriptor.ApplicationResourcePrivileges[0],
                    false
                ),
                List.of(),
                wrapPreservingContext(privilegesCheck, threadContext)
            );
            // Handled outside the context-preserving wrapper so that the deprecation warning stays in the caller's context when the check
            // completes synchronously.
            return privilegesCheck.andThen((l, result) -> {
                if (result.allChecksSuccess()) {
                    l.onResponse(null);
                } else if (enforce) {
                    auditTrailService.get()
                        .accessDenied(
                            extractRequestId(threadContext),
                            requestInfo.getAuthentication(),
                            requestInfo.getAction(),
                            request,
                            authorizationInfo
                        );
                    l.onFailure(
                        authorizationError(
                            "user [{}] does not have the [{}] cluster privilege required to restore the security feature state",
                            requestInfo.getAuthentication().getEffectiveSubject().getUser().principal(),
                            MANAGE_SECURITY
                        )
                    );
                } else {
                    deprecationLogger.critical(
                        DeprecationCategory.SECURITY,
                        "restore_security_feature_state_without_manage_security",
                        "Restoring the security feature state without the [{}] cluster privilege is deprecated and will be rejected in a "
                            + "future version. Set [{}] to [true] to reject such requests now.",
                        MANAGE_SECURITY,
                        REQUIRE_MANAGE_SECURITY_SETTING.getKey()
                    );
                    l.onResponse(null);
                }
            });
        }
        return SubscribableListener.nullSuccess();
    }

    /**
     * Whether the request may restore the given feature state. A global state restore without explicit feature states restores every
     * feature state in the snapshot, so it counts even though the snapshot may not contain that feature state.
     */
    static boolean requestsFeatureState(RestoreSnapshotRequest request, String featureName) {
        final String[] featureStates = request.featureStates();
        if (featureStates == null || featureStates.length == 0) {
            return request.includeGlobalState();
        }
        return Arrays.asList(featureStates).contains(featureName);
    }
}
