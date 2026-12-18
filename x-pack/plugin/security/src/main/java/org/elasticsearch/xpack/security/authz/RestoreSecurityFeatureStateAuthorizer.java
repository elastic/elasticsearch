/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.security.authz;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesRequest;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ClusterPrivilegeResolver;
import org.elasticsearch.xpack.core.security.user.User;

import static org.elasticsearch.xpack.core.security.SecurityField.setting;
import static org.elasticsearch.xpack.core.security.support.Exceptions.authorizationError;

/**
 * Requires the {@code manage_security} cluster privilege for restoring the security feature state from a snapshot. The restore snapshot
 * action itself is granted by {@code manage}, but restoring the security feature state replaces the security configuration.
 *
 * @see SystemIndexPlugin#authorizeFeatureStateRestore(ActionListener)
 */
public class RestoreSecurityFeatureStateAuthorizer {

    public static final Setting<Boolean> REQUIRE_MANAGE_SECURITY_SETTING = Setting.boolSetting(
        setting("authz.restore_security_feature_state.require_manage_security"),
        false,
        Setting.Property.NodeScope
    );

    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(RestoreSecurityFeatureStateAuthorizer.class);

    private final Client client;
    private final SecurityContext securityContext;
    private final boolean enforce;

    /**
     * @param client a client that does not set an origin, so that the privilege check runs as the user in the thread context
     */
    public RestoreSecurityFeatureStateAuthorizer(Settings settings, Client client, SecurityContext securityContext) {
        this.client = client;
        this.securityContext = securityContext;
        this.enforce = REQUIRE_MANAGE_SECURITY_SETTING.get(settings);
    }

    /**
     * Checks that the user in the current thread context has {@code manage_security}. Unless {@link #REQUIRE_MANAGE_SECURITY_SETTING}
     * is set, a missing privilege is logged as a deprecation and the restore is allowed to continue.
     */
    public void authorize(ActionListener<Void> listener) {
        final User user = securityContext.getUser();
        if (user == null) {
            listener.onFailure(new IllegalStateException("no authentication found for restoring the security feature state"));
            return;
        }
        final HasPrivilegesRequest request = new HasPrivilegesRequest();
        request.username(user.principal());
        request.clusterPrivileges(ClusterPrivilegeResolver.MANAGE_SECURITY.name());
        request.indexPrivileges(new RoleDescriptor.IndicesPrivileges[0]);
        request.applicationPrivileges(new RoleDescriptor.ApplicationResourcePrivileges[0]);
        client.execute(HasPrivilegesAction.INSTANCE, request, listener.delegateFailureAndWrap((l, response) -> {
            if (response.isCompleteMatch()) {
                l.onResponse(null);
            } else if (enforce) {
                l.onFailure(
                    authorizationError(
                        "user [{}] does not have the [{}] cluster privilege required to restore the security feature state",
                        user.principal(),
                        ClusterPrivilegeResolver.MANAGE_SECURITY.name()
                    )
                );
            } else {
                deprecationLogger.critical(
                    DeprecationCategory.SECURITY,
                    "restore_security_feature_state_without_manage_security",
                    "Restoring the security feature state without the [manage_security] cluster privilege is deprecated and will be "
                        + "rejected in a future version. Set [{}] to [true] to reject such requests now.",
                    REQUIRE_MANAGE_SECURITY_SETTING.getKey()
                );
                l.onResponse(null);
            }
        }));
    }
}
