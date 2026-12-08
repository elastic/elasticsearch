/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.security.action.featurestate;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import static org.elasticsearch.xpack.core.security.SecurityField.setting;

/**
 * A local-only action that is executed, in the context of the requesting user, before a snapshot restore replaces the security feature
 * state. The restore itself is done by {@link org.elasticsearch.snapshots.RestoreService}; this action exists so that normal action
 * authorization applies. It is under {@code cluster:admin/xpack/security/}, so it requires {@code manage_security} and is not granted by
 * {@code manage}.
 *
 * @see SystemIndexPlugin#prepareForFeatureStateRestore(Client, ActionListener)
 */
public class TransportRestoreSecurityFeatureStateAction extends TransportAction<
    TransportRestoreSecurityFeatureStateAction.Request,
    ActionResponse.Empty> {

    public static final ActionType<ActionResponse.Empty> TYPE = new ActionType<>("cluster:admin/xpack/security/feature_state/restore");

    public static final Setting<Boolean> REQUIRE_MANAGE_SECURITY_SETTING = Setting.boolSetting(
        setting("authz.restore_security_feature_state.require_manage_security"),
        false,
        Setting.Property.NodeScope
    );

    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(
        TransportRestoreSecurityFeatureStateAction.class
    );

    @Inject
    public TransportRestoreSecurityFeatureStateAction(TransportService transportService, ActionFilters actionFilters) {
        super(TYPE.name(), actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
    }

    @Override
    protected void doExecute(Task task, Request request, ActionListener<ActionResponse.Empty> listener) {
        listener.onResponse(ActionResponse.Empty.INSTANCE);
    }

    /**
     * Executes this action as the requesting user. If {@code enforce} is false, a denial is logged as a deprecation and the restore is
     * allowed to continue.
     */
    public static void authorizeRestore(Client client, boolean enforce, ActionListener<Void> listener) {
        client.execute(TYPE, new Request(), ActionListener.wrap(ignored -> listener.onResponse(null), e -> {
            if (enforce == false
                && ExceptionsHelper.unwrapCause(e) instanceof ElasticsearchSecurityException securityException
                && securityException.status() == RestStatus.FORBIDDEN) {
                deprecationLogger.critical(
                    DeprecationCategory.SECURITY,
                    "restore_security_feature_state_without_manage_security",
                    "Restoring the security feature state without the [manage_security] cluster privilege is deprecated and will be "
                        + "rejected in a future version. Set [{}] to [true] to reject such requests now.",
                    REQUIRE_MANAGE_SECURITY_SETTING.getKey()
                );
                listener.onResponse(null);
            } else {
                listener.onFailure(e);
            }
        }));
    }

    public static class Request extends UntypedActionRequest {
        @Override
        public ActionRequestValidationException validate() {
            return null;
        }
    }
}
