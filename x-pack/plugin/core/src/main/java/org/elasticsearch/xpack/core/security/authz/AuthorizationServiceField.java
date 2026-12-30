/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.security.authz;

import org.elasticsearch.common.util.concurrent.ThreadContextTransient;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.IndicesAccessControl;

import java.util.Collection;
import java.util.List;

public final class AuthorizationServiceField {

    public static final ThreadContextTransient<IndicesAccessControl> INDICES_PERMISSIONS_VALUE = ThreadContextTransient.transientValue(
        "_indices_permissions",
        IndicesAccessControl.class
    );
    public static final ThreadContextTransient<String> ORIGINATING_ACTION_VALUE = ThreadContextTransient.transientValue(
        "_originating_action_name",
        String.class
    );
    public static final ThreadContextTransient<AuthorizationEngine.AuthorizationInfo> AUTHORIZATION_INFO_VALUE = ThreadContextTransient
        .transientValue("_authz_info", AuthorizationEngine.AuthorizationInfo.class);

    // Most often, transient authorisation headers are scoped (i.e. set, read and cleared) for the authorisation and execution
    // of individual actions (i.e. there is a different scope between the parent and the child actions)
    public static final Collection<String> ACTION_SCOPE_AUTHORIZATION_KEYS = List.of(
        INDICES_PERMISSIONS_VALUE.getKey(),
        AUTHORIZATION_INFO_VALUE.getKey()
    );

    /**
     * Request header that carries the DLS principal resolved for the request to the other nodes that take part in it.
     * It is a request header and not a transient, and it is deliberately not action scoped: child actions and shard requests
     * must render document level security queries with the value resolved for the parent.
     */
    public static final String DLS_PRINCIPAL_KEY = "_security_dls_principal";

    private AuthorizationServiceField() {}
}
