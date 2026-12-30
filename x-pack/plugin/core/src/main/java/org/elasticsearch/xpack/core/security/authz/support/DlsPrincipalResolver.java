/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.authz.support;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.xpack.core.security.authc.Authentication;

import java.util.Map;

/**
 * Resolves the principal that document level security query templates read as
 * {@link SecurityQueryTemplateEvaluator#KIBANA_PRINCIPAL_TEMPLATE_VARIABLE}.
 * <p>
 * The rules for who the principal behind an authentication is belong to the extension that installs the resolver. The security
 * plugin only knows that a resolver has to run, once per request, before a query that mentions the variable is evaluated. See
 * {@link org.elasticsearch.xpack.core.security.SecurityExtension#getDlsPrincipalResolver}.
 */
public interface DlsPrincipalResolver {

    /**
     * Completes with a JSON-compatible map that has a boolean {@link ResolvedDlsPrincipal#KNOWN_KEY} entry, also when there is no
     * principal for the authentication. Should not complete with {@code null}. A {@code null} response and a failure are both
     * treated as {@link ResolvedDlsPrincipal#UNKNOWN}.
     */
    void resolve(Authentication authentication, ActionListener<Map<String, Object>> listener);
}
