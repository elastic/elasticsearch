/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.common.logging.activity;

import org.elasticsearch.core.Nullable;

import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The values of the Kibana context that query metrics record: the name of the root context and the type of the leaf, as in
 * {@code kibana.execution_context.name} and {@code kibana.execution_context.leaf.type} of the query log.
 * <p>
 * Any client can send a Kibana context, and each recorded value is a series on every node. So only a few well known values are
 * recorded and anything else is {@link #OTHER}. Ids and the rest of the names are in the query log.
 */
public final class KibanaNames {

    static final String OTHER = "other";

    /** The apps that run queries from the root context. */
    private static final Set<String> APPS = Set.of("dashboards", "discover", "lens", "maps", "ml", "securitySolutionUI");

    /** The kinds of widgets that run queries, as the type of the leaf context. */
    private static final Set<String> WIDGETS = Set.of("lens", "control", "alert", "maps", "dashboard", "discover_session");

    private KibanaNames() {}

    /** The values of the root context attribute. */
    public static Set<String> contextNames() {
        return Stream.concat(APPS.stream(), Stream.of(OTHER)).collect(Collectors.toUnmodifiableSet());
    }

    /** The values of the leaf context attribute. */
    public static Set<String> leafNames() {
        return Stream.concat(WIDGETS.stream(), Stream.of(OTHER)).collect(Collectors.toUnmodifiableSet());
    }

    /** The name of the root context to record. */
    static String context(KibanaExecutionContext.Context root) {
        return known(root.name(), APPS);
    }

    /** The type of the leaf context to record. */
    static String leaf(KibanaExecutionContext.Context leaf) {
        return known(leaf.type(), WIDGETS);
    }

    private static String known(@Nullable String value, Set<String> values) {
        return value != null && values.contains(value) ? value : OTHER;
    }
}
