/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.authz.support;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.security.authz.AuthorizationServiceField;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * The value a {@code DlsPrincipalResolver} produced for a request, exposed to document level security query templates as
 * {@link SecurityQueryTemplateEvaluator#KIBANA_PRINCIPAL_TEMPLATE_VARIABLE}.
 * <p>
 * It is resolved once, on the node that first authorizes the index action, and travels to every other node in the
 * {@link AuthorizationServiceField#DLS_PRINCIPAL_KEY} request header so that each shard renders the same value. A header that is
 * present means the principal was already resolved for the request, including when no principal is known ({@link #UNKNOWN}).
 */
public final class ResolvedDlsPrincipal {

    /**
     * Entry that tells a query template whether a principal is known. The value always carries it.
     */
    public static final String KNOWN_KEY = "known";

    /**
     * The value used when there is no principal for the request.
     */
    public static final ResolvedDlsPrincipal UNKNOWN = new ResolvedDlsPrincipal(Map.of(KNOWN_KEY, false));

    private final Map<String, Object> value;

    public ResolvedDlsPrincipal(Map<String, Object> value) {
        Objects.requireNonNull(value, "resolved DLS principal value must not be null");
        this.value = Collections.unmodifiableMap(new LinkedHashMap<>(value));
    }

    /**
     * @return the JSON-compatible map handed to the query template
     */
    public Map<String, Object> value() {
        return value;
    }

    /**
     * @return the value as a JSON object, the form carried in the request header
     */
    public String encode() {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.map(value);
            return Strings.toString(builder);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to encode the resolved DLS principal", e);
        }
    }

    /**
     * Reverses {@link #encode()}.
     */
    public static ResolvedDlsPrincipal decode(String encoded) {
        return new ResolvedDlsPrincipal(XContentHelper.convertToMap(JsonXContent.jsonXContent, encoded, false));
    }

    /**
     * @return the principal resolved for the current request, or {@code null} when the header is absent, which means that nothing
     * was resolved for the request
     */
    @Nullable
    public static ResolvedDlsPrincipal readFromContext(ThreadContext threadContext) {
        final String encoded = threadContext.getHeader(AuthorizationServiceField.DLS_PRINCIPAL_KEY);
        return encoded == null ? null : decode(encoded);
    }

    /**
     * Stores the value in the request headers of the given context, from where it is sent to other nodes.
     */
    public void writeToContext(ThreadContext threadContext) {
        threadContext.putHeader(AuthorizationServiceField.DLS_PRINCIPAL_KEY, encode());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        return value.equals(((ResolvedDlsPrincipal) o).value);
    }

    @Override
    public int hashCode() {
        return value.hashCode();
    }

    @Override
    public String toString() {
        return "ResolvedDlsPrincipal{" + value + "}";
    }
}
