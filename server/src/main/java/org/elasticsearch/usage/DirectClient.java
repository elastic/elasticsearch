/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.usage;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestRequest;

import java.util.List;
import java.util.Locale;

/**
 * The kind of tool that sent a REST request, as inferred from the {@code User-Agent} header.
 */
public enum DirectClient {
    PYTHON("elasticsearch-py", "elasticsearch-dsl-py", "python-requests", "python-urllib", "python-httpx", "python-httpx2"),
    JAVASCRIPT("elasticsearch-js", "node", "bun", "axios"),
    JAVA("elasticsearch-java", "elastic-java", "java"),
    GO("go-elasticsearch", "go-http-client"),
    DOTNET("elasticsearch-net"),
    RUBY("elasticsearch-ruby"),
    PHP("elasticsearch-php", "guzzlehttp"),
    RUST("elasticsearch-rs"),
    GRAFANA("grafana"),
    CURL("curl"),
    OTHER,
    NONE;

    private static final String USER_AGENT_HEADER = "User-Agent";

    private final List<String> userAgentNames;

    DirectClient(String... userAgentNames) {
        this.userAgentNames = List.of(userAgentNames);
    }

    /**
     * The client that sent {@code request}, inferred from its {@code User-Agent} header. A request without the header gives
     * {@link #NONE}.
     */
    public static DirectClient of(RestRequest request) {
        return fromHeader(request.header(USER_AGENT_HEADER));
    }

    /**
     * Maps a {@code User-Agent} value to its direct client. Only the name that starts the value is matched.
     */
    public static DirectClient fromHeader(@Nullable String header) {
        if (header == null || header.isBlank()) {
            return NONE;
        }
        String userAgentName = userAgentNameOf(header);
        for (DirectClient client : values()) {
            if (client.userAgentNames.contains(userAgentName)) {
                return client;
            }
        }
        return OTHER;
    }

    private static String userAgentNameOf(String header) {
        String normalized = header.strip().toLowerCase(Locale.ROOT);
        int end = 0;
        while (end < normalized.length() && normalized.charAt(end) != '/' && Character.isWhitespace(normalized.charAt(end)) == false) {
            end++;
        }
        return normalized.substring(0, end);
    }

    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }
}
