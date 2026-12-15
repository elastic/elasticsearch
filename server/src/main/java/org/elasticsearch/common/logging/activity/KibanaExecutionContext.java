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

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * The execution context Kibana appends to the {@code X-Opaque-Id} of its requests, which tells the app, dashboard, panel or
 * control a query comes from. Kibana writes {@code <request id>;kibana:<type>:<name>:<id>;<type>:<name>:<id>...}, outermost
 * context first, with each part URI encoded, and cuts the contexts at {@link #MAX_LENGTH} characters.
 * <p>
 * The query log takes two of these contexts: the {@link #screen()}, the outermost context, which Kibana names after the app
 * for requests from the browser, and the {@link #widget()}, the innermost context, which wraps the call that ran the query.
 *
 * @param requestId the id of the Kibana request
 * @param contexts  the contexts, outermost first, never empty
 * @param truncated whether Kibana cut the contexts, in which case the last, partial, one is dropped and the widget is unknown
 */
public record KibanaExecutionContext(String requestId, List<Context> contexts, boolean truncated) {

    /**
     * One level of the context, such as {@code application:dashboards:<id>} or {@code lens:lnsXY:<id>}. Kibana leaves parts empty
     * when they are not set, which gives {@code null}.
     */
    public record Context(@Nullable String type, @Nullable String name, @Nullable String id) {}

    static final String MARKER = ";kibana:";
    static final int MAX_LENGTH = 1024;

    /**
     * The Kibana screen the query comes from: the outermost context. For a request from the browser its name is the app, such
     * as {@code dashboards}, and its id is what the app shows, such as the dashboard. For background work, such as an alerting
     * rule, it is the work itself.
     */
    public Context screen() {
        return contexts.getFirst();
    }

    /**
     * The component that sent the query, such as a panel or a control: the innermost context, unless it is the screen itself
     * or Kibana cut it.
     */
    public Optional<Context> widget() {
        if (truncated || contexts.size() == 1) {
            return Optional.empty();
        }
        return Optional.of(contexts.getLast());
    }

    /**
     * The kind of widget, its type and name, such as {@code lens:lnsXY} or {@code control:optionsList}.
     */
    @Nullable
    public static String widgetName(Context widget) {
        if (widget.type() == null || widget.name() == null) {
            return widget.type() == null ? widget.name() : widget.type();
        }
        return widget.type() + ":" + widget.name();
    }

    /**
     * Parses the context of an {@code X-Opaque-Id}, if Kibana set one. Anything that does not follow Kibana's format exactly,
     * such as an opaque id set by another client, gives nothing.
     */
    public static Optional<KibanaExecutionContext> parse(@Nullable String opaqueId) {
        if (opaqueId == null) {
            return Optional.empty();
        }
        int marker = opaqueId.indexOf(MARKER);
        if (marker < 0) {
            return Optional.empty();
        }
        String encoded = opaqueId.substring(marker + MARKER.length());
        boolean truncated = encoded.length() >= MAX_LENGTH;
        String[] segments = encoded.split(";", -1);
        int complete = truncated ? segments.length - 1 : segments.length;
        if (complete == 0) {
            return Optional.empty();
        }
        List<Context> contexts = new ArrayList<>(complete);
        for (int i = 0; i < complete; i++) {
            // Kibana always writes the three parts, empty when unset, and encodes the separators within them.
            String[] parts = segments[i].split(":", -1);
            if (parts.length != 3) {
                return Optional.empty();
            }
            contexts.add(new Context(decode(parts[0]), decode(parts[1]), decode(parts[2])));
        }
        return Optional.of(new KibanaExecutionContext(opaqueId.substring(0, marker), List.copyOf(contexts), truncated));
    }

    @Nullable
    private static String decode(String part) {
        if (part.isEmpty()) {
            return null;
        }
        try {
            // Kibana encodes a '+' as %2B, so a literal one is not a space.
            return URLDecoder.decode(part.replace("+", "%2B"), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            // Kibana versions before 8.2 do not encode the type and the name.
            return part;
        }
    }
}
