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
import java.util.Optional;
import java.util.Set;

/**
 * The execution context Kibana appends to the {@code X-Opaque-Id} of its requests, which tells the app, dashboard, panel or
 * control a query comes from. Kibana writes {@code <request id>;kibana:<type>:<name>:<id>;<type>:<name>:<id>...}, outermost
 * context first, with each part URI encoded, and cuts the contexts at {@link #MAX_LENGTH} characters.
 * <p>
 * Only two contexts are read: the {@link #screen}, the outermost context, which Kibana names after the app for requests from
 * the browser, and the {@link #widget}, the innermost context, which wraps the call that ran the query. Parsing is lenient
 * after the {@code ;kibana:} marker, so that contexts Kibana adds later are read as well.
 *
 * @param screen the outermost context
 * @param widget the innermost context, {@code null} if it is the screen itself or Kibana cut it
 */
public record KibanaExecutionContext(Context screen, @Nullable Context widget) {

    /**
     * One context, such as {@code application:dashboards:<id>} or {@code lens:lnsXY:<id>}. A part is {@code null} when Kibana
     * leaves it empty.
     */
    public record Context(@Nullable String type, @Nullable String name, @Nullable String id) {}

    /** The context types that point to a Kibana object, named as the type of that object: dashboards, and alerting rules. */
    static final Set<String> OBJECT_TYPES = Set.of("dashboard", "alert");

    static final String MARKER = ";kibana:";
    static final int MAX_LENGTH = 1024;

    /**
     * The name of the screen: the app, or the type if the context has no name.
     */
    @Nullable
    public String screenName() {
        return screen.name() == null ? screen.type() : screen.name();
    }

    /**
     * The Kibana object the query comes from, such as a dashboard or an alerting rule: the innermost of the two contexts that
     * points to an object with its id, or {@code null} if none does.
     */
    @Nullable
    public Context object() {
        if (widget != null && isObject(widget)) {
            return widget;
        }
        return isObject(screen) ? screen : null;
    }

    private static boolean isObject(Context context) {
        return context.id() != null && OBJECT_TYPES.contains(context.type());
    }

    /**
     * The kind of the widget, its type and name, such as {@code lens:lnsXY} or {@code control:optionsList}.
     */
    @Nullable
    public String widgetName() {
        if (widget == null) {
            return null;
        }
        if (widget.type() == null || widget.name() == null) {
            return widget.type() == null ? widget.name() : widget.type();
        }
        return widget.type() + ":" + widget.name();
    }

    /**
     * Parses the context of an {@code X-Opaque-Id}, if Kibana set one.
     */
    public static Optional<KibanaExecutionContext> parse(@Nullable String opaqueId) {
        if (opaqueId == null) {
            return Optional.empty();
        }
        // Kibana appends its context last, after a request id that can come from its own caller.
        int marker = opaqueId.lastIndexOf(MARKER);
        if (marker < 0) {
            return Optional.empty();
        }
        String encoded = opaqueId.substring(marker + MARKER.length());
        String[] contexts = encoded.split(";");
        if (contexts.length == 0 || contexts[0].isEmpty()) {
            return Optional.empty();
        }
        Context screen = context(contexts[0]);
        Context widget = null;
        // When Kibana cuts the contexts the last one is partial, so the widget is unknown.
        if (contexts.length > 1 && encoded.length() < MAX_LENGTH) {
            widget = context(contexts[contexts.length - 1]);
            // Kibana's search route repeats the context it received, so a query without a widget sends its screen twice.
            if (widget.equals(screen)) {
                widget = null;
            }
        }
        return Optional.of(new KibanaExecutionContext(screen, widget));
    }

    /**
     * Reads {@code type:name:id}. Missing parts are {@code null} and the id keeps any further colon.
     */
    private static Context context(String context) {
        String[] parts = context.split(":", 3);
        return new Context(decode(parts[0]), parts.length > 1 ? decode(parts[1]) : null, parts.length > 2 ? decode(parts[2]) : null);
    }

    @Nullable
    private static String decode(String part) {
        if (part.isEmpty()) {
            return null;
        }
        if (part.indexOf('%') < 0) {
            return part;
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
