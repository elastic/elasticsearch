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
import java.util.List;
import java.util.Optional;

/**
 * The execution context Kibana appends to the {@code X-Opaque-Id} of its requests: {@code <request id>;kibana:<type>:<name>:<id>;...},
 * outermost context first, each part URI encoded, cut at {@link #MAX_LENGTH} characters. Parsing is lenient, so that contexts
 * Kibana adds later are read too.
 *
 * @param root the outermost context, such as the app or the task
 * @param leaf the innermost context, such as a panel, or {@code null} if there is none or Kibana cut it
 * @param object the innermost dashboard or alerting rule with an id, or {@code null}
 */
public record KibanaExecutionContext(Context root, @Nullable Context leaf, @Nullable Context object) {

    /**
     * One context, such as {@code lens:lnsXY:<id>}. A part Kibana leaves empty is {@code null}.
     */
    public record Context(@Nullable String type, @Nullable String name, @Nullable String id) {}

    /** The context types that name a Kibana object. */
    static final List<String> OBJECT_TYPES = List.of("dashboard", "alert");

    static final String MARKER = ";kibana:";
    static final int MAX_LENGTH = 1024;

    /**
     * Parses the context of an {@code X-Opaque-Id}, if Kibana set one.
     */
    public static Optional<KibanaExecutionContext> parse(@Nullable String opaqueId) {
        if (opaqueId == null) {
            return Optional.empty();
        }
        // The request id can come from Kibana's caller, Kibana's own context is the last one.
        int marker = opaqueId.lastIndexOf(MARKER);
        if (marker < 0) {
            return Optional.empty();
        }
        String encoded = opaqueId.substring(marker + MARKER.length());
        String[] contexts = encoded.split(";");
        if (contexts.length == 0 || contexts[0].isEmpty()) {
            return Optional.empty();
        }
        // When Kibana cuts the contexts the leaf is unknown, and the last context is partial unless the cut fell after a ';'.
        boolean truncated = encoded.length() >= MAX_LENGTH;
        boolean cut = truncated && encoded.endsWith(";") == false;
        int last = contexts.length - 1;
        Context root = context(contexts[0], cut && last == 0);
        Context leaf = null;
        if (last > 0 && truncated == false) {
            leaf = context(contexts[last], false);
            // Kibana's search route repeats the root when there is no other context.
            if (leaf.equals(root)) {
                leaf = null;
            }
        }
        Context object = null;
        for (int i = cut ? last - 1 : last; i >= 0 && object == null; i--) {
            if (isObject(contexts[i])) {
                Context context = context(contexts[i], false);
                object = context.id() == null ? null : context;
            }
        }
        return Optional.of(new KibanaExecutionContext(root, leaf, object));
    }

    private static boolean isObject(String context) {
        for (String type : OBJECT_TYPES) {
            if (context.startsWith(type) && context.length() > type.length() && context.charAt(type.length()) == ':') {
                return true;
            }
        }
        return false;
    }

    /**
     * Reads {@code type:name:id}, the id keeps any further colon. The last part of a {@code cut} context is left out.
     */
    private static Context context(String context, boolean cut) {
        String[] parts = context.split(":", 3);
        if (cut) {
            parts[parts.length - 1] = "";
        }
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
