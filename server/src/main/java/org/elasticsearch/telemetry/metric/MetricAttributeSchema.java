/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.telemetry.metric;

import org.elasticsearch.core.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The attributes a group of metrics is recorded with, and the values each can take.
 * <p>
 * Each combination of values is a series that every node exports, so each attribute multiplies the cost of the group by its number of
 * values. Metrics recorded with the same attributes are exported together. {@link #check} keeps recorded attributes within the
 * declaration.
 */
public final class MetricAttributeSchema {

    /** Recorded in place of a value that is not declared. */
    public static final String OTHER = "other";

    /** An attribute and its values; {@link #OTHER} is always allowed. */
    public record Attribute(String name, Set<?> values) {
        public Attribute {
            if (values.isEmpty()) {
                throw new IllegalArgumentException("attribute [" + name + "] must declare its values");
            }
        }

        /** An attribute whose values are strings. */
        public static Attribute of(String name, Collection<String> values) {
            return new Attribute(name, Set.copyOf(values));
        }

        /** An attribute whose values are the lowercase names of an enum. */
        public static Attribute of(String name, Class<? extends Enum<?>> values) {
            return new Attribute(
                name,
                Arrays.stream(values.getEnumConstants()).map(e -> e.name().toLowerCase(Locale.ROOT)).collect(Collectors.toSet())
            );
        }

        /** A flag, recorded as {@code true} or not at all. */
        public static Attribute flag(String name) {
            return new Attribute(name, Set.of(true));
        }

        /** A boolean, recorded as {@code true} or {@code false}. */
        public static Attribute bool(String name) {
            return new Attribute(name, Set.of(true, false));
        }

        boolean allows(@Nullable Object value) {
            return value != null && (values.contains(value) || OTHER.equals(value));
        }
    }

    private final String group;
    private final Map<String, Attribute> attributes;

    private MetricAttributeSchema(String group, List<Attribute> attributes) {
        this.group = group;
        this.attributes = attributes.stream().collect(Collectors.toUnmodifiableMap(Attribute::name, a -> a));
    }

    /** Declares the attributes of a group of metrics. */
    public static MetricAttributeSchema of(String group, Attribute... attributes) {
        return new MetricAttributeSchema(group, List.of(attributes));
    }

    /** Declares a group with the attributes of this one plus {@code more}. */
    public MetricAttributeSchema with(String group, Attribute... more) {
        var all = new ArrayList<>(attributes.values());
        all.addAll(List.of(more));
        return new MetricAttributeSchema(group, all);
    }

    public Set<String> names() {
        return attributes.keySet();
    }

    /** The most series a node can export per metric of the group, counting {@link #OTHER} and absent values. */
    public long series() {
        long series = 1;
        for (Attribute attribute : attributes.values()) {
            series = Math.multiplyExact(series, attribute.values().size() + 2);
        }
        return series;
    }

    /**
     * Returns {@code recorded}, or a copy without undeclared attributes, which fail an assertion, and with undeclared values replaced
     * by {@link #OTHER}.
     */
    public Map<String, Object> check(Map<String, Object> recorded) {
        Map<String, Object> checked = recorded;
        for (Map.Entry<String, Object> entry : recorded.entrySet()) {
            Attribute attribute = attributes.get(entry.getKey());
            if (attribute == null) {
                assert false : "attribute [" + entry.getKey() + "] is not declared for [" + group + "]";
                checked = mutable(checked, recorded);
                checked.remove(entry.getKey());
            } else if (attribute.allows(entry.getValue()) == false) {
                checked = mutable(checked, recorded);
                checked.put(entry.getKey(), OTHER);
            }
        }
        return checked;
    }

    private static Map<String, Object> mutable(Map<String, Object> checked, Map<String, Object> recorded) {
        return checked == recorded ? new HashMap<>(recorded) : checked;
    }

    @Override
    public String toString() {
        return group + names();
    }
}
