/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.xcontent.yaml.YamlXContent;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader.AliasConfig;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader.EnrichConfig;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader.InferenceConfig;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader.TestDataset;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader.ViewConfig;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The test data the csv-spec tests run against: indices, enrich policies, inference endpoints, views and aliases. They are declared
 * in the {@code spec_data.yml} resource rather than in Java, so adding a dataset only means adding a few lines of YAML next to its
 * mapping and data files. See the comment at the top of that file for its format.
 * <p>
 * Parsing is strict: an unknown key, a duplicate name or an unknown capability fails class initialization, so a typo in the
 * manifest shows up as an error rather than as a silently ignored setting.
 */
public record SpecDataManifest(
    Map<String, TestDataset> datasets,
    Map<String, EnrichConfig> enrichPolicies,
    Map<String, InferenceConfig> inferenceConfigs,
    Map<String, ViewConfig> views,
    Map<String, AliasConfig> aliases
) {

    static final String RESOURCE = "/spec_data.yml";

    /**
     * Generators for datasets whose data is computed instead of read from a CSV file. The manifest refers to them by name with
     * {@code data_generator}, since a function cannot be written in YAML.
     */
    private static final Map<String, Supplier<String>> DATA_GENERATORS = Map.of(
        "few_series",
        FewSeriesData::generate,
        "many_series",
        ManySeriesData::generate
    );

    private static final Set<String> INDEX_KEYS = Set.of(
        "index",
        "mapping",
        "data",
        "data_generator",
        "settings",
        "subfields",
        "data_stream",
        "dynamic",
        "type_mapping",
        "dynamic_type_mapping",
        "inference",
        "capabilities"
    );

    /** Reads and parses the {@code spec_data.yml} resource. */
    public static SpecDataManifest load() {
        try (InputStream in = CsvTestsDataLoader.getResourceStream(RESOURCE)) {
            return parse(XContentHelper.convertToMap(YamlXContent.yamlXContent, in, false));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static SpecDataManifest parse(Map<String, Object> root) {
        checkKeys("spec_data.yml", root, Set.of("indices", "enrich", "inference", "views", "aliases"));
        return new SpecDataManifest(
            parseSection(root, "indices", "index", INDEX_KEYS, SpecDataManifest::parseDataset),
            parseSection(
                root,
                "enrich",
                "policy",
                Set.of("policy", "file", "index"),
                m -> new EnrichConfig(string(m, "policy"), string(m, "file"), string(m, "index"))
            ),
            parseSection(
                root,
                "inference",
                "id",
                Set.of("id", "task_type"),
                m -> new InferenceConfig(string(m, "id"), TaskType.fromString(string(m, "task_type")))
            ),
            parseSection(root, "views", "name", Set.of("name", "capabilities"), m -> new ViewConfig(string(m, "name"), capabilities(m))),
            parseSection(root, "aliases", "alias", Set.of("alias", "index"), m -> new AliasConfig(string(m, "alias"), string(m, "index")))
        );
    }

    private static TestDataset parseDataset(Map<String, Object> m) {
        String index = string(m, "index");
        if (m.containsKey("data") && m.containsKey("data_generator")) {
            throw new IllegalArgumentException("index [" + index + "] in spec_data.yml sets both [data] and [data_generator]");
        }
        return new TestDataset(
            index,
            string(m, "mapping"),
            optionalString(m, "data"),
            optionalString(m, "settings"),
            optionalBoolean(m, "subfields", true),
            optionalBoolean(m, "data_stream", false),
            stringMap(m, "type_mapping"),
            stringMap(m, "dynamic_type_mapping"),
            optionalString(m, "dynamic"),
            stringList(m, "inference"),
            capabilities(m),
            dataGenerator(index, optionalString(m, "data_generator"))
        );
    }

    /**
     * Parses one top-level list of entries into a map keyed by each entry's name, in manifest order.
     */
    @SuppressWarnings("unchecked")
    private static <T> Map<String, T> parseSection(
        Map<String, Object> root,
        String section,
        String nameKey,
        Set<String> allowedKeys,
        Function<Map<String, Object>, T> parser
    ) {
        Object value = root.get(section);
        if (value == null) {
            return Map.of();
        }
        if (value instanceof List<?> == false) {
            throw new IllegalArgumentException("[" + section + "] in spec_data.yml must be a list");
        }
        Map<String, T> out = new LinkedHashMap<>();
        for (Object entry : (List<Object>) value) {
            if (entry instanceof Map<?, ?> == false) {
                throw new IllegalArgumentException("every entry of [" + section + "] in spec_data.yml must be a map, got [" + entry + "]");
            }
            Map<String, Object> m = (Map<String, Object>) entry;
            String name = string(m, nameKey);
            checkKeys(section + " entry [" + name + "]", m, allowedKeys);
            if (out.put(name, parser.apply(m)) != null) {
                throw new IllegalArgumentException("duplicate " + nameKey + " [" + name + "] in [" + section + "] of spec_data.yml");
            }
        }
        return Collections.unmodifiableMap(out);
    }

    private static void checkKeys(String where, Map<String, Object> m, Set<String> allowed) {
        Set<String> unknown = new TreeSet<>(m.keySet());
        unknown.removeAll(allowed);
        if (unknown.isEmpty() == false) {
            throw new IllegalArgumentException(
                "unknown keys " + unknown + " in " + where + " of spec_data.yml, expected some of " + new TreeSet<>(allowed)
            );
        }
    }

    private static String string(Map<String, Object> m, String key) {
        String value = optionalString(m, key);
        if (value == null) {
            throw new IllegalArgumentException("missing [" + key + "] in spec_data.yml entry " + m);
        }
        return value;
    }

    @Nullable
    private static String optionalString(Map<String, Object> m, String key) {
        Object value = m.get(key);
        if (value == null || value instanceof String) {
            return (String) value;
        }
        throw new IllegalArgumentException("[" + key + "] must be a string in spec_data.yml entry " + m);
    }

    private static boolean optionalBoolean(Map<String, Object> m, String key, boolean defaultValue) {
        Object value = m.get(key);
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Boolean b) {
            return b;
        }
        throw new IllegalArgumentException("[" + key + "] must be true or false in spec_data.yml entry " + m);
    }

    @SuppressWarnings("unchecked")
    private static List<String> stringList(Map<String, Object> m, String key) {
        Object value = m.get(key);
        if (value == null) {
            return List.of();
        }
        if (value instanceof List<?> list && list.stream().allMatch(v -> v instanceof String)) {
            return List.copyOf((List<String>) list);
        }
        throw new IllegalArgumentException("[" + key + "] must be a list of strings in spec_data.yml entry " + m);
    }

    /**
     * A {@code null} value removes the field from the mapping, see {@link TestDataset#withTypeMapping}. That is why this is a
     * {@link HashMap}, which allows {@code null} values, and not an immutable map.
     */
    @Nullable
    private static Map<String, String> stringMap(Map<String, Object> m, String key) {
        Object value = m.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof Map<?, ?> == false) {
            throw new IllegalArgumentException("[" + key + "] must be a map in spec_data.yml entry " + m);
        }
        Map<?, ?> map = (Map<?, ?>) value;
        Map<String, String> out = new HashMap<>();
        for (Map.Entry<?, ?> e : map.entrySet()) {
            if (e.getKey() instanceof String k && (e.getValue() == null || e.getValue() instanceof String)) {
                out.put(k, (String) e.getValue());
            } else {
                throw new IllegalArgumentException("[" + key + "] must map strings to strings or null in spec_data.yml entry " + m);
            }
        }
        return out;
    }

    private static List<EsqlCapabilities.Cap> capabilities(Map<String, Object> m) {
        List<EsqlCapabilities.Cap> out = new ArrayList<>();
        for (String name : stringList(m, "capabilities")) {
            try {
                out.add(EsqlCapabilities.Cap.valueOf(name.toUpperCase(Locale.ROOT)));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("unknown capability [" + name + "] in spec_data.yml entry " + m, e);
            }
        }
        return List.copyOf(out);
    }

    @Nullable
    private static Supplier<String> dataGenerator(String index, @Nullable String name) {
        if (name == null) {
            return null;
        }
        Supplier<String> generator = DATA_GENERATORS.get(name);
        if (generator == null) {
            throw new IllegalArgumentException(
                "unknown data_generator ["
                    + name
                    + "] for index ["
                    + index
                    + "] in spec_data.yml, expected one of "
                    + new TreeSet<>(DATA_GENERATORS.keySet())
            );
        }
        return generator;
    }
}
