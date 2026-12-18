/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.TemplatePartitionDetector.TemplateSegment;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Configuration for partition detection strategy, parsed from WITH clause parameters.
 * Controls which {@link PartitionDetector} is used, provides an optional path template
 * for template-based detection, and carries the partition column types the dataset declares
 * instead of leaving them to inference.
 */
public record PartitionConfig(Strategy strategy, @Nullable String pathTemplate, Map<String, DataType> declaredTypes) {

    public enum Strategy {
        AUTO,
        HIVE,
        TEMPLATE,
        NONE;

        /**
         * Case-insensitive parse. Returns {@code null} for null/empty input.
         */
        public static Strategy parse(String value) {
            if (value == null || value.isEmpty()) {
                return null;
            }
            return Strategy.valueOf(value.toUpperCase(Locale.ROOT));
        }
    }

    public static final String CONFIG_PARTITIONING_DETECTION = "partition_detection";
    public static final String CONFIG_PARTITIONING_PATH = "partition_path";
    public static final String CONFIG_PARTITIONING_HIVE = "hive_partitioning";
    public static final String CONFIG_PARTITION_SAMPLE_SIZE = "partition_sample_size";
    public static final String CONFIG_PARTITION_TYPES = "partition_types";

    /**
     * The types a partition column can be declared as: the ones inference produces, so every layer already handles
     * them. Not {@code unsigned_long}: its values are held sign-flip encoded, and a {@code partition_spec} hint on
     * the same key is not, so pruning would compare the two and drop matching folders.
     */
    private static final List<DataType> DECLARABLE_TYPES = List.of(
        DataType.KEYWORD,
        DataType.INTEGER,
        DataType.LONG,
        DataType.DOUBLE,
        DataType.BOOLEAN
    );

    /**
     * The value of {@link #CONFIG_PARTITION_SAMPLE_SIZE} when a dataset sets none. It was chosen as one
     * {@code ListObjectsV2} page on S3, when the number bounded keys returned; it now bounds matching files, so a
     * dataset of fewer than this many files lists completely however many keys share its prefix.
     */
    public static final int DEFAULT_PARTITION_SAMPLE_SIZE = 1_000;
    private static final int PARTITION_SAMPLE_SIZE_MAX = 10_000_000;

    /**
     * Keys accepted by the dataset CRUD path. {@code hive_partitioning} is kept here so existing PUT requests
     * and stored datasets are not rejected as unknown settings; it is a deprecated no-op and {@link #fromConfig}
     * does not read it.
     */
    public static final Set<String> CONFIG_KEYS = Set.of(
        CONFIG_PARTITIONING_DETECTION,
        CONFIG_PARTITIONING_PATH,
        CONFIG_PARTITIONING_HIVE,
        CONFIG_PARTITION_SAMPLE_SIZE,
        CONFIG_PARTITION_TYPES
    );

    public static final PartitionConfig DEFAULT = new PartitionConfig(Strategy.AUTO, null);

    /**
     * How many matching files a listing returns when it only has to answer a schema, which is the number of paths
     * partition columns are derived from. It sits beside {@code partition_detection} because partition columns are
     * the only part of a schema it can change: the file a schema is otherwise read from is the first key listed, and
     * a bounded listing keeps a prefix in listing order, so that file is the same one either way.
     * <p>
     * Matching files, not keys visited. The two differ whenever a pattern is selective within the prefix it is
     * listed under — a wildcard inside a path segment lists the whole parent — and counting keys made this setting
     * a property of whatever unrelated data shares that prefix rather than of the dataset the query asked about.
     * The number of keys a listing may visit is {@code max_listed_objects}.
     * <p>
     * Named for sampling in the same sense {@code schema_sample_size} is — a deterministic prefix, the first N,
     * not a random draw. A dataset whose outermost partition values are not all present within this many matching
     * files surfaces the columns it saw; raise it for such a layout.
     */
    public static int sampleSize(@Nullable Map<String, Object> config) {
        Object value = config == null ? null : config.get(CONFIG_PARTITION_SAMPLE_SIZE);
        if (value == null) {
            return DEFAULT_PARTITION_SAMPLE_SIZE;
        }
        int parsed;
        try {
            parsed = Integer.parseInt(value.toString().trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("[" + CONFIG_PARTITION_SAMPLE_SIZE + "] must be a positive integer, got [" + value + "]");
        }
        if (parsed < 1 || parsed > PARTITION_SAMPLE_SIZE_MAX) {
            throw new IllegalArgumentException(
                "[" + CONFIG_PARTITION_SAMPLE_SIZE + "] must be between 1 and " + PARTITION_SAMPLE_SIZE_MAX + ", got [" + parsed + "]"
            );
        }
        return parsed;
    }

    public PartitionConfig {
        if (strategy == null) {
            throw new IllegalArgumentException("strategy cannot be null");
        }
        declaredTypes = Map.copyOf(declaredTypes);
    }

    /** A config that declares no partition column type, so every column is inferred. */
    public PartitionConfig(Strategy strategy, @Nullable String pathTemplate) {
        this(strategy, pathTemplate, Map.of());
    }

    /**
     * Parses {@code partition_types}: comma-separated {@code name:type} entries, split on the last colon. Names are
     * keyed as the columns surface, so a reserved key can be written either way. Types go by their own name in any
     * case, not by alias, to keep the accepted spellings the documented ones.
     */
    static Map<String, DataType> parseTypes(Object value) {
        if (value instanceof String == false) {
            throw new IllegalArgumentException("[" + CONFIG_PARTITION_TYPES + "] [" + value + "] must be a string of [name:type] entries");
        }
        Map<String, DataType> types = new LinkedHashMap<>();
        for (String entry : Strings.tokenizeToStringArray((String) value, ",")) {
            int colon = entry.lastIndexOf(':');
            String name = colon < 0 ? "" : entry.substring(0, colon).trim();
            String typeName = entry.substring(colon + 1).trim();
            DataType type = DECLARABLE_TYPES.stream().filter(t -> t.typeName().equalsIgnoreCase(typeName)).findFirst().orElse(null);
            if (name.isEmpty() || type == null) {
                throw new IllegalArgumentException(
                    "["
                        + CONFIG_PARTITION_TYPES
                        + "] entry ["
                        + entry
                        + "] must be [name:type], with a type among "
                        + DECLARABLE_TYPES.stream().map(DataType::typeName).toList()
                );
            }
            if (types.put(ReservedPartitionNames.surface(name), type) != null) {
                throw new IllegalArgumentException("[" + CONFIG_PARTITION_TYPES + "] declares [" + name + "] more than once");
            }
        }
        if (types.isEmpty()) {
            throw new IllegalArgumentException("[" + CONFIG_PARTITION_TYPES + "] declares no column; expected [name:type] entries");
        }
        return types;
    }

    /**
     * Query-time notices for {@code partition_types}: why a value is unusable, or which declared names are not among
     * the {@code detected} partition columns ({@code null} when nothing was listed). An unusable value declares
     * nothing and the column, if any, is inferred, which must not happen quietly.
     * <p>
     * An explicit {@code hive} dataset that names a column the listing did not detect fails the query. The name
     * cannot be checked when the dataset is stored, and a typo would otherwise leave the real column inferred.
     */
    public static void emitTypesNotices(@Nullable Map<String, Object> config, @Nullable Set<String> detected, Consumer<String> sink) {
        Object value = config == null ? null : config.get(CONFIG_PARTITION_TYPES);
        if (value == null) {
            return;
        }
        Map<String, DataType> declared;
        try {
            declared = parseTypes(value);
        } catch (IllegalArgumentException e) {
            sink.accept(e.getMessage() + "; the setting is ignored");
            return;
        }
        if (detected == null) {
            return;
        }
        boolean explicitHive = false;
        Object detection = config.get(CONFIG_PARTITIONING_DETECTION);
        if (detection != null) {
            try {
                explicitHive = Strategy.parse(detection.toString()) == Strategy.HIVE;
            } catch (IllegalArgumentException e) {
                explicitHive = false;
            }
        }
        int unknown = 0;
        StringBuilder names = new StringBuilder();
        for (String name : declared.keySet()) {
            if (detected.contains(name)) {
                continue;
            }
            if (explicitHive == false) {
                sink.accept("[" + CONFIG_PARTITION_TYPES + "] declares [" + name + "], which is not a partition column; ignored");
                continue;
            }
            if (unknown > 0) {
                names.append(", ");
            }
            names.append('[').append(name).append(']');
            unknown++;
        }
        if (unknown > 0) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITION_TYPES
                    + "] declares "
                    + names
                    + ", which "
                    + (unknown == 1 ? "is not a partition column" : "are not partition columns")
            );
        }
    }

    /**
     * Resolves the partition settings into one strategy, leniently: this runs on every query against every
     * already-stored dataset, so it never throws on a stored value. Contradictions are rejected at registration
     * instead — see {@link #validate}.
     *
     * <p>Resolution order: the strategy is parsed from {@code partition_detection}; an unparseable value, and an
     * explicit {@code template} with nothing to templatise, fall back to {@code AUTO}. A {@code partition_path} does
     * NOT promote {@code AUTO} to {@code TEMPLATE} — {@code AUTO} already means Hive first with the template as a
     * fallback, which is what a dataset carrying only a {@code partition_path} resolved to before this setting reached
     * the read path.
     *
     * <p>{@code hive_partitioning} is accepted but ignored — it is a deprecated no-op. A deprecation warning is
     * emitted at CRUD time by {@code FileDataSourceValidator}; nothing reads the key here.
     *
     * <p>An unusable {@code partition_types} declares nothing; {@link #emitTypesNotices} reports it.
     */
    public static PartitionConfig fromConfig(Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return DEFAULT;
        }

        Object detectionValue = config.get(CONFIG_PARTITIONING_DETECTION);
        Strategy strategy = null;
        if (detectionValue != null) {
            try {
                strategy = Strategy.parse(detectionValue.toString());
            } catch (IllegalArgumentException e) {
                // A value stored before the setting was validated as an enum. Reading must not fail on it; the
                // registration path rejects it, and validate() reports it with an actionable message.
                strategy = null;
            }
        }
        if (strategy == null) {
            strategy = Strategy.AUTO;
        }

        Object templateValue = config.get(CONFIG_PARTITIONING_PATH);
        String template = templateValue != null ? templateValue.toString() : null;

        // AUTO is NOT promoted to TEMPLATE when a partition_path is present. AUTO means "Hive first, template as a
        // fallback" (see AutoPartitionDetector), and that is exactly what a dataset carrying only a partition_path
        // resolved to before this setting reached the read path: Hive detection. Promoting here would take the Hive
        // columns away from every such dataset stored against a key=value layout.

        // An explicit TEMPLATE with nothing to templatise falls back to AUTO rather than detecting nothing, so a
        // dataset stored before this combination was rejected at registration keeps the Hive columns it had.
        if (Strategy.TEMPLATE == strategy && (template == null || template.isEmpty())) {
            strategy = Strategy.AUTO;
        }

        Map<String, DataType> declaredTypes = Map.of();
        Object typesValue = config.get(CONFIG_PARTITION_TYPES);
        if (typesValue != null) {
            try {
                declaredTypes = parseTypes(typesValue);
            } catch (IllegalArgumentException e) {
                // Reading must not fail on a stored value; see emitTypesNotices.
            }
        }
        return new PartitionConfig(strategy, template, declaredTypes);
    }

    /**
     * Registration-time validation. Rejects the combinations in which {@code partition_detection} or
     * {@code partition_path} would be silently ignored, so a new dataset cannot be registered with a setting that
     * does nothing. Deliberately stricter than {@link #fromConfig}, which must keep reading datasets that were
     * stored before these checks existed.
     */
    public static void validate(Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return;
        }

        sampleSize(config);

        Object detectionValue = config.get(CONFIG_PARTITIONING_DETECTION);
        Strategy declared;
        try {
            declared = detectionValue != null ? Strategy.parse(detectionValue.toString()) : null;
        } catch (IllegalArgumentException e) {
            // An unparseable value is already reported by the caller, which validates this key as an enum and
            // produces an actionable message. Rethrowing here would append Enum.valueOf's raw "No enum constant"
            // text as a second error on the same setting.
            return;
        }

        Object templateValue = config.get(CONFIG_PARTITIONING_PATH);
        String template = templateValue != null ? templateValue.toString() : null;
        boolean hasTemplate = template != null && template.isEmpty() == false;

        if (declared == Strategy.TEMPLATE && hasTemplate == false) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITIONING_DETECTION
                    + "] is [template] but no ["
                    + CONFIG_PARTITIONING_PATH
                    + "] was given; template detection needs a path template such as [{year}/{month}]"
            );
        }

        // The hive strategy never reads a path template, so accepting one would store a setting that does nothing —
        // and, before the rewrite was gated on the strategy, one that silently steered the glob. AUTO stays legal:
        // AutoPartitionDetector genuinely consumes the template as its fallback detector.
        if (declared == Strategy.HIVE && hasTemplate) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITIONING_PATH
                    + "] is set but ["
                    + CONFIG_PARTITIONING_DETECTION
                    + "] is [hive], which never reads a path template; set ["
                    + CONFIG_PARTITIONING_DETECTION
                    + "] to [template] or remove ["
                    + CONFIG_PARTITIONING_PATH
                    + "]"
            );
        }

        // A template alongside anything that resolves to "no partitions" is the silent-drop this validation exists
        // to prevent: the template would be accepted, stored, and never used.
        if (hasTemplate && declared == Strategy.NONE) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITIONING_PATH
                    + "] is set but partition detection is disabled, so the template would be ignored; remove ["
                    + CONFIG_PARTITIONING_PATH
                    + "] or enable partition detection"
            );
        }

        if (hasTemplate) {
            validatePathTemplate(template);
        }

        Object typesValue = config.get(CONFIG_PARTITION_TYPES);
        if (typesValue == null) {
            return;
        }
        if (declared == Strategy.NONE) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITION_TYPES
                    + "] is set but partition detection is disabled, so the types would be ignored; remove ["
                    + CONFIG_PARTITION_TYPES
                    + "] or enable partition detection"
            );
        }
        Set<String> typed = parseTypes(typesValue).keySet();
        // Only an explicit template fixes the column set; hive keys are whatever the paths carry.
        if (declared == Strategy.TEMPLATE) {
            Set<String> placeholders = new HashSet<>();
            for (String name : TemplatePartitionDetector.parseTemplateColumns(template)) {
                placeholders.add(ReservedPartitionNames.surface(name));
            }
            for (String name : typed) {
                if (placeholders.contains(name) == false) {
                    throw new IllegalArgumentException(
                        "["
                            + CONFIG_PARTITION_TYPES
                            + "] declares ["
                            + name
                            + "], which is not a column of ["
                            + CONFIG_PARTITIONING_PATH
                            + "] ["
                            + template
                            + "]"
                    );
                }
            }
        }
    }

    /**
     * A {@code partition_path} must name each column once as a whole-segment {@code {name}}, and every other
     * segment must be a concrete directory name. A glob-shaped literal cannot match a real directory. A
     * repeated placeholder cannot be one column value when the two slots differ.
     */
    private static void validatePathTemplate(String template) {
        List<TemplateSegment> parsed = TemplatePartitionDetector.parseTemplate(template);
        Set<String> names = new HashSet<>();
        boolean hasPlaceholder = false;
        for (TemplateSegment segment : parsed) {
            if (segment instanceof TemplateSegment.Placeholder(String name)) {
                hasPlaceholder = true;
                if (names.add(name) == false) {
                    throw new IllegalArgumentException(
                        "["
                            + CONFIG_PARTITIONING_PATH
                            + "] ["
                            + template
                            + "] names ["
                            + name
                            + "] more than once; each partition column must appear once"
                    );
                }
            }
        }
        if (hasPlaceholder == false) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITIONING_PATH
                    + "] ["
                    + template
                    + "] names no columns; a partition column must be a path segment that is exactly {name}, such as "
                    + "[{year}/{month}]. For a key=value directory layout set ["
                    + CONFIG_PARTITIONING_DETECTION
                    + "] to [hive] instead of a template"
            );
        }
        // year={year} also contains '{', so this scan runs after the empty-column throw: that
        // template must report that it names no columns, not that a segment is glob-shaped.
        for (TemplateSegment segment : parsed) {
            if (segment instanceof TemplateSegment.Literal(String value)) {
                if (TemplatePartitionDetector.containsEmbeddedPlaceholder(value)) {
                    throw new IllegalArgumentException(
                        "["
                            + CONFIG_PARTITIONING_PATH
                            + "] ["
                            + template
                            + "] has a key=value segment ["
                            + value
                            + "]; a partition column must be a path segment that is exactly {name}, such as "
                            + "[{year}/{month}]. For a key=value directory layout set ["
                            + CONFIG_PARTITIONING_DETECTION
                            + "] to [hive] instead of a template"
                    );
                }
                if (StoragePath.containsGlobMetacharacter(value)) {
                    throw new IllegalArgumentException(
                        "["
                            + CONFIG_PARTITIONING_PATH
                            + "] ["
                            + template
                            + "] has a glob-shaped segment ["
                            + value
                            + "]; a non-placeholder segment is a required directory name, such as "
                            + "[junk] in [{year}/junk/{month}]"
                    );
                }
            }
        }
    }
}
