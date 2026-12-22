/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.cluster.metadata.DatasetMapping;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.BoundRange;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.Operator;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.PartitionFilterHint;
import org.elasticsearch.xpack.esql.datasources.glob.FolderRangePredicate;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Overlay that maps a file-column filter onto path keys. Layout
 * ({@code partition_detection} / {@code partition_path}) still finds the keys;
 * this string says how a payload clock projects onto a subset of them.
 *
 * <p>{@link #validate} is registration-only and strict. {@link #fromConfig} is
 * query-time and lenient so a later grammar tightening cannot break a stored
 * dataset. {@link #CONFIG_KEYS} always lists the key.
 */
public final class PartitionSpec {

    public static final String CONFIG_PARTITION_SPEC = "partition_spec";

    /** The keys {@link #fromConfig} reads. */
    public static final Set<String> CONFIG_KEYS = Set.of(CONFIG_PARTITION_SPEC);

    public static final PartitionSpec EMPTY = new PartitionSpec(List.of());

    private static final String LEGAL_TRANSFORMS = "identity, year, month, day, hour, minute";
    private static final String LEGAL_UNITS = "epoch_second, epoch_millis";
    /**
     * ES|QL unquoted identifiers ({@code @timestamp} included) plus {@code -} so {@code aws-region} stays bare.
     * Anything else is a backtick-quoted name.
     */
    private static final String IDENTIFIER_BODY = "[A-Za-z0-9_-]";
    static final String IDENTIFIER_RULE = "[A-Za-z]" + IDENTIFIER_BODY + "*|[@_]" + IDENTIFIER_BODY + "+|`backtick-quoted`";
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z]" + IDENTIFIER_BODY + "*|[@_]" + IDENTIFIER_BODY + "+");
    private static final Pattern SURFACED_RESERVED = Pattern.compile(
        "_partition\\.(?:[A-Za-z]" + IDENTIFIER_BODY + "*|[@_]" + IDENTIFIER_BODY + "+)"
    );

    static final int WRONG_UNIT_YEAR_MIN = 1971;
    static final int WRONG_UNIT_YEAR_MAX = 2100;
    /** Skip a grain IN list bigger than this; listing a superset is safe, a missing folder is not. */
    static final int LISTING_IN_CAP = 64;

    public enum Transform {
        IDENTITY,
        YEAR,
        MONTH,
        DAY,
        HOUR,
        MINUTE;

        static Transform parse(String token) {
            return switch (token.toLowerCase(Locale.ROOT)) {
                case "identity" -> IDENTITY;
                case "year" -> YEAR;
                case "month" -> MONTH;
                case "day" -> DAY;
                case "hour" -> HOUR;
                case "minute" -> MINUTE;
                default -> null;
            };
        }

        String token() {
            return name().toLowerCase(Locale.ROOT);
        }

        boolean isTemporal() {
            return this != IDENTITY;
        }
    }

    public enum Unit {
        EPOCH_SECOND,
        EPOCH_MILLIS;

        static Unit parse(String token) {
            return switch (token.toLowerCase(Locale.ROOT)) {
                case "epoch_second" -> EPOCH_SECOND;
                case "epoch_millis" -> EPOCH_MILLIS;
                default -> null;
            };
        }

        String token() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * One bind: path {@code key} is {@code transform(column[, unit])}.
     *
     * @param key       surfaced path key (Hive folder name or template placeholder)
     * @param transform closed transform set
     * @param column    file column the query filter names
     * @param unit      how a numeric source is read; unused for {@link Transform#IDENTITY}
     */
    public record Field(String key, Transform transform, String column, Unit unit) {
        public Field {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(transform, "transform");
            Objects.requireNonNull(column, "column");
            Objects.requireNonNull(unit, "unit");
        }

        /** Canonical spelling used in error, warning, and persisted spec text. */
        public String describe() {
            if (transform == Transform.IDENTITY) {
                return key.equals(column) ? quoteName(key) : quoteName(key) + "=" + quoteName(column);
            }
            String call = transform.token() + "(" + quoteName(column) + (unit == Unit.EPOCH_MILLIS ? "" : ", " + unit.token()) + ")";
            return key.equals(transform.token()) ? call : quoteName(key) + "=" + call;
        }
    }

    /**
     * Per-column listing window. {@code lag} extends the upper bound so a late row still finds its
     * folder; {@code lead} extends the lower bound so a look-behind still finds the previous folder.
     * Zero on a side is today's behavior for that direction.
     */
    public record Window(TimeValue lag, TimeValue lead) {
        public Window {
            lag = lag == null ? TimeValue.ZERO : lag;
            lead = lead == null ? TimeValue.ZERO : lead;
        }

        boolean isZero() {
            return lag.millis() == 0 && lead.millis() == 0;
        }
    }

    /**
     * Half-open UTC millis range {@code [startInclusive, endExclusive)}. A null
     * end is unbounded on that side.
     */
    public record InstantRange(@Nullable Long startInclusiveMillis, @Nullable Long endExclusiveMillis) {
        static final InstantRange ALL = new InstantRange(null, null);
        static final InstantRange EMPTY = new InstantRange(0L, 0L);

        boolean isEmpty() {
            return startInclusiveMillis != null && endExclusiveMillis != null && startInclusiveMillis >= endExclusiveMillis;
        }

        boolean isBounded() {
            return startInclusiveMillis != null && endExclusiveMillis != null && isEmpty() == false;
        }

        InstantRange intersect(InstantRange other) {
            Long start = maxInclusive(startInclusiveMillis, other.startInclusiveMillis);
            Long end = minExclusive(endExclusiveMillis, other.endExclusiveMillis);
            return new InstantRange(start, end);
        }

        InstantRange union(InstantRange other) {
            if (isEmpty()) {
                return other;
            }
            if (other.isEmpty()) {
                return this;
            }
            Long start = minInclusive(startInclusiveMillis, other.startInclusiveMillis);
            Long end = maxExclusive(endExclusiveMillis, other.endExclusiveMillis);
            return new InstantRange(start, end);
        }

        boolean overlapsFolder(long folderStart, long folderEnd) {
            if (isEmpty()) {
                return false;
            }
            long rangeStart = startInclusiveMillis != null ? startInclusiveMillis : Long.MIN_VALUE;
            long rangeEnd = endExclusiveMillis != null ? endExclusiveMillis : Long.MAX_VALUE;
            return folderStart < rangeEnd && rangeStart < folderEnd;
        }

        private static Long maxInclusive(@Nullable Long a, @Nullable Long b) {
            if (a == null) {
                return b;
            }
            if (b == null) {
                return a;
            }
            return Math.max(a, b);
        }

        private static Long minExclusive(@Nullable Long a, @Nullable Long b) {
            if (a == null) {
                return b;
            }
            if (b == null) {
                return a;
            }
            return Math.min(a, b);
        }

        /** Null on either side is unbounded and wins. */
        private static Long minInclusive(@Nullable Long a, @Nullable Long b) {
            if (a == null || b == null) {
                return null;
            }
            return Math.min(a, b);
        }

        private static Long maxExclusive(@Nullable Long a, @Nullable Long b) {
            if (a == null || b == null) {
                return null;
            }
            return Math.max(a, b);
        }
    }

    private final List<Field> fields;
    private final Map<String, Window> windows;

    PartitionSpec(List<Field> fields) {
        this(fields, Map.of());
    }

    PartitionSpec(List<Field> fields, Map<String, Window> windows) {
        this.fields = List.copyOf(fields);
        this.windows = windows == null || windows.isEmpty() ? Map.of() : Map.copyOf(windows);
    }

    public boolean isEmpty() {
        return fields.isEmpty();
    }

    public List<Field> fields() {
        return fields;
    }

    public Map<String, Window> windows() {
        return windows;
    }

    /**
     * Canonical spec text for persistence. Field {@link Field#describe()} entries plus
     * {@code lag}/{@code lead} so a PUT rewrite round-trips.
     */
    public String toSpecString() {
        if (isEmpty() && windows.isEmpty()) {
            return "";
        }
        List<String> parts = new ArrayList<>(fields.size() + windows.size() * 2);
        for (Field field : fields) {
            parts.add(field.describe());
        }
        for (Map.Entry<String, Window> entry : windows.entrySet()) {
            Window window = entry.getValue();
            if (window.lag().millis() != 0) {
                parts.add("lag(" + quoteName(entry.getKey()) + ", " + window.lag().getStringRep() + ")");
            }
            if (window.lead().millis() != 0) {
                parts.add("lead(" + quoteName(entry.getKey()) + ", " + window.lead().getStringRep() + ")");
            }
        }
        return String.join(", ", parts);
    }

    /**
     * Every spec source column: temporal binds and identity remaps. Listing and
     * overlap extract against this set, not hive keys.
     */
    public Set<String> boundColumns() {
        Set<String> columns = new LinkedHashSet<>();
        for (Field field : fields) {
            columns.add(field.column());
        }
        return columns;
    }

    /**
     * PUT alignment: temporal and lag/lead columns must name a mapping field, not a mapping
     * {@code path}. Naming the path (for example {@code year(start)} while {@code @timestamp} has
     * {@code path=start}) is a PUT error; bind the logical field. A date / date_nanos field drops
     * unused {@code epoch_second}. Identity columns missing from the mapping stay. No mapping, or a
     * mapping with no properties, is a no-op. After alignment the spec is re-parsed so duplicate keys
     * or lag/lead on the same column fail PUT instead of storing a spec that GET cannot PUT again.
     */
    public static Map<String, Object> alignWithMapping(@Nullable Map<String, Object> settings, @Nullable DatasetMapping mapping) {
        if (settings == null || settings.containsKey(CONFIG_PARTITION_SPEC) == false) {
            return settings;
        }
        Object raw = settings.get(CONFIG_PARTITION_SPEC);
        if (raw instanceof String == false) {
            return settings;
        }
        String specText = (String) raw;
        if (specText.isBlank()) {
            return settings;
        }
        PartitionSpec spec;
        try {
            spec = parse(specText);
        } catch (IllegalArgumentException e) {
            return settings;
        }
        PartitionSpec aligned = spec.alignWithMapping(mapping);
        String rewritten = aligned.toSpecString();
        if (specText.equals(rewritten)) {
            return settings;
        }
        Map<String, Object> copy = new LinkedHashMap<>(settings);
        copy.put(CONFIG_PARTITION_SPEC, rewritten);
        return copy;
    }

    /**
     * Mapping {@code path} → logical name for fields that rename a physical column. Empty when there
     * is no mapping. PUT rejects a spec that names the path; query time still warns for stored specs.
     */
    static Map<String, String> pathToLogical(@Nullable DatasetMapping mapping) {
        Map<String, DatasetFieldMapping> properties = mappingProperties(mapping);
        if (properties == null) {
            return Map.of();
        }
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<String, DatasetFieldMapping> entry : properties.entrySet()) {
            String path = entry.getValue().path();
            if (path != null && path.equals(entry.getKey()) == false) {
                out.put(path, entry.getKey());
            }
        }
        return out;
    }

    @Nullable
    private static Map<String, DatasetFieldMapping> mappingProperties(@Nullable DatasetMapping mapping) {
        if (mapping == null || mapping.mappings() == null) {
            return null;
        }
        Map<String, DatasetFieldMapping> properties = mapping.mappings().properties();
        return properties == null || properties.isEmpty() ? null : properties;
    }

    PartitionSpec alignWithMapping(@Nullable DatasetMapping mapping) {
        Map<String, DatasetFieldMapping> properties = mappingProperties(mapping);
        if (properties == null) {
            return this;
        }
        Map<String, String> pathToLogical = pathToLogical(mapping);
        Set<String> logicalNames = properties.keySet();
        List<Field> rewrittenFields = new ArrayList<>(fields.size());
        for (Field field : fields) {
            rewrittenFields.add(alignField(field, properties, logicalNames, pathToLogical));
        }
        Map<String, Window> rewrittenWindows = new LinkedHashMap<>();
        for (Map.Entry<String, Window> entry : windows.entrySet()) {
            String column = resolveMappedColumn(entry.getKey(), logicalNames, pathToLogical, false);
            putRewrittenWindow(rewrittenWindows, column, entry.getValue());
        }
        return parse(new PartitionSpec(rewrittenFields, rewrittenWindows).toSpecString());
    }

    /**
     * Two windows on the same logical column: complementary lag+lead merge; two lags or two leads
     * are a PUT error (first-wins would not round-trip GET → PUT).
     */
    private static void putRewrittenWindow(Map<String, Window> dest, String column, Window next) {
        Window previous = dest.put(column, next);
        if (previous == null) {
            return;
        }
        if (previous.lag().millis() != 0 && next.lag().millis() != 0) {
            throw duplicateWindow("lag", column);
        }
        if (previous.lead().millis() != 0 && next.lead().millis() != 0) {
            throw duplicateWindow("lead", column);
        }
        dest.put(
            column,
            new Window(
                previous.lag().millis() == 0 ? next.lag() : previous.lag(),
                previous.lead().millis() == 0 ? next.lead() : previous.lead()
            )
        );
    }

    private static IllegalArgumentException duplicateWindow(String name, String column) {
        return new IllegalArgumentException(
            "["
                + CONFIG_PARTITION_SPEC
                + "] names ["
                + name
                + "("
                + column
                + ", ...)] more than once; each column+direction must appear once"
        );
    }

    private static Field alignField(
        Field field,
        Map<String, DatasetFieldMapping> properties,
        Set<String> logicalNames,
        Map<String, String> pathToLogical
    ) {
        boolean identity = field.transform() == Transform.IDENTITY;
        String column = resolveMappedColumn(field.column(), logicalNames, pathToLogical, identity);
        Unit unit = field.unit();
        if (identity == false) {
            DatasetFieldMapping declared = properties.get(column);
            if (declared != null && isDateMappingType(declared.type())) {
                unit = Unit.EPOCH_MILLIS;
            }
        }
        return new Field(field.key(), field.transform(), column, unit);
    }

    private static String resolveMappedColumn(
        String column,
        Set<String> logicalNames,
        Map<String, String> pathToLogical,
        boolean identity
    ) {
        if (logicalNames.contains(column)) {
            return column;
        }
        String mapped = pathToLogical.get(column);
        if (mapped != null) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITION_SPEC
                    + "] column ["
                    + column
                    + "] is the path of mapping field ["
                    + mapped
                    + "]; bind ["
                    + mapped
                    + "]"
            );
        }
        if (identity) {
            return column;
        }
        throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] column [" + column + "] is not a mapping field");
    }

    private static boolean isDateMappingType(String typeName) {
        DataType type = DataType.fromNameOrAlias(typeName);
        return type == DataType.DATETIME || type == DataType.DATE_NANOS;
    }

    /**
     * Query-time parse: missing or unreadable values become {@link #EMPTY}.
     * Never throws on a stored value.
     */
    public static PartitionSpec fromConfig(@Nullable Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return EMPTY;
        }
        Object value = config.get(CONFIG_PARTITION_SPEC);
        if (value instanceof String spec) {
            try {
                return parse(spec);
            } catch (IllegalArgumentException e) {
                return EMPTY;
            }
        }
        return EMPTY;
    }

    /**
     * Query-time notice when the key is present but {@link #validate} would reject it.
     * {@link #fromConfig} still returns {@link #EMPTY} for an unreadable string so a stored
     * dataset does not fail the query. {@code null} when the spec is absent or valid.
     */
    @Nullable
    public static String unusableNotice(@Nullable Map<String, Object> config) {
        if (config == null || config.containsKey(CONFIG_PARTITION_SPEC) == false) {
            return null;
        }
        try {
            validate(config);
        } catch (IllegalArgumentException e) {
            return e.getMessage();
        }
        return null;
    }

    /**
     * {@code hints} with the request filter's closed {@code @timestamp} bounds prepended, as listing hints, or
     * {@code hints} unchanged when this spec does not bind that column or the range is not closed. An open range is
     * not represented here: the extractor only returns bounds when both ends parsed.
     */
    public List<PartitionFilterHint> withTimestampBounds(
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Instant start,
        @Nullable Instant end
    ) {
        if (start == null || end == null || start.isAfter(end) || bindsColumn(MetadataAttribute.TIMESTAMP_FIELD) == false) {
            return hints;
        }
        List<PartitionFilterHint> existing = hints == null ? List.of() : hints;
        List<PartitionFilterHint> merged = new ArrayList<>(existing.size() + 2);
        merged.add(new PartitionFilterHint(MetadataAttribute.TIMESTAMP_FIELD, Operator.GREATER_THAN_OR_EQUAL, List.of(start)));
        merged.add(new PartitionFilterHint(MetadataAttribute.TIMESTAMP_FIELD, Operator.LESS_THAN_OR_EQUAL, List.of(end)));
        merged.addAll(existing);
        return List.copyOf(merged);
    }

    private boolean bindsColumn(String column) {
        for (Field field : fields) {
            if (field.column().equals(column)) {
                return true;
            }
        }
        return false;
    }

    /**
     * PUT-time check. A {@code partition_detection: none} contradiction is
     * reported even when the string is also unparseable.
     */
    public static void validate(@Nullable Map<String, Object> config) {
        if (config == null || config.isEmpty() || config.containsKey(CONFIG_PARTITION_SPEC) == false) {
            return;
        }

        PartitionConfig.Strategy declared = declaredDetection(config.get(PartitionConfig.CONFIG_PARTITIONING_DETECTION));
        if (declared == PartitionConfig.Strategy.NONE) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITION_SPEC
                    + "] is set but partition detection is disabled, so the spec would be ignored; remove ["
                    + CONFIG_PARTITION_SPEC
                    + "] or enable partition detection"
            );
        }

        Object raw = config.get(CONFIG_PARTITION_SPEC);
        if (raw instanceof String == false) {
            throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] [" + raw + "] must be a non-empty string");
        }
        String spec = (String) raw;
        if (spec.isBlank()) {
            throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] must be a non-empty string");
        }

        PartitionSpec parsed = parse(spec);

        Object templateValue = config.get(PartitionConfig.CONFIG_PARTITIONING_PATH);
        String template = templateValue != null ? templateValue.toString() : null;
        if (template != null && template.isEmpty() == false) {
            Set<String> placeholders = new LinkedHashSet<>();
            for (String name : TemplatePartitionDetector.parseTemplateColumns(template)) {
                placeholders.add(ReservedPartitionNames.surface(name));
            }
            for (Field field : parsed.fields) {
                if (placeholders.contains(field.key()) == false) {
                    throw new IllegalArgumentException(
                        "["
                            + CONFIG_PARTITION_SPEC
                            + "] key ["
                            + field.key()
                            + "] is not a placeholder in ["
                            + PartitionConfig.CONFIG_PARTITIONING_PATH
                            + "] ["
                            + template
                            + "]; every spec key must be a {name} segment of the path template, or omit ["
                            + PartitionConfig.CONFIG_PARTITIONING_PATH
                            + "] for a Hive layout"
                    );
                }
            }
        }
    }

    @Nullable
    private static PartitionConfig.Strategy declaredDetection(@Nullable Object detectionValue) {
        if (detectionValue == null) {
            return null;
        }
        try {
            return PartitionConfig.Strategy.parse(detectionValue.toString());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /** Strict grammar parse. Empty or blank input is rejected. */
    public static PartitionSpec parse(String spec) {
        if (spec == null || spec.isBlank()) {
            throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] must be a non-empty string");
        }
        List<String> parts = splitTopLevel(spec);
        if (parts.isEmpty()) {
            throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] must be a non-empty string");
        }
        List<Field> parsed = new ArrayList<>(parts.size());
        Set<String> identityKeys = new LinkedHashSet<>();
        Set<String> temporalKeys = new LinkedHashSet<>();
        Set<String> temporalSlots = new LinkedHashSet<>();
        Map<String, TimeValue> lags = new LinkedHashMap<>();
        Map<String, TimeValue> leads = new LinkedHashMap<>();
        for (String part : parts) {
            String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] has an empty field; remove the extra comma");
            }
            if (parseWindow(trimmed, lags, leads)) {
                continue;
            }
            Field field = parseField(trimmed);
            if (field.transform() == Transform.IDENTITY) {
                if (temporalKeys.contains(field.key())) {
                    throw mixedIdentityTemporal(field.key());
                }
                if (identityKeys.add(field.key()) == false) {
                    throw new IllegalArgumentException(
                        "["
                            + CONFIG_PARTITION_SPEC
                            + "] names identity key ["
                            + field.key()
                            + "] more than once; each identity key must appear once"
                    );
                }
            } else {
                if (identityKeys.contains(field.key())) {
                    throw mixedIdentityTemporal(field.key());
                }
                temporalKeys.add(field.key());
                if (temporalSlots.add(field.key() + "\0" + field.column()) == false) {
                    throw new IllegalArgumentException(
                        "["
                            + CONFIG_PARTITION_SPEC
                            + "] names key ["
                            + field.key()
                            + "] more than once on column ["
                            + field.column()
                            + "]; each partition key must appear once per column"
                    );
                }
            }
            parsed.add(field);
        }
        rejectMixedUnits(parsed);
        return new PartitionSpec(parsed, windowsOf(parsed, lags, leads));
    }

    private static IllegalArgumentException mixedIdentityTemporal(String key) {
        return new IllegalArgumentException(
            "["
                + CONFIG_PARTITION_SPEC
                + "] names key ["
                + key
                + "] as both identity and a temporal transform; each key is one or the other"
        );
    }

    /**
     * {@code lag(column, duration)} / {@code lead(column, duration)} are spec entries, not
     * {@link Transform}s. Consumes the part and returns true, or leaves it for {@link #parseField}.
     */
    private static boolean parseWindow(String field, Map<String, TimeValue> lags, Map<String, TimeValue> leads) {
        int open = field.indexOf('(');
        if (open <= 0 || field.endsWith(")") == false) {
            return false;
        }
        String name = field.substring(0, open).trim().toLowerCase(Locale.ROOT);
        if ("lag".equals(name) == false && "lead".equals(name) == false) {
            return false;
        }
        String inside = field.substring(open + 1, field.length() - 1);
        List<String> args = splitTopLevel(inside);
        if (args.size() != 2) {
            throw new IllegalArgumentException(
                "[" + CONFIG_PARTITION_SPEC + "] [" + field + "] must be [" + name + "(column, duration)] such as [" + name + "(ts, 15m)]"
            );
        }
        String columnRaw = args.get(0).trim();
        String durationRaw = args.get(1).trim();
        if (columnRaw.isEmpty() || durationRaw.isEmpty()) {
            throw new IllegalArgumentException(
                "[" + CONFIG_PARTITION_SPEC + "] [" + field + "] has an empty argument; remove the extra comma"
            );
        }
        String column = parseIdentifier(field, columnRaw);
        TimeValue duration;
        try {
            duration = TimeValue.parseTimeValue(durationRaw, name);
        } catch (IllegalArgumentException e) {
            if (e.getMessage() != null && e.getMessage().contains("negative")) {
                throw new IllegalArgumentException(
                    "["
                        + CONFIG_PARTITION_SPEC
                        + "] ["
                        + field
                        + "] duration ["
                        + durationRaw
                        + "] is negative; use a non-negative time value"
                );
            }
            throw new IllegalArgumentException(
                "[" + CONFIG_PARTITION_SPEC + "] [" + field + "] has an unparseable duration [" + durationRaw + "]; use [15m], [1h], [90s]",
                e
            );
        }
        if (duration.millis() < 0) {
            throw new IllegalArgumentException(
                "[" + CONFIG_PARTITION_SPEC + "] [" + field + "] duration [" + durationRaw + "] is negative; use a non-negative time value"
            );
        }
        Map<String, TimeValue> target = "lag".equals(name) ? lags : leads;
        TimeValue previous = target.putIfAbsent(column, duration);
        if (previous != null) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITION_SPEC
                    + "] names ["
                    + name
                    + "("
                    + column
                    + ", ...)] more than once; each column+direction must appear once"
            );
        }
        return true;
    }

    private static Map<String, Window> windowsOf(List<Field> parsed, Map<String, TimeValue> lags, Map<String, TimeValue> leads) {
        if (lags.isEmpty() && leads.isEmpty()) {
            return Map.of();
        }
        Set<String> temporal = new LinkedHashSet<>();
        for (Field field : parsed) {
            if (field.transform().isTemporal()) {
                temporal.add(field.column());
            }
        }
        Map<String, Window> windows = new LinkedHashMap<>();
        Set<String> columns = new LinkedHashSet<>();
        columns.addAll(lags.keySet());
        columns.addAll(leads.keySet());
        for (String column : columns) {
            if (temporal.contains(column) == false) {
                throw new IllegalArgumentException(
                    "["
                        + CONFIG_PARTITION_SPEC
                        + "] ["
                        + (lags.containsKey(column) ? "lag" : "lead")
                        + "("
                        + column
                        + ", ...)] names column ["
                        + column
                        + "] which has no temporal bind; add year/month/day/hour/minute on that column"
                );
            }
            windows.put(column, new Window(lags.getOrDefault(column, TimeValue.ZERO), leads.getOrDefault(column, TimeValue.ZERO)));
        }
        return windows;
    }

    private static void rejectMixedUnits(List<Field> parsed) {
        Map<String, Unit> units = new LinkedHashMap<>();
        for (Field field : parsed) {
            if (field.transform().isTemporal() == false) {
                continue;
            }
            Unit previous = units.putIfAbsent(field.column(), field.unit());
            if (previous != null && previous != field.unit()) {
                throw new IllegalArgumentException(
                    "["
                        + CONFIG_PARTITION_SPEC
                        + "] names column ["
                        + field.column()
                        + "] with units ["
                        + previous.token()
                        + "] and ["
                        + field.unit().token()
                        + "]; use one unit per source column"
                );
            }
        }
    }

    private static List<String> splitTopLevel(String spec) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < spec.length(); i++) {
            char c = spec.charAt(i);
            if (c == '`') {
                i = skipQuoted(spec, i);
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth < 0) {
                    throw new IllegalArgumentException(
                        "[" + CONFIG_PARTITION_SPEC + "] [" + spec.trim() + "] has a stray closing [)]; check the field list"
                    );
                }
            } else if (c == ',' && depth == 0) {
                parts.add(spec.substring(start, i));
                start = i + 1;
            }
        }
        if (depth != 0) {
            throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] [" + spec.trim() + "] is missing a closing [)]");
        }
        parts.add(spec.substring(start));
        return parts;
    }

    private static Field parseField(String field) {
        int eq = indexOfTopLevel(field, '=');
        if (eq >= 0) {
            String key = parseIdentifier(field, field.substring(0, eq).trim());
            String rhs = field.substring(eq + 1).trim();
            if (rhs.isEmpty()) {
                throw new IllegalArgumentException(
                    "["
                        + CONFIG_PARTITION_SPEC
                        + "] ["
                        + field
                        + "] is missing a column after [=]; write [key=column] or [key=transform(column)]"
                );
            }
            if (rhs.indexOf('(') >= 0) {
                String transformToken = rhs.substring(0, rhs.indexOf('(')).trim().toLowerCase(Locale.ROOT);
                if ("lag".equals(transformToken) || "lead".equals(transformToken)) {
                    throw new IllegalArgumentException(
                        "["
                            + CONFIG_PARTITION_SPEC
                            + "] ["
                            + field
                            + "] cannot assign ["
                            + transformToken
                            + "] to a key; write ["
                            + transformToken
                            + "(column, duration)] as its own spec entry"
                    );
                }
                return parseTransformCall(field, key, rhs);
            }
            return new Field(key, Transform.IDENTITY, parseIdentifier(field, rhs), Unit.EPOCH_MILLIS);
        }
        if (field.indexOf('(') >= 0) {
            return parseTransformCall(field, null, field);
        }
        String column = parseIdentifier(field, field);
        return new Field(column, Transform.IDENTITY, column, Unit.EPOCH_MILLIS);
    }

    private static Field parseTransformCall(String field, @Nullable String explicitKey, String call) {
        int open = call.indexOf('(');
        if (open <= 0) {
            throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] [" + field + "] is missing a transform name before [(]");
        }
        String transformToken = call.substring(0, open).trim();
        Transform transform = Transform.parse(transformToken);
        if (transform == null) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITION_SPEC
                    + "] ["
                    + field
                    + "] has an unknown transform ["
                    + transformToken
                    + "]; legal transforms are ["
                    + LEGAL_TRANSFORMS
                    + "]"
            );
        }
        int close = matchingClose(call, open);
        String leftover = call.substring(close + 1).trim();
        if (leftover.isEmpty() == false) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITION_SPEC
                    + "] ["
                    + field
                    + "] has leftover text ["
                    + leftover
                    + "] after the field; remove ["
                    + leftover
                    + "]"
            );
        }
        String inside = call.substring(open + 1, close);
        List<String> args = splitTopLevel(inside);
        List<String> trimmedArgs = new ArrayList<>(args.size());
        for (String arg : args) {
            String t = arg.trim();
            if (t.isEmpty() == false) {
                trimmedArgs.add(t);
            } else if (args.size() > 1) {
                throw new IllegalArgumentException(
                    "[" + CONFIG_PARTITION_SPEC + "] [" + field + "] has an empty argument; remove the extra comma"
                );
            }
        }
        if (trimmedArgs.isEmpty()) {
            throw new IllegalArgumentException(
                "[" + CONFIG_PARTITION_SPEC + "] [" + field + "] is missing a column; write [" + transform.token() + "(column)]"
            );
        }
        if (trimmedArgs.size() > 2) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITION_SPEC
                    + "] ["
                    + field
                    + "] has leftover text ["
                    + trimmedArgs.get(2)
                    + "] after the field; remove ["
                    + trimmedArgs.get(2)
                    + "]"
            );
        }
        String column = parseIdentifier(field, trimmedArgs.get(0));
        Unit unit = Unit.EPOCH_MILLIS;
        if (trimmedArgs.size() == 2) {
            if (transform == Transform.IDENTITY) {
                throw new IllegalArgumentException(
                    "["
                        + CONFIG_PARTITION_SPEC
                        + "] ["
                        + field
                        + "] does not take a unit; identity does not take a unit — remove ["
                        + trimmedArgs.get(1)
                        + "] or use a temporal transform"
                );
            }
            unit = Unit.parse(trimmedArgs.get(1));
            if (unit == null) {
                throw new IllegalArgumentException(
                    "["
                        + CONFIG_PARTITION_SPEC
                        + "] ["
                        + field
                        + "] has an unknown unit ["
                        + trimmedArgs.get(1)
                        + "]; temporal transforms take ["
                        + LEGAL_UNITS
                        + "] or omit the unit (default epoch_millis)"
                );
            }
        }
        String key = explicitKey != null ? explicitKey : transform.token();
        return new Field(key, transform, column, unit);
    }

    private static int matchingClose(String call, int open) {
        int depth = 0;
        for (int i = open; i < call.length(); i++) {
            char c = call.charAt(i);
            if (c == '`') {
                i = skipQuoted(call, i);
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
        }
        throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] [" + call.trim() + "] is missing a closing [)]");
    }

    private static int indexOfTopLevel(String text, char needle) {
        int depth = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '`') {
                i = skipQuoted(text, i);
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == needle && depth == 0) {
                return i;
            }
        }
        return -1;
    }

    private static String parseIdentifier(String field, String raw) {
        if (raw.isEmpty()) {
            throw new IllegalArgumentException(
                "[" + CONFIG_PARTITION_SPEC + "] [" + field + "] has an invalid identifier []; identifiers are [" + IDENTIFIER_RULE + "]"
            );
        }
        if (raw.charAt(0) == '`') {
            return parseQuotedIdentifier(field, raw);
        }
        Matcher reserved = SURFACED_RESERVED.matcher(raw);
        if (reserved.matches()) {
            return raw;
        }
        Matcher ident = IDENTIFIER.matcher(raw);
        if (ident.matches() == false) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITION_SPEC
                    + "] ["
                    + field
                    + "] has an invalid identifier ["
                    + raw
                    + "]; identifiers are ["
                    + IDENTIFIER_RULE
                    + "]"
            );
        }
        return raw;
    }

    private static String parseQuotedIdentifier(String field, String raw) {
        int close = skipQuoted(raw, 0);
        if (close != raw.length() - 1) {
            throw new IllegalArgumentException(
                "["
                    + CONFIG_PARTITION_SPEC
                    + "] ["
                    + field
                    + "] has leftover text ["
                    + raw.substring(close + 1)
                    + "] after the quoted identifier"
            );
        }
        String inner = raw.substring(1, close).replace("``", "`");
        if (inner.isEmpty()) {
            throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] [" + field + "] has an empty quoted identifier");
        }
        return inner;
    }

    /** Bare when {@link #IDENTIFIER} matches; otherwise backtick-quoted with {@code ``} escapes. */
    static String quoteName(String name) {
        if (IDENTIFIER.matcher(name).matches()) {
            return name;
        }
        return "`" + name.replace("`", "``") + "`";
    }

    /** Index of the closing backtick. {@code openTick} points at the opening one. {@code ``} is one escaped backtick. */
    private static int skipQuoted(String text, int openTick) {
        for (int i = openTick + 1; i < text.length(); i++) {
            if (text.charAt(i) != '`') {
                continue;
            }
            if (i + 1 < text.length() && text.charAt(i + 1) == '`') {
                i++;
                continue;
            }
            return i;
        }
        throw new IllegalArgumentException("[" + CONFIG_PARTITION_SPEC + "] [" + text.trim() + "] has an unclosed backtick quote");
    }

    /**
     * Identity remaps rewrite the hint column to the path key. Temporal binds
     * on a source column emit a finite {@code year}/{@code month}/{@code day}/{@code hour}/{@code minute}
     * {@code IN} for each grain the spec actually binds. A grain is omitted when
     * its calendar-part set is complete (all 12 months, 31 days, 24 hours, or 60 minutes),
     * empty, or larger than {@link #LISTING_IN_CAP}. Independent IN lists are a
     * cross-product superset of the true folder set. Source-column hints
     * ({@code @timestamp}, {@code ts}) are then dropped so they cannot join
     * listing-cache identity once the glob stays walkable ({@code year=2024/**}).
     * They stay when no grain IN is emitted, so a numeric bound that lands
     * outside 1971–2100 still reaches {@link #emitListingNotices}.
     */
    public List<PartitionFilterHint> projectListingHints(List<PartitionFilterHint> hints) {
        return projectListingHints(hints, null);
    }

    public List<PartitionFilterHint> projectListingHints(List<PartitionFilterHint> hints, @Nullable Set<String> detectedKeys) {
        if (hints == null || hints.isEmpty()) {
            return hints == null ? List.of() : hints;
        }
        if (isEmpty()) {
            return List.copyOf(dropRangeHints(hints));
        }
        List<PartitionFilterHint> projected = new ArrayList<>(hints.size() + 2);
        boolean emittedYearIn = false;
        for (PartitionFilterHint hint : hints) {
            List<Field> remaps = identityRemaps(hint.columnName(), detectedKeys);
            if (remaps.isEmpty()) {
                projected.add(hint);
            } else {
                for (Field remap : remaps) {
                    // The path key carries the hint, but it stays a file-column comparison: a lossy declared type
                    // types the virtual column and must not exclude the file.
                    projected.add(PartitionFilterHint.identityBind(remap.key(), hint.operator(), hint.values()));
                }
            }
        }
        Map<String, LinkedHashSet<Object>> inByKey = new LinkedHashMap<>();
        for (Map.Entry<String, List<Field>> group : temporalGroups().entrySet()) {
            List<Field> binds = usable(group.getValue(), detectedKeys);
            if (binds.isEmpty()) {
                continue;
            }
            SourceBounds bounds = sourceBounds(hints, group.getKey(), binds.get(0).unit());
            Field yearBind = coarsestYearBind(binds);
            if (yearBind != null) {
                List<Integer> years = overlappingYears(bounds);
                if (years.isEmpty() == false) {
                    intersectIn(inByKey, yearBind.key(), years);
                }
            }
            addIncompleteGrain(
                inByKey,
                bindOf(binds, Transform.MONTH),
                overlappingParts(bounds, ChronoField.MONTH_OF_YEAR, ChronoUnit.MONTHS, 12)
            );
            addIncompleteGrain(
                inByKey,
                bindOf(binds, Transform.DAY),
                overlappingParts(bounds, ChronoField.DAY_OF_MONTH, ChronoUnit.DAYS, 31)
            );
            addIncompleteGrain(
                inByKey,
                bindOf(binds, Transform.HOUR),
                overlappingParts(bounds, ChronoField.HOUR_OF_DAY, ChronoUnit.HOURS, 24)
            );
            addIncompleteGrain(
                inByKey,
                bindOf(binds, Transform.MINUTE),
                overlappingParts(bounds, ChronoField.MINUTE_OF_HOUR, ChronoUnit.MINUTES, 60)
            );
        }
        for (Map.Entry<String, LinkedHashSet<Object>> entry : inByKey.entrySet()) {
            if (entry.getValue().isEmpty()) {
                continue;
            }
            projected.add(PartitionFilterHint.specProjected(entry.getKey(), Operator.IN, List.copyOf(entry.getValue())));
            emittedYearIn = true;
        }
        List<PartitionFilterHint> listing = emittedYearIn ? dropTemporalSourceHints(projected) : projected;
        return List.copyOf(dropRangeHints(listing));
    }

    /**
     * {@link Operator#RANGE} is the per-branch temporal channel. Glob rewrite and the AND-of-hints
     * matcher do not consume it; dropping it here keeps listing-cache identity on the hull / grain INs.
     */
    private static List<PartitionFilterHint> dropRangeHints(List<PartitionFilterHint> hints) {
        List<PartitionFilterHint> kept = new ArrayList<>(hints.size());
        for (PartitionFilterHint hint : hints) {
            if (hint.operator() != Operator.RANGE) {
                kept.add(hint);
            }
        }
        return kept;
    }

    /**
     * Listing keys are path columns ({@code year}, remapped {@code aws-region}). A
     * temporal source is not one, unless that source is itself the path key.
     */
    private List<PartitionFilterHint> dropTemporalSourceHints(List<PartitionFilterHint> projected) {
        Set<String> temporalSources = temporalGroups().keySet();
        Set<String> keys = new LinkedHashSet<>();
        for (Field field : fields) {
            keys.add(field.key());
        }
        List<PartitionFilterHint> kept = new ArrayList<>(projected.size());
        for (PartitionFilterHint hint : projected) {
            if (temporalSources.contains(hint.columnName()) && keys.contains(hint.columnName()) == false) {
                continue;
            }
            kept.add(hint);
        }
        return kept;
    }

    private static void addIncompleteGrain(Map<String, LinkedHashSet<Object>> inByKey, Field bind, List<Integer> values) {
        if (bind == null || values.isEmpty()) {
            return;
        }
        intersectIn(inByKey, bind.key(), values);
    }

    /** Same listing key from two source columns: keep the intersection (a superset of neither, still a superset of the AND). */
    private static void intersectIn(Map<String, LinkedHashSet<Object>> byKey, String key, List<?> values) {
        LinkedHashSet<Object> next = new LinkedHashSet<>(values);
        LinkedHashSet<Object> existing = byKey.get(key);
        if (existing == null) {
            byKey.put(key, next);
        } else {
            existing.retainAll(next);
        }
    }

    /**
     * Copies identity-remap path values under the query column name so
     * {@code WHERE region == "eu"} matches Hive {@code aws-region=eu} at split
     * time. Listing already remaps the hint; the split matcher still sees the
     * original filter expression.
     * <p>
     * A null path value is not copied. A declared type that cannot hold the folder reads null, and that null is
     * not the file column: {@code code:integer} on {@code code=2147483648} with {@code code=account} must not
     * certify {@code account} null and drop the file for {@code IS NOT NULL}. The failed cast and a real null
     * share one cell, so neither is copied; the file column stays absent and the bind is unknown for pruning.
     * <p>
     * A declared {@code double} that is not the file column's value is the same kind of lie. {@code code:double} on
     * {@code code=9007199254740993} stores {@code 9007199254740992.0}; copying that onto {@code account} makes
     * {@code account > 9007199254740992} false while the file's long is still greater. A fractional token can lie
     * the same way when the file column is a parquet {@code FLOAT}: {@code code=0.1} is {@code 0.1d}, but
     * {@code 0.1f} widens to a greater double, so copying it drops {@code reading > 0.1}. The virtual column keeps
     * the double. The file column is left absent unless the path token agrees as both widths.
     */
    public void aliasIdentityValues(Map<String, Object> partitionValues) {
        aliasIdentityValues(partitionValues, null, Map.of());
    }

    /**
     * {@link #aliasIdentityValues(Map)} with the file path and the types those values were cast under, so a
     * precision-losing double is not copied onto the bound file column.
     */
    public void aliasIdentityValues(Map<String, Object> partitionValues, @Nullable StoragePath path, Map<String, DataType> columnTypes) {
        if (isEmpty() || partitionValues == null || partitionValues.isEmpty()) {
            return;
        }
        for (Field field : fields) {
            if (field.transform() != Transform.IDENTITY || field.key().equals(field.column())) {
                continue;
            }
            if (partitionValues.containsKey(field.key()) == false || partitionValues.containsKey(field.column())) {
                continue;
            }
            Object value = partitionValues.get(field.key());
            if (value == null) {
                continue;
            }
            // No Hive key= segment (a template path): the folder text is not here, so keep the typed value.
            // A token the file column may not hold is the virtual column only and must not be copied.
            if (path != null && columnTypes != null && columnTypes.get(field.key()) == DataType.DOUBLE) {
                String raw = folderToken(path, field.key());
                if (raw != null && PartitionValueMatcher.identityHolds(raw) == false) {
                    continue;
                }
            }
            partitionValues.put(field.column(), value);
        }
    }

    /** The decoded folder token of {@code key}, or {@code null} when this path has no such segment. */
    @Nullable
    private static String folderToken(StoragePath path, String key) {
        String rawPath = path.path();
        if (rawPath == null) {
            return null;
        }
        for (String segment : HivePartitionDetector.directorySegments(rawPath)) {
            if (key.equals(PartitionValueMatcher.folderKey(segment))) {
                return PartitionValueMatcher.folderValue(segment);
            }
        }
        return null;
    }

    /**
     * Folder interval vs the source range implied by hints on a spec column.
     * No source-column hint → {@code true} (identity matcher already ran).
     */
    public boolean overlaps(Map<String, Object> partitionValues, List<PartitionFilterHint> hints) {
        return overlaps(partitionValues, hints, partitionValues == null ? null : partitionValues.keySet());
    }

    public boolean overlaps(Map<String, Object> partitionValues, List<PartitionFilterHint> hints, @Nullable Set<String> detectedKeys) {
        if (isEmpty() || hints == null || hints.isEmpty() || partitionValues == null || partitionValues.isEmpty()) {
            return true;
        }
        for (Map.Entry<String, List<Field>> group : temporalGroups().entrySet()) {
            if (hasHintOn(hints, group.getKey()) == false) {
                continue;
            }
            List<Field> binds = usable(group.getValue(), detectedKeys);
            if (binds.isEmpty()) {
                continue;
            }
            Field finest = finestBind(binds, partitionValues);
            if (finest == null) {
                continue;
            }
            long[] folder = folderInterval(binds, partitionValues, finest.transform());
            if (folder == null) {
                continue;
            }
            SourceBounds bounds = sourceBounds(hints, group.getKey(), finest.unit());
            if (bounds.overlaps(folder[0], folder[1]) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Same overlap test against resolved ancestor filter expressions (split
     * discovery). Missing source column → no overlap test. DATETIME/DATE_NANOS
     * literals become {@link Instant} so they cannot be scaled as unix numbers.
     */
    public boolean overlapsExpressions(Map<String, Object> partitionValues, List<Expression> filters) {
        if (isEmpty() || filters == null || filters.isEmpty()) {
            return true;
        }
        return overlaps(
            partitionValues,
            PartitionFilterHintExtractor.fromConjuncts(filters, Set.of(), boundColumns(), PartitionFilterHintExtractor.TEMPORAL)
        );
    }

    /**
     * Folder-range predicate from a TEMPORAL extract, before {@code dropNonListingKeys}. Null when no temporal
     * group has a usable bound (a point, or a one-sided or closed range). {@code @timestamp} / {@code NOW()}
     * stay out of listing hints; this is the channel that still prunes them.
     */
    @Nullable
    public FolderRangePredicate folderRangePredicate(@Nullable List<PartitionFilterHint> temporalHints) {
        if (isEmpty() || temporalHints == null || temporalHints.isEmpty()) {
            return null;
        }
        Transform finest = null;
        LinkedHashSet<String> keys = new LinkedHashSet<>();
        StringBuilder id = new StringBuilder();
        appendLengthPrefixed(id, toSpecString());
        boolean usable = false;
        for (Map.Entry<String, List<Field>> group : temporalGroups().entrySet()) {
            if (hasHintOn(temporalHints, group.getKey()) == false) {
                continue;
            }
            List<Field> binds = usable(group.getValue(), null);
            if (binds.isEmpty()) {
                continue;
            }
            Field finestBind = finestTemporalBind(binds);
            if (finestBind == null) {
                continue;
            }
            SourceBounds bounds = sourceBounds(temporalHints, group.getKey(), finestBind.unit());
            InstantRange covering = coveringRange(bounds);
            if (covering == null) {
                continue;
            }
            usable = true;
            for (Field field : binds) {
                if (field.transform().isTemporal()) {
                    keys.add(field.key());
                    if (finest == null || grainRank(field.transform()) > grainRank(finest)) {
                        finest = field.transform();
                    }
                }
            }
            appendLengthPrefixed(id, group.getKey());
            appendBoundIdentity(id, bounds, covering, finestBind.transform());
        }
        if (usable == false) {
            return null;
        }
        if (finest != null) {
            appendLengthPrefixed(id, finest.token());
        }
        for (String key : keys) {
            appendLengthPrefixed(id, key);
        }
        return new SpecFolderRangePredicate(this, List.copyOf(temporalHints), List.copyOf(keys), id.toString());
    }

    /**
     * Cache-key fragment for one temporal group. A range stores the quantized hull (same folder set as
     * {@link InstantRange#overlapsFolder} on grain-aligned folders). Points store each grain-truncated
     * instant: {@link SourceBounds#overlaps} tests membership, so a hull would let two IN lists that
     * share a year IN and the same min-max collide after complete month/day INs are omitted. Disjuncts
     * from an {@code OR} of ranges store each quantized interval, sorted, so branch order does not
     * split the listing cache and a hull of two windows does not collide with the windows themselves.
     */
    private static void appendBoundIdentity(StringBuilder id, SourceBounds bounds, InstantRange covering, Transform grain) {
        if (bounds.points() != null) {
            TreeSet<Long> truncated = new TreeSet<>();
            for (Long point : bounds.points()) {
                truncated.add(grainFloor(point, grain));
            }
            appendLengthPrefixed(id, "p");
            id.append(truncated.size()).append(':');
            for (Long point : truncated) {
                appendLengthPrefixed(id, Long.toString(point));
            }
            return;
        }
        if (bounds.disjuncts().isEmpty() == false) {
            TreeSet<InstantRange> quantized = new TreeSet<>(INSTANT_RANGE_ORDER);
            for (InstantRange disjunct : bounds.disjuncts()) {
                InstantRange clipped = disjunct.intersect(bounds.range());
                if (clipped.isEmpty()) {
                    continue;
                }
                quantized.add(quantizeRange(clipped, grain));
            }
            if (quantized.isEmpty()) {
                appendRangeIdentity(id, InstantRange.EMPTY);
                return;
            }
            for (InstantRange range : quantized) {
                appendRangeIdentity(id, range);
            }
            return;
        }
        appendRangeIdentity(id, quantizeRange(covering, grain));
    }

    private static void appendRangeIdentity(StringBuilder id, InstantRange quantized) {
        appendLengthPrefixed(id, "r");
        appendLengthPrefixed(id, quantized.startInclusiveMillis() == null ? "" : Long.toString(quantized.startInclusiveMillis()));
        appendLengthPrefixed(id, quantized.endExclusiveMillis() == null ? "" : Long.toString(quantized.endExclusiveMillis()));
    }

    private static final Comparator<InstantRange> INSTANT_RANGE_ORDER = Comparator.comparing(
        InstantRange::startInclusiveMillis,
        Comparator.nullsFirst(Long::compareTo)
    ).thenComparing(InstantRange::endExclusiveMillis, Comparator.nullsLast(Long::compareTo));

    /**
     * Round {@code range} to {@code grain}: lower down, exclusive upper up. Already-on-boundary values stay.
     * Folder intervals sit on grain boundaries, so {@code overlapsFolder} on raw vs quantized bounds is identical.
     */
    static InstantRange quantizeRange(InstantRange range, Transform grain) {
        if (grain.isTemporal() == false) {
            return range;
        }
        Long lo = range.startInclusiveMillis();
        Long hi = range.endExclusiveMillis();
        Long qLo = lo == null ? null : grainFloor(lo, grain);
        Long qHi = hi == null ? null : grainCeil(hi, grain);
        return new InstantRange(qLo, qHi);
    }

    /** Notices for unmatched keys and a numeric bound that lands outside 1971–2100. */
    public void emitListingNotices(@Nullable Set<String> detectedKeys, @Nullable List<PartitionFilterHint> hints, Consumer<String> sink) {
        emitListingNotices(detectedKeys, hints, null, sink);
    }

    /**
     * Notices for unmatched keys, a numeric bound outside 1971–2100, and an identity bind onto a date
     * column (declared mapping type, or a datetime hint / {@code @timestamp} when no mapping is present).
     */
    public void emitListingNotices(
        @Nullable Set<String> detectedKeys,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, DataType> columnTypes,
        Consumer<String> sink
    ) {
        emitListingNotices(detectedKeys, hints, columnTypes, null, sink);
    }

    /**
     * Same as {@link #emitListingNotices(Set, List, Map, Consumer)} plus the BWC path-rename warning
     * when the spec still names a physical column a mapping field consumed with {@code path}.
     */
    public void emitListingNotices(
        @Nullable Set<String> detectedKeys,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, DataType> columnTypes,
        @Nullable Map<String, String> pathToLogical,
        Consumer<String> sink
    ) {
        if (isEmpty() || sink == null) {
            return;
        }
        emitIdentityOnDateNotices(hints, columnTypes, sink);
        emitPathRenameNotices(pathToLogical, sink);
        if (detectedKeys != null) {
            for (Field field : fields) {
                if (detectedKeys.contains(field.key()) == false) {
                    sink.accept(
                        "["
                            + CONFIG_PARTITION_SPEC
                            + "] bind ["
                            + field.describe()
                            + "] names key ["
                            + field.key()
                            + "] which was not detected in the path; the bind is ignored"
                    );
                }
            }
            emitMissingCoarserGrain(detectedKeys, sink);
        }
        if (hints == null || hints.isEmpty()) {
            return;
        }
        for (Map.Entry<String, List<Field>> group : temporalGroups().entrySet()) {
            List<Field> binds = group.getValue();
            Field sample = binds.get(0);
            for (PartitionFilterHint hint : hints) {
                if (hint.columnName().equals(group.getKey()) == false) {
                    continue;
                }
                for (Object raw : hint.values()) {
                    if (isNumericLiteral(raw) == false) {
                        continue;
                    }
                    Long millis = toUtcMillis(raw, sample.unit());
                    if (millis == null) {
                        continue;
                    }
                    int year = utcYear(millis);
                    if (year < WRONG_UNIT_YEAR_MIN || year > WRONG_UNIT_YEAR_MAX) {
                        sink.accept(
                            "["
                                + CONFIG_PARTITION_SPEC
                                + "] bind ["
                                + sample.describe()
                                + "] projects a calendar year ["
                                + year
                                + "] outside "
                                + WRONG_UNIT_YEAR_MIN
                                + "–"
                                + WRONG_UNIT_YEAR_MAX
                                + "; the unit is likely wrong — use [epoch_second] for unix epoch seconds"
                                + " or [epoch_millis] for datetime longs"
                        );
                        break;
                    }
                }
            }
        }
    }

    /**
     * Identity equals a folder string to the column value. A date column's value is an instant, so that
     * comparison cannot skip date folders — fail-open at split time and tell the user to bind year/month/day/hour/minute.
     */
    private void emitIdentityOnDateNotices(
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, DataType> columnTypes,
        Consumer<String> sink
    ) {
        for (Field field : fields) {
            if (field.transform() != Transform.IDENTITY) {
                continue;
            }
            if (isDateColumn(field.column(), hints, columnTypes) == false) {
                continue;
            }
            sink.accept(
                "["
                    + CONFIG_PARTITION_SPEC
                    + "] binds ["
                    + field.key()
                    + "] with identity to the date column ["
                    + field.column()
                    + "]; identity compares values and cannot skip date folders. Use year/month/day/hour/minute."
            );
        }
    }

    private void emitPathRenameNotices(@Nullable Map<String, String> pathToLogical, Consumer<String> sink) {
        if (pathToLogical == null || pathToLogical.isEmpty()) {
            return;
        }
        Set<String> warned = new LinkedHashSet<>();
        for (Field field : fields) {
            warnPathRename(field.column(), pathToLogical, warned, sink);
        }
        for (String column : windows.keySet()) {
            warnPathRename(column, pathToLogical, warned, sink);
        }
    }

    private static void warnPathRename(String column, Map<String, String> pathToLogical, Set<String> warned, Consumer<String> sink) {
        String logical = pathToLogical.get(column);
        if (logical == null || warned.add(column) == false) {
            return;
        }
        sink.accept(
            "["
                + CONFIG_PARTITION_SPEC
                + "] binds ["
                + column
                + "], which mapping field ["
                + logical
                + "] renames with path; bind ["
                + logical
                + "]"
        );
    }

    private static boolean isDateColumn(String column, @Nullable List<PartitionFilterHint> hints, @Nullable Map<String, DataType> types) {
        if (MetadataAttribute.TIMESTAMP_FIELD.equals(column)) {
            return true;
        }
        DataType declared = types == null ? null : types.get(column);
        if (declared == DataType.DATETIME || declared == DataType.DATE_NANOS) {
            return true;
        }
        if (hints == null) {
            return false;
        }
        for (PartitionFilterHint hint : hints) {
            if (hint.columnName().equals(column) == false) {
                continue;
            }
            for (Object value : hint.values()) {
                if (value instanceof Instant || value instanceof ZonedDateTime || value instanceof OffsetDateTime) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * {@code mo=month(ts)} on {@code {yyy}/{mo}} validates (the key is a placeholder) and then
     * {@code folderInterval} cannot see a year, so every folder is kept. Warn once. A hive folder
     * literally named {@code year} still satisfies the coarser grain via {@link #keyOf}.
     */
    private void emitMissingCoarserGrain(Set<String> detectedKeys, Consumer<String> sink) {
        for (List<Field> binds : temporalGroups().values()) {
            boolean anyDetected = false;
            int finestRank = -1;
            Field finestField = null;
            for (Field field : binds) {
                if (detectedKeys.contains(field.key())) {
                    anyDetected = true;
                }
                int rank = grainRank(field.transform());
                if (rank > finestRank) {
                    finestRank = rank;
                    finestField = field;
                }
            }
            if (anyDetected == false || finestField == null || finestRank <= 0) {
                continue;
            }
            for (Transform coarser : Transform.values()) {
                if (coarser.isTemporal() == false || grainRank(coarser) >= finestRank) {
                    continue;
                }
                if (coarserSatisfied(binds, coarser, detectedKeys)) {
                    continue;
                }
                sink.accept(
                    "["
                        + CONFIG_PARTITION_SPEC
                        + "] bind ["
                        + finestField.describe()
                        + "] needs a ["
                        + coarser.token()
                        + "] key to skip folders; add ["
                        + coarser.token()
                        + "("
                        + finestField.column()
                        + ")] or a path key named ["
                        + coarser.token()
                        + "]. The bind does not skip folders"
                );
            }
        }
    }

    private static boolean coarserSatisfied(List<Field> binds, Transform coarser, Set<String> detectedKeys) {
        for (Field field : binds) {
            if (field.transform() == coarser && detectedKeys.contains(field.key())) {
                return true;
            }
        }
        return detectedKeys.contains(coarser.token());
    }

    private Map<String, List<Field>> temporalGroups() {
        Map<String, List<Field>> groups = new LinkedHashMap<>();
        for (Field field : fields) {
            if (field.transform().isTemporal()) {
                groups.computeIfAbsent(field.column(), k -> new ArrayList<>()).add(field);
            }
        }
        return groups;
    }

    private List<Field> identityRemaps(String column, @Nullable Set<String> detectedKeys) {
        List<Field> remaps = new ArrayList<>(1);
        for (Field field : fields) {
            if (field.transform() == Transform.IDENTITY && field.column().equals(column) && field.key().equals(column) == false) {
                if (detectedKeys == null || detectedKeys.contains(field.key())) {
                    remaps.add(field);
                }
            }
        }
        return remaps;
    }

    private static List<Field> usable(List<Field> binds, @Nullable Set<String> detectedKeys) {
        if (detectedKeys == null) {
            return binds;
        }
        List<Field> kept = new ArrayList<>(binds.size());
        for (Field field : binds) {
            if (detectedKeys.contains(field.key())) {
                kept.add(field);
            }
        }
        return kept;
    }

    @Nullable
    private static Field coarsestYearBind(List<Field> binds) {
        for (Field field : binds) {
            if (field.transform() == Transform.YEAR) {
                return field;
            }
        }
        return null;
    }

    @Nullable
    private static Field bindOf(List<Field> binds, Transform transform) {
        for (Field field : binds) {
            if (field.transform() == transform) {
                return field;
            }
        }
        return null;
    }

    @Nullable
    private static Field finestBind(List<Field> binds, Map<String, Object> partitionValues) {
        Field finest = null;
        int finestRank = -1;
        for (Field field : binds) {
            int rank = grainRank(field.transform());
            if (rank > finestRank && intVal(partitionValues, field.key()) != null) {
                finest = field;
                finestRank = rank;
            }
        }
        return finest;
    }

    private static int grainRank(Transform transform) {
        return switch (transform) {
            case YEAR -> 0;
            case MONTH -> 1;
            case DAY -> 2;
            case HOUR -> 3;
            case MINUTE -> 4;
            case IDENTITY -> -1;
        };
    }

    @Nullable
    private static Field finestTemporalBind(List<Field> binds) {
        Field finest = null;
        int finestRank = -1;
        for (Field field : binds) {
            int rank = grainRank(field.transform());
            if (rank > finestRank) {
                finest = field;
                finestRank = rank;
            }
        }
        return finest;
    }

    @Nullable
    private static InstantRange coveringRange(SourceBounds bounds) {
        if (bounds.points() != null) {
            if (bounds.points().isEmpty()) {
                return InstantRange.EMPTY;
            }
            long min = Long.MAX_VALUE;
            long max = Long.MIN_VALUE;
            for (Long point : bounds.points()) {
                min = Math.min(min, point);
                max = Math.max(max, point);
            }
            return new InstantRange(min, increment(max));
        }
        if (bounds.disjuncts().isEmpty() == false) {
            boolean usable = false;
            for (InstantRange disjunct : bounds.disjuncts()) {
                InstantRange clipped = disjunct.intersect(bounds.range());
                if (clipped.isEmpty()) {
                    continue;
                }
                if (clipped.startInclusiveMillis() == null && clipped.endExclusiveMillis() == null) {
                    return null;
                }
                usable = true;
            }
            return usable ? InstantRange.ALL : InstantRange.EMPTY;
        }
        InstantRange range = bounds.range();
        if (range.startInclusiveMillis() == null && range.endExclusiveMillis() == null) {
            return null;
        }
        return range;
    }

    private static long grainFloor(long millis, Transform grain) {
        ZonedDateTime z = Instant.ofEpochMilli(millis).atZone(ZoneOffset.UTC);
        return switch (grain) {
            case YEAR -> LocalDate.of(z.getYear(), 1, 1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
            case MONTH -> LocalDate.of(z.getYear(), z.getMonthValue(), 1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
            case DAY -> z.toLocalDate().atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
            case HOUR -> z.withMinute(0).withSecond(0).withNano(0).toInstant().toEpochMilli();
            case MINUTE -> z.withSecond(0).withNano(0).toInstant().toEpochMilli();
            case IDENTITY -> millis;
        };
    }

    private static long grainCeil(long millis, Transform grain) {
        long floor = grainFloor(millis, grain);
        if (floor == millis) {
            return millis;
        }
        ZonedDateTime z = Instant.ofEpochMilli(floor).atZone(ZoneOffset.UTC);
        return switch (grain) {
            case YEAR -> z.plusYears(1).toInstant().toEpochMilli();
            case MONTH -> z.plusMonths(1).toInstant().toEpochMilli();
            case DAY -> z.plusDays(1).toInstant().toEpochMilli();
            case HOUR -> z.plusHours(1).toInstant().toEpochMilli();
            case MINUTE -> z.plusMinutes(1).toInstant().toEpochMilli();
            case IDENTITY -> millis;
        };
    }

    private static void appendLengthPrefixed(StringBuilder sb, String value) {
        sb.append(value.length()).append(':').append(value);
    }

    private record SpecFolderRangePredicate(PartitionSpec spec, List<PartitionFilterHint> hints, List<String> bindKeys, String identity)
        implements
            FolderRangePredicate {
        @Override
        public boolean mayContain(Map<String, String> boundKeyValues) {
            if (boundKeyValues == null || boundKeyValues.isEmpty()) {
                return true;
            }
            return spec.overlaps(new LinkedHashMap<>(boundKeyValues), hints);
        }

        @Override
        public String identity() {
            return identity;
        }

        @Override
        public List<String> bindKeys() {
            return bindKeys;
        }
    }

    private static boolean hasHintOn(List<PartitionFilterHint> hints, String column) {
        for (PartitionFilterHint hint : hints) {
            if (hint.columnName().equals(column)) {
                return true;
            }
        }
        return false;
    }

    private SourceBounds sourceBounds(List<PartitionFilterHint> hints, String column, Unit unit) {
        InstantRange range = InstantRange.ALL;
        Set<Long> equalsPoints = null;
        Set<Long> inPoints = null;
        List<InstantRange> disjuncts = new ArrayList<>();
        for (PartitionFilterHint hint : hints) {
            if (hint.columnName().equals(column) == false) {
                continue;
            }
            switch (hint.operator()) {
                case EQUALS -> {
                    Long millis = toUtcMillisForProjection(hint.values().get(0), unit);
                    if (millis != null) {
                        equalsPoints = intersectPoint(equalsPoints, millis);
                    }
                }
                case IN -> {
                    // A value that does not convert can still match rows, so it leaves the whole IN unrestricted, as it
                    // does for EQUALS. Keeping only the values that convert would drop that value's folders.
                    Set<Long> next = new LinkedHashSet<>();
                    boolean allConverted = true;
                    for (Object value : hint.values()) {
                        Long millis = toUtcMillisForProjection(value, unit);
                        if (millis == null) {
                            allConverted = false;
                            break;
                        }
                        next.add(millis);
                    }
                    if (allConverted && next.isEmpty() == false) {
                        inPoints = intersectSets(inPoints, next);
                    }
                }
                case GREATER_THAN -> {
                    Long millis = exclusiveLowerStartMillis(hint.values().get(0), unit);
                    if (millis != null) {
                        range = range.intersect(new InstantRange(millis, null));
                    }
                }
                case GREATER_THAN_OR_EQUAL -> {
                    Long millis = toUtcMillisForProjection(hint.values().get(0), unit);
                    if (millis != null) {
                        range = range.intersect(new InstantRange(millis, null));
                    }
                }
                case LESS_THAN -> {
                    Long millis = exclusiveUpperEndMillis(hint.values().get(0), unit);
                    if (millis != null) {
                        range = range.intersect(new InstantRange(null, millis));
                    }
                }
                case LESS_THAN_OR_EQUAL -> {
                    Long millis = toUtcMillisForProjection(hint.values().get(0), unit);
                    if (millis != null) {
                        range = range.intersect(new InstantRange(null, increment(millis)));
                    }
                }
                case NOT_EQUALS, LIKE -> {
                    // A single excluded instant cannot drop a folder. LIKE is a file-name pattern, not a time bound.
                }
                case RANGE -> {
                    List<InstantRange> converted = convertBoundRanges(hint.values(), unit);
                    if (converted != null) {
                        if (disjuncts.isEmpty()) {
                            disjuncts.addAll(converted);
                        } else {
                            List<InstantRange> intersected = intersectDisjuncts(disjuncts, converted);
                            disjuncts.clear();
                            disjuncts.addAll(intersected.isEmpty() ? List.of(InstantRange.EMPTY) : intersected);
                        }
                    }
                }
            }
        }
        return widen(new SourceBounds(range, combinePoints(equalsPoints, inPoints, range), List.copyOf(disjuncts)), column);
    }

    /**
     * Every {@link BoundRange} converted, or {@code null} when any value is not a range or does not
     * convert. Dropping only the values that convert would hide a branch that still matches rows.
     * Overlapping clips are merged so later pairwise AND cannot grow the list exponentially.
     */
    @Nullable
    private static List<InstantRange> convertBoundRanges(List<Object> values, Unit unit) {
        List<InstantRange> converted = new ArrayList<>(values.size());
        for (Object value : values) {
            if (value instanceof BoundRange boundRange) {
                InstantRange instantRange = toInstantRange(boundRange, unit);
                if (instantRange == null) {
                    return null;
                }
                converted.add(instantRange);
            } else {
                return null;
            }
        }
        if (converted.isEmpty()) {
            return null;
        }
        List<InstantRange> merged = mergeOverlapping(converted);
        return merged.isEmpty() ? List.of(InstantRange.EMPTY) : merged;
    }

    /**
     * AND of two ORs. Both inputs are sorted and non-overlapping ({@link #mergeOverlapping}
     * on each RANGE hint), so a two-pointer sweep emits the same normalized clips without
     * an all-pairs scan or a second merge. Unioning would keep folders each conjunct already
     * excludes and can trip {@code max_discovered_files}.
     */
    private static List<InstantRange> intersectDisjuncts(List<InstantRange> left, List<InstantRange> right) {
        List<InstantRange> out = new ArrayList<>();
        int i = 0;
        int j = 0;
        while (i < left.size() && j < right.size()) {
            InstantRange a = left.get(i);
            InstantRange b = right.get(j);
            InstantRange clipped = a.intersect(b);
            if (clipped.isEmpty() == false) {
                out.add(clipped);
            }
            if (endKey(a) <= endKey(b)) {
                i++;
            } else {
                j++;
            }
        }
        return out;
    }

    private static long endKey(InstantRange range) {
        return range.endExclusiveMillis() != null ? range.endExclusiveMillis() : Long.MAX_VALUE;
    }

    /**
     * Collapse overlapping or abutting half-open intervals. Pairwise AND of two unions is
     * quadratic; without this, overlapping windows in each OR grow the list exponentially.
     */
    private static List<InstantRange> mergeOverlapping(List<InstantRange> ranges) {
        List<InstantRange> live = new ArrayList<>(ranges.size());
        for (InstantRange range : ranges) {
            if (range.isEmpty() == false) {
                live.add(range);
            }
        }
        if (live.size() <= 1) {
            return live;
        }
        live.sort(INSTANT_RANGE_ORDER);
        List<InstantRange> merged = new ArrayList<>(live.size());
        InstantRange current = live.get(0);
        for (int i = 1; i < live.size(); i++) {
            InstantRange next = live.get(i);
            if (overlapsOrAbuts(current, next)) {
                current = current.union(next);
            } else {
                merged.add(current);
                current = next;
            }
        }
        merged.add(current);
        return merged;
    }

    private static boolean overlapsOrAbuts(InstantRange a, InstantRange b) {
        long a0 = a.startInclusiveMillis() != null ? a.startInclusiveMillis() : Long.MIN_VALUE;
        long a1 = a.endExclusiveMillis() != null ? a.endExclusiveMillis() : Long.MAX_VALUE;
        long b0 = b.startInclusiveMillis() != null ? b.startInclusiveMillis() : Long.MIN_VALUE;
        long b1 = b.endExclusiveMillis() != null ? b.endExclusiveMillis() : Long.MAX_VALUE;
        return (a0 < b1 && b0 < a1) || a1 == b0 || b1 == a0;
    }

    @Nullable
    private static InstantRange toInstantRange(BoundRange range, Unit unit) {
        Long start = null;
        if (range.lower() != null) {
            start = range.includeLower() ? toUtcMillisForProjection(range.lower(), unit) : exclusiveLowerStartMillis(range.lower(), unit);
            if (start == null) {
                return null;
            }
        }
        Long end = null;
        if (range.upper() != null) {
            if (range.includeUpper()) {
                Long millis = toUtcMillisForProjection(range.upper(), unit);
                if (millis == null) {
                    return null;
                }
                end = increment(millis);
            } else {
                end = exclusiveUpperEndMillis(range.upper(), unit);
                if (end == null) {
                    return null;
                }
            }
        }
        return new InstantRange(start, end);
    }

    /**
     * Widen the projected source range by this column's lag/lead after unit conversion and the 1971–2100
     * clamp. Folder intervals stay unwidened; listing, glob rewrite, and the walk inherit the extra folders.
     * Overflow on either side is unbounded (keep the folder / no listing IN).
     */
    private SourceBounds widen(SourceBounds bounds, String column) {
        Window window = windows.get(column);
        if (window == null || window.isZero()) {
            return bounds;
        }
        long lag = window.lag().millis();
        long lead = window.lead().millis();
        if (bounds.points() != null) {
            if (bounds.points().isEmpty()) {
                return bounds;
            }
            InstantRange union = InstantRange.EMPTY;
            for (Long point : bounds.points()) {
                union = union.union(widenRange(new InstantRange(point, increment(point)), lead, lag));
            }
            return new SourceBounds(union, null, List.of());
        }
        if (bounds.disjuncts().isEmpty() == false) {
            List<InstantRange> widened = new ArrayList<>(bounds.disjuncts().size());
            for (InstantRange disjunct : bounds.disjuncts()) {
                InstantRange clipped = disjunct.intersect(bounds.range());
                if (clipped.isEmpty()) {
                    continue;
                }
                widened.add(widenRange(clipped, lead, lag));
            }
            if (widened.isEmpty()) {
                return new SourceBounds(InstantRange.EMPTY, null, List.of());
            }
            return new SourceBounds(InstantRange.ALL, null, List.copyOf(widened));
        }
        return new SourceBounds(widenRange(bounds.range(), lead, lag), null, List.of());
    }

    private static InstantRange widenRange(InstantRange range, long leadMillis, long lagMillis) {
        if (range.isEmpty()) {
            return range;
        }
        Long lo = range.startInclusiveMillis();
        Long hi = range.endExclusiveMillis();
        if (lo != null && leadMillis != 0) {
            try {
                lo = Math.subtractExact(lo, leadMillis);
            } catch (ArithmeticException overflow) {
                lo = null;
            }
        }
        if (hi != null && lagMillis != 0) {
            try {
                hi = Math.addExact(hi, lagMillis);
            } catch (ArithmeticException overflow) {
                hi = null;
            }
        }
        return new InstantRange(lo, hi);
    }

    @Nullable
    private static Set<Long> intersectPoint(@Nullable Set<Long> existing, long point) {
        if (existing == null) {
            return Set.of(point);
        }
        return existing.contains(point) ? existing : Set.of();
    }

    @Nullable
    private static Set<Long> intersectSets(@Nullable Set<Long> existing, Set<Long> next) {
        if (existing == null) {
            return next;
        }
        Set<Long> kept = new LinkedHashSet<>(existing);
        kept.retainAll(next);
        return kept;
    }

    @Nullable
    private static Set<Long> combinePoints(@Nullable Set<Long> equalsPoints, @Nullable Set<Long> inPoints, InstantRange range) {
        Set<Long> points = null;
        if (equalsPoints != null && inPoints != null) {
            points = new LinkedHashSet<>(equalsPoints);
            points.retainAll(inPoints);
        } else if (equalsPoints != null) {
            points = equalsPoints;
        } else if (inPoints != null) {
            points = inPoints;
        }
        if (points == null) {
            return null;
        }
        Set<Long> filtered = new LinkedHashSet<>();
        for (Long point : points) {
            if (range.overlapsFolder(point, increment(point))) {
                filtered.add(point);
            }
        }
        return filtered;
    }

    private static List<Integer> overlappingYears(SourceBounds bounds) {
        if (bounds.disjuncts().isEmpty() == false) {
            LinkedHashSet<Integer> years = new LinkedHashSet<>();
            for (InstantRange disjunct : bounds.disjuncts()) {
                InstantRange clipped = disjunct.intersect(bounds.range());
                if (clipped.isEmpty()) {
                    continue;
                }
                List<Integer> next = overlappingYears(new SourceBounds(clipped, null, List.of()));
                if (next.isEmpty()) {
                    return List.of();
                }
                years.addAll(next);
            }
            return years.size() > (WRONG_UNIT_YEAR_MAX - WRONG_UNIT_YEAR_MIN + 1) ? List.of() : List.copyOf(years);
        }
        if (bounds.points != null) {
            if (bounds.points.isEmpty()) {
                return List.of();
            }
            Set<Integer> years = new LinkedHashSet<>();
            for (Long point : bounds.points) {
                years.add(utcYear(point));
            }
            return List.copyOf(years);
        }
        if (bounds.range.isBounded() == false) {
            return List.of();
        }
        int startYear = utcYear(bounds.range.startInclusiveMillis);
        int endYear = utcYear(bounds.range.endExclusiveMillis - 1);
        int span = endYear - startYear + 1;
        if (span <= 0 || span > (WRONG_UNIT_YEAR_MAX - WRONG_UNIT_YEAR_MIN + 1)) {
            return List.of();
        }
        List<Integer> years = new ArrayList<>(span);
        for (int year = startYear; year <= endYear; year++) {
            years.add(year);
        }
        return years;
    }

    /**
     * Unique calendar parts of {@code bounds} for one grain. Empty when the
     * range is unbounded, the part set is complete (every month/day/hour/minute), or
     * larger than {@link #LISTING_IN_CAP}. Completeness skips an IN that would
     * not narrow (a 3-day window hits all 24 hours).
     */
    private static List<Integer> overlappingParts(SourceBounds bounds, ChronoField field, ChronoUnit step, int completeSize) {
        if (bounds.disjuncts().isEmpty() == false) {
            LinkedHashSet<Integer> parts = new LinkedHashSet<>();
            for (InstantRange disjunct : bounds.disjuncts()) {
                InstantRange clipped = disjunct.intersect(bounds.range());
                if (clipped.isEmpty()) {
                    continue;
                }
                List<Integer> next = overlappingParts(new SourceBounds(clipped, null, List.of()), field, step, completeSize);
                if (next.isEmpty()) {
                    return List.of();
                }
                parts.addAll(next);
                if (parts.size() >= completeSize) {
                    return List.of();
                }
            }
            return parts.size() > LISTING_IN_CAP ? List.of() : List.copyOf(parts);
        }
        if (bounds.points != null) {
            if (bounds.points.isEmpty()) {
                return List.of();
            }
            LinkedHashSet<Integer> parts = new LinkedHashSet<>();
            for (Long point : bounds.points) {
                parts.add(utcField(point, field));
                if (parts.size() >= completeSize) {
                    return List.of();
                }
            }
            return parts.size() > LISTING_IN_CAP ? List.of() : List.copyOf(parts);
        }
        if (bounds.range.isBounded() == false) {
            return List.of();
        }
        long startMillis = bounds.range.startInclusiveMillis;
        long lastMillis = bounds.range.endExclusiveMillis - 1;
        if (lastMillis < startMillis) {
            return List.of();
        }
        ZonedDateTime start = Instant.ofEpochMilli(startMillis).atZone(ZoneOffset.UTC);
        ZonedDateTime last = Instant.ofEpochMilli(lastMillis).atZone(ZoneOffset.UTC);
        ZonedDateTime cursor = truncateToStep(start, step);
        ZonedDateTime end = truncateToStep(last, step);
        LinkedHashSet<Integer> parts = new LinkedHashSet<>();
        while (cursor.compareTo(end) <= 0) {
            parts.add(cursor.get(field));
            if (parts.size() >= completeSize) {
                return List.of();
            }
            ZonedDateTime next = cursor.plus(1, step);
            if (next.compareTo(cursor) <= 0) {
                break;
            }
            cursor = next;
        }
        if (parts.isEmpty() || parts.size() > LISTING_IN_CAP) {
            return List.of();
        }
        return List.copyOf(parts);
    }

    private static ZonedDateTime truncateToStep(ZonedDateTime time, ChronoUnit step) {
        LocalDate date = time.toLocalDate();
        return switch (step) {
            case MINUTES -> time.withSecond(0).withNano(0);
            case HOURS -> time.withMinute(0).withSecond(0).withNano(0);
            case DAYS -> date.atStartOfDay(time.getZone());
            case MONTHS -> date.withDayOfMonth(1).atStartOfDay(time.getZone());
            default -> throw new AssertionError("unexpected listing grain step [" + step + "]");
        };
    }

    private static int utcField(long millis, ChronoField field) {
        return Instant.ofEpochMilli(millis).atZone(ZoneOffset.UTC).get(field);
    }

    @Nullable
    private static long[] folderInterval(List<Field> binds, Map<String, Object> partitionValues, Transform grain) {
        Integer year = keyOf(binds, partitionValues, Transform.YEAR);
        Integer month = keyOf(binds, partitionValues, Transform.MONTH);
        Integer day = keyOf(binds, partitionValues, Transform.DAY);
        Integer hour = keyOf(binds, partitionValues, Transform.HOUR);
        Integer minute = keyOf(binds, partitionValues, Transform.MINUTE);
        try {
            return switch (grain) {
                case YEAR -> {
                    if (year == null) {
                        yield null;
                    }
                    Instant start = LocalDate.of(year, 1, 1).atStartOfDay().toInstant(ZoneOffset.UTC);
                    Instant end = LocalDate.of(year, 1, 1).plusYears(1).atStartOfDay().toInstant(ZoneOffset.UTC);
                    yield new long[] { start.toEpochMilli(), end.toEpochMilli() };
                }
                case MONTH -> {
                    if (year == null || month == null) {
                        yield null;
                    }
                    YearMonth ym = YearMonth.of(year, month);
                    yield new long[] {
                        ym.atDay(1).atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli(),
                        ym.plusMonths(1).atDay(1).atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli() };
                }
                case DAY -> {
                    if (year == null || month == null || day == null) {
                        yield null;
                    }
                    LocalDate date = LocalDate.of(year, month, day);
                    yield new long[] {
                        date.atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli(),
                        date.plusDays(1).atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli() };
                }
                case HOUR -> {
                    if (year == null || month == null || day == null || hour == null) {
                        yield null;
                    }
                    LocalDateTime hourStart = LocalDateTime.of(year, month, day, hour, 0);
                    yield new long[] {
                        hourStart.toInstant(ZoneOffset.UTC).toEpochMilli(),
                        hourStart.plusHours(1).toInstant(ZoneOffset.UTC).toEpochMilli() };
                }
                case MINUTE -> {
                    if (year == null || month == null || day == null || hour == null || minute == null) {
                        yield null;
                    }
                    LocalDateTime minuteStart = LocalDateTime.of(year, month, day, hour, minute);
                    yield new long[] {
                        minuteStart.toInstant(ZoneOffset.UTC).toEpochMilli(),
                        minuteStart.plusMinutes(1).toInstant(ZoneOffset.UTC).toEpochMilli() };
                }
                case IDENTITY -> null;
            };
        } catch (RuntimeException e) {
            return null;
        }
    }

    @Nullable
    private static Integer keyOf(List<Field> binds, Map<String, Object> partitionValues, Transform transform) {
        for (Field field : binds) {
            if (field.transform() == transform) {
                Integer value = intVal(partitionValues, field.key());
                if (value != null) {
                    return value;
                }
            }
        }
        return intVal(partitionValues, transform.token());
    }

    @Nullable
    static Integer intVal(Map<String, Object> values, String key) {
        Object raw = values.get(key);
        if (raw == null) {
            return null;
        }
        if (raw instanceof Number n) {
            return n.intValue();
        }
        try {
            return Integer.valueOf(BytesRefs.toString(raw));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    @Nullable
    static Long toUtcMillis(Object raw, Unit unit) {
        if (raw == null) {
            return null;
        }
        Object value = raw instanceof BytesRef br ? BytesRefs.toString(br) : raw;
        if (value instanceof TemporalAccessor accessor) {
            return temporalToMillis(accessor);
        }
        if (value instanceof Number n) {
            return applyUnit(n.longValue(), unit);
        }
        if (value instanceof String s) {
            Long parsed = parseDateString(s);
            if (parsed != null) {
                return parsed;
            }
            try {
                return applyUnit(Long.parseLong(s), unit);
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    /**
     * Same conversion as {@link #toUtcMillis}, but a numeric bound whose
     * calendar year falls outside 1971–2100 is dropped so a wrong unit cannot
     * empty the scan. Datetime literals are unchanged (archives can be real).
     */
    @Nullable
    static Long toUtcMillisForProjection(Object raw, Unit unit) {
        Long millis = toUtcMillis(raw, unit);
        if (millis == null || isNumericLiteral(raw) == false) {
            return millis;
        }
        int year = utcYear(millis);
        if (year < WRONG_UNIT_YEAR_MIN || year > WRONG_UNIT_YEAR_MAX) {
            return null;
        }
        return millis;
    }

    @Nullable
    private static Long temporalToMillis(TemporalAccessor accessor) {
        return switch (accessor) {
            case Instant instant -> instant.toEpochMilli();
            case ZonedDateTime zdt -> zdt.toInstant().toEpochMilli();
            case OffsetDateTime odt -> odt.toInstant().toEpochMilli();
            case LocalDateTime ldt -> ldt.toInstant(ZoneOffset.UTC).toEpochMilli();
            case LocalDate date -> date.atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli();
            default -> accessor.isSupported(ChronoField.INSTANT_SECONDS) ? Instant.from(accessor).toEpochMilli() : null;
        };
    }

    @Nullable
    private static Long parseDateString(String s) {
        try {
            return Instant.parse(s).toEpochMilli();
        } catch (DateTimeParseException ignored) {
            // try offset / local forms below
        }
        try {
            return OffsetDateTime.parse(s).toInstant().toEpochMilli();
        } catch (DateTimeParseException ignored) {
            // try local date-time below
        }
        try {
            return LocalDateTime.parse(s).toInstant(ZoneOffset.UTC).toEpochMilli();
        } catch (DateTimeParseException ignored) {
            // try date-only below
        }
        try {
            return LocalDate.parse(s).atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli();
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    @Nullable
    private static Long applyUnit(long numeric, Unit unit) {
        try {
            return switch (unit) {
                case EPOCH_SECOND -> Math.multiplyExact(numeric, 1000L);
                case EPOCH_MILLIS -> numeric;
            };
        } catch (ArithmeticException e) {
            return null;
        }
    }

    private static boolean isNumericLiteral(Object raw) {
        Object value = raw instanceof BytesRef br ? BytesRefs.toString(br) : raw;
        if (value instanceof Number) {
            return true;
        }
        if (value instanceof String s) {
            if (parseDateString(s) != null) {
                return false;
            }
            try {
                Long.parseLong(s);
                return true;
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return false;
    }

    static int utcYear(long millis) {
        return Instant.ofEpochMilli(millis).atZone(ZoneOffset.UTC).get(ChronoField.YEAR);
    }

    /**
     * Exclusive {@code >} as an inclusive start. Numeric epoch bounds are millisecond
     * (or coarser) already, so start at the next millisecond: {@code ts >} the last
     * millis of hour 21 must drop that hour. Instant and quoted bounds keep the
     * containing millisecond so DATE_NANOS rows after an exact-ms Instant still match.
     */
    @Nullable
    private static Long exclusiveLowerStartMillis(Object raw, Unit unit) {
        Long millis = toUtcMillisForProjection(raw, unit);
        if (millis == null) {
            return null;
        }
        return isNumericLiteral(raw) ? increment(millis) : millis;
    }

    /**
     * Exclusive {@code <} as an exclusive end. Sub-milli DATE_NANOS widens to the
     * containing millisecond so the boundary folder is kept.
     */
    @Nullable
    private static Long exclusiveUpperEndMillis(Object raw, Unit unit) {
        Long millis = toUtcMillisForProjection(raw, unit);
        if (millis == null) {
            return null;
        }
        return hasSubMilliNanos(raw) ? increment(millis) : millis;
    }

    private static boolean hasSubMilliNanos(Object raw) {
        Instant instant = instantOf(raw);
        return instant != null && instant.getNano() % 1_000_000 != 0;
    }

    @Nullable
    private static Instant instantOf(Object raw) {
        return switch (raw) {
            case Instant instant -> instant;
            case OffsetDateTime odt -> odt.toInstant();
            case ZonedDateTime zdt -> zdt.toInstant();
            case String s -> parseInstant(s);
            case BytesRef bytesRef -> parseInstant(bytesRef.utf8ToString());
            case null, default -> null;
        };
    }

    @Nullable
    private static Instant parseInstant(String text) {
        try {
            return Instant.parse(text);
        } catch (DateTimeParseException ignored) {
            // try offset / local forms below
        }
        try {
            return OffsetDateTime.parse(text).toInstant();
        } catch (DateTimeParseException ignored) {
            // try local date-time below
        }
        try {
            return LocalDateTime.parse(text).toInstant(ZoneOffset.UTC);
        } catch (DateTimeParseException ignored) {
            // try date-only below
        }
        try {
            return LocalDate.parse(text).atStartOfDay().toInstant(ZoneOffset.UTC);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static long increment(long millis) {
        return millis == Long.MAX_VALUE ? millis : millis + 1;
    }

    private record SourceBounds(InstantRange range, @Nullable Set<Long> points, List<InstantRange> disjuncts) {
        boolean overlaps(long folderStart, long folderEnd) {
            if (points != null) {
                if (points.isEmpty()) {
                    return false;
                }
                for (Long point : points) {
                    if (point >= folderStart && point < folderEnd) {
                        return true;
                    }
                }
                return false;
            }
            if (disjuncts.isEmpty() == false) {
                for (InstantRange disjunct : disjuncts) {
                    if (disjunct.intersect(range).overlapsFolder(folderStart, folderEnd)) {
                        return true;
                    }
                }
                return false;
            }
            return range.overlapsFolder(folderStart, folderEnd);
        }
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof PartitionSpec other && fields.equals(other.fields) && windows.equals(other.windows);
    }

    @Override
    public int hashCode() {
        return Objects.hash(fields, windows);
    }

    @Override
    public String toString() {
        return "PartitionSpec" + fields + windows;
    }
}
