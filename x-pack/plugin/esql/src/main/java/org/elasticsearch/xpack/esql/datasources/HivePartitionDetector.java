/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Detects Hive-style partition columns from file paths (e.g., {@code /year=2024/month=06/file.parquet}).
 * Parses key=value segments, validates consistency across all files, and infers types
 * using Spark-style rules extended for ES|QL: try Integer, Long, Unsigned Long, Double, Boolean,
 * fallback to keyword.
 */
public final class HivePartitionDetector implements PartitionDetector {

    public static final HivePartitionDetector INSTANCE = new HivePartitionDetector();

    /**
     * Sentinel directory name written by Hive for rows whose partition column is
     * NULL. When this token appears as a Hive-style key=value segment value, it must be surfaced as SQL
     * NULL rather than the literal string, otherwise {@code WHERE col IS NULL} silently misses rows and
     * {@code STATS BY col} buckets them under a phantom string key.
     */
    public static final String HIVE_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__";

    /**
     * Prefix applied to a partition column whose name collides with a dedicated metadata name.
     * Standard metadata ({@code _id}, {@code _index}, ...), the {@code _file.*} family, and
     * reader-synthesized channel names are reserved: a layout author cannot claim them, or
     * {@code METADATA _index} would silently return the partition value instead of its
     * spec-defined meaning (the dataset name). A directory like {@code /_index=foo/} surfaces as
     * {@code _partition._index} — the spec name keeps its meaning, the layout's value stays
     * queryable, and a notice on the caller's warning sink discloses each rename. Shared by every detector;
     * see {@link ReservedPartitionNames}.
     */
    public static final String RESERVED_RENAME_PREFIX = ReservedPartitionNames.RESERVED_RENAME_PREFIX;

    /** Column name to the type the dataset declares for it; a column absent from here is inferred. */
    private final Map<String, DataType> declaredTypes;

    HivePartitionDetector() {
        this(Map.of());
    }

    private HivePartitionDetector(Map<String, DataType> declaredTypes) {
        this.declaredTypes = declaredTypes;
    }

    /** A detector that types the {@code declaredTypes} columns as declared rather than by inference. */
    public static HivePartitionDetector of(Map<String, DataType> declaredTypes) {
        return declaredTypes.isEmpty() ? INSTANCE : new HivePartitionDetector(declaredTypes);
    }

    @Override
    public String name() {
        return "hive";
    }

    @Override
    public PartitionMetadata detect(List<StorageEntry> files, Consumer<String> warningSink) {
        Objects.requireNonNull(warningSink, "warningSink: a null sink would fall back to HeaderWarning off the request thread");
        if (files == null || files.isEmpty()) {
            return PartitionMetadata.EMPTY;
        }

        // One scratch map, cleared per file. Values are recorded on that same pass, indexed by the first
        // file's keys. Columns that do not survive reconciliation are dropped. The map is not retained.
        LinkedHashMap<String, String> scratch = new LinkedHashMap<>();
        ParsedColumns parsed = parseColumns(files, scratch);
        if (parsed == null) {
            return PartitionMetadata.EMPTY;
        }

        Map<String, String> surfacedNames = surfacedNames(parsed.keys(), warningSink);
        if (surfacedNames == null) {
            return PartitionMetadata.EMPTY;
        }

        // surfacedNames iterates in parsed.keys() order, which is the order of parsed.values().
        return typed(List.copyOf(surfacedNames.values()), parsed.values(), files.size(), declaredTypes, warningSink);
    }

    /**
     * Types each raw column, as declared or else by inference, and casts its values. The one typing pass of the
     * hive and template detectors. A value its column's declared type cannot hold reads null, with one notice per
     * column: the declaration is the user's, so the value is what is wrong, where an inferred type always fits.
     */
    static PartitionMetadata typed(
        List<String> names,
        String[][] rawValues,
        int fileCount,
        Map<String, DataType> declaredTypes,
        Consumer<String> warningSink
    ) {
        int cols = names.size();
        LinkedHashMap<String, DataType> partitionColumns = Maps.newLinkedHashMapWithExpectedSize(cols);
        Object[][] valuesByColumn = new Object[cols][];
        // One interner for this detect pass so sibling files share Integer/Long/keyword instances.
        CastInterner interner = new CastInterner();
        for (int c = 0; c < cols; c++) {
            String name = names.get(c);
            String[] rawColumn = rawValues[c];
            DataType declared = declaredTypes.get(name);
            DataType type = declared != null ? declared : inferType(Arrays.asList(rawColumn));
            partitionColumns.put(name, type);
            Object[] column = new Object[fileCount];
            String unfit = null;
            for (int i = 0; i < fileCount; i++) {
                try {
                    column[i] = castValue(rawColumn[i], type, interner);
                } catch (RuntimeException e) {
                    if (declared == null) {
                        throw e;
                    }
                    unfit = unfit == null ? rawColumn[i] : unfit;
                }
            }
            if (unfit != null) {
                warningSink.accept(
                    "partition column ["
                        + name
                        + "] is declared ["
                        + type.typeName()
                        + "] in ["
                        + PartitionConfig.CONFIG_PARTITION_TYPES
                        + "] but folder values such as ["
                        + unfit
                        + "] do not fit it; they read as null"
                );
            }
            valuesByColumn[c] = column;
        }
        return PartitionMetadata.columnar(partitionColumns, valuesByColumn, fileCount);
    }

    /**
     * Maps each detected partition key to the name it surfaces under. Non-reserved keys map to
     * themselves; keys colliding with a dedicated metadata name (see {@link #RESERVED_RENAME_PREFIX})
     * map to the prefixed form, with one notice on {@code warningSink} per rename. Returns
     * {@code null} — caller bails to {@link PartitionMetadata#EMPTY}, the detector's established
     * shape for unusable layouts — if a rename target collides with another detected key. That
     * branch is defensive: {@link #segmentKey} rejects a dotted key, so no parsed key
     * can currently equal a {@code _partition.}-prefixed name; the guard keeps the invariant
     * explicit should the segment grammar ever relax.
     */
    private static Map<String, String> surfacedNames(List<String> referenceKeys, Consumer<String> warningSink) {
        Map<String, String> surfaced = Maps.newLinkedHashMapWithExpectedSize(referenceKeys.size());
        List<String> renamed = new ArrayList<>(0);
        for (String key : referenceKeys) {
            String surface = ReservedPartitionNames.surface(key);
            if (surface.equals(key) == false) {
                if (referenceKeys.contains(surface)) {
                    return null;
                }
                renamed.add(key);
            }
            surfaced.put(key, surface);
        }
        ReservedPartitionNames.warnRenamed(renamed, warningSink);
        return surfaced;
    }

    /**
     * Non-empty directory segments of a path string, object name dropped. Empty pieces from {@code //} are
     * skipped, then the last remaining segment — the object name — is dropped. A trailing slash does not put
     * that name back: {@code /data/year=2024/file.parquet/} and {@code /data/year=2024/file.parquet} both yield
     * {@code data}, {@code year=2024}. Hive detection and {@code hivePartitionValue} share this cut so a file
     * named {@code a=b.parquet} or {@code month=15} is not read as a partition folder.
     * {@link TemplatePartitionDetector#directorySegments} delegates here.
     */
    public static List<String> directorySegments(String path) {
        if (path == null || path.isEmpty()) {
            return List.of();
        }
        List<String> nonEmpty = new ArrayList<>();
        for (String segment : path.split("/")) {
            if (segment.isEmpty() == false) {
                nonEmpty.add(segment);
            }
        }
        if (nonEmpty.isEmpty()) {
            return List.of();
        }
        nonEmpty.remove(nonEmpty.size() - 1);
        return nonEmpty;
    }

    /**
     * Kept partition keys in first-file order, with one value column per key, or {@code null} when a file
     * binds nothing or the key sets cannot be reconciled. A trailing {@code =} binds {@code ""}, so a base64
     * directory ({@code dXNlcjE=}) is its own column and the key sets disagree. Those empty keys are dropped
     * when they are missing from some file; an empty key present on every file stays. A non-empty key missing
     * from some file still voids the detection. Values are filled on this pass. A column recorded for a key
     * that is later dropped is discarded. {@code scratch} is cleared per file and is not retained.
     */
    @Nullable
    private static ParsedColumns parseColumns(List<StorageEntry> files, LinkedHashMap<String, String> scratch) {
        int fileCount = files.size();
        fillPartitions(files.get(0).path(), scratch);
        if (scratch.isEmpty()) {
            return null;
        }
        String[] firstKeys = scratch.keySet().toArray(String[]::new);
        String[][] recorded = new String[firstKeys.length][fileCount];
        copyScratch(scratch, firstKeys, recorded, 0);
        LinkedHashSet<String> reference = new LinkedHashSet<>(scratch.keySet());
        HashSet<String> shared = new HashSet<>(scratch.keySet());
        HashSet<String> nonEmpty = new HashSet<>();
        collectNonEmpty(scratch, nonEmpty);
        for (int i = 1; i < fileCount; i++) {
            fillPartitions(files.get(i).path(), scratch);
            if (scratch.isEmpty()) {
                return null;
            }
            // Compared to the first file's keys, not the shrinking intersection: a later file that still
            // carries every original key cannot remove anything the intersection still holds.
            if (reference.equals(scratch.keySet()) == false) {
                shared.retainAll(scratch.keySet());
            }
            collectNonEmpty(scratch, nonEmpty);
            copyScratch(scratch, firstKeys, recorded, i);
        }
        if (shared.isEmpty()) {
            return null;
        }
        for (String key : nonEmpty) {
            if (shared.contains(key) == false) {
                return null;
            }
        }
        reference.retainAll(shared);
        if (reference.size() == firstKeys.length) {
            return new ParsedColumns(List.of(firstKeys), recorded);
        }
        String[] keptKeys = reference.toArray(String[]::new);
        String[][] keptValues = new String[keptKeys.length][];
        for (int k = 0; k < keptKeys.length; k++) {
            keptValues[k] = recorded[indexOf(firstKeys, keptKeys[k])];
        }
        return new ParsedColumns(List.of(keptKeys), keptValues);
    }

    private static void copyScratch(Map<String, String> scratch, String[] keys, String[][] recorded, int file) {
        for (int c = 0; c < keys.length; c++) {
            recorded[c][file] = scratch.get(keys[c]);
        }
    }

    private static int indexOf(String[] keys, String key) {
        for (int i = 0; i < keys.length; i++) {
            if (keys[i].equals(key)) {
                return i;
            }
        }
        throw new IllegalStateException("kept partition key [" + key + "] missing from the first file");
    }

    /** Keys that survived reconciliation, in first-file order, and the raw string column for each. */
    private record ParsedColumns(List<String> keys, String[][] values) {}

    /** Records keys whose value is not {@code ""} — those survive empty-token stripping. */
    private static void collectNonEmpty(Map<String, String> scratch, Set<String> nonEmpty) {
        for (Map.Entry<String, String> e : scratch.entrySet()) {
            // Null (the Hive default-partition sentinel) is not an empty token, so it is not dropped.
            if ("".equals(e.getValue()) == false) {
                nonEmpty.add(e.getKey());
            }
        }
    }

    /**
     * The {@code key=value} bindings a single path carries, first binding per key.
     * <p>
     * The per-path read {@code PartitionMetadata.tokenFor} needs: it values one file's column from that file's own
     * path rather than from metadata typed over a different set of paths. Same grammar as the walk, by construction -
     * it is {@link #fillPartitions} - so a value read here and a value pruned on cannot disagree.
     */
    static Map<String, String> extractPartitions(StoragePath storagePath) {
        LinkedHashMap<String, String> bindings = new LinkedHashMap<>();
        fillPartitions(storagePath, bindings);
        return bindings;
    }

    /** Clears {@code into} and fills it with the first {@code key=value} binding of each directory segment. */
    private static void fillPartitions(StoragePath storagePath, LinkedHashMap<String, String> into) {
        into.clear();
        List<String> segments = directorySegments(storagePath.path());
        for (String segment : segments) {
            String key = segmentKey(segment);
            if (key == null || into.containsKey(key)) {
                continue;
            }
            into.put(key, segmentValue(segment));
        }
    }

    /**
     * The partition key a {@code key=value} path segment binds, or {@code null} when the segment is not
     * partition-shaped. Rejected: an empty segment, an empty key ({@code =value}, {@code ==}), a second
     * {@code =}, or a dot in the key. A dot or an empty tail in the value is a value ({@code price=1.5},
     * {@code k=}). Keys stay raw: {@code a%2Eb} is the column {@code a%2Eb}, not {@code a.b}.
     * The one segment grammar, shared with the listing walk via {@code PartitionValueMatcher}: pruning is sound
     * only while both layers parse identically.
     */
    static String segmentKey(String segment) {
        if (segment.isEmpty()) {
            return null;
        }
        int eqIdx = segment.indexOf('=');
        if (eqIdx <= 0) {
            return null;
        }
        if (segment.indexOf('=', eqIdx + 1) >= 0) {
            return null;
        }
        String key = segment.substring(0, eqIdx);
        if (key.indexOf('.') >= 0) {
            return null;
        }
        return key;
    }

    /** The decoded value of a {@code key=value} path segment ({@code null} for the NULL-partition sentinel); only
     * meaningful when {@link #segmentKey} accepted the segment. */
    static String segmentValue(String segment) {
        String value = decodePartitionValue(segment.substring(segment.indexOf('=') + 1));
        return HIVE_DEFAULT_PARTITION.equals(value) ? null : value;
    }

    /**
     * Decodes a partition folder value that a Hive-style writer percent-escaped. Hive escapes partition folder names
     * with {@code %XX} only and writes a literal {@code +} unescaped (it is not in the escape set). This is therefore
     * a plain UTF-8 percent-decode that keeps {@code +} literal, unlike {@code application/x-www-form-urlencoded}
     * decoding, which maps {@code +} to a space and so corrupts {@code a+b} to {@code "a b"} (a filter on the true
     * value then drops every row of that folder). This decodes {@code %XX} escapes as UTF-8 and keeps a literal
     * {@code +} as {@code +} by passing {@code plusAsSpace=false} explicitly, so the result does not depend on the
     * REST-only {@code es.rest.url_plus_as_space} setting; a malformed escape is left as the raw value rather than
     * failing the detection.
     *
     * <p>Shared by {@link TemplatePartitionDetector}, which decodes its own directory segments the same way.
     */
    static String decodePartitionValue(String value) {
        try {
            return RestUtils.decodeComponent(value, StandardCharsets.UTF_8, false);
        } catch (IllegalArgumentException e) {
            return value;
        }
    }

    public static DataType inferType(List<String> values) {
        DataType integralType = tryAllIntegral(values);
        if (integralType != null) {
            return integralType;
        }
        if (tryAllDouble(values)) {
            return DataType.DOUBLE;
        }
        if (tryAllBoolean(values)) {
            return DataType.BOOLEAN;
        }
        return DataType.KEYWORD;
    }

    private static DataType tryAllIntegral(List<String> values) {
        boolean needsLong = false;
        boolean needsUnsignedLong = false;
        boolean hasNegative = false;
        for (String v : values) {
            if (v == null) {
                continue;
            }
            if (DeclaredTypeCoercions.isPlainNumberText(v) == false) {
                return null;
            }
            try {
                Number n = StringUtils.parseIntegral(v);
                if (n instanceof BigInteger) {
                    needsUnsignedLong = true;
                } else {
                    if (n instanceof Long) {
                        needsLong = true;
                    }
                    if (n.longValue() < 0) {
                        hasNegative = true;
                    }
                }
            } catch (Exception e) {
                return null;
            }
        }
        if (needsUnsignedLong) {
            // A negative value and one above Long.MAX_VALUE have no exact common numeric type.
            return hasNegative ? DataType.KEYWORD : DataType.UNSIGNED_LONG;
        }
        return needsLong ? DataType.LONG : DataType.INTEGER;
    }

    private static boolean tryAllDouble(List<String> values) {
        for (String v : values) {
            if (v == null) {
                continue;
            }
            if (DeclaredTypeCoercions.isPlainNumberText(v) == false) {
                return false;
            }
            try {
                StringUtils.parseDouble(v);
            } catch (Exception e) {
                return false;
            }
            if (faithfulDoubleToken(v) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * A decimal whose fraction has a trailing zero past the first digit is not a double. {@code 1.10} and
     * {@code 1.1} would become one value, and {@code 2024.10} would surface as {@code 2024.1}. {@code 1.0} is the
     * canonical one-digit fraction and stays a double. Exponent forms ({@code 1e5}, {@code -0e0}) stay doubles.
     */
    private static boolean faithfulDoubleToken(String raw) {
        int exp = raw.indexOf('e');
        if (exp < 0) {
            exp = raw.indexOf('E');
        }
        if (exp >= 0) {
            return true;
        }
        int dot = raw.indexOf('.');
        if (dot < 0) {
            return true;
        }
        String fraction = raw.substring(dot + 1);
        return fraction.length() <= 1 || fraction.endsWith("0") == false;
    }

    private static boolean tryAllBoolean(List<String> values) {
        for (String v : values) {
            if (v == null) {
                continue;
            }
            if ("true".equalsIgnoreCase(v) == false && "false".equalsIgnoreCase(v) == false) {
                return false;
            }
        }
        return true;
    }

    static Object castValue(String value, DataType type) {
        return castValue(value, type, null);
    }

    private static boolean isNumericType(DataType type) {
        return type == DataType.INTEGER || type == DataType.LONG || type == DataType.UNSIGNED_LONG || type == DataType.DOUBLE;
    }

    /**
     * Casts one raw partition token. When {@code interner} is non-null (one detect pass), identical
     * {@link DataType#INTEGER}, {@link DataType#LONG}, and {@link DataType#KEYWORD} results share one
     * instance. {@code Integer.parseInt} already caches -128..127; the interner covers values outside
     * that range and every {@code Long}. Other types are left unshared. A null interner (filter
     * literals) allocates as before. Does not touch any map the caller already published.
     * <p>
     * Throws a {@link RuntimeException} for a token a declarable {@code type} cannot hold, which is every token
     * inference would not have given that type: {@code NaN} is not a {@code double}.
     */
    static Object castValue(String value, DataType type, @Nullable CastInterner interner) {
        if (value == null) {
            return null;
        }
        if (isNumericType(type) && DeclaredTypeCoercions.isPlainNumberText(value) == false) {
            throw new NumberFormatException("Cannot parse number [" + value + "]");
        }
        Object cast;
        if (type == DataType.INTEGER) {
            cast = Integer.parseInt(value);
        } else if (type == DataType.LONG) {
            cast = Long.parseLong(value);
        } else if (type == DataType.UNSIGNED_LONG) {
            cast = DeclaredTypeCoercions.coerceToUnsignedLong(value);
        } else if (type == DataType.DOUBLE) {
            cast = StringUtils.parseDouble(value);
        } else if (type == DataType.BOOLEAN) {
            // Match tryAllBoolean's case-insensitive inference: a folder typed BOOLEAN there (e.g. a standard
            // writer's flag=True/flag=False) must cast, so parse the same true/false-in-any-case token set.
            cast = DeclaredTypeCoercions.strictParseBoolean(value);
        } else {
            cast = value;
        }
        if (interner == null || cast == null) {
            return cast;
        }
        if (type == DataType.INTEGER || type == DataType.LONG || type == DataType.KEYWORD) {
            return interner.share(cast);
        }
        return cast;
    }

    /**
     * Query-scoped (one {@link #detect} call) identity map for repeated hive scalars.
     * Not retained after detect returns; the typed values stay reachable from the result maps.
     */
    static final class CastInterner {
        private final Map<Integer, Integer> integers = new HashMap<>();
        private final Map<Long, Long> longs = new HashMap<>();
        private final Map<String, String> strings = new HashMap<>();

        Object share(Object value) {
            if (value instanceof Integer i) {
                Integer existing = integers.putIfAbsent(i, i);
                return existing == null ? i : existing;
            }
            if (value instanceof Long l) {
                Long existing = longs.putIfAbsent(l, l);
                return existing == null ? l : existing;
            }
            if (value instanceof String s) {
                String existing = strings.putIfAbsent(s, s);
                return existing == null ? s : existing;
            }
            return value;
        }
    }
}
