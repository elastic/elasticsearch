/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.TemplatePartitionDetector.TemplateSegment;
import org.elasticsearch.xpack.esql.datasources.TemplatePartitionDetector.WalkLayout;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.PartitionSortKey;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Typed best-first ordering and coordinator-side bound dominance checks for the first branching
 * Hive partition level on the paged {@code SlotListingCoordinator} rail.
 *
 * <p>Uses {@link HivePartitionDetector}'s exact segment grammar and frozen runtime {@link DataType}
 * coercion so ordering agrees with runtime partition values. If any folder at the branching level
 * is non-Hive, binds a different column, or fails to parse under an inferred type, ordering fails
 * closed ({@link #trySortSlots} returns {@code null}) so the caller keeps ascending UTF-8 order and
 * disables coordinator skip. Known SQL {@code NULL} ({@link HivePartitionDetector#HIVE_DEFAULT_PARTITION}
 * or a declared-type unfit value) is ordered according to {@link PartitionSortKey#nullsFirst()} and
 * is never skipped by the coordinator bound.
 */
final class HivePartitionFolderOrder {

    private HivePartitionFolderOrder() {}

    /**
     * Parsed value of one branching folder segment.
     *
     * @param isNull {@code true} for known SQL {@code NULL}
     * @param numericValue sortable long encoding for integral/boolean/double types
     * @param bytesValue UTF-8 bytes for {@link DataType#KEYWORD}
     */
    private record ParsedFolderValue(boolean isNull, long numericValue, @Nullable BytesRef bytesValue) {
        private static final ParsedFolderValue SQL_NULL = new ParsedFolderValue(true, 0L, null);
    }

    private record RankedFolder(GlobExpander.Slot.Folder folder, int nullBucket, ParsedFolderValue value, String folderKey) {}

    /**
     * Resolves the {@link WalkLayout} for TEMPLATE best-first ordering, or returns {@code null}
     * to use Hive {@code key=value} parsing (or disable best-first when TEMPLATE cannot be aligned).
     */
    @Nullable
    static WalkLayout resolveTemplateLayout(
        PartitionConfig partitionConfig,
        @Nullable PartitionMetadata partitionInfo,
        StoragePath prefix,
        String glob
    ) {
        if (partitionConfig.strategy() == PartitionConfig.Strategy.NONE || partitionConfig.strategy() == PartitionConfig.Strategy.HIVE) {
            return null;
        }
        String template = partitionConfig.pathTemplate();
        if (template == null || template.isEmpty()) {
            return null;
        }
        boolean useTemplate = partitionConfig.strategy() == PartitionConfig.Strategy.TEMPLATE
            || (partitionConfig.strategy() == PartitionConfig.Strategy.AUTO
                && partitionInfo != null
                && partitionInfo.templateDepth() >= 0
                && TemplatePartitionDetector.isAutoUsableTemplate(template));
        if (useTemplate == false) {
            return null;
        }
        WalkLayout layout = TemplatePartitionDetector.walkLayout(prefix, glob, template);
        if (layout == null) {
            return null;
        }
        if (partitionInfo != null
            && partitionInfo.templateDepth() >= 0
            && partitionInfo.templateDepth() != layout.dirOffset() + layout.segments().size()) {
            return null;
        }
        return layout;
    }

    /**
     * Returns the index in {@code hierarchy} matching {@code folder}'s segment, or {@code -1} if
     * none matches cleanly. Used to align the branching outer folder level even when single-child
     * tunnelling skipped outer levels before creating slots.
     */
    static int levelIndex(
        GlobExpander.Slot.Folder folder,
        List<PartitionSortKey> hierarchy,
        Map<String, DataType> declaredTypes,
        @Nullable WalkLayout templateLayout
    ) {
        for (int i = 0; i < hierarchy.size(); i++) {
            PartitionSortKey key = hierarchy.get(i);
            boolean declared = declaredTypes.containsKey(key.columnName());
            if (parseFolder(folder, key.columnName(), key.dataType(), declared, templateLayout) != null) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Returns a new slot list with all {@link GlobExpander.Slot.Folder} entries sorted best-first
     * for {@code sortKey}, preserving any leading {@link GlobExpander.Slot.File} entries in their
     * existing order; or {@code null} to fall back to ascending UTF-8 order and disable skip.
     */
    @Nullable
    static List<GlobExpander.Slot> trySortSlots(
        List<GlobExpander.Slot> slots,
        PartitionSortKey sortKey,
        Map<String, DataType> declaredTypes
    ) {
        return trySortSlots(slots, sortKey, declaredTypes, null);
    }

    /**
     * Same as {@link #trySortSlots(List, PartitionSortKey, Map)} with optional TEMPLATE layout.
     * When {@code templateLayout} is non-null, folder segments are matched against pure
     * {@link TemplateSegment.Placeholder} slots using the layout's right-alignment offset.
     */
    @Nullable
    static List<GlobExpander.Slot> trySortSlots(
        List<GlobExpander.Slot> slots,
        PartitionSortKey sortKey,
        Map<String, DataType> declaredTypes,
        @Nullable WalkLayout templateLayout
    ) {
        if (slots.isEmpty() || PartitionSortKey.supports(sortKey.dataType()) == false) {
            return null;
        }
        List<GlobExpander.Slot> files = new ArrayList<>();
        List<RankedFolder> folders = new ArrayList<>(slots.size());
        DataType dataType = sortKey.dataType();
        boolean declared = declaredTypes.containsKey(sortKey.columnName());
        boolean asc = sortKey.ascending();
        boolean nullsFirst = sortKey.nullsFirst();

        for (GlobExpander.Slot slot : slots) {
            if (slot instanceof GlobExpander.Slot.File file) {
                files.add(file);
                continue;
            }
            if (slot instanceof GlobExpander.Slot.Folder folder) {
                ParsedFolderValue parsed = parseFolder(folder, sortKey.columnName(), dataType, declared, templateLayout);
                if (parsed == null) {
                    return null;
                }
                int nullBucket = parsed.isNull() ? (nullsFirst ? 0 : 2) : 1;
                String folderKey = folder.prefix().toString() + StoragePath.PATH_SEPARATOR;
                folders.add(new RankedFolder(folder, nullBucket, parsed, folderKey));
            } else {
                return null;
            }
        }

        if (folders.size() <= 1) {
            return null;
        }

        RankedFolder[] ranked = folders.toArray(RankedFolder[]::new);
        Comparator<RankedFolder> comparator = (a, b) -> {
            int bucketCmp = Integer.compare(a.nullBucket(), b.nullBucket());
            if (bucketCmp != 0) {
                return bucketCmp;
            }
            if (a.value().isNull() == false) {
                int valCmp = compareNonNull(a.value(), b.value(), dataType);
                if (valCmp != 0) {
                    return asc ? valCmp : -valCmp;
                }
            }
            // Deterministic tiebreaker matching GlobExpander's ascending UTF-8 code-point order.
            return compareByCodePoint(a.folderKey(), b.folderKey());
        };
        Arrays.sort(ranked, comparator);

        List<GlobExpander.Slot> result = new ArrayList<>(files.size() + ranked.length);
        result.addAll(files);
        for (RankedFolder rf : ranked) {
            result.add(rf.folder());
        }
        return result;
    }

    /**
     * Whether {@code folder} parses cleanly to a typed non-null value for {@code sortKey}.
     * Used by Gate A to reject {@code __HIVE_DEFAULT_PARTITION__}, declared-unfit SQL NULLs, and
     * unparseable leading folders from the page-1 speculative hold.
     */
    static boolean isNonNullTypedFolder(
        GlobExpander.Slot.Folder folder,
        PartitionSortKey sortKey,
        Map<String, DataType> declaredTypes,
        @Nullable WalkLayout templateLayout
    ) {
        boolean declared = declaredTypes.containsKey(sortKey.columnName());
        ParsedFolderValue parsed = parseFolder(folder, sortKey.columnName(), sortKey.dataType(), declared, templateLayout);
        return parsed != null && parsed.isNull() == false;
    }

    /**
     * Whether {@code folder} is strictly dominated by {@code threshold}. Returns {@code false} if
     * no bound is certified, if the folder value is unknown/unparseable or known SQL {@code NULL},
     * on type/column mismatch, or on a tie.
     */
    static boolean isDominated(
        GlobExpander.Slot.Folder folder,
        PartitionSortKey sortKey,
        @Nullable DynamicThreshold threshold,
        Map<String, DataType> declaredTypes
    ) {
        return isDominated(folder, sortKey, threshold, declaredTypes, null);
    }

    /**
     * Same as {@link #isDominated(GlobExpander.Slot.Folder, PartitionSortKey, DynamicThreshold, Map)}
     * with optional TEMPLATE layout.
     */
    static boolean isDominated(
        GlobExpander.Slot.Folder folder,
        PartitionSortKey sortKey,
        @Nullable DynamicThreshold threshold,
        Map<String, DataType> declaredTypes,
        @Nullable WalkLayout templateLayout
    ) {
        if (threshold == null || threshold.hasBound() == false) {
            return false;
        }
        if (sortKey.columnName().equals(threshold.columnName()) == false) {
            return false;
        }
        if (sortKey.ascending() != threshold.ascending()) {
            return false;
        }
        DataType dataType = sortKey.dataType();
        if (dataType == DataType.UNSIGNED_LONG) {
            // DynamicThreshold does not carry an unsigned-long bound; fail closed matching SplitThresholdSkip.
            return false;
        }
        boolean declared = declaredTypes.containsKey(sortKey.columnName());
        ParsedFolderValue parsed = parseFolder(folder, sortKey.columnName(), dataType, declared, templateLayout);
        if (parsed == null || parsed.isNull()) {
            // Unknown or known SQL NULL folders are never skipped.
            return false;
        }
        ElementType thresholdType = threshold.elementType();
        if (dataType == DataType.KEYWORD) {
            return thresholdType == ElementType.BYTES_REF && parsed.bytesValue() != null && threshold.dominatesExact(parsed.bytesValue());
        }
        if (dataType == DataType.INTEGER) {
            if (thresholdType != ElementType.INT && thresholdType != ElementType.LONG) {
                return false;
            }
            return threshold.dominates(parsed.numericValue(), parsed.numericValue(), 0L);
        }
        if (dataType == DataType.LONG) {
            return thresholdType == ElementType.LONG && threshold.dominates(parsed.numericValue(), parsed.numericValue(), 0L);
        }
        if (dataType == DataType.DOUBLE) {
            return thresholdType == ElementType.DOUBLE && threshold.dominates(parsed.numericValue(), parsed.numericValue(), 0L);
        }
        if (dataType == DataType.BOOLEAN) {
            return thresholdType == ElementType.BOOLEAN && threshold.dominates(parsed.numericValue(), parsed.numericValue(), 0L);
        }
        return false;
    }

    @Nullable
    private static ParsedFolderValue parseFolder(
        GlobExpander.Slot.Folder folder,
        String expectedColumn,
        DataType dataType,
        boolean declared,
        @Nullable WalkLayout templateLayout
    ) {
        if (templateLayout != null) {
            return parseTemplateFolder(folder, templateLayout, expectedColumn, dataType, declared);
        }
        String path = folder.prefix().path();
        String lastSegment = lastSegment(path);
        if (lastSegment == null) {
            return null;
        }
        String key = HivePartitionDetector.segmentKey(lastSegment);
        if (key == null || expectedColumn.equals(key) == false) {
            return null;
        }
        // HivePartitionDetector.fillPartitions keeps the first key=value binding per key; if an ancestor segment
        // already binds expectedColumn, this folder's trailing segment does not determine the runtime column value.
        if (hasAncestorBinding(path, expectedColumn)) {
            return null;
        }
        String rawValue = HivePartitionDetector.segmentValue(lastSegment);
        if (rawValue == null) {
            return ParsedFolderValue.SQL_NULL;
        }
        return castParsedValue(rawValue, dataType, declared);
    }

    @Nullable
    private static ParsedFolderValue parseTemplateFolder(
        GlobExpander.Slot.Folder folder,
        WalkLayout templateLayout,
        String expectedColumn,
        DataType dataType,
        boolean declared
    ) {
        List<String> dirs = TemplatePartitionDetector.nonEmptySegments(folder.prefix().path());
        if (dirs.isEmpty()) {
            return null;
        }
        int segIdx = dirs.size() - 1;
        int templateIdx = segIdx - templateLayout.dirOffset();
        List<TemplateSegment> segments = templateLayout.segments();
        if (templateIdx < 0 || templateIdx >= segments.size()) {
            return null;
        }
        if (segments.get(templateIdx) instanceof TemplateSegment.Placeholder(String name)) {
            if (expectedColumn.equals(ReservedPartitionNames.surface(name)) == false) {
                return null;
            }
        } else {
            return null;
        }
        if (hasUnmatchedOrDuplicateTemplateSegment(templateLayout, templateIdx, dirs)) {
            return null;
        }
        String rawValue = HivePartitionDetector.decodePartitionValue(dirs.get(segIdx));
        return castParsedValue(rawValue, dataType, declared);
    }

    /**
     * Fails closed unless every other segment of the template is guaranteed not to cause
     * {@code TemplatePartitionDetector.fillColumns} to reject a file under this folder (which
     * turns every template column, including {@code expectedColumn}, into SQL {@code NULL}):
     * <ul>
     *   <li>No placeholder column may repeat anywhere in the template (a disagreement rejects the whole file).</li>
     *   <li>Every literal segment before {@code templateIdx} must already match this folder's path.</li>
     *   <li>Every literal segment after {@code templateIdx} must be spelled directly in the glob so a
     *       sibling directory cannot fail to match it at runtime.</li>
     * </ul>
     */
    private static boolean hasUnmatchedOrDuplicateTemplateSegment(WalkLayout templateLayout, int templateIdx, List<String> dirs) {
        List<TemplateSegment> segments = templateLayout.segments();
        int levelOffset = templateLayout.levels().size() - segments.size();
        Set<String> seenColumns = new HashSet<>();
        for (int i = 0; i < segments.size(); i++) {
            TemplateSegment segment = segments.get(i);
            switch (segment) {
                case TemplateSegment.Placeholder(String name) -> {
                    if (seenColumns.add(ReservedPartitionNames.surface(name)) == false) {
                        return true;
                    }
                }
                case TemplateSegment.Composite composite -> {
                    for (String name : composite.surfacedNames()) {
                        if (seenColumns.add(name) == false) {
                            return true;
                        }
                    }
                }
                case TemplateSegment.Literal(String value) -> {
                    if (i < templateIdx) {
                        int fullIdx = templateLayout.dirOffset() + i;
                        if (fullIdx >= dirs.size() || value.equals(dirs.get(fullIdx)) == false) {
                            return true;
                        }
                    } else if (i > templateIdx) {
                        int walkIdx = i + levelOffset;
                        if (walkIdx < 0
                            || walkIdx >= templateLayout.levels().size()
                            || templateLayout.level(walkIdx).globSpelled() == false) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    @Nullable
    private static ParsedFolderValue castParsedValue(String rawValue, DataType dataType, boolean declared) {
        Object cast;
        try {
            cast = HivePartitionDetector.castValue(rawValue, dataType);
        } catch (RuntimeException e) {
            // Declared unfit values read as SQL NULL in HivePartitionDetector.typed.
            return declared ? ParsedFolderValue.SQL_NULL : null;
        }
        if (cast == null) {
            return ParsedFolderValue.SQL_NULL;
        }
        return switch (dataType) {
            case INTEGER -> cast instanceof Integer i ? new ParsedFolderValue(false, i.longValue(), null) : null;
            case LONG -> cast instanceof Long l ? new ParsedFolderValue(false, l, null) : null;
            case UNSIGNED_LONG -> cast instanceof Long l ? new ParsedFolderValue(false, l, null) : null;
            case DOUBLE -> {
                if (cast instanceof Double d && d.isNaN() == false) {
                    yield new ParsedFolderValue(false, NumericUtils.doubleToSortableLong(d), null);
                }
                yield null;
            }
            case BOOLEAN -> cast instanceof Boolean b ? new ParsedFolderValue(false, b ? 1L : 0L, null) : null;
            case KEYWORD -> cast instanceof String s ? new ParsedFolderValue(false, 0L, new BytesRef(s)) : null;
            default -> null;
        };
    }

    private static int compareNonNull(ParsedFolderValue a, ParsedFolderValue b, DataType dataType) {
        if (dataType == DataType.KEYWORD) {
            return a.bytesValue().compareTo(b.bytesValue());
        }
        // UNSIGNED_LONG is encoded via NumericUtils.asLongUnsigned (shifted by Long.MIN_VALUE), so signed Long.compare is exact.
        return Long.compare(a.numericValue(), b.numericValue());
    }

    @Nullable
    private static String lastSegment(String path) {
        if (path == null || path.isEmpty()) {
            return null;
        }
        int end = path.length();
        while (end > 0 && path.charAt(end - 1) == '/') {
            end--;
        }
        if (end == 0) {
            return null;
        }
        int slash = path.lastIndexOf('/', end - 1);
        return path.substring(slash + 1, end);
    }

    private static boolean hasAncestorBinding(String path, String expectedColumn) {
        int end = path.length();
        while (end > 0 && path.charAt(end - 1) == '/') {
            end--;
        }
        int ancestorEnd = path.lastIndexOf('/', end - 1);
        if (ancestorEnd <= 0) {
            return false;
        }
        int start = 0;
        while (start < ancestorEnd) {
            int nextSlash = path.indexOf('/', start);
            int segEnd = nextSlash < 0 || nextSlash > ancestorEnd ? ancestorEnd : nextSlash;
            if (segEnd > start && expectedColumn.equals(HivePartitionDetector.segmentKey(path.substring(start, segEnd)))) {
                return true;
            }
            if (nextSlash < 0 || nextSlash >= ancestorEnd) {
                break;
            }
            start = nextSlash + 1;
        }
        return false;
    }

    private static int compareByCodePoint(String a, String b) {
        int i = 0;
        int j = 0;
        while (i < a.length() && j < b.length()) {
            int ca = a.codePointAt(i);
            int cb = b.codePointAt(j);
            if (ca != cb) {
                return Integer.compare(ca, cb);
            }
            i += Character.charCount(ca);
            j += Character.charCount(cb);
        }
        return Integer.compare(a.length() - i, b.length() - j);
    }
}
