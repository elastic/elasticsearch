/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Consumer;

/**
 * Detects partition columns from bare directory segments using a path template.
 * Template syntax uses {@code {name}} placeholders (e.g., {@code {year}/{month}/{day}}).
 * A non-placeholder segment is a required directory name. The template (placeholders and
 * literals) is right-aligned to the last N directories above the filename.
 */
public final class TemplatePartitionDetector implements PartitionDetector {

    /**
     * One {@code /}-separated piece of a {@code partition_path} template:
     * <ul>
     * <li>{@link Placeholder}: the whole segment is {@code {name}}</li>
     * <li>{@link Composite}: one or more {@code {name}} placeholders embedded alongside literal text</li>
     * <li>{@link Literal}: a fixed literal directory name</li>
     * </ul>
     */
    public sealed interface TemplateSegment {
        record Placeholder(String name) implements TemplateSegment {}

        record Composite(List<Part> parts, List<String> surfacedNames, List<String> distinctSurfacedNames) implements TemplateSegment {

            public sealed interface Part {
                record Literal(String text) implements Part {}

                record Placeholder(String name) implements Part {}
            }

            static Composite of(List<Part> parts) {
                List<String> surfaced = new ArrayList<>();
                List<String> distinct = new ArrayList<>();
                for (Part part : parts) {
                    if (part instanceof Part.Placeholder(String name)) {
                        String surface = ReservedPartitionNames.surface(name);
                        surfaced.add(surface);
                        if (distinct.contains(surface) == false) {
                            distinct.add(surface);
                        }
                    }
                }
                return new Composite(parts, List.copyOf(surfaced), List.copyOf(distinct));
            }

            public String mandatoryLiteralPrefix() {
                return parts.getFirst() instanceof Part.Literal(String text) ? text : "";
            }

            public boolean matchesRaw(String dir) {
                return matchRaw(dir, null);
            }

            @Nullable
            public List<Map.Entry<String, String>> extractBindings(String dir) {
                LinkedHashMap<String, String> bound = new LinkedHashMap<>();
                int res = matchAndDecode(dir, (k, v) -> {
                    bound.put(k, v);
                    return true;
                });
                return res > 0 ? List.copyOf(bound.entrySet()) : null;
            }

            /**
             * Matches {@code dir} raw, decodes captures, verifies intra-segment agreement, and passes each
             * {@code (surfacedName, decoded)} pair to {@code consumer} only after the full raw match succeeds.
             *
             * @return {@code 0} on raw mismatch, {@code -1} on disagreement or consumer rejection, {@code 1} on match
             */
            int matchAndDecode(String dir, BiPredicate<String, String> consumer) {
                String[] raw = new String[surfacedNames.size()];
                if (matchRaw(dir, raw) == false) {
                    return 0;
                }
                boolean checkDupes = distinctSurfacedNames.size() < surfacedNames.size();
                Map<String, String> seen = checkDupes ? new HashMap<>() : null;
                for (int i = 0; i < raw.length; i++) {
                    String name = surfacedNames.get(i);
                    String decoded = HivePartitionDetector.decodePartitionValue(raw[i]);
                    if (seen != null) {
                        String prev = seen.put(name, decoded);
                        if (prev != null && prev.equals(decoded) == false) {
                            return -1;
                        }
                    }
                    if (consumer.test(name, decoded) == false) {
                        return -1;
                    }
                }
                return 1;
            }

            /**
             * Deterministic linear O(k * n + |template|) raw matcher: anchors optional leading/trailing
             * literals, precomputes consecutive ASCII digit runs and KMP separator occurrences in linear
             * passes, runs a backward per-part viability pass (zero suffix or literal rescans), and
             * reconstructs the first leftmost-lazy viable split forward.
             */
            private boolean matchRaw(String dir, @Nullable String[] rawOut) {
                return matchRaw(dir, rawOut, null);
            }

            int matchWork(String dir, @Nullable String[] rawOut) {
                int[] steps = new int[1];
                matchRaw(dir, rawOut, steps);
                return steps[0];
            }

            private boolean matchRaw(String dir, @Nullable String[] rawOut, @Nullable int[] stepsOut) {
                int steps = 0;
                int basePos = 0;
                int end = dir.length();
                int start = 0;
                int last = parts.size() - 1;
                if (parts.getFirst() instanceof Part.Literal(String prefix)) {
                    steps += prefix.length();
                    if (dir.startsWith(prefix) == false) {
                        recordSteps(stepsOut, steps);
                        return false;
                    }
                    basePos = prefix.length();
                    start = 1;
                }
                if (parts.getLast() instanceof Part.Literal(String suffix)) {
                    steps += suffix.length();
                    if (end - basePos < suffix.length() || dir.regionMatches(end - suffix.length(), suffix, 0, suffix.length()) == false) {
                        recordSteps(stepsOut, steps);
                        return false;
                    }
                    end -= suffix.length();
                    last--;
                }
                if (basePos >= end) {
                    recordSteps(stepsOut, steps);
                    return false;
                }
                int capCount = surfacedNames.size();
                int[] phPartIdx = new int[capCount];
                int idx = 0;
                for (int p = start; p <= last; p++) {
                    if (parts.get(p) instanceof Part.Placeholder) {
                        phPartIdx[idx++] = p;
                    }
                }
                int[] digitRun = new int[end + 1];
                for (int i = end - 1; i >= basePos; i--) {
                    steps++;
                    char c = dir.charAt(i);
                    digitRun[i] = (c >= '0' && c <= '9') ? digitRun[i + 1] + 1 : 0;
                }
                int[][] choice = new int[capCount][end + 1];
                for (int c = capCount - 1; c >= 0; c--) {
                    Arrays.fill(choice[c], -1);
                    int pIdx = phPartIdx[c];
                    int width = fixedWidthFor(((Part.Placeholder) parts.get(pIdx)).name());
                    boolean adjacent = (pIdx > 0 && parts.get(pIdx - 1) instanceof Part.Placeholder)
                        || (pIdx < last && parts.get(pIdx + 1) instanceof Part.Placeholder);
                    String sep = pIdx < last && parts.get(pIdx + 1) instanceof Part.Literal(String s) ? s : null;
                    boolean[] sepAt = sep != null && sep.length() > 1 ? findOccurrences(dir, basePos, end, sep, stepsOut) : null;
                    if (adjacent) {
                        for (int pos = basePos; pos < end; pos++) {
                            steps++;
                            int capEnd = pos + width;
                            if (capEnd <= end && digitRun[pos] >= width) {
                                if (c == capCount - 1) {
                                    if (capEnd == end) {
                                        choice[c][pos] = capEnd;
                                    }
                                } else {
                                    int nextStart = sep != null ? capEnd + sep.length() : capEnd;
                                    if (nextStart < end && matchesSep(dir, capEnd, sep, sepAt) && choice[c + 1][nextStart] >= 0) {
                                        choice[c][pos] = capEnd;
                                    }
                                }
                            }
                        }
                    } else if (sep == null) {
                        for (int pos = basePos; pos < end; pos++) {
                            steps++;
                            if (width < 0 || digitRun[pos] >= end - pos) {
                                choice[c][pos] = end;
                            }
                        }
                    } else {
                        int bestSep = -1;
                        for (int pos = end - 1; pos >= basePos; pos--) {
                            steps++;
                            int candSep = pos + 1;
                            int nextStart = candSep + sep.length();
                            if (nextStart < end && choice[c + 1][nextStart] >= 0 && matchesSep(dir, candSep, sep, sepAt)) {
                                bestSep = candSep;
                            }
                            if (bestSep >= 0 && (width < 0 || digitRun[pos] >= bestSep - pos)) {
                                choice[c][pos] = bestSep;
                            }
                        }
                    }
                }
                if (choice[0][basePos] < 0) {
                    recordSteps(stepsOut, steps);
                    return false;
                }
                if (rawOut != null) {
                    int cur = basePos;
                    for (int c = 0; c < capCount; c++) {
                        steps++;
                        int capEnd = choice[c][cur];
                        rawOut[c] = dir.substring(cur, capEnd);
                        int pIdx = phPartIdx[c];
                        cur = capEnd;
                        if (pIdx < last && parts.get(pIdx + 1) instanceof Part.Literal(String sep)) {
                            cur += sep.length();
                        }
                    }
                }
                recordSteps(stepsOut, steps);
                return true;
            }

            private static void recordSteps(@Nullable int[] stepsOut, int steps) {
                if (stepsOut != null) {
                    stepsOut[0] += steps;
                }
            }

            private static boolean matchesSep(String dir, int pos, @Nullable String sep, @Nullable boolean[] sepAt) {
                if (sep == null) {
                    return true;
                }
                return sepAt != null ? sepAt[pos] : dir.charAt(pos) == sep.charAt(0);
            }

            private static boolean[] findOccurrences(String text, int from, int to, String pat, @Nullable int[] stepsOut) {
                int m = pat.length();
                int[] lps = new int[m];
                int kmpSteps = 0;
                for (int i = 1, len = 0; i < m;) {
                    kmpSteps++;
                    if (pat.charAt(i) == pat.charAt(len)) {
                        lps[i++] = ++len;
                    } else if (len > 0) {
                        len = lps[len - 1];
                    } else {
                        i++;
                    }
                }
                boolean[] match = new boolean[to + 1];
                for (int i = from, j = 0; i < to;) {
                    kmpSteps++;
                    if (text.charAt(i) == pat.charAt(j)) {
                        i++;
                        j++;
                        if (j == m) {
                            match[i - m] = true;
                            j = lps[j - 1];
                        }
                    } else if (j > 0) {
                        j = lps[j - 1];
                    } else {
                        i++;
                    }
                }
                if (stepsOut != null) {
                    stepsOut[0] += kmpSteps;
                }
                return match;
            }

            @Override
            public boolean equals(Object o) {
                return o instanceof Composite other && parts.equals(other.parts);
            }

            @Override
            public int hashCode() {
                return parts.hashCode();
            }
        }

        record Literal(String value) implements TemplateSegment {}
    }

    static final int MAX_COMPOSITE_PLACEHOLDERS = 8;

    private final String template;
    private final List<TemplateSegment> segments;
    private final List<String> columnNames;
    /** Original placeholder names that {@link ReservedPartitionNames#surface} renamed, for the per-detect warning. */
    private final List<String> renamedColumns;
    private final Map<String, DataType> declaredTypes;

    public TemplatePartitionDetector(String template) {
        this(template, Map.of());
    }

    /** @param declaredTypes column name to the type the dataset declares for it; a column absent from it is inferred */
    public TemplatePartitionDetector(String template, Map<String, DataType> declaredTypes) {
        if (template == null || template.isEmpty()) {
            throw new IllegalArgumentException("template cannot be null or empty");
        }
        this.template = template;
        this.declaredTypes = declaredTypes;
        // Reserved metadata names are dedicated; a template placeholder like {_index} cannot claim
        // one (the placeholder grammar accepts any \w+ name, including underscore-led standard
        // metadata names). Surface those columns under the _partition.* prefix — same contract as
        // the Hive detector. Rename targets contain a dot, which the placeholder grammar cannot
        // produce, so a rename can never collide with another template column.
        List<TemplateSegment> parsed = parseTemplate(template);
        List<TemplateSegment> surfacedSegments = new ArrayList<>(parsed.size());
        List<String> surfaced = new ArrayList<>();
        List<String> renamed = new ArrayList<>(0);
        Set<String> seenSurfaces = new HashSet<>();
        Set<String> seenRenamed = new HashSet<>();
        for (TemplateSegment segment : parsed) {
            switch (segment) {
                case TemplateSegment.Placeholder(String name) -> {
                    String surface = surfaceAndTrack(name, seenRenamed, renamed);
                    if (seenSurfaces.add(surface)) {
                        surfaced.add(surface);
                    }
                    surfacedSegments.add(new TemplateSegment.Placeholder(surface));
                }
                case TemplateSegment.Composite composite -> {
                    for (TemplateSegment.Composite.Part part : composite.parts()) {
                        if (part instanceof TemplateSegment.Composite.Part.Placeholder(String name)) {
                            String surface = surfaceAndTrack(name, seenRenamed, renamed);
                            if (seenSurfaces.add(surface)) {
                                surfaced.add(surface);
                            }
                        }
                    }
                    surfacedSegments.add(composite);
                }
                case TemplateSegment.Literal literal -> surfacedSegments.add(literal);
            }
        }
        this.segments = surfacedSegments;
        this.columnNames = surfaced;
        this.renamedColumns = renamed;
        if (this.columnNames.isEmpty()) {
            throw new IllegalArgumentException("template must contain at least one {name} placeholder: " + template);
        }
    }

    private static String surfaceAndTrack(String name, Set<String> seenRenamed, List<String> renamed) {
        String surface = ReservedPartitionNames.surface(name);
        if (surface.equals(name) == false && seenRenamed.add(name)) {
            renamed.add(name);
        }
        return surface;
    }

    @Override
    public String name() {
        return "template";
    }

    @Override
    public PartitionMetadata detect(List<StorageEntry> files, Consumer<String> warningSink) {
        Objects.requireNonNull(warningSink, "warningSink: a null sink would fall back to HeaderWarning off the request thread");
        if (files == null || files.isEmpty()) {
            return PartitionMetadata.EMPTY;
        }
        // Columns are known from the template, so one pass fills a String[] per column. No per-file map.
        // Every file must sit at the same directory depth. The template binds the last N directories before the
        // filename (placeholders, composites, and literals), so files at different depths bind different physical
        // levels to the same column: over data/2024/f1, data/2024/01/f2 and data/2024/01/15/f3 with template {year},
        // the three files would report year=2024, year=01 and year=15, and a STATS BY year would bucket a day value
        // as a year. Bailing to EMPTY is the same all-or-nothing stance HivePartitionDetector takes when its key sets
        // disagree across files.
        int columnCount = columnNames.size();
        int fileCount = files.size();
        String[][] rawValues = new String[columnCount][fileCount];
        boolean[] written = new boolean[columnCount];
        MismatchTracker mismatches = new MismatchTracker();
        int depth = -1;
        for (int i = 0; i < fileCount; i++) {
            StoragePath path = files.get(i).path();
            int fileDepth = pathDepth(path);
            if (depth == -1) {
                depth = fileDepth;
            } else if (fileDepth != depth) {
                return PartitionMetadata.EMPTY;
            }
            if (fillColumns(path, rawValues, i, written, mismatches) == false) {
                return PartitionMetadata.EMPTY;
            }
        }

        // Only now are renames and composite-mismatch warnings true: the bail-outs above surface no partition
        // columns at all, and a notice raised before them would ride into queries that detected nothing.
        // Both emit via warningSink into FileList.listingWarnings(), so each query (cold or warm-cache hit)
        // receives at most one deduplicated composite-mismatch notice.
        ReservedPartitionNames.warnRenamed(renamedColumns, warningSink);
        mismatches.warn(template, warningSink);
        return HivePartitionDetector.typed(columnNames, rawValues, fileCount, declaredTypes, warningSink).withTemplateDepth(depth);
    }

    private static final class MismatchTracker {
        private static final int MAX_TRACKED_FOLDERS = 1024;

        @Nullable
        String firstFolder;
        private final Set<String> seenFolders = new HashSet<>();
        private int distinctCount;
        private boolean capped;

        void record(String folder) {
            if (firstFolder == null) {
                firstFolder = folder;
            }
            if (seenFolders.contains(folder)) {
                return;
            }
            if (seenFolders.size() < MAX_TRACKED_FOLDERS) {
                seenFolders.add(folder);
                distinctCount++;
            } else {
                capped = true;
            }
        }

        void warn(String template, Consumer<String> warningSink) {
            if (distinctCount > 0) {
                String more = distinctCount > 1 ? " (and " + (distinctCount - 1) + (capped ? "+" : "") + " more)" : "";
                warningSink.accept(
                    "partition_path ["
                        + template
                        + "] did not match ["
                        + firstFolder
                        + "]"
                        + more
                        + "; affected partition columns read as null"
                );
            }
        }
    }

    /**
     * Non-empty directory segments of a {@link StoragePath#path()} string, filename dropped.
     * Delegates to {@link HivePartitionDetector#directorySegments} so the skip-empty / drop-filename
     * cut cannot drift. Rewrite repeats the same cut on a {@code path.split("/")} array so it can
     * edit slots in place.
     */
    public static List<String> directorySegments(String path) {
        return HivePartitionDetector.directorySegments(path);
    }

    /**
     * The directory value {@code template} binds to {@code column} on a {@link StoragePath#path()}, or {@code null}
     * when the template does not bind that column here. Same alignment, literal check, and percent-decode as
     * {@link #detect}, so a range filter sees the string detection will type — including a default-partition sentinel,
     * which is text and must widen the column rather than be dropped as a number.
     */
    @Nullable
    public static String columnValue(String path, String column, String template) {
        return columnValue(path, column, template, -1);
    }

    /**
     * Like {@link #columnValue(String, String, String)} with an optional folder-depth constraint and
     * whole-file repeated-placeholder agreement check. When {@code expectedDepth >= 0} and the path's
     * directory count differs from {@code expectedDepth}, returns {@code null}. If any repeated
     * placeholder in {@code template} binds disagreeing non-null values on this path, returns {@code null}
     * even when requesting a different column.
     */
    @Nullable
    public static String columnValue(String path, String column, String template, int expectedDepth) {
        List<TemplateSegment> segments = parseTemplate(template);
        List<String> dirs = directorySegments(path);
        if (dirs.size() < segments.size() || (expectedDepth >= 0 && dirs.size() != expectedDepth)) {
            return null;
        }
        int start = dirs.size() - segments.size();
        Map<String, String> allBindings = hasDuplicatePlaceholder(segments) ? new LinkedHashMap<>() : null;
        String bound = null;
        for (int i = 0; i < segments.size(); i++) {
            String dir = dirs.get(start + i);
            switch (segments.get(i)) {
                case TemplateSegment.Literal(String value) -> {
                    if (value.equals(dir) == false) {
                        return null;
                    }
                }
                case TemplateSegment.Placeholder(String name) -> {
                    String surfaced = ReservedPartitionNames.surface(name);
                    boolean isTarget = column.equals(surfaced);
                    if (isTarget == false && allBindings == null) {
                        continue;
                    }
                    String decoded = HivePartitionDetector.decodePartitionValue(dir);
                    if (allBindings != null) {
                        if (allBindings.containsKey(surfaced)) {
                            String previous = allBindings.get(surfaced);
                            if (previous != null && previous.equals(decoded) == false) {
                                return null;
                            }
                        }
                        allBindings.put(surfaced, decoded);
                    }
                    if (isTarget) {
                        if (bound != null && bound.equals(decoded) == false) {
                            return null;
                        }
                        bound = decoded;
                    }
                }
                case TemplateSegment.Composite composite -> {
                    String[] found = { bound };
                    int res = composite.matchAndDecode(dir, (key, val) -> {
                        if (allBindings != null) {
                            if (allBindings.containsKey(key)) {
                                String previous = allBindings.get(key);
                                if (previous != null && previous.equals(val) == false) {
                                    return false;
                                }
                            }
                            allBindings.put(key, val);
                        }
                        if (column.equals(key) == false) {
                            return true;
                        }
                        if (found[0] != null && found[0].equals(val) == false) {
                            return false;
                        }
                        found[0] = val;
                        return true;
                    });
                    if (res < 0) {
                        return null;
                    }
                    bound = found[0];
                }
            }
        }
        return bound;
    }

    private static boolean hasDuplicatePlaceholder(List<TemplateSegment> segments) {
        Set<String> seen = new HashSet<>();
        for (TemplateSegment segment : segments) {
            switch (segment) {
                case TemplateSegment.Literal ignored -> {
                }
                case TemplateSegment.Placeholder(String name) -> {
                    if (seen.add(ReservedPartitionNames.surface(name)) == false) {
                        return true;
                    }
                }
                case TemplateSegment.Composite composite -> {
                    for (String surfaced : composite.surfacedNames()) {
                        if (seen.add(surfaced) == false) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    private static int pathDepth(StoragePath storagePath) {
        return directorySegments(storagePath.path()).size();
    }

    /**
     * Writes this file's template column tokens into {@code rawValues}. A repeated placeholder must bind the
     * same decoded value. A {@link TemplateSegment.Composite} mismatch leaves that segment's columns unbound
     * ({@code null}) and records the mismatch rather than failing detection for the whole dataset. Returns
     * {@code false} when the path is shorter than the template, a literal does not match, or a repeated
     * placeholder disagrees with itself.
     */
    private boolean fillColumns(
        StoragePath storagePath,
        String[][] rawValues,
        int fileIndex,
        boolean[] written,
        MismatchTracker mismatches
    ) {
        Arrays.fill(written, false);
        List<String> dirs = directorySegments(storagePath.path());
        if (dirs.size() < segments.size()) {
            return false;
        }
        int startIdx = dirs.size() - segments.size();
        for (int i = 0; i < segments.size(); i++) {
            String dir = dirs.get(startIdx + i);
            switch (segments.get(i)) {
                case TemplateSegment.Literal(String value) -> {
                    if (value.equals(dir) == false) {
                        return false;
                    }
                }
                case TemplateSegment.Placeholder(String name) -> {
                    int col = columnIndex(name);
                    String decoded = HivePartitionDetector.decodePartitionValue(dir);
                    if (bindColumnValue(rawValues, col, fileIndex, written, decoded) == false) {
                        return false;
                    }
                }
                case TemplateSegment.Composite composite -> {
                    int res = composite.matchAndDecode(
                        dir,
                        (name, val) -> bindColumnValue(rawValues, columnIndex(name), fileIndex, written, val)
                    );
                    if (res == 0) {
                        mismatches.record(dir);
                    } else if (res < 0) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    private static boolean bindColumnValue(String[][] rawValues, int col, int fileIndex, boolean[] written, String decoded) {
        // A null token does not count as a previous binding: the map put in the old detector
        // overwrote it and only rejected a non-null value that disagreed.
        if (written[col]) {
            String previous = rawValues[col][fileIndex];
            if (previous != null && previous.equals(decoded) == false) {
                return false;
            }
        }
        rawValues[col][fileIndex] = decoded;
        written[col] = true;
        return true;
    }

    private int columnIndex(String name) {
        for (int i = 0; i < columnNames.size(); i++) {
            if (columnNames.get(i).equals(name)) {
                return i;
            }
        }
        throw new IllegalStateException("template column [" + name + "] missing from column list");
    }

    /**
     * Splits {@code partition_path} into placeholders, composites, and literals. Lenient by design
     * for query, inline, and stored-template paths: malformed braces, glob metacharacters in composite
     * literal parts, segments exceeding {@value #MAX_COMPOSITE_PLACEHOLDERS} placeholders, or adjacent
     * placeholders outside the fixed-width temporal names ({@code year}=4, {@code month}/{@code day}/
     * {@code hour}/{@code minute}=2) degrade to {@link TemplateSegment.Literal} rather than throwing.
     * Registration-time rejection calls {@link #parseTemplateStrict(String)}.
     */
    public static List<TemplateSegment> parseTemplate(String template) {
        return parseTemplate(template, false);
    }

    static List<TemplateSegment> parseTemplateStrict(String template) {
        return parseTemplate(template, true);
    }

    private static List<TemplateSegment> parseTemplate(String template, boolean strict) {
        if (template == null || template.isEmpty()) {
            return List.of();
        }
        List<TemplateSegment> parsed = new ArrayList<>();
        for (String segment : template.split("/")) {
            if (segment.isEmpty()) {
                continue;
            }
            parsed.add(parseSegment(template, segment, strict));
        }
        return parsed;
    }

    private static TemplateSegment parseSegment(String template, String segment, boolean strict) {
        if (segment.indexOf('{') < 0 && segment.indexOf('}') < 0) {
            if (strict && StoragePath.containsGlobMetacharacter(segment)) {
                throw pathException(template, globSegmentDetail(segment));
            }
            return new TemplateSegment.Literal(segment);
        }
        List<TemplateSegment.Composite.Part> parts = new ArrayList<>();
        int placeholderCount = 0;
        int pos = 0;
        int len = segment.length();
        while (pos < len) {
            int open = segment.indexOf('{', pos);
            int close = segment.indexOf('}', pos);
            if (close >= 0 && (open < 0 || close < open)) {
                return failOrLiteral(template, segment, "unbalanced '}' in segment [" + segment + "]", strict);
            }
            if (open < 0 || open > pos) {
                String lit = open < 0 ? segment.substring(pos) : segment.substring(pos, open);
                if (StoragePath.containsGlobMetacharacter(lit)) {
                    return failOrLiteral(template, segment, globSegmentDetail(lit), strict);
                }
                parts.add(new TemplateSegment.Composite.Part.Literal(lit));
                if (open < 0) {
                    break;
                }
            }
            if (close < 0) {
                return failOrLiteral(template, segment, "unbalanced '{' in segment [" + segment + "]", strict);
            }
            String inside = segment.substring(open + 1, close);
            if (inside.isEmpty() || isWord(inside) == false) {
                return failOrLiteral(template, segment, "invalid placeholder [{" + inside + "}] in segment [" + segment + "]", strict);
            }
            parts.add(new TemplateSegment.Composite.Part.Placeholder(inside));
            placeholderCount++;
            pos = close + 1;
        }
        if (placeholderCount == 0) {
            return new TemplateSegment.Literal(segment);
        }
        if (parts.size() == 1 && parts.getFirst() instanceof TemplateSegment.Composite.Part.Placeholder(String name)) {
            return new TemplateSegment.Placeholder(name);
        }
        if (placeholderCount > MAX_COMPOSITE_PLACEHOLDERS) {
            return failOrLiteral(
                template,
                segment,
                "segment [" + segment + "] has [" + placeholderCount + "] placeholders; maximum is [" + MAX_COMPOSITE_PLACEHOLDERS + "]",
                strict
            );
        }
        for (int i = 0; i < parts.size(); i++) {
            if (parts.get(i) instanceof TemplateSegment.Composite.Part.Placeholder(String name)) {
                boolean prevPlaceholder = i > 0 && parts.get(i - 1) instanceof TemplateSegment.Composite.Part.Placeholder;
                boolean nextPlaceholder = i + 1 < parts.size() && parts.get(i + 1) instanceof TemplateSegment.Composite.Part.Placeholder;
                if ((prevPlaceholder || nextPlaceholder) && fixedWidthFor(name) < 0) {
                    return failOrLiteral(
                        template,
                        segment,
                        "adjacent placeholders in segment ["
                            + segment
                            + "] require fixed-width temporal names (year, month, day, hour, minute); found [{"
                            + name
                            + "}]",
                        strict
                    );
                }
            }
        }
        return TemplateSegment.Composite.of(List.copyOf(parts));
    }

    private static TemplateSegment failOrLiteral(String template, String segment, String detail, boolean strict) {
        if (strict) {
            throw pathException(template, detail);
        }
        return new TemplateSegment.Literal(segment);
    }

    private static IllegalArgumentException pathException(String template, String detail) {
        return new IllegalArgumentException("[" + PartitionConfig.CONFIG_PARTITIONING_PATH + "] [" + template + "] " + detail);
    }

    private static String globSegmentDetail(String literalPart) {
        return "has a glob-shaped segment ["
            + literalPart
            + "]; a non-placeholder segment is a required directory name, such as [junk] in [{year}/junk/{month}]";
    }

    private static boolean isWord(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            boolean wordChar = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
            if (wordChar == false) {
                return false;
            }
        }
        return true;
    }

    private static int fixedWidthFor(String name) {
        return switch (name) {
            case "year" -> 4;
            case "month", "day", "hour", "minute" -> 2;
            default -> -1;
        };
    }

    /** Whether {@code template} is a legacy whole-segment template eligible under {@code AUTO}. */
    public static boolean isAutoUsableTemplate(@Nullable String template) {
        if (template == null || template.isEmpty()) {
            return false;
        }
        boolean hasPlaceholder = false;
        for (TemplateSegment segment : parseTemplate(template)) {
            if (segment instanceof TemplateSegment.Composite) {
                return false;
            }
            if (segment instanceof TemplateSegment.Placeholder) {
                hasPlaceholder = true;
            }
        }
        return hasPlaceholder;
    }

    public static List<String> parseTemplateColumns(String template) {
        List<String> columns = new ArrayList<>();
        for (TemplateSegment segment : parseTemplate(template)) {
            switch (segment) {
                case TemplateSegment.Placeholder(String name) -> columns.add(name);
                case TemplateSegment.Composite composite -> {
                    for (TemplateSegment.Composite.Part part : composite.parts()) {
                        if (part instanceof TemplateSegment.Composite.Part.Placeholder(String name)) {
                            columns.add(name);
                        }
                    }
                }
                case TemplateSegment.Literal ignored -> {
                }
            }
        }
        return columns;
    }

    List<String> columnNames() {
        return columnNames;
    }

    String template() {
        return template;
    }

    /**
     * Whether {@code globPart} is a fixed-depth TEMPLATE walk shape: no {@code **}, every directory
     * slot is either {@code *}, a glob-free literal, or a {@code prefix*} slot (as produced by
     * composite prefix splicing such as {@code dt=*}), and at least one wildcard directory slot
     * ({@code *} or {@code prefix*}) remains. An empty slot (a double slash in the glob) is not a
     * literal: detection skips empty path segments, so treating it as a placeholder binding
     * misaligns later filters. Alignment against the prefix is {@link #walkLayout}; this is only
     * the glob-side gate.
     */
    public static boolean walkableGlob(String glob) {
        if (glob == null || glob.isEmpty() || glob.contains("**")) {
            return false;
        }
        String[] parts = glob.split("/");
        if (parts.length < 2) {
            return false;
        }
        boolean starDir = false;
        for (int i = 0; i < parts.length - 1; i++) {
            boolean prefixStar = isPrefixStarDirSegment(parts[i]);
            if (isSimpleDirSegment(parts[i]) == false && prefixStar == false) {
                return false;
            }
            if ("*".equals(parts[i]) || prefixStar) {
                starDir = true;
            }
        }
        return starDir;
    }

    /**
     * Maps remaining glob-directory levels onto {@code template} by the same right-alignment rewrite
     * and {@link #columnValue} use. {@code null} when the glob is not a fixed-depth walk, the prefix
     * plus glob cannot cover the template, a glob literal disagrees with a template literal, or two
     * spellings of the same placeholder disagree.
     * <p>
     * A glob-free literal at a placeholder (an exact-string splice such as region {@code us-east-1}
     * while a numeric account stays {@code *}) is a pre-bound value, not a reject. The walk still
     * enumerates remaining {@code *} placeholders. Two prefix dirs for the same placeholder that
     * decode differently used to last-win; that now returns {@code null}.
     */
    @Nullable
    public static WalkLayout walkLayout(StoragePath prefix, String glob, String template) {
        if (prefix == null || walkableGlob(glob) == false || template == null || template.isEmpty()) {
            return null;
        }
        List<TemplateSegment> segments = parseTemplate(template);
        if (hasPlaceholder(segments) == false) {
            return null;
        }
        String[] globParts = glob.split("/");
        int globDirCount = globParts.length - 1;
        List<String> prefixDirs = nonEmptySegments(prefix.path());
        int fullDirCount = prefixDirs.size() + globDirCount;
        if (fullDirCount < segments.size()) {
            return null;
        }
        int offset = fullDirCount - segments.size();
        LinkedHashMap<String, String> prefixBindings = new LinkedHashMap<>();
        for (int t = 0; t < segments.size(); t++) {
            int fullIdx = offset + t;
            if (fullIdx >= prefixDirs.size()) {
                break;
            }
            String dir = prefixDirs.get(fullIdx);
            switch (segments.get(t)) {
                case TemplateSegment.Placeholder(String name) -> {
                    if (bindIfAgree(
                        prefixBindings,
                        ReservedPartitionNames.surface(name),
                        HivePartitionDetector.decodePartitionValue(dir)
                    ) == false) {
                        return null;
                    }
                }
                case TemplateSegment.Composite composite -> {
                    if (composite.matchAndDecode(dir, (k, v) -> bindIfAgree(prefixBindings, k, v)) <= 0) {
                        return null;
                    }
                }
                case TemplateSegment.Literal(String value) -> {
                    if (value.equals(dir) == false) {
                        return null;
                    }
                }
            }
        }
        List<WalkLayout.Level> levels = new ArrayList<>(globDirCount);
        Set<String> keys = new HashSet<>();
        boolean placeholderLevel = false;
        for (int i = 0; i < globDirCount; i++) {
            int templateIdx = prefixDirs.size() + i - offset;
            if (templateIdx < 0) {
                if (isPrefixStarDirSegment(globParts[i])) {
                    return null;
                }
                levels.add(WalkLayout.Level.FREE);
                continue;
            }
            switch (segments.get(templateIdx)) {
                case TemplateSegment.Placeholder(String name) -> {
                    String surface = ReservedPartitionNames.surface(name);
                    if ("*".equals(globParts[i])) {
                        levels.add(WalkLayout.Level.placeholder(surface));
                        keys.add(surface);
                        placeholderLevel = true;
                    } else if (isPrefixStarDirSegment(globParts[i])) {
                        return null;
                    } else {
                        // Exact string already in this slot. globSpelled skip is the glob text (raw);
                        // prefixBindings stores the decoded value for {x}/{x} / prefix agreement.
                        if (bindIfAgree(prefixBindings, surface, HivePartitionDetector.decodePartitionValue(globParts[i])) == false) {
                            return null;
                        }
                        levels.add(WalkLayout.Level.globSpelled(globParts[i]));
                    }
                }
                case TemplateSegment.Composite composite -> {
                    if ("*".equals(globParts[i]) || isPrefixStarDirSegment(globParts[i])) {
                        String globPrefix = "*".equals(globParts[i]) ? null : globParts[i].substring(0, globParts[i].length() - 1);
                        if (globPrefix != null && composite.mandatoryLiteralPrefix().startsWith(globPrefix) == false) {
                            return null;
                        }
                        levels.add(WalkLayout.Level.composite(composite.distinctSurfacedNames(), composite, globPrefix));
                        keys.addAll(composite.distinctSurfacedNames());
                        placeholderLevel = true;
                    } else if (composite.matchAndDecode(globParts[i], (k, v) -> bindIfAgree(prefixBindings, k, v)) <= 0) {
                        return null;
                    } else {
                        levels.add(WalkLayout.Level.globSpelled(globParts[i]));
                    }
                }
                case TemplateSegment.Literal(String value) -> {
                    if (isPrefixStarDirSegment(globParts[i])) {
                        return null;
                    }
                    if ("*".equals(globParts[i]) == false && value.equals(globParts[i]) == false) {
                        return null;
                    }
                    if ("*".equals(globParts[i])) {
                        levels.add(WalkLayout.Level.literal(value));
                    } else {
                        levels.add(WalkLayout.Level.globSpelled(globParts[i]));
                    }
                }
            }
        }
        if (placeholderLevel == false) {
            return null;
        }
        return new WalkLayout(List.copyOf(levels), Set.copyOf(keys), Map.copyOf(prefixBindings), offset, List.copyOf(segments));
    }

    /** {@code false} when {@code key} is already bound to a different decoded spelling. */
    private static boolean bindIfAgree(LinkedHashMap<String, String> into, String key, String decoded) {
        String previous = into.put(key, decoded);
        return previous == null || previous.equals(decoded);
    }

    private static boolean hasPlaceholder(List<TemplateSegment> segments) {
        for (TemplateSegment segment : segments) {
            if (segment instanceof TemplateSegment.Placeholder || segment instanceof TemplateSegment.Composite) {
                return true;
            }
        }
        return false;
    }

    private static boolean isSimpleDirSegment(String segment) {
        return "*".equals(segment) || (segment.isEmpty() == false && StoragePath.containsGlobMetacharacter(segment) == false);
    }

    private static boolean isPrefixStarDirSegment(String segment) {
        return segment.length() > 1
            && segment.endsWith("*")
            && StoragePath.containsGlobMetacharacter(segment.substring(0, segment.length() - 1)) == false;
    }

    /** Non-empty path segments, filename not dropped — a directory path keeps its last folder. */
    static List<String> nonEmptySegments(String path) {
        if (path == null || path.isEmpty()) {
            return List.of();
        }
        List<String> nonEmpty = new ArrayList<>();
        for (String segment : path.split("/")) {
            if (segment.isEmpty() == false) {
                nonEmpty.add(segment);
            }
        }
        return nonEmpty;
    }

    /**
     * Remaining glob-directory roles for a TEMPLATE walk. {@link #prefixBindings()} are placeholders
     * already spelled in the listing prefix or as a glob-free literal in a remaining slot (exact-string
     * splice); {@link #bindings(String)} adds folders listed so far, including the current directory.
     */
    public record WalkLayout(
        List<Level> levels,
        Set<String> placeholderKeys,
        Map<String, String> prefixBindings,
        int dirOffset,
        List<TemplateSegment> segments
    ) {
        public Level level(int walkLevel) {
            return levels.get(walkLevel);
        }

        public int depth() {
            return levels.size();
        }

        /**
         * Template placeholder bindings of a directory path, using this layout's right-align offset
         * so a partial path does not bind the wrong slots. Filename is kept — a directory path's last
         * folder is a value. For a file path use {@link #fileBindings}.
         */
        public Map<String, String> bindings(String directoryPath) {
            return bindingsFrom(nonEmptySegments(directoryPath));
        }

        /**
         * Same as {@link #bindings(String)} with the leaf name dropped, so a file
         * {@code year=2024/2025/a.parquet} binds {@code {year}} to {@code 2025} not {@code a.parquet}.
         */
        public Map<String, String> fileBindings(String filePath) {
            return bindingsFrom(directorySegments(filePath));
        }

        private Map<String, String> bindingsFrom(List<String> dirs) {
            LinkedHashMap<String, String> into = new LinkedHashMap<>(prefixBindings);
            for (int t = 0; t < segments.size(); t++) {
                int fullIdx = dirOffset + t;
                if (fullIdx >= dirs.size()) {
                    break;
                }
                switch (segments.get(t)) {
                    case TemplateSegment.Placeholder(String name) -> into.put(
                        ReservedPartitionNames.surface(name),
                        HivePartitionDetector.decodePartitionValue(dirs.get(fullIdx))
                    );
                    case TemplateSegment.Composite composite -> composite.matchAndDecode(dirs.get(fullIdx), (k, v) -> {
                        into.put(k, v);
                        return true;
                    });
                    case TemplateSegment.Literal ignored -> {
                    }
                }
            }
            return into;
        }

        /** One remaining glob-directory slot. */
        public record Level(
            List<String> names,
            @Nullable String literal,
            boolean globSpelled,
            @Nullable TemplateSegment.Composite composite,
            @Nullable String globPrefix
        ) {
            static final Level FREE = new Level(List.of(), null, false, null, null);

            static Level placeholder(String name) {
                return new Level(List.of(name), null, false, null, null);
            }

            static Level composite(List<String> names, TemplateSegment.Composite composite, @Nullable String globPrefix) {
                return new Level(List.copyOf(names), null, false, composite, globPrefix);
            }

            /** Template literal filled from a {@code *} glob slot: a sibling folder withdraws. */
            static Level literal(String value) {
                return new Level(List.of(), value, false, null, null);
            }

            /**
             * Glob already spelled this name: a sibling cannot match and is skipped.
             * Skip compares this raw glob text to {@code objectName()}; decoded agreement lives in
             * {@link WalkLayout#prefixBindings()}.
             */
            static Level globSpelled(String value) {
                return new Level(List.of(), value, true, null, null);
            }

            public boolean isPlaceholder() {
                return names.isEmpty() == false;
            }

            public boolean isComposite() {
                return composite != null;
            }

            public boolean isLiteral() {
                return literal != null;
            }

            public boolean matchesGlobPrefix(String folderName) {
                return globPrefix == null || folderName.startsWith(globPrefix);
            }

            @Nullable
            public List<Map.Entry<String, String>> extractValues(String folderName) {
                if (composite != null) {
                    return composite.extractBindings(folderName);
                }
                if (names.size() == 1) {
                    return List.of(Map.entry(names.getFirst(), HivePartitionDetector.decodePartitionValue(folderName)));
                }
                return List.of();
            }
        }
    }
}
