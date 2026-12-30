/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/**
 * Single source of truth for resolving format names from dataset configuration.
 * <p>
 * Both the optimizer ({@code PushFiltersToSource}) and execution ({@code FileSourceFactory})
 * need to resolve which format reader to use for a given query. This class centralises that
 * logic so the two code paths cannot diverge.
 * <p>
 * Resolution priority:
 * <ol>
 *   <li>{@code reader} config key — reader alias mapped to format name</li>
 *   <li>{@code format} config key: explicit format override (the sentinel {@link #FORMAT_AUTO}
 *       and an empty value mean "no override" and fall through to pattern inference)</li>
 *   <li>The unique format implied by the resource pattern (comma segments and brace alternatives on
 *       each object name). Compression suffixes are not a second type ({@code *.csv} and {@code *.csv.gz}
 *       are both csv). Zero or two-plus implied formats are refused — the caller must set {@code format}
 *       or split datasets.</li>
 * </ol>
 * <p>
 * An explicit {@code reader}/{@code format} override selects the format but does not opt the resource out
 * of compression detection: {@link #resolveReader} still composes the named format with the resource's
 * outer compression suffix (e.g. {@code format: csv} over {@code hits.csv.gz} still decompresses), routing
 * through {@link FormatReaderRegistry#byNameForObject} rather than a bare name lookup.
 */
public final class FormatNameResolver {

    public static final String CONFIG_FORMAT = "format";
    static final String CONFIG_READER = "reader";

    /**
     * Sentinel {@code format} value meaning "no explicit override, infer from the resource
     * extension". Shared with the dataset CRUD validator so the create path and this read path
     * treat {@code auto} identically. Without this, a stored {@code format=auto} would reach
     * {@code registry.byName("auto")} and throw.
     */
    public static final String FORMAT_AUTO = "auto";

    /** Reader alias accepted via the {@code reader} dataset setting for the Java parquet reader. */
    public static final String READER_JAVA = "java";
    /** Format name registered by the Java parquet reader. */
    public static final String FORMAT_PARQUET = "parquet";

    private static final Map<String, String> READER_ALIAS_TO_FORMAT = Map.of(READER_JAVA, FORMAT_PARQUET);

    private FormatNameResolver() {}

    /**
     * Normalizes a raw {@code format} value to its canonical stored form — {@code trim()} then
     * {@code toLowerCase(Locale.ROOT)} — or {@code null} when the value is absent. This is the single
     * source of the normalization, so the create-time storage representation and the query-time
     * resolution cannot drift. Unlike {@link #parseExplicitFormat} it does <em>not</em> collapse the
     * {@link #FORMAT_AUTO} sentinel: the CRUD validator stores {@code auto} verbatim so it round-trips,
     * whereas the read path treats it as "infer from the extension".
     */
    @Nullable
    public static String normalizeFormatValue(Object raw) {
        return raw == null ? null : raw.toString().trim().toLowerCase(Locale.ROOT);
    }

    /**
     * Resolves a raw {@code format} config value into a usable format name, or returns {@code null}
     * when the value means "infer from the resource extension" (blank, or the {@link #FORMAT_AUTO}
     * sentinel). Normalizes via {@link #normalizeFormatValue}, so a value accepted here resolves
     * identically at query time.
     *
     * <p>This is the single source of truth for {@code format} sentinel handling. Both the CRUD
     * validator ({@code FileDataSourceValidator.explicitFormat}) and the query-time resolvers
     * ({@link #resolve}, {@link #resolveReader}) delegate here so new sentinels only need one edit.
     */
    @Nullable
    public static String parseExplicitFormat(Object raw) {
        String name = normalizeFormatValue(raw);
        if (name == null || name.isEmpty() || name.equals(FORMAT_AUTO)) {
            return null;
        }
        return name;
    }

    /**
     * Resolves the format name from the WITH config map and/or the source path.
     * <p>
     * <b>Not compound-extension aware:</b> the extension fallback here is a naive last-dot, so a compound name like
     * {@code hits.csv.gz} resolves to the codec suffix {@code "gz"}, not {@code "csv"}. A caller that keys operator
     * dispatch or reader lookup on the format over a possibly-compressed resource must use {@link #datasetFormat}
     * (or {@link #resolveFormatName} / {@link #resolveReader}), which route through the compound-aware registry.
     * Kept for the config-override-only path ({@code FileSourceFactory#canHandle} with an explicit format passes an
     * empty source path).
     *
     * @return the format name (e.g. "parquet", "orc"), or null if undetermined
     */
    public static String resolve(Map<String, Object> config, String sourcePath) {
        if (config != null) {
            Object readerOverride = config.get(CONFIG_READER);
            if (readerOverride != null) {
                String alias = readerOverride.toString().trim().toLowerCase(Locale.ROOT);
                String formatName = READER_ALIAS_TO_FORMAT.get(alias);
                if (formatName != null) {
                    return formatName;
                }
            }
            String name = parseExplicitFormat(config.get(CONFIG_FORMAT));
            if (name != null) {
                return name;
            }
        }
        return formatFromExtension(sourcePath);
    }

    /**
     * Maps a reader alias to its format name.
     *
     * @return the format name, or null if the alias is not recognised
     */
    public static String readerAliasToFormat(String alias) {
        return READER_ALIAS_TO_FORMAT.get(alias);
    }

    public static Set<String> supportedReaderAliases() {
        return READER_ALIAS_TO_FORMAT.keySet();
    }

    /**
     * Resolves the format <em>name</em> (e.g. {@code "csv"}, {@code "parquet"}) using config and source path, routed
     * through the registry so it is compound-extension aware. Unlike {@link #resolve}, which last-dots the path and
     * would yield the compression codec suffix ({@code "gz"}) for a compound name like {@code hits.csv.gz}, this
     * delegates to {@link #resolveReader} and reads back {@link FormatReader#formatName()} —
     * {@link CompressionDelegatingFormatReader#formatName()} returns the wrapped format, so the result equals the
     * format name the inferred read path ({@code FileSourceFactory}) would produce. The strict resolver keys
     * operator-factory dispatch on the result, so it uses this rather than {@link #resolve} to avoid diverging from the
     * read path over a compressed resource.
     */
    public static String resolveFormatName(Map<String, Object> config, String objectName, FormatReaderRegistry registry) {
        return resolveReader(config, objectName, registry).formatName();
    }

    /**
     * Registry format name for cache-key identity: config {@code reader}/{@code format} first, then
     * the inner extension's claimed format with a compression suffix stripped. Does not wrap a codec
     * or instantiate the reader, so a whole-file-compression veto cannot throw. Returns {@code null}
     * when undetermined.
     */
    @Nullable
    public static String resolveFormatNameForIdentity(Map<String, Object> config, String objectName, FormatReaderRegistry registry) {
        String explicit = explicitFormatName(config);
        if (explicit != null) {
            return explicit;
        }
        if (registry == null) {
            return null;
        }
        return registry.formatNameForObject(objectName);
    }

    public static String datasetFormat(Map<String, Object> config, String resource, FormatReaderRegistry registry) {
        return datasetFormat(config, resource, candidate -> {
            if (registry == null) {
                return null;
            }
            try {
                return resolveFormatName(null, candidate, registry);
            } catch (FormatReaderRegistry.UnreadableObjectException e) {
                return null;
            }
        });
    }

    public static String datasetFormat(Map<String, Object> config, String resource, Function<String, String> impliedFormatOfObjectName) {
        String explicit = explicitFormatName(config);
        if (explicit != null) {
            return explicit;
        }
        Set<String> implied = new TreeSet<>();
        if (resource != null && resource.isEmpty() == false) {
            for (String segment : resourceSegments(resource)) {
                String objectName = objectNameOfSegment(segment);
                if (objectName.isEmpty()) {
                    continue;
                }
                for (String candidate : GlobExpander.expandBracesKeepingWildcards(objectName)) {
                    String format = impliedFormatOfObjectName.apply(candidate);
                    if (format != null) {
                        implied.add(format);
                    }
                }
            }
        }
        if (implied.size() != 1) {
            throw new IllegalArgumentException(ambiguousDatasetFormatMessage(implied));
        }
        return implied.iterator().next();
    }

    /**
     * Refuses a listed file whose own name implies a format the dataset does not read.
     * <p>
     * Checked once per distinct extension rather than once per file. With {@code config} absent, what a name
     * resolves to depends only on the part of it from the first dot - the extension chain, compression suffix and
     * all - so two names sharing that share an answer. The part before it cannot reach the decision. A name with
     * no dot has no extension to imply anything and is left to the per-object check, which allows it.
     * <p>
     * The saving is the point on a large dataset: a listing of ninety thousand parquet objects asks the registry
     * once, not ninety thousand times, and the walk is what a query pays before it reads a row.
     */
    public static void rejectConflictingListedFormats(FileList listing, String datasetFormat, FormatReaderRegistry registry) {
        if (listing == null || listing.isResolved() == false || registry == null) {
            return;
        }
        Set<String> checked = new HashSet<>();
        for (int i = 0; i < listing.fileCount(); i++) {
            StoragePath path = listing.path(i);
            String extension = extensionChainOf(path);
            // No extension to share: the per-object check decides this one on its own.
            if (extension == null || checked.add(extension)) {
                rejectConflictingObjectFormat(path, datasetFormat, registry);
            }
        }
    }

    /**
     * The part of an object name that decides which format it implies: everything from the first dot, lowercased.
     * {@code null} when the name carries no dot at all. Deliberately conservative - {@code a.b.parquet} keys apart
     * from {@code a.parquet}, which costs a second registry lookup and cannot produce a different answer than
     * checking the file itself would have.
     */
    @Nullable
    private static String extensionChainOf(StoragePath path) {
        String objectName = path == null ? null : path.objectName();
        if (objectName == null) {
            return null;
        }
        int firstDot = objectName.indexOf('.');
        return firstDot < 0 ? null : objectName.substring(firstDot).toLowerCase(Locale.ROOT);
    }

    /**
     * Speculative format-conflict check for warm cached listings. Checks cancellation every 256
     * entries and bounds its seen-suffix cache to 16 distinct entries; returns {@code true}
     * conservatively on conflict, reader veto, or cache overflow so callers decline warm paging
     * without failing the query.
     */
    public static boolean hasConflictingListedFormat(
        FileList listing,
        String datasetFormat,
        FormatReaderRegistry registry,
        @Nullable BooleanSupplier cancelled
    ) {
        if (listing == null || listing.isResolved() == false || registry == null) {
            return false;
        }
        Set<String> checked = new HashSet<>(16);
        for (int i = 0, count = listing.fileCount(); i < count; i++) {
            if ((i & 255) == 0 && cancelled != null && cancelled.getAsBoolean()) {
                throw new TaskCancelledException("cancelled");
            }
            StoragePath path = listing.path(i);
            String extension = extensionChainOf(path);
            try {
                if (extension == null) {
                    if (conflictingFormatMessage(path, datasetFormat, registry) != null) {
                        return true;
                    }
                } else if (checked.contains(extension) == false) {
                    if (checked.size() >= 16 || conflictingFormatMessage(path, datasetFormat, registry) != null) {
                        return true;
                    }
                    checked.add(extension);
                }
            } catch (IllegalArgumentException e) {
                return true;
            }
        }
        return false;
    }

    /**
     * Checks every comma-separated segment's full glob syntax and filename brace alternatives for an implied format
     * that conflicts with {@code datasetFormat}. Returns {@code false} when a segment cannot be parsed or fully
     * expanded for static checking (for example nested or oversized brace groups, invalid character classes, or
     * unparseable paths), or when a brace alternation mixes compatible and conflicting alternatives (for example
     * {@code *.{parquet,csv}} with explicit {@code parquet}), so callers that would skip listing fall back to the
     * normal listing path.
     */
    static boolean rejectConflictingResourceFormats(String resource, String datasetFormat, FormatReaderRegistry registry) {
        if (resource == null || resource.isEmpty() || registry == null) {
            return true;
        }
        for (String segment : resourceSegments(resource)) {
            if (isStaticallyValidSegmentGlob(segment) == false) {
                return false;
            }
            String objectName = objectNameOfSegment(segment);
            if (objectName.isEmpty()) {
                continue;
            }
            List<String> candidates = GlobExpander.expandBracesKeepingWildcards(objectName);
            String firstConflict = null;
            boolean hasCompatible = false;
            for (String candidate : candidates) {
                if (candidate.indexOf('{') >= 0 || candidate.indexOf('}') >= 0) {
                    return false;
                }
                String message = conflictingFormatMessage(candidate, datasetFormat, registry);
                if (message != null) {
                    if (firstConflict == null) {
                        firstConflict = message;
                    }
                } else {
                    hasCompatible = true;
                }
            }
            if (firstConflict != null) {
                if (hasCompatible && candidates.size() > 1) {
                    return false;
                }
                throw new IllegalArgumentException(firstConflict);
            }
        }
        return true;
    }

    private static boolean isStaticallyValidSegmentGlob(String segment) {
        StoragePath sp;
        try {
            sp = StoragePath.of(segment);
        } catch (IllegalArgumentException e) {
            return false;
        }
        String path = sp.path();
        if (path == null || path.isEmpty()) {
            return true;
        }
        try {
            GlobExpander.compileGlobMatcher(path);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    public static void rejectConflictingObjectFormat(StoragePath path, String datasetFormat, FormatReaderRegistry registry) {
        String message = conflictingFormatMessage(path, datasetFormat, registry);
        if (message != null) {
            throw new IllegalArgumentException(message);
        }
    }

    @Nullable
    private static String conflictingFormatMessage(StoragePath path, String datasetFormat, FormatReaderRegistry registry) {
        if (path == null || registry == null) {
            return null;
        }
        return conflictingFormatMessage(path.objectName(), datasetFormat, registry);
    }

    @Nullable
    private static String conflictingFormatMessage(@Nullable String objectName, String datasetFormat, FormatReaderRegistry registry) {
        if (registry == null || objectName == null || objectName.isEmpty()) {
            return null;
        }
        try {
            String inferred = resolveFormatName(null, objectName, registry);
            return inferred.equalsIgnoreCase(datasetFormat) ? null : listedFormatConflictMessage(objectName, inferred, datasetFormat);
        } catch (FormatReaderRegistry.UnreadableObjectException e) {
            return null;
        }
    }

    public static String ambiguousDatasetFormatMessage() {
        return "Cannot determine a single format for the dataset resource; "
            + "set the dataset's [format] setting, or split mixed formats into separate datasets.";
    }

    static String ambiguousDatasetFormatMessage(Set<String> implied) {
        if (implied == null || implied.isEmpty()) {
            return ambiguousDatasetFormatMessage();
        }
        return "Cannot determine a single format for the dataset resource: implied formats "
            + implied
            + "; set the dataset's [format] setting, or split mixed formats into separate datasets.";
    }

    public static String listedFormatConflictMessage(String objectName, String inferred, String datasetFormat) {
        return "["
            + objectName
            + "] has format ["
            + inferred
            + "] which differs from the dataset format ["
            + datasetFormat
            + "]; split mixed formats into separate datasets, or tighten the resource pattern.";
    }

    @Nullable
    public static String explicitFormatName(@Nullable Map<String, Object> config) {
        if (config == null) {
            return null;
        }
        Object readerOverride = config.get(CONFIG_READER);
        if (readerOverride != null) {
            String alias = readerOverride.toString().trim().toLowerCase(Locale.ROOT);
            String formatName = READER_ALIAS_TO_FORMAT.get(alias);
            if (formatName == null) {
                throw new IllegalArgumentException("Unknown reader [" + alias + "]; supported values: " + supportedReaderAliases());
            }
            return formatName;
        }
        return parseExplicitFormat(config.get(CONFIG_FORMAT));
    }

    /**
     * Top-level comma segments for object-store resources; HTTP/HTTPS never treat commas as list separators.
     */
    private static List<String> resourceSegments(String resource) {
        try {
            StoragePath sp = StoragePath.of(resource);
            if (sp.scheme().equalsIgnoreCase("http") || sp.scheme().equalsIgnoreCase("https")) {
                return List.of(resource);
            }
        } catch (IllegalArgumentException e) {
            // Not a parseable URI — still split on top-level commas.
        }
        return GlobExpander.commaSegments(resource);
    }

    private static String objectNameOfSegment(String segment) {
        try {
            String objectName = StoragePath.of(segment).objectName();
            return objectName == null ? "" : objectName;
        } catch (IllegalArgumentException e) {
            return segment;
        }
    }

    /**
     * Resolves the format reader using config and source path, looking up the result in the registry.
     * <p>
     * Config-based overrides ({@code reader}, {@code format}) are resolved via {@link #resolve} and looked
     * up by name through {@link FormatReaderRegistry#byNameForObject}, which composes the named format with
     * {@code objectName}'s outer compression suffix (if any) exactly like the extension-based path — an
     * explicit override selects the format but does not opt the resource out of compression detection.
     * Extension-based resolution delegates to {@link FormatReaderRegistry#byExtension} which handles
     * compound extensions (e.g. {@code .ndjson.bz}) and compression codecs.
     */
    public static FormatReader resolveReader(Map<String, Object> config, String objectName, FormatReaderRegistry registry) {
        if (config != null) {
            Object readerOverride = config.get(CONFIG_READER);
            if (readerOverride != null) {
                String alias = readerOverride.toString().trim().toLowerCase(Locale.ROOT);
                String formatName = READER_ALIAS_TO_FORMAT.get(alias);
                if (formatName == null) {
                    throw new IllegalArgumentException("Unknown reader [" + alias + "]; supported values: " + supportedReaderAliases());
                }
                return registry.byNameForObject(formatName, objectName);
            }
            String name = parseExplicitFormat(config.get(CONFIG_FORMAT));
            if (name != null) {
                return registry.byNameForObject(name, objectName);
            }
        }
        return registry.byExtension(objectName);
    }

    /**
     * Extracts the file extension from an object name or path, stripping any trailing query
     * string ({@code ?}) or fragment ({@code #}) from within the extension substring.
     * Returns the clean extension without a leading dot and lowercased (e.g. {@code "csv"}),
     * or {@code null} when no usable extension is present.
     *
     * <p>Only the substring after the last dot is examined, so a {@code ?} or {@code #}
     * that precedes the last dot (e.g. a glob pattern like {@code day?.csv}) does not affect
     * the result. A special character that follows the last dot (e.g. {@code file.csv?versionId=abc})
     * is stripped, recovering the clean extension.
     *
     * <p>This is the single source of truth for extension extraction, shared by
     * {@link #formatFromExtension} and {@code FileDataSourceValidator} so the two paths
     * cannot diverge on extension handling.
     */
    @Nullable
    public static String extractCleanExtension(String objectName) {
        if (objectName == null) {
            return null;
        }
        // StoragePath.of() strips ?/# from the path for http/https (presigned URLs); for object-store
        // schemes ? and # are literal key characters and objectName() preserves them.
        String nameToScan;
        try {
            nameToScan = StoragePath.of(objectName).objectName();
        } catch (IllegalArgumentException e) {
            nameToScan = objectName;
        }
        if (nameToScan.isEmpty()) {
            return null;
        }
        int lastDot = nameToScan.lastIndexOf('.');
        if (lastDot < 0 || lastDot >= nameToScan.length() - 1) {
            return null;
        }
        String ext = nameToScan.substring(lastDot + 1);
        int queryStart = ext.indexOf('?');
        if (queryStart >= 0) {
            ext = ext.substring(0, queryStart);
        }
        int fragmentStart = ext.indexOf('#');
        if (fragmentStart >= 0) {
            ext = ext.substring(0, fragmentStart);
        }
        return ext.isEmpty() ? null : ext.toLowerCase(Locale.ROOT);
    }

    private static String formatFromExtension(String sourcePath) {
        return extractCleanExtension(sourcePath);
    }
}
