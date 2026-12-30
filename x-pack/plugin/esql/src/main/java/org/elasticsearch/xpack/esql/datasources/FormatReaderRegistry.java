/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.Build;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.DecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Registry for FormatReader implementations, keyed by format name and file extension.
 * Readers are created lazily on first access to avoid pulling in heavy dependencies at startup.
 * Supports compound extensions (e.g. .csv.gz) via {@link DecompressionCodecRegistry}.
 */
public class FormatReaderRegistry implements Closeable {

    /**
     * Whole-file compression codecs supported for text formats on release builds, keyed by
     * {@link DecompressionCodec#name()}. {@code uncompressed} is the no-codec path and so is not listed.
     * On snapshot builds the gate in {@link #wrapWithCodec} is bypassed, so any registered codec
     * resolves; the four codecs outside this set (bzip2, snappy, lz4, brotli) each return to the GA
     * surface once benchmarked.
     */
    public static final Set<String> GA_TEXT_CODECS = Set.of("gzip", "zstd");

    private final Map<String, Supplier<FormatReader>> byName = new ConcurrentHashMap<>();
    private final Map<String, Supplier<FormatReader>> byExtension = new ConcurrentHashMap<>();
    private final List<FormatReader> materialized = new ArrayList<>();
    private final DecompressionCodecRegistry codecRegistry;
    private volatile AdmissionTracker admissionTracker = AdmissionTracker.NOOP;
    private final NodeByteBudget nodeByteBudget;
    @Nullable
    private final ExternalByteCache externalByteCache;
    private volatile int maxDecompressionRatio = ExternalSourceSettings.MAX_DECOMPRESSION_RATIO.getDefault(Settings.EMPTY);
    private volatile int maxDecompressionRatioZstd = ExternalSourceSettings.MAX_DECOMPRESSION_RATIO_ZSTD.getDefault(Settings.EMPTY);

    public FormatReaderRegistry(DecompressionCodecRegistry codecRegistry) {
        this(codecRegistry, null, null);
    }

    public FormatReaderRegistry(DecompressionCodecRegistry codecRegistry, @Nullable NodeByteBudget nodeByteBudget) {
        this(codecRegistry, nodeByteBudget, null);
    }

    public FormatReaderRegistry(
        DecompressionCodecRegistry codecRegistry,
        @Nullable NodeByteBudget nodeByteBudget,
        @Nullable ExternalByteCache externalByteCache
    ) {
        this.codecRegistry = codecRegistry;
        this.nodeByteBudget = nodeByteBudget;
        this.externalByteCache = externalByteCache;
    }

    /** Shared node I/O byte tickets; {@code null} in tests that construct a registry without one. */
    @Nullable
    NodeByteBudget nodeByteBudget() {
        return nodeByteBudget;
    }

    public void setAdmissionTracker(AdmissionTracker admissionTracker) {
        this.admissionTracker = admissionTracker == null ? AdmissionTracker.NOOP : admissionTracker;
    }

    public void setMaxDecompressionRatio(int ratio) {
        this.maxDecompressionRatio = ratio;
    }

    public void setMaxDecompressionRatioZstd(int ratio) {
        this.maxDecompressionRatioZstd = ratio;
    }

    private int maxDecompressionRatio(DecompressionCodec codec) {
        return "zstd".equals(codec.name()) ? maxDecompressionRatioZstd : maxDecompressionRatio;
    }

    public void registerLazy(String formatName, FormatReaderFactory factory, Settings settings, BlockFactory blockFactory) {
        if (Strings.isNullOrEmpty(formatName)) {
            throw new IllegalArgumentException("Format name cannot be null or empty");
        }
        Check.notNull(factory, "Factory cannot be null");

        // Lazy supplier that creates the reader on first access and registers extensions
        Supplier<FormatReader> lazySupplier = new Supplier<>() {
            private volatile FormatReader instance;

            @Override
            public FormatReader get() {
                if (instance == null) {
                    synchronized (this) {
                        if (instance == null) {
                            FormatReader created = factory.create(settings, blockFactory, nodeByteBudget, externalByteCache);
                            created.bindAdmissionTracker(admissionTracker);
                            // Claim extension mappings before publishing the instance, under the same
                            // conflict rule as registerExtension: a reader-declared extension already
                            // owned by another format fails loudly instead of silently stealing the
                            // mapping. Claims are idempotent for this supplier (an extension the
                            // FormatSpec registered eagerly maps to this same supplier), so a retry
                            // after a conflict re-claims its own extensions harmlessly. On failure,
                            // the claims this attempt newly made are rolled back — a conflict on a
                            // later extension must not leave an earlier one owned by a reader that
                            // never published. Eager spec-declared claims predate this attempt and
                            // are left intact.
                            List<String> newlyClaimed = new ArrayList<>();
                            try {
                                for (String ext : created.fileExtensions()) {
                                    if (Strings.isNullOrEmpty(ext) == false && claimExtension(ext, this, formatName)) {
                                        newlyClaimed.add(normalizeExtension(ext));
                                    }
                                }
                            } catch (RuntimeException e) {
                                for (String claimed : newlyClaimed) {
                                    byExtension.remove(claimed, this);
                                }
                                throw e;
                            }
                            instance = created;
                            synchronized (materialized) {
                                materialized.add(created);
                            }
                        }
                    }
                }
                return instance;
            }
        };

        byName.put(formatName.toLowerCase(Locale.ROOT), lazySupplier);
    }

    public Supplier<FormatReader> unregister(String formatName) {
        if (Strings.isNullOrEmpty(formatName)) {
            return null;
        }
        return byName.remove(formatName.toLowerCase(Locale.ROOT));
    }

    public FormatReader byName(String formatName) {
        if (Strings.isNullOrEmpty(formatName)) {
            throw new IllegalArgumentException("Format name cannot be null or empty");
        }

        Supplier<FormatReader> supplier = byName.get(formatName.toLowerCase(Locale.ROOT));
        if (supplier == null) {
            // The ONE place where "the plugin providing this format may not be installed" is correct advice: we
            // get here for a format name this registry does not know -- a plugin absent or feature-gated on this
            // node, or a typo'd query-time override, which reaches us unvalidated because query config can carry
            // `format` without passing the PUT-time dataset validator. Do not repeat the advice on the extension
            // paths, where the storage side is already proven and only the format failed.
            throw new IllegalArgumentException(
                "No reader registered for format ["
                    + formatName
                    + "]; the plugin providing it may not be installed. Registered formats: "
                    + new TreeSet<>(byName.keySet())
                    + "."
            );
        }
        return supplier.get();
    }

    /**
     * Look up a format reader by name, returning null if not registered.
     * Use for speculative lookups where a missing format is normal (e.g., optimizer probing).
     */
    public FormatReader findByName(String formatName) {
        if (Strings.isNullOrEmpty(formatName)) {
            return null;
        }
        Supplier<FormatReader> supplier = byName.get(formatName.toLowerCase(Locale.ROOT));
        return supplier != null ? supplier.get() : null;
    }

    public void registerExtension(String extension, String formatName) {
        Supplier<FormatReader> supplier = byName.get(formatName.toLowerCase(Locale.ROOT));
        Check.notNull(supplier, "Cannot register extension [{}] -- format [{}] not registered", extension, formatName);
        claimExtension(extension, supplier, formatName);
    }

    /**
     * Claims {@code extension} for {@code supplier}, throwing if a different supplier already owns it.
     * The single write path to {@link #byExtension}: both the eager spec-declared registration
     * ({@link #registerExtension}) and the lazy reader-declared one (inside {@link #registerLazy}'s
     * supplier) go through it, so neither can silently overwrite the other's claim — an extension
     * claimed by two formats would otherwise validate against one format at PUT and read as the other
     * at query time. Re-claiming with the same supplier is a no-op.
     *
     * @return {@code true} when this call inserted the mapping, {@code false} for an idempotent
     *         re-claim — so {@code registerLazy}'s supplier can roll back exactly the claims a
     *         failed materialization attempt made, and no others.
     */
    private boolean claimExtension(String extension, Supplier<FormatReader> supplier, String formatName) {
        String normalizedExt = normalizeExtension(extension);
        Supplier<FormatReader> existing = byExtension.putIfAbsent(normalizedExt, supplier);
        if (existing != null && existing != supplier) {
            // Find the name of the format that already owns this extension for a clear error message.
            String existingFormat = byName.entrySet()
                .stream()
                .filter(e -> e.getValue() == existing)
                .map(Map.Entry::getKey)
                .findFirst()
                .orElse("unknown");
            throw new IllegalStateException(
                "conflicting formats for extension [" + normalizedExt + "]: [" + existingFormat + "] vs [" + formatName + "]"
            );
        }
        return existing == null;
    }

    /** Lower-cases {@code extension} and ensures a leading dot — the canonical key form of {@link #byExtension}. */
    private static String normalizeExtension(String extension) {
        String normalized = extension.toLowerCase(Locale.ROOT);
        return normalized.startsWith(".") ? normalized : "." + normalized;
    }

    public FormatReader byExtension(String objectName) {
        return byExtension(objectName, objectName);
    }

    /**
     * Format name claimed by {@code objectName}'s inner extension, with a compression suffix stripped.
     * Does not wrap a codec or instantiate the reader, so a whole-file-compression veto cannot throw.
     * Returns {@code null} when the name is empty or the inner extension is unregistered.
     */
    @Nullable
    public String formatNameForObject(String objectName) {
        if (Strings.isNullOrEmpty(objectName)) {
            return null;
        }
        String name = objectName;
        if (codecRegistry != null) {
            String stripped = codecRegistry.stripCompressionSuffix(name);
            if (stripped != null) {
                name = stripped;
            }
        }
        String extension = trailingExtension(name);
        if (extension == null) {
            return null;
        }
        Supplier<FormatReader> supplier = byExtension.get(extension);
        if (supplier == null) {
            return null;
        }
        return byName.entrySet().stream().filter(e -> e.getValue() == supplier).map(Map.Entry::getKey).findFirst().orElse(null);
    }

    /**
     * @param objectName   the name being resolved; the compound-extension branch strips it down as it recurses
     * @param originalName  the name the CALLER asked about, carried through untouched. Failures must report it and
     *                      not the stripped intermediate, which names a file that does not exist and would give the
     *                      same object a different answer here than on the resolver path.
     */
    private FormatReader byExtension(String objectName, String originalName) {
        if (Strings.isNullOrEmpty(objectName)) {
            throw new IllegalArgumentException("Object name cannot be null or empty");
        }

        String extension = trailingExtension(objectName);
        if (extension == null) {
            // Same condition, same builder: an extensionless object is one more shape of "cannot work out how
            // to read this", and must not answer differently just because it failed one branch earlier.
            throw unreadableObject(originalName, originalName);
        }

        // Check for compound extension (e.g. .csv.gz)
        if (codecRegistry != null) {
            String stripped = codecRegistry.stripCompressionSuffix(objectName);
            if (stripped != null) {
                FormatReader inner = byExtension(stripped, originalName);
                DecompressionCodec codec = codecRegistry.byExtension(extension);
                if (codec != null) {
                    return wrapWithCodec(inner, codec, extension, objectName);
                }
            }
        }

        Supplier<FormatReader> supplier = byExtension.get(extension);
        if (supplier == null) {
            throw unreadableObject(originalName, originalName);
        }
        return supplier.get();
    }

    /**
     * Raised when {@link #byExtension} cannot map an object name to a reader (no extension, or an
     * extension the registry does not claim). Distinct from {@link #wrapWithCodec} vetoes, which are
     * also {@link IllegalArgumentException} but name a real format/codec incompatibility rather than
     * an unreadable name. Dataset CRUD swallows only this type so a veto surfaces as a validation
     * error instead of the generic "cannot determine format; set format" hint.
     */
    public static final class UnreadableObjectException extends IllegalArgumentException {
        UnreadableObjectException(String message) {
            super(message);
        }
    }

    /**
     * The single builder for "we cannot work out how to read this". Both the resolver's factory-selection
     * failure and this registry's own extension lookup raise it, so one condition cannot produce two
     * differently-worded answers depending on which layer caught it.
     * <p>
     * It lives here because this registry owns the vocabulary AND the claiming decision: {@code canHandle}
     * consults {@link #hasExtension}/{@link #hasFormat}, i.e. these very maps. Sourcing the message from
     * {@link DataSourceCapabilities} instead would let it disagree with what actually claims — capabilities is
     * built from {@code FormatSpec} declarations alone, so an extension a reader declares only via
     * {@code FormatReader#fileExtensions()} would be absent from it while this registry, and therefore
     * {@code canHandle}, honours it. Sourcing the message from the claiming maps means such a reader
     * cannot make the advice lie.
     *
     * @param displayPath quoted back to the user; never the full location, which the user may not be allowed to see
     * @param objectName  the object name to diagnose the extension from
     */
    UnreadableObjectException unreadableObject(String displayPath, String objectName) {
        return new UnreadableObjectException(
            "Cannot determine how to read ["
                + displayPath
                + "]: "
                + diagnose(objectName)
                + " Set the dataset's [format] setting to one of "
                + new TreeSet<>(byName.keySet())
                + ", or use objects whose extension is one of "
                + new TreeSet<>(byExtension.keySet())
                + " (optionally followed by a compression suffix, e.g. .gz)."
        );
    }

    /**
     * Names the part of {@code objectName} that failed to resolve. Which suffix counts as compression is
     * asked of the codec registry, never inferred from the shape of the name: reporting the outer segment of
     * {@code flow.log.gz} alone would contradict itself ({@code .gz} IS a supported codec), while always
     * reporting two segments would misreport a dotted stem ({@code 2026.07.26.data.xyz}, whose extension is
     * just {@code .xyz}). So the pair is reported only when the outer segment really is a codec and there is
     * an inner segment behind it, and a bare codec suffix gets its own diagnosis.
     */
    private String diagnose(String objectName) {
        String outer = trailingExtension(objectName);
        if (outer == null) {
            return "it has no file extension to infer a format from.";
        }
        if (isCompressionExtension(outer) == false) {
            return "extension [" + outer + "] does not match any registered format.";
        }
        // Reuse the registry's own anatomy helpers rather than re-deriving dot positions: stripping the codec and
        // re-reading the trailing extension yields the inner segment, and both come back already normalised.
        String inner = trailingExtension(codecRegistry.stripCompressionSuffix(objectName));
        if (inner == null) {
            return "extension ["
                + outer
                + "] names a compression codec, not a data format; a compressed object needs an inner format "
                + "extension (e.g. .csv"
                + outer
                + ").";
        }
        return "extension [" + inner + outer + "] does not match any registered format.";
    }

    /**
     * Resolves the named format reader and, if {@code objectName} carries a trailing compression-codec
     * extension (e.g. {@code .gz}), wraps it in a {@link CompressionDelegatingFormatReader} — applying the
     * same whole-file-compression-support check and GA-codec gate as {@link #byExtension(String)}.
     * <p>
     * Used when the caller already knows the format via an explicit {@code format}/{@code reader} config
     * override: without this, an explicit override would resolve the plain reader and feed it the resource's
     * compressed bytes unchanged (the compressed-read-under-explicit-format fix). {@code objectName} with no
     * compression suffix (the common case) returns the plain reader unchanged.
     */
    public FormatReader byNameForObject(String formatName, String objectName) {
        FormatReader inner = byName(formatName);
        if (codecRegistry == null || Strings.isNullOrEmpty(objectName)) {
            return inner;
        }
        String extension = trailingExtension(objectName);
        if (extension == null) {
            return inner;
        }
        DecompressionCodec codec = codecRegistry.byExtension(extension);
        if (codec == null) {
            return inner;
        }
        return wrapWithCodec(inner, codec, extension, objectName);
    }

    /**
     * Returns {@code objectName}'s trailing extension (e.g. {@code ".gz"}), lower-cased, or {@code null}
     * if there is no dot or the dot is the last character. {@code ?} and {@code #} that follow the last
     * dot (S3 versionId, a fragment after the extension) are stripped so the suffix still matches a
     * registered format or codec; a {@code ?} or {@code #} before the last dot is left alone (glob
     * metacharacter, or a literal object-store key character). Shared by {@link #byExtension(String)}
     * and {@link #byNameForObject(String, String)} so the two paths cannot diverge on how the
     * compression suffix is detected; callers decide separately whether a missing extension is an error.
     */
    private static String trailingExtension(String objectName) {
        int lastDot = objectName.lastIndexOf('.');
        if (lastDot < 0 || lastDot == objectName.length() - 1) {
            return null;
        }
        String ext = objectName.substring(lastDot + 1);
        int queryStart = ext.indexOf('?');
        if (queryStart >= 0) {
            ext = ext.substring(0, queryStart);
        }
        int fragmentStart = ext.indexOf('#');
        if (fragmentStart >= 0) {
            ext = ext.substring(0, fragmentStart);
        }
        return ext.isEmpty() ? null : "." + ext.toLowerCase(Locale.ROOT);
    }

    /**
     * The configured reader that reads the listed object {@code objectName} of the dataset at {@code location}: the
     * dataset's format ({@link FormatNameResolver#datasetFormat}) configured with {@code config}, then wrapped for
     * the object's own compression. The one derivation for both the metadata read and the planner, which keys the
     * schema it caches by what this reader samples: two derivations could configure two different readers.
     */
    public FormatReader readerForListedObject(String location, String objectName, Map<String, Object> config) {
        return wrapForObject(byName(FormatNameResolver.datasetFormat(config, location, this)).withConfig(config), objectName);
    }

    /**
     * Wraps an already-configured reader with the compression codec implied by {@code objectName}, applying
     * the same whole-file-compression veto and GA-codec gate as {@link #byNameForObject}. Returns {@code configured}
     * unchanged when the name has no compression suffix. Unlike {@link #byNameForObject}, this does not allocate a
     * fresh unconfigured inner — the caller must pass the configured instance the scan will actually use.
     */
    public FormatReader wrapForObject(FormatReader configured, String objectName) {
        if (configured == null || codecRegistry == null || Strings.isNullOrEmpty(objectName)) {
            return configured;
        }
        String extension = trailingExtension(objectName);
        if (extension == null) {
            return configured;
        }
        DecompressionCodec codec = codecRegistry.byExtension(extension);
        if (codec == null) {
            return configured;
        }
        return wrapWithCodec(configured, codec, extension, objectName);
    }

    /**
     * Applies the whole-file-compression veto and the release-build GA-codec gate, then wraps {@code inner}
     * in a {@link CompressionDelegatingFormatReader} for {@code codec}. Shared by {@link #byExtension(String)}
     * (compound-extension inference), {@link #byNameForObject(String, String)} (explicit format/reader
     * override), and {@link #wrapForObject(FormatReader, String)} (configured reader, per-file wrap),
     * so the three paths cannot diverge on which codecs/formats are compatible.
     */
    private FormatReader wrapWithCodec(FormatReader inner, DecompressionCodec codec, String extension, String objectName) {
        if (inner.supportsWholeFileCompression() == false) {
            throw new IllegalArgumentException(
                "Format ["
                    + inner.formatName()
                    + "] does not support whole-file compression; the ["
                    + extension
                    + "] suffix is not valid on ["
                    + objectName
                    + "]. Use an uncompressed file and rely on the format's built-in column compression instead."
            );
        }
        // On release builds the text-format codec surface is limited to the benchmarked set; the
        // remaining codecs (bzip2, snappy, lz4, brotli) stay available on snapshot builds only. This
        // runs after the whole-file veto so Parquet/ORC still report the more specific error above.
        if (Build.current().isSnapshot() == false && GA_TEXT_CODECS.contains(codec.name()) == false) {
            throw new IllegalArgumentException(
                "compression codec [" + codec.name() + "] is not supported; supported: uncompressed, gzip, zstd"
            );
        }
        return new CompressionDelegatingFormatReader(inner, codec, () -> maxDecompressionRatio(codec));
    }

    /**
     * Returns true if the object name has a compound extension (e.g. .csv.gz) that is supported:
     * the last extension is a known compression extension and the stripped path has a format.
     */
    public boolean hasCompressedExtension(String objectName) {
        if (Strings.isNullOrEmpty(objectName) || codecRegistry == null) {
            return false;
        }
        String stripped = codecRegistry.stripCompressionSuffix(objectName);
        if (stripped == null) {
            return false;
        }
        int innerDot = stripped.lastIndexOf('.');
        if (innerDot < 0 || innerDot == stripped.length() - 1) {
            return false;
        }
        String innerExt = stripped.substring(innerDot).toLowerCase(Locale.ROOT);
        return byExtension.containsKey(innerExt);
    }

    public boolean hasFormat(String formatName) {
        if (Strings.isNullOrEmpty(formatName)) {
            return false;
        }
        return byName.containsKey(formatName.toLowerCase(Locale.ROOT));
    }

    /**
     * Whether {@code extension} (leading dot, any case) is a registered decompression-codec suffix. {@link #diagnose}
     * asks rather than inferring it from the shape of the object name — a suffix is a compression suffix only if a
     * codec claims it.
     */
    private boolean isCompressionExtension(String extension) {
        return codecRegistry != null && codecRegistry.hasCompressionExtension(extension);
    }

    public boolean hasExtension(String extension) {
        if (Strings.isNullOrEmpty(extension)) {
            return false;
        }
        return byExtension.containsKey(normalizeExtension(extension));
    }

    /**
     * Highest fill ratio across any materialized format readers' node-level footer/split-range caches.
     */
    public double maxFooterCacheFillRatio() {
        List<FormatReader> snapshot;
        synchronized (materialized) {
            snapshot = List.copyOf(materialized);
        }
        double max = 0.0;
        for (FormatReader reader : snapshot) {
            max = Math.max(max, reader.maxCacheFillRatio());
        }
        return max;
    }

    /**
     * Returns {@code true} if the bound {@link ExternalByteCache} is currently under asynchronous
     * write pressure (e.g., SSD write queue saturation or recent pinned-wrap drops / write errors).
     */
    public boolean isExternalByteCacheUnderWritePressure() {
        return externalByteCache != null && externalByteCache.isUnderWritePressure();
    }

    /**
     * Closes each prototype this registry has materialized. Unaccessed formats are left uncreated.
     * Called from {@link DataSourceModule#close()} at node shutdown.
     */
    @Override
    public void close() throws IOException {
        List<FormatReader> toClose;
        synchronized (materialized) {
            toClose = List.copyOf(materialized);
            materialized.clear();
        }
        IOUtils.close(toClose);
    }
}
