/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.NestedColumns;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.TypeWidening;
import org.elasticsearch.xpack.esql.datasources.spi.WidenedColumn;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Schema reconciliation algorithms for multi-file external sources.
 * <p>
 * Supports three strategies:
 * <ul>
 *   <li>{@code FIRST_FILE_WINS}: use the first file's schema (existing behavior, no reconciliation)</li>
 *   <li>{@code STRICT}: validate all files share the exact same schema (NDJSON column order is ignored)</li>
 *   <li>{@code UNION_BY_NAME}: merge schemas by column name with type widening</li>
 * </ul>
 * <p>
 * {@link TypeWidening#join} is the total answer: lossless promotions ({@code INTEGER → LONG},
 * {@code INTEGER → DOUBLE}, {@code DATETIME → DATE_NANOS}), the lossy {@code LONG → DOUBLE}
 * promotion (integers above {@code 2^53} are not exact), and {@link DataType#KEYWORD} as the
 * cross-type top. {@link #schemaWiden} is the lossless form and stays {@code null} for
 * {@code LONG + DOUBLE}. {@code schema_resolution = "strict"} still rejects on exact type
 * inequality ({@link #validateStrictTypeMatch}); it does not call {@link #schemaWiden}.
 * <p>
 * Under {@code UNION_BY_NAME}, a {@code LONG + DOUBLE} column becomes {@code DOUBLE} with a
 * precision-loss warning. Any other pair with no closer supertype falls back to
 * {@link DataType#KEYWORD} with a stringification warning. How the wider type is produced depends
 * on the format: columnar files (Parquet, ORC) read the physically-typed value and cast it via
 * {@code ColumnMapping}, while text files (CSV, TSV, NDJSON) are pinned to the reconciled type
 * and read it at that type directly (see {@code readsColumnsAtReconciledType}). Sampler
 * disagreement is the normal steady state for sampling-based readers; users who want the
 * mismatch to fail can opt into {@code schema_resolution = "strict"}.
 *
 * <h2>The four schemas in an external-source query</h2>
 *
 * Four distinct schemas exist in every external-source query. In simpler modes (single file,
 * FFW, STRICT) some collapse onto each other; under UNION_BY_NAME all four are genuinely
 * distinct. Code touching {@link FileSplit#readSchema()}, {@code ExternalSourceExec.attributes},
 * or {@link ColumnMapping} reads much more clearly with these names in mind:
 *
 * <dl>
 *   <dt><b>File schema</b> (per-file, file shape)</dt>
 *   <dd>What's literally in one file. Parquet/ORC: read from the file footer. CSV/NDJSON:
 *       inferred from a byte sample. Carried per-file on {@link FileSplit#readSchema()} as the
 *       reader's read pin. Under UNION_BY_NAME this pin is the effective read schema after
 *       reconciliation overrides: for text formats a widened column is pinned to its reconciled
 *       type so the reader reads at that type directly rather than the narrower sampled type.</dd>
 *
 *   <dt><b>Unified schema</b> (one for the whole table)</dt>
 *   <dd>The cross-file harmonized schema. Produced here as {@link Result#unifiedSchema()}:
 *       FFW takes the anchor file's schema, STRICT validates a common schema, UBN takes the
 *       column-name union with type widening. NDJSON STRICT preserves the anchor's inferred
 *       order while mapping other files' columns by name. Becomes {@code ExternalSourceExec.attributes}
 *       at first, before the optimizer's projection pruning rewrites that field.</dd>
 *
 *   <dt><b>Query schema</b> (unified shape; same for every file in the query)</dt>
 *   <dd>The subset of unified schema the query actually materializes after projection pruning.
 *       Lives on {@code ExternalSourceExec.attributes} on the wire. Drives the per-file
 *       {@link ColumnMapping} after {@link ColumnMapping#pruneToPerFileQuery}.</dd>
 *
 *   <dt><b>Per-file query schema</b> (per-file, file shape — what the reader actually produces)</dt>
 *   <dd>{@code Query schema} ∩ this file's columns, ordered to match the file's natural layout.
 *       Derived per file at split-construction time and at read time. Under FFW and ordered-format
 *       STRICT it collapses to the Query schema because every file has every projected column;
 *       NDJSON STRICT may retain a different inferred order and is mapped by name.</dd>
 * </dl>
 *
 * <h3>Worked example (UNION_BY_NAME)</h3>
 *
 * <pre>
 *   a.csv = [name:keyword, age:int]
 *   b.csv = [age:long, name:keyword, city:keyword]
 *   dataset "my_dataset" over *.csv, configured with schema_resolution=union_by_name
 *   query: FROM my_dataset
 *          | KEEP name, city
 *          | SORT name
 *
 *   File schema:           a → [name:keyword, age:int]
 *                          b → [age:long, name:keyword, city:keyword]
 *   Unified schema:        [name:keyword, age:long, city:keyword]  (age widens int → long)
 *   Query schema:          [name:keyword, city:keyword]            (KEEP drops age)
 *   Per-file query schema: a → [name]                              (no city in a)
 *                          b → [name, city]                        (in b's natural order)
 * </pre>
 */
public final class SchemaReconciliation {

    private static final String STRICT_MISMATCH_FIX = "; set [schema_resolution] to [union_by_name] to merge schemas";

    private SchemaReconciliation() {}

    /**
     * Result of schema reconciliation during planning.
     *
     * @param unifiedSchema the merged/validated schema used for planning
     * @param perFileInfo per-file schema info keyed by file path
     */
    public record Result(ExternalSchema unifiedSchema, Map<StoragePath, FileSchemaInfo> perFileInfo) {}

    /**
     * Per-file schema information collected during reconciliation.
     *
     * @param fileSchema the effective read schema the reader is pinned to for this file: the file's
     *                   inferred/footer schema, with a text format's columns pinned to their reconciled types
     * @param mapping column mapping from unified schema to file schema, null for identity mapping
     * @param statistics optional statistics from file metadata
     */
    public record FileSchemaInfo(
        ExternalSchema fileSchema,
        @Nullable ColumnMapping mapping,
        @Nullable SourceStatistics statistics,
        // PRE-retype file types, physical-keyed; null means fileSchema IS the inferred schema,
        // except on an inferred FIRST_FILE_WINS glob where a missing snapshot means the native
        // types were never obtained and must not be filled from the pinned read schema.
        // Populated by the UNION_BY_NAME pin, the declared overlay, and FIRST_FILE_WINS (which
        // snapshots every file's own footer types when known, including files that agree with
        // the anchor). Lets stats boundaries normalize footer stats with the real inferred types
        // and identify pinned columns to safe-miss on the read-schema-blind cache.
        @Nullable Map<String, DataType> inferredTypes
    ) {
        public FileSchemaInfo(ExternalSchema fileSchema, @Nullable ColumnMapping mapping, @Nullable SourceStatistics statistics) {
            this(fileSchema, mapping, statistics, null);
        }
    }

    /**
     * A per-file schema map covering every file in {@code files}, given one keyed by whichever listing resolution
     * held.
     * <p>
     * The map tells each file's reader what schema to parse it under, and a file with no entry is read under its
     * own instead. Where the dataset's schema came from one file — an anchor under {@code first_file_wins}, a
     * declared mapping under {@code strict} — that is the wrong answer twice over: the pin is the point of those
     * modes, and a file whose columns differ from the anchor would be read in its own shape and emitted into
     * blocks the plan built in the anchor's. Resolution cannot key an entry for a file it never listed, so the
     * gap is filled here, once the scan knows which files those are.
     * <p>
     * Both modes that can answer a schema from part of a dataset build every entry from one read contract — one
     * file schema, one mapping — and differ per file only in the harvest each carries: statistics and footer
     * types, cache-derived, absent on a miss. So an unlisted file reads under that same contract with no harvest,
     * and a map whose entries disagree about the contract cannot have come from a listing that was a prefix,
     * which is why that is an error rather than a fallback.
     */
    public static Map<StoragePath, FileSchemaInfo> pinnedOver(Map<StoragePath, FileSchemaInfo> known, FileList files) {
        if (known.isEmpty()) {
            // No map at all: no file is pinned, so there is no contract to extend to the ones resolution missed.
            return known;
        }
        List<StoragePath> unlisted = new ArrayList<>(0);
        for (int i = 0; i < files.fileCount(); i++) {
            StoragePath path = files.path(i);
            if (known.containsKey(path) == false) {
                unlisted.add(path);
            }
        }
        if (unlisted.isEmpty()) {
            return known;
        }
        FileSchemaInfo pin = sharedReadContract(known);
        Map<StoragePath, FileSchemaInfo> pinned = Maps.newHashMapWithExpectedSize(known.size() + unlisted.size());
        pinned.putAll(known);
        for (StoragePath path : unlisted) {
            pinned.put(path, pin);
        }
        return Collections.unmodifiableMap(pinned);
    }

    /**
     * The one read contract every entry of {@code known} was built from, carrying no harvest: statistics and
     * footer types are the individual file's, and a file nobody listed has neither.
     */
    private static FileSchemaInfo sharedReadContract(Map<StoragePath, FileSchemaInfo> known) {
        Iterator<FileSchemaInfo> entries = known.values().iterator();
        FileSchemaInfo first = entries.next();
        while (entries.hasNext()) {
            FileSchemaInfo other = entries.next();
            if (sameContract(first, other) == false) {
                throw new IllegalStateException(
                    "["
                        + known.size()
                        + "] files were resolved under per-file read schemas, so there is no dataset-wide schema to "
                        + "read the files resolution did not list under"
                );
            }
        }
        return new FileSchemaInfo(first.fileSchema(), first.mapping(), null, null);
    }

    private static boolean sameContract(FileSchemaInfo a, FileSchemaInfo b) {
        // The rails that build one contract put the same two instances in every entry, so identity answers first
        // and the equality walk over attribute lists is the fallback rather than the cost of each comparison.
        return (a.fileSchema() == b.fileSchema() || a.fileSchema().equals(b.fileSchema()))
            && (a.mapping() == b.mapping() || Objects.equals(a.mapping(), b.mapping()));
    }

    /**
     * Safe type widening for schema reconciliation: the common supertype when one exists without
     * loss, else {@code null}.
     * <p>
     * The rules live in {@link TypeWidening#widenLossless}. Text inferrers fold with
     * {@link TypeWidening#join}, which agrees with this method wherever the lossless form answers.
     * {@code LONG + DOUBLE} is the one {@code join} promotion this rejects.
     *
     * @return the widened type, or null if no lossless supertype exists
     */
    @Nullable
    public static DataType schemaWiden(DataType a, DataType b) {
        return TypeWidening.widenLossless(a, b);
    }

    /**
     * UNION_BY_NAME widening: the total form. {@link DataType#KEYWORD} is the answer for any pair
     * with no closer supertype. {@code LONG + DOUBLE} is {@code DOUBLE}, a {@code join} promotion
     * that is not lossless.
     * <p>
     * The keyword fallback is the lattice's own top rather than a local default here. A call site
     * that invents its own "and otherwise, keyword" is how the subsystem ended up with four
     * different answers to the same question. {@link #schemaWiden} stays as the separate
     * {@code @Nullable} entry point for callers that need to tell "no lossless supertype" apart from
     * "the answer is keyword".
     */
    private static DataType widenToCommonOrKeyword(DataType a, DataType b) {
        return TypeWidening.join(a, b);
    }

    /**
     * STRICT reconciliation: validate all files share the exact same schema.
     * Nullability differences are tolerated. NDJSON column order is also ignored because its
     * inferred order only records when each field first appeared in the sample; ordered formats
     * retain positional schema identity.
     *
     * @param referenceFile path of the first (reference) file
     * @param fileMetadata ordered map of file path → metadata (first entry is the reference)
     * @return reconciliation result with the reference schema and per-file info
     * @throws IllegalArgumentException if any file's schema doesn't match
     */
    public static Result reconcileStrict(StoragePath referenceFile, Map<StoragePath, SourceMetadata> fileMetadata) {
        return reconcileStrict(referenceFile, fileMetadata, new SchemaInterner(null, 0));
    }

    /**
     * Same as {@link #reconcileStrict(StoragePath, Map)}, sharing file schemas and mappings through {@code interner}.
     * The reference schema on the result is not interned.
     *
     * @param referenceFile path of the first (reference) file
     * @param fileMetadata ordered map of file path → metadata (first entry is the reference)
     * @param interner shares file schemas and mappings inside this resolve. Callers that do not have a planning
     *                 reservation pass {@code new SchemaInterner(null, 0)}, which shares without charging.
     * @return reconciliation result with the reference schema and per-file info
     * @throws IllegalArgumentException if any file's schema doesn't match
     */
    public static Result reconcileStrict(
        StoragePath referenceFile,
        Map<StoragePath, SourceMetadata> fileMetadata,
        SchemaInterner interner
    ) {
        Objects.requireNonNull(interner, "interner");
        SourceMetadata refMeta = fileMetadata.get(referenceFile);
        if (refMeta == null) {
            throw new IllegalArgumentException("Reference file not found in metadata: " + referenceFile.objectName());
        }
        List<Attribute> refSchema = refMeta.schema();
        boolean compareByName = fileMetadata.values().stream().allMatch(meta -> "ndjson".equals(meta.sourceType()));
        FileLabels label = new FileLabels(fileMetadata.keySet());

        Map<StoragePath, FileSchemaInfo> perFileInfo = new LinkedHashMap<>();

        for (Map.Entry<StoragePath, SourceMetadata> entry : fileMetadata.entrySet()) {
            StoragePath filePath = entry.getKey();
            SourceMetadata meta = entry.getValue();
            List<Attribute> fileSchema = meta.schema();
            SourceStatistics stats = SourceStatisticsSerializer.fromSource(meta);

            validateNoDuplicateColumns(filePath, fileSchema, label);
            validateNoWithinFileWidening(filePath, meta.widenedColumns(), label);

            if (filePath.equals(referenceFile) == false) {
                validateStrictMatch(referenceFile, refSchema, filePath, fileSchema, compareByName, label);
            }

            List<Attribute> canonical = interner.canonicalize(fileSchema);
            ColumnMapping mapping;
            if (compareByName) {
                mapping = interner.intern(computeMapping(refSchema, canonical));
            } else {
                int[] identity = new int[canonical.size()];
                for (int i = 0; i < identity.length; i++) {
                    identity[i] = i;
                }
                mapping = interner.intern(new ColumnMapping(identity, null));
            }
            perFileInfo.put(filePath, new FileSchemaInfo(interner.intern(canonical), mapping, stats));
        }

        return new Result(new ExternalSchema(refSchema), Map.copyOf(perFileInfo));
    }

    private static void validateStrictMatch(
        StoragePath refPath,
        List<Attribute> refSchema,
        StoragePath filePath,
        List<Attribute> fileSchema,
        boolean compareByName,
        Function<StoragePath, String> label
    ) {
        if (refSchema.size() != fileSchema.size()) {
            throw new IllegalArgumentException(
                "["
                    + label.apply(filePath)
                    + "] has ["
                    + fileSchema.size()
                    + "] columns, ["
                    + label.apply(refPath)
                    + "] has ["
                    + refSchema.size()
                    + "]"
                    + STRICT_MISMATCH_FIX
            );
        }
        if (compareByName) {
            validateStrictMatchByName(refPath, refSchema, filePath, fileSchema, label);
            return;
        }
        for (int i = 0; i < refSchema.size(); i++) {
            Attribute refAttr = refSchema.get(i);
            Attribute fileAttr = fileSchema.get(i);
            if (refAttr.name().equals(fileAttr.name()) == false) {
                throw new IllegalArgumentException(
                    "["
                        + label.apply(filePath)
                        + "]: column "
                        + i
                        + " is ["
                        + fileAttr.name()
                        + "], in ["
                        + label.apply(refPath)
                        + "] it is ["
                        + refAttr.name()
                        + "]"
                        + STRICT_MISMATCH_FIX
                );
            }
            validateStrictTypeMatch(refPath, refAttr, filePath, fileAttr, label);
        }
    }

    private static void validateStrictMatchByName(
        StoragePath refPath,
        List<Attribute> refSchema,
        StoragePath filePath,
        List<Attribute> fileSchema,
        Function<StoragePath, String> label
    ) {
        Map<String, Attribute> fileAttributes = new HashMap<>();
        for (Attribute fileAttr : fileSchema) {
            fileAttributes.put(fileAttr.name(), fileAttr);
        }
        for (Attribute refAttr : refSchema) {
            Attribute fileAttr = fileAttributes.get(refAttr.name());
            if (fileAttr == null) {
                throw new IllegalArgumentException(
                    "["
                        + label.apply(filePath)
                        + "] has no column ["
                        + refAttr.name()
                        + "], which ["
                        + label.apply(refPath)
                        + "] has"
                        + STRICT_MISMATCH_FIX
                );
            }
            validateStrictTypeMatch(refPath, refAttr, filePath, fileAttr, label);
        }
    }

    /**
     * {@code strict} refuses a within-file schema-inference widen the same way it refuses a cross-file
     * disagreement — even on a single-file dataset, where {@link #validateStrictMatch} skips the only
     * file (it equals {@code referenceFile}) and so would otherwise see nothing to compare.
     * {@code widenedColumns} is populated by the CSV/TSV/NDJSON readers whenever a column's inferred
     * type moved partway through the schema sample (a fold to {@code keyword}, or a {@code long}/
     * {@code double} merge — see {@code CsvSchemaInferrer.Widening} / {@code NdJsonSchemaInferrer.Widening}).
     * Names every widened column in one message rather than just the first, so a file with several
     * doesn't force a fix-one-rerun-see-the-next cycle.
     */
    private static void validateNoWithinFileWidening(
        StoragePath filePath,
        List<WidenedColumn> widenedColumns,
        Function<StoragePath, String> label
    ) {
        if (widenedColumns.isEmpty()) {
            return;
        }
        StringBuilder message = new StringBuilder().append('[').append(label.apply(filePath)).append(']');
        for (WidenedColumn widened : widenedColumns) {
            message.append(": column [")
                .append(widened.columnName())
                .append("] widened to [")
                .append(widened.toType().typeName())
                .append("] from [")
                .append(widened.fromType().typeName())
                .append("] at sample row [")
                .append(widened.sampleRow())
                .append("] (value [")
                .append(widened.value())
                .append("])");
        }
        throw new IllegalArgumentException(message.append(WITHIN_FILE_WIDENING_FIX).toString());
    }

    private static final String WITHIN_FILE_WIDENING_FIX =
        "; declare the column's type to avoid inference, or set [schema_resolution] to a value other than [strict] to allow it";

    private static void validateStrictTypeMatch(
        StoragePath refPath,
        Attribute refAttr,
        StoragePath filePath,
        Attribute fileAttr,
        Function<StoragePath, String> label
    ) {
        if (refAttr.dataType() != fileAttr.dataType()) {
            throw new IllegalArgumentException(
                "["
                    + label.apply(filePath)
                    + "]: column ["
                    + fileAttr.name()
                    + "] is ["
                    + fileAttr.dataType().typeName()
                    + "], in ["
                    + label.apply(refPath)
                    + "] it is ["
                    + refAttr.dataType().typeName()
                    + "]"
                    + STRICT_MISMATCH_FIX
            );
        }
    }

    /**
     * UNION_BY_NAME reconciliation: merge schemas from all files into a superset.
     * Missing columns are NULL-filled. Type differences use {@link TypeWidening#join}: lossless
     * promotions, {@code LONG + DOUBLE → DOUBLE} with a precision-loss warning, or
     * {@link DataType#KEYWORD} with a stringification warning when there is no closer supertype.
     * <p>
     * The merge is by exact name for every format, so a scalar {@code user} in one file and dotted
     * {@code user.id}/{@code user.tier} in another are simply different columns: all three names survive and
     * are NULL-filled in whichever file lacks them. A dot is an ordinary character in a column name, which
     * holds even for the formats that flatten nested data into dotted names, since their readers resolve
     * both spellings of one name to one column and take no position on a name that only prefixes others.
     *
     * @param fileMetadata ordered map of file path → metadata (insertion order = file sort order)
     * @param warningSink where the widening notices (keyword fallback, long/double precision loss) go. Reconciliation
     *                    runs on the resolver's executor, off the request thread, so the resolver passes its buffered sink.
     * @return reconciliation result with unified schema and per-file mappings
     */
    public static Result reconcileUnionByName(Map<StoragePath, SourceMetadata> fileMetadata, Consumer<String> warningSink) {
        return reconcileUnionByName(fileMetadata, warningSink, new SchemaInterner(null, 0));
    }

    /**
     * Same as {@link #reconcileUnionByName(Map, Consumer)}, sharing file schemas and mappings through {@code interner}.
     * The unified output schema is not interned: its {@code NameId}s belong to the plan.
     *
     * @param fileMetadata ordered map of file path → metadata (insertion order = file sort order)
     * @param warningSink where the widening notices (keyword fallback, long/double precision loss) go
     * @param interner shares file schemas and mappings inside this resolve. Callers without a planning reservation pass
     *                 {@code new SchemaInterner(null, 0)}
     * @return reconciliation result with unified schema and per-file mappings
     */
    public static Result reconcileUnionByName(
        Map<StoragePath, SourceMetadata> fileMetadata,
        Consumer<String> warningSink,
        SchemaInterner interner
    ) {
        return reconcileUnionByName(fileMetadata, warningSink, interner, Integer.MAX_VALUE);
    }

    /**
     * Same as {@link #reconcileUnionByName(Map, Consumer, SchemaInterner)}, refusing once the merged schema has more
     * than {@code maxFields} columns. Each file is already held to the schema cap by its reader, but files whose
     * columns diverge merge into a schema that is the sum of their distinct names, so the per-file cap does not bound
     * it. The check runs as columns are added, so a merge that is too wide stops before the rest of it is built. It
     * also bounds the merge scratch below, which has one entry per merged column.
     *
     * @param maxFields the most columns the merged schema may have
     * @throws ExternalClientException (400) when the merged schema exceeds {@code maxFields}
     */
    public static Result reconcileUnionByName(
        Map<StoragePath, SourceMetadata> fileMetadata,
        Consumer<String> warningSink,
        SchemaInterner interner,
        int maxFields
    ) {
        Objects.requireNonNull(interner, "interner");
        Objects.requireNonNull(warningSink, "warningSink: a null sink would fall back to HeaderWarning off the request thread");
        LinkedHashMap<String, MergeEntry> unified = new LinkedHashMap<>();
        // Warning detail quotes at most MAX_FILES_IN_WARNING_DETAIL paths, then "+N more", then the
        // distinct types in first-seen order. Later files still update the type set and the count, so a
        // type change after the third file is not lost, but their paths are never stored: the printer
        // does not quote them, and a columns × files map is a heap spike discarded when this method
        // returns. The scratch is O(columns) and dead before return, so it is not charged on
        // ExternalPlanningReservation. chargeQuery holds until query close; reserving this scratch would
        // sit on the breaker after the objects are gone. The 760 × files credit is for the retained
        // schema map, not this. The scratch has one entry per merged column, so the maxFields check below bounds
        // it and a charge would add nothing.
        LinkedHashMap<String, ColumnContributions> contributions = new LinkedHashMap<>();
        FileLabels label = new FileLabels(fileMetadata.keySet());

        for (Map.Entry<StoragePath, SourceMetadata> entry : fileMetadata.entrySet()) {
            StoragePath filePath = entry.getKey();
            List<Attribute> fileSchema = entry.getValue().schema();

            validateNoDuplicateColumns(filePath, fileSchema, label);

            for (Attribute attr : fileSchema) {
                String name = attr.name();
                contributions.computeIfAbsent(name, ColumnContributions::new).add(filePath, attr.dataType());
                MergeEntry existing = unified.get(name);
                if (existing == null) {
                    boolean attrNullable = attr.nullable() == Nullability.TRUE;
                    unified.put(name, new MergeEntry(attr.dataType(), attrNullable, filePath));
                    if (unified.size() > maxFields) {
                        throw unionTooWide("the union of the files' columns has more than [" + maxFields + "] columns", maxFields);
                    }
                } else {
                    if (existing.type != attr.dataType()) {
                        existing.type = widenToCommonOrKeyword(existing.type, attr.dataType());
                    }
                    boolean fileIsNullable = attr.nullable() == Nullability.TRUE;
                    existing.nullable = existing.nullable || fileIsNullable;
                }
            }
        }

        emitKeywordFallbackWarnings(unified, contributions, warningSink, label, Subject.COLUMN);
        emitPrecisionLossWarnings(unified, contributions, warningSink, label, Subject.COLUMN);

        // Mark columns as nullable when missing from any file
        for (Map.Entry<StoragePath, SourceMetadata> entry : fileMetadata.entrySet()) {
            Set<String> fileColumnNames = new HashSet<>();
            for (Attribute attr : entry.getValue().schema()) {
                fileColumnNames.add(attr.name());
            }
            for (Map.Entry<String, MergeEntry> ue : unified.entrySet()) {
                if (fileColumnNames.contains(ue.getKey()) == false) {
                    ue.getValue().nullable = true;
                }
            }
        }

        List<Attribute> unifiedSchema = new ArrayList<>(unified.size());
        for (Map.Entry<String, MergeEntry> e : unified.entrySet()) {
            String name = e.getKey();
            MergeEntry me = e.getValue();
            Nullability nullability = me.nullable ? Nullability.TRUE : Nullability.FALSE;
            unifiedSchema.add(new ReferenceAttribute(Source.EMPTY, null, name, me.type, nullability, null, false));
        }

        Map<StoragePath, FileSchemaInfo> perFileInfo = new LinkedHashMap<>();
        for (Map.Entry<StoragePath, SourceMetadata> entry : fileMetadata.entrySet()) {
            StoragePath filePath = entry.getKey();
            SourceMetadata meta = entry.getValue();
            List<Attribute> fileSchema = meta.schema();
            Map<String, DataType> inferredTypes = null;
            if (readsColumnsAtReconciledType(meta.sourceType())) {
                // Text readers parse each token at the pinned read type, so pin every widened column
                // to its reconciled type. The reader then reads at the wider type directly (raw text
                // for KEYWORD) instead of parsing at the narrower sampled type and failing on a value
                // the sample never saw, which would otherwise null-fill or abort the read before the
                // ColumnMapping cast could run. See readsColumnsAtReconciledType for why this is
                // scoped to sample-inferring text formats.
                List<Attribute> prePin = fileSchema;
                fileSchema = pinToReconciledTypes(fileSchema, unified);
                if (fileSchema != prePin) {
                    // At least one column was pinned above its inferred type. Carry the pre-pin (inferred) types
                    // so the resolve-side stats boundary can identify the pinned columns: their per-file stats were
                    // harvested at the narrower read type but the cache identity is read-schema-blind, so they must
                    // safe-miss rather than fold a stale count/extremum.
                    // The fan-out already interned the inferred shape. The pinned list is a second shape charge.
                    // That extra charge is not refunded.
                    inferredTypes = typeMap(prePin);
                }
            }
            SourceStatistics stats = SourceStatisticsSerializer.fromSource(meta);

            List<Attribute> canonical = interner.canonicalize(fileSchema);
            ColumnMapping mapping = interner.intern(computeMapping(unifiedSchema, canonical));
            perFileInfo.put(filePath, new FileSchemaInfo(interner.intern(canonical), mapping, stats, inferredTypes));
        }

        return new Result(new ExternalSchema(unifiedSchema), Map.copyOf(perFileInfo));
    }

    private static ExternalClientException unionTooWide(String what, int maxFields) {
        return ExternalClientException.schemaTooWide(what + "; "
        // At the ceiling raising the cap is rejected too, so point at declaring the columns.
            + (maxFields >= ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS
                ? "declare the dataset's columns with [dynamic: false] to skip inference"
                : "raise [esql.external.schema_max_fields] or the dataset's [schema_max_fields] to merge a wider schema"));
    }

    /**
     * The nested columns of a {@code strict} dataset: every file must describe the same ones, each readable or not in every
     * file, with the same fields at the same types. Runs after {@link #reconcileStrict}, so every file already has the same
     * columns. Two files that cannot read a column for different reasons describe it the same way.
     *
     * @return the reference file's description
     * @throws IllegalArgumentException naming the first nested column, in name order, and the first of its fields that a file
     *                                  describes differently from the reference file
     */
    static NestedColumns reconcileNestedStrict(StoragePath referenceFile, Map<StoragePath, SourceMetadata> fileMetadata) {
        SourceMetadata referenceMeta = fileMetadata.get(referenceFile);
        NestedColumns reference = referenceMeta.nestedColumns();
        FileLabels label = new FileLabels(fileMetadata.keySet());
        for (Map.Entry<StoragePath, SourceMetadata> entry : fileMetadata.entrySet()) {
            if (entry.getKey().equals(referenceFile)) {
                continue;
            }
            String difference = firstNestedDifference(
                entry.getValue(),
                label.apply(entry.getKey()),
                referenceMeta,
                reference,
                label.apply(referenceFile)
            );
            if (difference != null) {
                throw new IllegalArgumentException(difference);
            }
        }
        return reference;
    }

    @Nullable
    private static String firstNestedDifference(
        SourceMetadata fileMeta,
        String fileLabel,
        SourceMetadata referenceMeta,
        NestedColumns reference,
        String referenceLabel
    ) {
        NestedColumns file = fileMeta.nestedColumns();
        Set<String> paths = new TreeSet<>(file.columns().keySet());
        paths.addAll(reference.columns().keySet());
        for (String path : paths) {
            NestedColumns.NestedColumn ours = file.get(path);
            NestedColumns.NestedColumn theirs = reference.get(path);
            if (ours == null || theirs == null) {
                String describedIn = ours == null ? referenceLabel : fileLabel;
                String lacking = ours == null ? fileLabel : referenceLabel;
                String conflict = columnConflictAt(attributeNames(ours == null ? fileMeta : referenceMeta), path);
                // Column reconciliation has passed, so the other file reads the path as something this build does not
                // describe, or holds its enclosing structure as a value; union_by_name refuses both too.
                return conflict == null || conflict.equals(path)
                    ? notDescribedAsAList(path, describedIn, lacking)
                    : enclosingValue(path, describedIn, conflict, lacking);
            }
            if ((ours.unreadable() == null) != (theirs.unreadable() == null)) {
                return ours.unreadable() == null
                    ? readableInOneFileOnly(path, fileLabel, referenceLabel, theirs.unreadable())
                    : readableInOneFileOnly(path, referenceLabel, fileLabel, ours.unreadable());
            }
            NavigableSet<String> ourFields = new TreeSet<>(ours.leaves().keySet());
            NavigableSet<String> theirFields = new TreeSet<>(theirs.leaves().keySet());
            NavigableSet<String> fields = new TreeSet<>(ourFields);
            fields.addAll(theirFields);
            String prefix = path + ".";
            for (String field : fields) {
                // A field that holds a value in one file and a structure in the other: union_by_name refuses it too.
                if (ourFields.contains(field) && isStructure(theirFields, field)) {
                    return valueAndStructure(prefix + field, fileLabel, referenceLabel);
                }
                if (theirFields.contains(field) && isStructure(ourFields, field)) {
                    return valueAndStructure(prefix + field, referenceLabel, fileLabel);
                }
                DataType type = ours.leaves().get(field);
                DataType referenceType = theirs.leaves().get(field);
                if (type != referenceType) {
                    return "["
                        + fileLabel
                        + "]: nested field ["
                        + prefix
                        + field
                        + "] is ["
                        + nestedTypeName(type)
                        + "], in ["
                        + referenceLabel
                        + "] it is ["
                        + nestedTypeName(referenceType)
                        + "]"
                        + STRICT_MISMATCH_FIX;
                }
            }
        }
        return null;
    }

    private static String nestedTypeName(@Nullable DataType type) {
        return type == null ? "absent" : type.typeName();
    }

    /** Whether {@code fields} holds a field inside a structure named {@code field}, which a dotted name says. */
    private static boolean isStructure(NavigableSet<String> fields, String field) {
        String next = fields.ceiling(field + ".");
        return next != null && next.startsWith(field + ".");
    }

    private static NavigableSet<String> attributeNames(SourceMetadata meta) {
        NavigableSet<String> names = new TreeSet<>();
        for (Attribute attribute : meta.schema()) {
            names.add(attribute.name());
        }
        return names;
    }

    /**
     * The column of {@code names} that stands where the list at {@code path} would: {@code path} itself when a column of that
     * name, or one under {@code path + "."}, reads it as another kind of column or as a structure's columns; the enclosing
     * path when a dotted prefix of {@code path} is a column, which holds the list's enclosing structure as a value; otherwise
     * {@code null}. A top-level column whose own name merely starts with the list's path and a dot cannot be told apart from
     * a member of a structure read as columns, so it counts as one.
     */
    @Nullable
    private static String columnConflictAt(NavigableSet<String> names, String path) {
        String prefix = path + ".";
        String next = names.ceiling(prefix);
        if (names.contains(path) || (next != null && next.startsWith(prefix))) {
            return path;
        }
        for (int dot = path.indexOf('.'); dot >= 0; dot = path.indexOf('.', dot + 1)) {
            String enclosing = path.substring(0, dot);
            if (names.contains(enclosing)) {
                return enclosing;
            }
        }
        return null;
    }

    private static String notDescribedAsAList(String path, String describedIn, String notDescribedIn) {
        return "[" + path + "] is a list of structures in [" + describedIn + "] but not described as one in [" + notDescribedIn + "]";
    }

    private static String enclosingValue(String path, String describedIn, String enclosing, String valueIn) {
        return "[" + path + "] is a list of structures in [" + describedIn + "] but [" + enclosing + "] is a value in [" + valueIn + "]";
    }

    private static String readableInOneFileOnly(String path, String readableIn, String unreadableIn, String reason) {
        return "nested column [" + path + "] can be read in [" + readableIn + "] but not in [" + unreadableIn + "]: " + reason;
    }

    private static String valueAndStructure(String field, String valueIn, String structureIn) {
        return "nested field [" + field + "] is a value in [" + valueIn + "] and a structure in [" + structureIn + "]";
    }

    /**
     * The nested columns of a {@code union_by_name} dataset. A list described in some files and absent from the others stays
     * described; its fields are the union of each file's, a field met at two types widened as a column is, with the same
     * warnings under summaries of their own. Unreadable in every file that has it, it stays unreadable with the first file's
     * reason. Files that disagree on a structure fail: no merge reads a structure as a string.
     * <p>
     * Each file's description is parsed twice, once to learn which lists exist and once to fold its fields, so only one is
     * held at a time. Disagreements are collected per list and the first list in name order is reported, so which one fails
     * does not depend on the order of the files.
     *
     * @param maxFields the most fields one list's united element may have, as the merged schema may have columns
     * @throws IllegalArgumentException naming the first disagreement in path order: a list described in one file where another
     *                                  has a column of that name, a structure's columns under it, or its enclosing structure as
     *                                  a value; a list one file can read and another cannot; or a field that is a value in one
     *                                  file and a structure in another
     * @throws ExternalClientException  (400) when one list's united fields exceed {@code maxFields}
     */
    static NestedColumns reconcileNestedUnionByName(
        Map<StoragePath, SourceMetadata> fileMetadata,
        Consumer<String> warningSink,
        int maxFields
    ) {
        NavigableMap<String, StoragePath> describedIn = new TreeMap<>();
        Map<String, StoragePath> readableIn = new HashMap<>();
        Map<String, StoragePath> unreadableIn = new HashMap<>();
        Map<String, String> unreadableReason = new HashMap<>();
        for (Map.Entry<StoragePath, SourceMetadata> entry : fileMetadata.entrySet()) {
            for (NestedColumns.NestedColumn column : entry.getValue().nestedColumns().columns().values()) {
                describedIn.putIfAbsent(column.path(), entry.getKey());
                if (column.unreadable() == null) {
                    readableIn.putIfAbsent(column.path(), entry.getKey());
                } else if (unreadableIn.putIfAbsent(column.path(), entry.getKey()) == null) {
                    unreadableReason.put(column.path(), column.unreadable());
                }
            }
        }
        if (describedIn.isEmpty()) {
            return NestedColumns.NONE;
        }
        FileLabels label = new FileLabels(fileMetadata.keySet());
        // Per list, the first file in listing order whose columns stand where the list is, and which column that is
        Map<String, StoragePath> conflictIn = new HashMap<>();
        Map<String, String> conflictColumn = new HashMap<>();
        Map<String, NavigableSet<String>> fieldsByPath = new HashMap<>();
        Set<String> overflowed = new HashSet<>();
        LinkedHashMap<String, MergeEntry> unified = new LinkedHashMap<>();
        LinkedHashMap<String, ColumnContributions> contributions = new LinkedHashMap<>();
        for (Map.Entry<StoragePath, SourceMetadata> entry : fileMetadata.entrySet()) {
            StoragePath file = entry.getKey();
            NestedColumns record = entry.getValue().nestedColumns();
            NavigableSet<String> names = null;
            for (String path : describedIn.keySet()) {
                NestedColumns.NestedColumn column = record.get(path);
                if (column == null) {
                    if (conflictIn.containsKey(path) == false) {
                        names = names == null ? attributeNames(entry.getValue()) : names;
                        String conflict = columnConflictAt(names, path);
                        if (conflict != null) {
                            conflictIn.put(path, file);
                            conflictColumn.put(path, conflict);
                        }
                    }
                    continue;
                }
                if (unreadableIn.containsKey(path) || overflowed.contains(path)) {
                    continue;
                }
                NavigableSet<String> fields = fieldsByPath.computeIfAbsent(path, p -> new TreeSet<>());
                String prefix = path + ".";
                for (Map.Entry<String, DataType> leaf : column.leaves().entrySet()) {
                    String key = prefix + leaf.getKey();
                    DataType type = leaf.getValue();
                    contributions.computeIfAbsent(key, ColumnContributions::new).add(file, type);
                    MergeEntry existing = unified.get(key);
                    if (existing == null) {
                        unified.put(key, new MergeEntry(type, true, file));
                        fields.add(leaf.getKey());
                        if (fields.size() > maxFields) {
                            // Folding stops here, so the scratch stays bounded by the cap
                            overflowed.add(path);
                            break;
                        }
                    } else if (existing.type != type) {
                        existing.type = widenToCommonOrKeyword(existing.type, type);
                    }
                }
            }
        }
        List<NestedColumns.NestedColumn> columns = new ArrayList<>(describedIn.size());
        for (Map.Entry<String, StoragePath> described : describedIn.entrySet()) {
            String path = described.getKey();
            String describer = label.apply(described.getValue());
            StoragePath conflictFile = conflictIn.get(path);
            if (conflictFile != null) {
                String conflict = conflictColumn.get(path);
                throw new IllegalArgumentException(
                    conflict.equals(path)
                        ? notDescribedAsAList(path, describer, label.apply(conflictFile))
                        : enclosingValue(path, describer, conflict, label.apply(conflictFile))
                );
            }
            StoragePath readable = readableIn.get(path);
            StoragePath unreadable = unreadableIn.get(path);
            if (readable != null && unreadable != null) {
                throw new IllegalArgumentException(
                    readableInOneFileOnly(path, label.apply(readable), label.apply(unreadable), unreadableReason.get(path))
                );
            }
            if (readable == null) {
                columns.add(new NestedColumns.NestedColumn(path, Map.of(), unreadableReason.get(path)));
                continue;
            }
            if (overflowed.contains(path)) {
                throw unionTooWide(
                    "the union of the files' fields in nested column [" + path + "] has more than [" + maxFields + "] fields",
                    maxFields
                );
            }
            String prefix = path + ".";
            NavigableSet<String> fields = fieldsByPath.get(path);
            Map<String, DataType> leaves = new HashMap<>();
            for (String field : fields) {
                if (isStructure(fields, field)) {
                    String inside = fields.ceiling(field + ".");
                    throw new IllegalArgumentException(
                        valueAndStructure(
                            prefix + field,
                            label.apply(unified.get(prefix + field).firstSeenIn),
                            label.apply(unified.get(prefix + inside).firstSeenIn)
                        )
                    );
                }
                leaves.put(field, unified.get(prefix + field).type);
            }
            columns.add(new NestedColumns.NestedColumn(path, leaves, null));
        }
        // Details follow field names, not the order the files happened to introduce them in
        LinkedHashMap<String, MergeEntry> byName = new LinkedHashMap<>(new TreeMap<>(unified));
        emitKeywordFallbackWarnings(byName, contributions, warningSink, label, Subject.NESTED_FIELD);
        emitPrecisionLossWarnings(byName, contributions, warningSink, label, Subject.NESTED_FIELD);
        return NestedColumns.of(columns);
    }

    static ColumnMapping computeMapping(List<Attribute> unifiedSchema, List<Attribute> fileSchema) {
        Map<String, Integer> fileColumnIndex = new LinkedHashMap<>();
        Map<String, DataType> fileColumnType = new LinkedHashMap<>();
        for (int i = 0; i < fileSchema.size(); i++) {
            fileColumnIndex.put(fileSchema.get(i).name(), i);
            fileColumnType.put(fileSchema.get(i).name(), fileSchema.get(i).dataType());
        }

        int[] globalToLocal = new int[unifiedSchema.size()];
        DataType[] casts = new DataType[unifiedSchema.size()];
        boolean anyCasts = false;

        for (int i = 0; i < unifiedSchema.size(); i++) {
            Attribute unifiedAttr = unifiedSchema.get(i);
            Integer localIdx = fileColumnIndex.get(unifiedAttr.name());
            if (localIdx == null) {
                globalToLocal[i] = -1;
                casts[i] = null;
            } else {
                globalToLocal[i] = localIdx;
                DataType fileType = fileColumnType.get(unifiedAttr.name());
                if (fileType != unifiedAttr.dataType()) {
                    casts[i] = unifiedAttr.dataType();
                    anyCasts = true;
                } else {
                    casts[i] = null;
                }
            }
        }

        return new ColumnMapping(globalToLocal, anyCasts ? casts : null);
    }

    /**
     * Whether a format's reader parses each value at the pinned read type, so pinning a widened
     * column to its reconciled type makes the reader read at the wider type directly. This holds
     * for the sample-inferring text formats (CSV, TSV, NDJSON): their readers convert each token to
     * the read schema's type (a KEYWORD read type yields the raw token), so an out-of-sample value
     * that does not fit the narrower sampled type survives at the wider reconciled type instead of
     * being destroyed at parse time. Columnar formats (Parquet, ORC) instead read the
     * physically-typed value and rely on {@link ColumnMapping}'s post-read cast to widen it, so
     * they must not be pinned here (there is no parse-time loss to avoid, and their readers do not
     * honor a read type that disagrees with the footer-declared type).
     */
    private static boolean readsColumnsAtReconciledType(String sourceType) {
        return READS_AT_RECONCILED_TYPE_FORMATS.contains(sourceType);
    }

    /**
     * The sample-inferring text formats whose readers parse each token at the pinned read type, so a
     * widened column can be pinned to its reconciled type (see {@link #readsColumnsAtReconciledType}).
     * The columnar-vs-text axis lives here as a single documented constant, mirroring
     * {@code ExternalSourceResolver.FILE_TYPED_FORMATS}, rather than on the {@code FormatReader} SPI.
     * A new sample-inferring text reader must be added here to receive the pin.
     */
    private static final Set<String> READS_AT_RECONCILED_TYPE_FORMATS = Set.of("csv", "tsv", "ndjson");

    /**
     * Returns {@code fileSchema} with each column that {@link #shouldPinAtReconciledType safely reads
     * at its reconciled type} replaced by an attribute of that reconciled type, preserving the column
     * name and nullability. Returns the input list unchanged when no column needs pinning.
     */
    private static List<Attribute> pinToReconciledTypes(List<Attribute> fileSchema, Map<String, MergeEntry> unified) {
        List<Attribute> pinned = null;
        for (int i = 0; i < fileSchema.size(); i++) {
            Attribute attr = fileSchema.get(i);
            MergeEntry unifiedEntry = unified.get(attr.name());
            if (unifiedEntry != null && shouldPinAtReconciledType(attr.dataType(), unifiedEntry.type)) {
                if (pinned == null) {
                    pinned = new ArrayList<>(fileSchema);
                }
                pinned.set(i, new ReferenceAttribute(Source.EMPTY, null, attr.name(), unifiedEntry.type, attr.nullable(), null, false));
            }
        }
        return pinned != null ? pinned : fileSchema;
    }

    /**
     * Physical-name-keyed type map of the given schema attributes. Used to snapshot a file's pre-pin
     * (inferred) column types before {@link #pinToReconciledTypes} retypes them, so downstream code can
     * recover which columns were pinned.
     */
    private static Map<String, DataType> typeMap(List<Attribute> schema) {
        Map<String, DataType> types = new HashMap<>(schema.size());
        for (Attribute attr : schema) {
            types.put(attr.name(), attr.dataType());
        }
        return types;
    }

    /**
     * Whether a text reader parsing a column directly at {@code reconciled} is equivalent to (or, for
     * KEYWORD, the intended replacement of) reading it at the sampled {@code inferred} type and then
     * applying {@link ColumnMapping}'s post-read cast.
     * <ul>
     *   <li>KEYWORD: the widened column is a string, so the reader returns the raw token. This is the
     *       point of the pin: an out-of-sample non-numeric value survives verbatim instead of being
     *       destroyed by a numeric parse before the cast can run.</li>
     *   <li>LONG / DOUBLE: the reader's typed parse at the wider numeric type is exactly the sampled
     *       type widened, so an out-of-sample value that overflows the narrower type (e.g. a value
     *       above {@code Integer.MAX_VALUE} in an INTEGER-sampled column reconciled to LONG) still
     *       parses instead of failing.</li>
     * </ul>
     * DATE_NANOS is deliberately excluded: a DATETIME to DATE_NANOS widening stays on the post-read
     * millis-to-nanos cast rather than a raw parse at DATE_NANOS. Both read a bare number as epoch
     * millis, but the cast keeps the DATETIME file's own parse and judges only the date_nanos range
     * (before 1970, after 2262) afterwards, the path every non-text source takes. That holds whatever
     * the reconciled type's origin — a declared schema, or,
     * since text inference learned to produce DATE_NANOS for sub-millisecond timestamps, an inferred one.
     */
    private static boolean shouldPinAtReconciledType(DataType inferred, DataType reconciled) {
        if (inferred == reconciled) {
            return false;
        }
        return reconciled == DataType.KEYWORD || reconciled == DataType.LONG || reconciled == DataType.DOUBLE;
    }

    private static void validateNoDuplicateColumns(StoragePath filePath, List<Attribute> schema, Function<StoragePath, String> label) {
        Set<String> seen = new HashSet<>();
        for (Attribute attr : schema) {
            if (seen.add(attr.name()) == false) {
                throw new IllegalArgumentException(
                    "File [" + label.apply(filePath) + "] contains duplicate column name [" + attr.name() + "]."
                );
            }
        }
    }

    /**
     * Names files in reconciliation errors and warnings, which reach users who may not know the storage location.
     * A file is named by its path below the directory all reconciled files share, so same-named files in different
     * partition directories stay distinguishable while the bucket and dataset prefix stay hidden. Falls back to the
     * object name when there is a single file or the files do not share a scheme and authority. The common directory
     * is only computed when a message is built.
     */
    private static final class FileLabels implements Function<StoragePath, String> {
        private final Collection<StoragePath> files;
        private String commonDirectory;
        private boolean computed;

        FileLabels(Collection<StoragePath> files) {
            this.files = files;
        }

        @Override
        public String apply(StoragePath file) {
            if (computed == false) {
                commonDirectory = commonDirectory(files);
                computed = true;
            }
            if (commonDirectory == null || file.path().startsWith(commonDirectory) == false) {
                return file.objectName();
            }
            String relative = file.path().substring(commonDirectory.length());
            return relative.isEmpty() ? file.objectName() : relative;
        }

        private static String commonDirectory(Collection<StoragePath> files) {
            if (files.size() < 2) {
                return null;
            }
            StoragePath first = files.iterator().next();
            String common = first.path();
            for (StoragePath file : files) {
                if (Objects.equals(first.scheme(), file.scheme()) == false
                    || Objects.equals(first.userInfo(), file.userInfo()) == false
                    || Objects.equals(first.host(), file.host()) == false
                    || first.port() != file.port()) {
                    return null;
                }
                String path = file.path();
                int i = 0;
                int max = Math.min(common.length(), path.length());
                while (i < max && common.charAt(i) == path.charAt(i)) {
                    i++;
                }
                common = common.substring(0, i);
            }
            int lastSlash = common.lastIndexOf('/');
            return lastSlash >= 0 ? common.substring(0, lastSlash + 1) : null;
        }
    }

    private static class MergeEntry {
        DataType type;
        boolean nullable;
        final StoragePath firstSeenIn;

        MergeEntry(DataType type, boolean nullable, StoragePath firstSeenIn) {
            this.type = type;
            this.nullable = nullable;
            this.firstSeenIn = firstSeenIn;
        }
    }

    private static boolean isStringType(DataType type) {
        return type == DataType.KEYWORD || type == DataType.TEXT;
    }

    /**
     * Maximum number of contributing files named in a single per-column warning detail.
     * Keeps the notice from blowing up on glob-of-thousands queries; the "+N more" suffix
     * preserves the cardinality so users know the warning applies to more files than shown.
     */
    private static final int MAX_FILES_IN_WARNING_DETAIL = 3;

    /**
     * What a type-change warning is about. A column and a nested column's field get separate summaries, so a field's detail
     * is never listed under the summary of the other kind of change.
     */
    private enum Subject {
        COLUMN("column", "Columns"),
        NESTED_FIELD("nested field", "Nested fields");

        private final String noun;
        private final String plural;

        Subject(String noun, String plural) {
            this.noun = noun;
            this.plural = plural;
        }
    }

    private static void emitKeywordFallbackWarnings(
        LinkedHashMap<String, MergeEntry> unified,
        LinkedHashMap<String, ColumnContributions> contributions,
        Consumer<String> warningSink,
        Function<StoragePath, String> label,
        Subject subject
    ) {
        // Column unified to KEYWORD and at least one contributing file inferred a non-string type.
        // A column that was KEYWORD in every file (and stayed KEYWORD) is not a degradation: the
        // user-visible type matches the on-disk inferences and nothing was stringified.
        List<ColumnContributions> warned = new ArrayList<>();
        for (Map.Entry<String, MergeEntry> e : unified.entrySet()) {
            if (e.getValue().type != DataType.KEYWORD) {
                continue;
            }
            ColumnContributions fb = contributions.get(e.getKey());
            if (fb != null && fb.hasNonStringContributor()) {
                warned.add(fb);
            }
        }
        if (warned.isEmpty()) {
            return;
        }
        // The local is not stored anywhere; the side effect of add() is the emit.
        SkipWarnings warnings = new SkipWarnings(
            subject.plural + " whose type differs between files are read as [keyword]; set [schema_resolution] to [strict] to fail instead",
            warningSink
        );
        for (ColumnContributions fb : warned) {
            warnings.add(fb.buildDetail(label, subject));
        }
    }

    private static void emitPrecisionLossWarnings(
        LinkedHashMap<String, MergeEntry> unified,
        LinkedHashMap<String, ColumnContributions> contributions,
        Consumer<String> warningSink,
        Function<StoragePath, String> label,
        Subject subject
    ) {
        // Unified DOUBLE and both LONG and DOUBLE contributed. INTEGER + DOUBLE is a lossless
        // promotion and stays silent. LONG + DOUBLE + KEYWORD unifies to KEYWORD, so this gate
        // does not fire and the keyword warning is the only one.
        List<ColumnContributions> warned = new ArrayList<>();
        for (Map.Entry<String, MergeEntry> e : unified.entrySet()) {
            if (e.getValue().type != DataType.DOUBLE) {
                continue;
            }
            ColumnContributions fb = contributions.get(e.getKey());
            if (fb != null && fb.hasLongAndDoubleContributor()) {
                warned.add(fb);
            }
        }
        if (warned.isEmpty()) {
            return;
        }
        SkipWarnings warnings = new SkipWarnings(
            subject.plural
                + " mixing [long] and [double] across files are read as [double], losing precision above 2^53; "
                + "set [schema_resolution] to [strict] to fail instead",
            warningSink
        );
        for (ColumnContributions fb : warned) {
            warnings.add(fb.buildDetail(label, subject));
        }
    }

    /**
     * Per-column or per-nested-field warning scratch. Keeps the first {@link #MAX_FILES_IN_WARNING_DETAIL}
     * contributing files in glob order, the contributor count for the "+N more" suffix, and the distinct
     * inferred types in first-seen order. A file that lacks the column or field is not a contributor.
     * Discarded when {@link #reconcileUnionByName} or {@link #reconcileNestedUnionByName} returns, so it is
     * not charged on the planning breaker.
     */
    private static final class ColumnContributions {
        private final String columnName;
        private final StoragePath[] sampleFiles = new StoragePath[MAX_FILES_IN_WARNING_DETAIL];
        private final DataType[] sampleTypes = new DataType[MAX_FILES_IN_WARNING_DETAIL];
        private int contributorCount;
        // LinkedHashSet, not EnumSet: warning text must follow first-seen order, and EnumSet would reorder it.
        private final LinkedHashSet<DataType> distinctTypes = new LinkedHashSet<>();

        ColumnContributions(String columnName) {
            this.columnName = columnName;
        }

        void add(StoragePath file, DataType inferredType) {
            // One call per file and name: validateNoDuplicateColumns rejects a column name repeated in one
            // file, and a nested column's fields are a map keyed by name, so there is no per-file dedup to do.
            if (contributorCount < MAX_FILES_IN_WARNING_DETAIL) {
                sampleFiles[contributorCount] = file;
                sampleTypes[contributorCount] = inferredType;
            }
            contributorCount++;
            distinctTypes.add(inferredType);
        }

        boolean hasNonStringContributor() {
            for (DataType type : distinctTypes) {
                if (isStringType(type) == false) {
                    return true;
                }
            }
            return false;
        }

        boolean hasLongAndDoubleContributor() {
            return distinctTypes.contains(DataType.LONG) && distinctTypes.contains(DataType.DOUBLE);
        }

        String buildDetail(Function<StoragePath, String> label, Subject subject) {
            // Pair each sampled file with its inferred type so users can tell which file disagreed; the type
            // the column is read as is in the summary. Lists longer than the sample cap get a "+N more" suffix;
            // the distinct-type roll-up keeps an at-a-glance type picture even when files are truncated.
            StringBuilder sb = new StringBuilder(subject.noun).append(" [").append(columnName).append("]: ");
            int shown = Math.min(contributorCount, MAX_FILES_IN_WARNING_DETAIL);
            for (int i = 0; i < shown; i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                sb.append(label.apply(sampleFiles[i])).append(" (").append(sampleTypes[i].typeName()).append(")");
            }
            if (contributorCount > MAX_FILES_IN_WARNING_DETAIL) {
                sb.append(", +").append(contributorCount - shown).append(" more");
            }
            if (distinctTypes.size() > 1) {
                sb.append("; types [");
                int t = 0;
                for (DataType type : distinctTypes) {
                    if (t > 0) {
                        sb.append(", ");
                    }
                    sb.append(type.typeName());
                    t++;
                }
                sb.append("]");
            }
            return sb.toString();
        }
    }

}
