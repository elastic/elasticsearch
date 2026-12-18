/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalReadCounters;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;

/**
 * Unified interface for reading data formats.
 * <p>
 * Simple formats: implement only {@link #read(StorageObject, FormatReadContext)} (sync) -
 * async wrapping is automatic.
 * Async-capable formats: override {@link #readAsync(StorageObject, FormatReadContext, Executor, ExternalReadCounters, ActionListener)}
 * for native async behavior.
 * <p>
 * The output is ESQL's native Page format rather than Arrow to avoid
 * mandating Arrow as a dependency for all format implementations.
 * <p>
 * Implementations should provide metadata discovery via {@link #metadata(StorageObject)}
 * which returns a unified {@link SourceMetadata} containing schema and source information.
 * <p>
 * Per-query format configuration (delimiter, encoding, etc.) is set on the reader instance
 * via {@link #withConfig(Map)}. Optimizer hints (pushed filters for row-group or stripe
 * skipping) are set via {@link #withPushedFilter(Object)} from the plan and reminted per
 * file. Per-read execution
 * parameters (projection, batch size, limit, error policy, split config) are bundled in
 * {@link FormatReadContext}. Page and per-read sample allocations bind through
 * {@link #withBlockFactory(BlockFactory)} immediately before each read; node-level caches
 * stay on the factory the reader was constructed with.
 * <p>
 * Lifecycle: the registry holds one prototype per format for the node lifetime and closes it
 * when the data-source module closes. {@code with*} methods that return a new object mint a
 * copy the caller must close; identity returns ({@code this}) are not mints. {@link #close()}
 * must be idempotent. Implementations that hold decompressors, native handles, cached metadata,
 * or connections release them here — page iterators still close their own streams.
 */
public interface FormatReader extends Closeable {

    int NO_LIMIT = -1;

    /**
     * Strategy for resolving schemas across multiple files in a glob/multi-file query.
     */
    enum SchemaResolution {
        /** Use the schema from the first file; ignore differences in subsequent files. */
        FIRST_FILE_WINS,
        /** Require all files to share the exact same schema (modulo nullability). */
        STRICT,
        /** Merge schemas from all files by column name, with safe type widening. */
        UNION_BY_NAME;

        /**
         * Stored / query {@code schema_resolution} token for this strategy
         * ({@code first_file_wins}, {@code union_by_name}, {@code strict}).
         */
        public String configName() {
            return name().toLowerCase(Locale.ROOT);
        }

        /**
         * Case-insensitive parse of a {@code schema_resolution} option value. This is the single
         * definition of valid strategy names, shared by the query path
         * ({@code ExternalSourceResolver.effectiveSchemaResolution}) and the dataset CRUD validator so
         * the two cannot diverge.
         *
         * @throws IllegalArgumentException if {@code value} is not a recognised strategy
         */
        public static SchemaResolution parse(String value) {
            return switch (value.toLowerCase(Locale.ROOT)) {
                case "first_file_wins" -> FIRST_FILE_WINS;
                case "strict" -> STRICT;
                case "union_by_name" -> UNION_BY_NAME;
                default -> throw new IllegalArgumentException(
                    "Unknown schema_resolution value [" + value + "]. Valid values are: first_file_wins, strict, union_by_name"
                );
            };
        }
    }

    /**
     * Cluster-wide default schema resolution when a query or new dataset PUT omits the key.
     * <p>
     * This is the single source of truth for <em>omitted</em> config: {@code ExternalSourceResolver}
     * {@code effectiveSchemaResolution}, listing order, and a new PUT that materializes the stored
     * key all consult it. {@code first_file_wins} is the default so homogeneous Parquet lakes take
     * the O(1) footer path without a setting. A cluster-state document that predates this default
     * still hydrates as {@link SchemaResolution#UNION_BY_NAME} at query time
     * ({@code ExternalSourceResolver.effectivePersistedSchemaResolution}); that fallback is not this
     * constant.
     * <p>
     * The format detected at glob-expansion time is not yet known when the resolver decides whether
     * to take the read-all-and-reconcile path versus the FFW fast path, so there is no per-format
     * dispatch here.
     */
    SchemaResolution DEFAULT_SCHEMA_RESOLUTION = SchemaResolution.FIRST_FILE_WINS;

    /**
     * Returns the default error policy for this format. The base default is {@link ErrorPolicy#STRICT}
     * (fail_fast) and every format inherits it, so a bad per-value coercion fails the read across all
     * formats unless the user opts into {@code error_mode: null_field}. Pinned per reader by a
     * {@code testDefaultErrorPolicyIsStrict} guard; do not override to a lenient default (that would
     * silently diverge one format from the others).
     */
    default ErrorPolicy defaultErrorPolicy() {
        return ErrorPolicy.STRICT;
    }

    // === METADATA ===

    SourceMetadata metadata(StorageObject object) throws IOException;

    /**
     * Asynchronously resolves metadata for the given storage object.
     * <p>
     * The default wraps the synchronous {@link #metadata(StorageObject)} in the provided executor,
     * mirroring {@link #readAsync}. Formats whose footer/metadata read can be issued without holding
     * an executor thread across the network round-trip (e.g. Parquet via
     * {@link StorageObject#readBytesAsync}) should override this so that a wide discovery fan-out is
     * bounded by an in-flight permit rather than by the number of executor threads it pins.
     */
    default void metadataAsync(StorageObject object, Executor executor, ActionListener<SourceMetadata> listener) {
        executor.execute(() -> {
            try {
                listener.onResponse(metadata(object));
            } catch (Exception e) {
                listener.onFailure(e);
            }
        });
    }

    default List<DatasetField> schema(StorageObject object) throws IOException {
        return metadata(object).schema();
    }

    // === READ API ===

    /**
     * Reads data from the given storage object using the provided context.
     * <p>
     * This is the primary read method. All implementations must override this method.
     */
    CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException;

    /**
     * Convenience overload that delegates to {@link #read(StorageObject, FormatReadContext)}.
     * Keeps test code and simple call sites working without constructing a context.
     */
    default CloseableIterator<Page> read(StorageObject object, List<String> projectedColumns, int batchSize) throws IOException {
        return read(object, FormatReadContext.of(projectedColumns, batchSize));
    }

    /**
     * Asynchronously reads data from the given storage object using the provided context.
     * <p>
     * The default wraps the synchronous {@link #read(StorageObject, FormatReadContext)} in the
     * provided executor and records off-thread CPU in {@code readCounters}. Formats with native
     * async support should override this and call {@code readCounters.meteredCpu()}
     * on their async thread wrapping the read but before calling {@code listener.onResponse()}, or
     * use {@code readCounters.add()} to account for the CPU time spent in the async read off-thread.
     */
    default void readAsync(
        StorageObject object,
        FormatReadContext context,
        Executor executor,
        ExternalReadCounters readCounters,
        ActionListener<CloseableIterator<Page>> listener
    ) {
        executor.execute(() -> {
            try {
                CloseableIterator<Page> pages = readCounters.meteredCpu(() -> read(object, context), false);
                listener.onResponse(pages);
            } catch (Exception e) {
                listener.onFailure(e);
            }
        });
    }

    // === CONFIGURATION ===

    String formatName();

    List<String> fileExtensions();

    /**
     * Returns a reader configured from the input config map.
     * Default delegates to {@link #withConfigTrackingConsumedKeys(Map)} and discards the consumed-keys set;
     * use this overload when the caller does not need to validate against the consumed keys.
     * <p>
     * <b>Override target:</b> implementations must override {@link #withConfigTrackingConsumedKeys(Map)},
     * NOT this method. The default {@code withConfig} delegates through the tracking variant, so an
     * override here alone would be silently bypassed by every caller. The tracking variant is the
     * single configuration entry point for the SPI.
     */
    default FormatReader withConfig(Map<String, Object> config) {
        return withConfigTrackingConsumedKeys(config).value();
    }

    /**
     * Returns a reader configured from the input config map, paired with the keys consumed from it.
     * <p>
     * <b>Required override.</b> Every reader must explicitly declare which keys it claims, even if
     * the answer is "none" (return {@code Configured.empty(this)}). The previous {@code default}
     * silently dropped any unknown keys; that footgun is the reason this is no longer optional.
     * Implementations that read configuration from the map should override this method (not
     * {@link #withConfig(Map)}); the consumed-keys set is required by {@link ConfigKeyValidator}
     * for unknown-key rejection at planning time.
     */
    Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config);

    /**
     * Notices about the configuration itself, decided while {@link #withConfigTrackingConsumedKeys(Map)} parsed it (a
     * CSV {@code mode} that a {@code quote} override silently undoes). They describe the dataset's options, not any
     * file, so the resolver raises them once per path rather than per file; a file's own notices ride
     * {@link SourceMetadata#warnings()} instead. Empty on the unconfigured prototype and for readers with nothing to
     * say.
     */
    default List<String> configWarnings() {
        return List.of();
    }

    /**
     * Returns a format reader configured with the given pushed filter from the optimizer.
     * <p>
     * The pushed filter is an opaque object produced by {@code FilterPushdownSupport} during
     * local physical optimization. Only format readers that support predicate pushdown
     * (e.g., Parquet row-group skipping, ORC stripe-level predicates) need to override this.
     * <p>
     * The filter is installed from the plan, then reminted per {@code FileSplit}: a file that
     * cannot host the planned predicate (missing column, or a one-way widening with no safe
     * inverse) is given {@code null} so the residual {@code FilterExec} re-applies on the
     * unified page. {@code null} means this instance has no pushed filter — clear any filter a
     * previous call installed. Unrecognized types return {@code this}.
     * <p>
     * Implementations should cast the filter to their expected type. Applying or clearing a
     * recognized filter returns a new reader with the filter stored as an instance field;
     * already-clear {@code null} and unrecognized types return {@code this}.
     *
     * @param pushedFilter opaque filter object, or {@code null} to clear
     * @return a new reader with the filter applied or cleared, or {@code this} if the filter
     *         is not applicable (unrecognized type, or already clear when {@code null})
     */
    default FormatReader withPushedFilter(Object pushedFilter) {
        return this;
    }

    /**
     * Returns a format reader configured with optional metadata-only pruning conditions.
     * Conditions are opportunistic and safely ignorable; readers that do not implement metadata
     * pruning return {@code this}.
     */
    default FormatReader withPruningConditions(List<Expression> pruningConditions) {
        return this;
    }

    /**
     * Returns a reader that expands each of {@code columns} into one row per element. Each column holds a list of structs,
     * such as {@code items}. The other columns repeat on every element's row.
     * <p>
     * Rows that carry no element:
     * <ul>
     *   <li>A null or empty list gives one row whose element fields are null. So does a null element.</li>
     *   <li>A file without the column, or with another shape there, gives one row per file row with null element fields.</li>
     * </ul>
     * <p>
     * The projection names an element field {@code <column>.<path>}, such as {@code items.qty}, as
     * {@link ExpansionRequest#children()} lists them. It never names the column itself; a read whose projection does is refused with an
     * {@link IllegalStateException}. A projected name below the column that {@code columns} does not describe, such as
     * {@code items.sku} when only {@code qty} is asked for, is refused with an {@link IllegalStateException} too. A name
     * below an expanded column never binds to a top-level file column of the same dotted name.
     * <p>
     * Batch sizes and row limits apply to the rows after expanding. A pushed filter reads the other columns only.
     * <p>
     * An element field's type comes from {@code columns}, not from {@link FormatReadContext#readSchema()}, which may or
     * may not list the field.
     * <p>
     * An empty {@code columns} means no expansion: a reader that expands nothing returns {@code this}, and a reader that
     * expands returns one that does not. A format that expands refuses more than one
     * column with an {@link IllegalArgumentException}, since the first version expands only one. A later call replaces an
     * earlier one. Every other setting applied to the returned reader keeps the expansion.
     *
     * @param columns the columns to expand, each with only the children to read and named by its full path
     * @throws UnsupportedOperationException when this format cannot expand a column
     * @throws IllegalArgumentException when {@code columns} has more than one column, or an {@link ExpansionRequest} cannot be
     *                                  made of one
     */
    default FormatReader withExpansion(List<DatasetField> columns) {
        if (columns.isEmpty()) {
            return this;
        }
        List<String> names = columns.stream().map(DatasetField::name).toList();
        throw new UnsupportedOperationException("format [" + formatName() + "] cannot expand [" + String.join(", ", names) + "]");
    }

    /**
     * Returns a reader that drops every file row that one of {@code filters} rejects. A filter keeps a row when its
     * {@code NESTED_ANY} is {@code true} for the row, or {@code false} when it is negated. A row whose list is null, empty or
     * missing from the file has no element for the predicate to hold on, and a null result keeps no row.
     * <p>
     * The planner moves a predicate here only when the reader takes it exactly. Nothing above the scan evaluates it again, so
     * a reader that does not apply a filter returns rows the query excludes. A format that cannot apply one refuses, which
     * is the default.
     * <p>
     * Batch sizes, row limits and the error mode count the rows that remain. An empty {@code filters} means no filtering. A
     * later call replaces an earlier one. Every other setting applied to the returned reader keeps the filters.
     *
     * @param filters the filters to apply, each over a list of this file's rows
     * @throws UnsupportedOperationException when this format cannot filter by a {@code NESTED_ANY}
     */
    default FormatReader withNestedFilters(List<NestedFilter> filters) {
        if (filters.isEmpty()) {
            return this;
        }
        List<String> lists = filters.stream().map(filter -> filter.predicate().path()).toList();
        throw new UnsupportedOperationException(
            "format [" + formatName() + "] cannot filter by NESTED_ANY over [" + String.join(", ", lists) + "]"
        );
    }

    /**
     * Returns the aggregate pushdown support for this format.
     * Only format readers with column statistics in their metadata (Parquet, ORC) override this.
     */
    default AggregatePushdownSupport aggregatePushdownSupport() {
        return AggregatePushdownSupport.UNSUPPORTED;
    }

    /**
     * Returns a format reader configured with the schema fields, letting the reader skip
     * re-reading/inferring the schema from the file header on every read — especially important for
     * split-based reads where the split may start mid-file (no header available).
     * <p>
     * <b>This carries no authority.</b> Callers use it for two different things: the planning-phase
     * schema, constant for the query ({@code FileSourceFactory}), and a schema just inferred from one
     * file or even one chunk ({@code AsyncExternalSourceOperatorFactory},
     * {@code ParallelParsingCoordinator}, {@code StreamingParallelParsingCoordinator}). A reader cannot
     * tell the two apart from this call. So where a reader also receives
     * {@link FormatReadContext#readSchema()} — the planner's per-file read contract — <b>that is the
     * authority and must win on type</b>; whatever arrives here may be a guess. Letting the guess win
     * is what produced the compressed-read type-cast crashes.
     * <p>
     * Formats with embedded schemas (Parquet, ORC) may ignore this since they always read
     * the schema from the file metadata.
     *
     * @param schema the schema fields, or null to clear. NOT necessarily planning-phase — see above.
     * @return a new reader with the schema set, or {@code this} if the schema is not needed
     */
    default FormatReader withSchema(List<DatasetField> schema) {
        return this;
    }

    /**
     * Returns a format reader that parses the given columns' dates with the given patterns instead of the ISO default
     * / file-level {@code datetime_format}. Keyed by <b>physical</b> (file) column name — the caller
     * ({@code FileSourceFactory}) has already applied any declared {@code path} rename. The patterns are ES
     * {@code DateFormatter} patterns (named formats and {@code ||} chains included), matching the dataset-put validation.
     * <p>
     * Only the text formats (CSV/TSV, NDJSON) parse dates from text and override this. Columnar formats (Parquet, ORC)
     * carry native typed values and keep the no-op default — a declared {@code format} on a columnar column is rejected
     * upstream at query resolution, so it never reaches here.
     *
     * @param physicalNameToPattern per-column date patterns keyed by physical column name; empty for no declared formats
     * @return a new reader applying the per-column formats, or {@code this} when none apply
     */
    default FormatReader withDeclaredDateFormats(Map<String, String> physicalNameToPattern) {
        return this;
    }

    /**
     * Returns a format reader that treats the given columns as <b>declared-type</b> columns: their target type came from
     * an explicit declaration rather than inference, which licenses a lossy read-time coercion toward it (e.g. a declared
     * {@code integer} over an {@code int64} file column narrows per value, null on overflow). An inferred target must
     * never narrow — a cross-file clash widens-or-nulls. Keyed by <b>physical</b> (file) column name; the caller
     * ({@code FileSourceFactory}) has already applied any declared {@code path} rename.
     * <p>
     * Only the by-name columnar formats (Parquet, ORC) make a whole-column incompatibility null-fill decision and
     * override this — a declared column keeps the coercion escape, an inferred column null-fills whenever the file type
     * is not widening-compatible. The text formats (CSV/TSV, NDJSON) parse straight into the target and keep the no-op
     * default (their per-field failures are governed by the {@code ErrorPolicy}, not a whole-column type check).
     *
     * @param physicalDeclaredColumns physical names of the declared-type columns; empty when no column type was declared
     * @return a new reader honoring the declared-type set, or {@code this} when none apply
     */
    default FormatReader withDeclaredTypeColumns(Set<String> physicalDeclaredColumns) {
        return this;
    }

    /**
     * Tells a text reader whether the pinned schema it was handed is a DECLARED claim (provenance DECLARED) or an
     * INFERRED description. The bit matters only for a headerless file, which has no header to bind against:
     * <ul>
     * <li>a declared schema binds each column to the field its {@code col<N>} physical name says, and states no row
     * width to bound rows by;</li>
     * <li>an inferred schema binds by position and bounds rows by its own width.</li>
     * </ul>
     * A headered file binds every column by its own header name whatever the provenance, so for it this bit changes
     * nothing: the schema's positions need not be the file's, and a file whose header orders or sizes its columns
     * differently from the schema still reads each column under its own name. A name the file does not supply reads
     * null (CSV/TSV emit a warning), never a silent positional fallback.
     * <p>
     * Keyed on provenance, not on whether any column declared a {@code path}. {@code dynamic} controls only whether a
     * schema is inferred; it does not leak into how columns bind.
     * <p>
     * Only the text readers need it to bind. Parquet/ORC bind by footer name and NDJSON by object key under either
     * provenance. NDJSON and Parquet still override it, to lift the file-width cap ({@code schema_max_fields}) on a
     * declared read, since only the declared columns are read; the text readers lift it the same way. ORC does not
     * enforce the cap yet, pending a follow-up, and keeps the no-op default.
     *
     * @param declaredProvenanceBinding true when the pinned schema is a DECLARED claim (provenance DECLARED)
     * @return a new reader honoring the binding mode, or {@code this} when it does not apply
     */
    default FormatReader withDeclaredProvenanceBinding(boolean declaredProvenanceBinding) {
        return this;
    }

    /**
     * Returns a reader that binds a header-bearing file as a node before {@code esql_external_text_header_every_split}
     * does: a pinned schema of DECLARED provenance by the header's names, an INFERRED one by position. Set while such a
     * node is in the cluster, so that one query never binds splits of a glob both ways and mixes their rows into one
     * result that neither version returns.
     * <p>
     * Only the text readers that read a header line need it; every other reader keeps the no-op default.
     *
     * @param byProvenance true while a node of an earlier version may read part of the query
     * @return a new reader honoring the binding mode, or {@code this} when it does not apply
     */
    default FormatReader withHeaderBindingByProvenance(boolean byProvenance) {
        return this;
    }

    /**
     * Returns a reader that stamps {@code readConfig} onto the statistics it harvests — the caller-computed identity of
     * how THIS file is being read (see {@code ReadConfigFingerprint}). Opaque to the reader, exactly like the canonical
     * config string it sits beside: the reader carries it through onto its contributions and never interprets it.
     * <p>
     * The value is per FILE, not per query, so it is applied at the per-file seam rather than at configuration time.
     * Computed by the caller because the inputs (the file's coordinator-minted read schema and the declared read spec)
     * live above the reader — and because a reader deriving it from the schema IT was handed would derive a different
     * value on each side: readers see physicalized, projection-merged schemas, not the file's own.
     * <p>
     * Default no-op: a format that harvests no statistics has nothing to stamp.
     */
    default FormatReader withReadConfig(String readConfig) {
        return this;
    }

    /**
     * Returns a reader that allocates pages and per-read scratch against {@code blockFactory}.
     * Node-level caches (Parquet/ORC footers) stay on the receiver: a copy forwards those
     * instances and must not close them. The operator applies this immediately before each
     * {@link #read}, {@link #readAsync}, or {@code readRange} so a query factory charges that
     * query. CSV, NDJSON, Parquet, and ORC override this; other formats keep this no-op default.
     * <p>
     * A copy must not share closeable state with the receiver ({@link DynamicThreshold}, a
     * footer handle). The operator closes the pre-bind mint when this returns a distinct object;
     * identity ({@code this}) is not a mint. Sharing a releasable with the receiver would close
     * it under the copy.
     * <p>
     * {@code blockFactory} must be safe for concurrent allocations: parallel-parsing workers and
     * {@code esql_external_io} threads may allocate from it at the same time. The default returns
     * {@code this} for every factory. An override must treat {@code null} and the already-bound
     * factory as identity.
     */
    default FormatReader withBlockFactory(@Nullable BlockFactory blockFactory) {
        return this;
    }

    /**
     * Fewest rows (lines) a shared schema sample still takes from each file (see {@link #sharedSchemaSampleSize}), so
     * that every file of a listing contributes type evidence, and a headerless file its width.
     */
    int MIN_SHARED_SCHEMA_SAMPLE_SIZE = 100;

    /**
     * Fewest decoded bytes a shared schema sample still takes from each file (see {@link #sharedSchemaSampleBytes}).
     * 1 MiB fits a typical JSON object and a CSV header plus rows; below that, a first record can exceed the budget
     * and inference refuses. The schema-cache key is the effective row count, so the byte budget is only divided when
     * the row sample is also divided — otherwise two listings that share a row-count key would infer under different
     * byte caps.
     */
    long MIN_SHARED_SCHEMA_SAMPLE_BYTES = 1L << 20;

    /**
     * Returns a reader whose schema inference treats its sample as a budget shared by {@code files} files rather
     * than spent on each one: it samples {@link #sharedSchemaSampleSize} rows (lines) from the file it reads, and
     * when that share is actually narrower, {@link #sharedSchemaSampleBytes} decoded bytes as well.
     * <p>
     * The planner calls this when it must infer the schema of every file in a listing ({@code union_by_name},
     * {@code strict}). Without it, planning reads {@code files x sample} rows, which for a listing of many small files
     * is the whole dataset — and {@code files x} the decoded-byte cap, which for wide rows is the same failure the
     * row share was added to prevent. With it, planning reads about one sample's worth, or
     * {@link #MIN_SHARED_SCHEMA_SAMPLE_SIZE} rows / {@link #MIN_SHARED_SCHEMA_SAMPLE_BYTES} from every file once
     * there are more files than the sample has such shares. The total still grows with the file count, by a floor's
     * worth per file rather than a sample's. The cost is the one any sample has: a column or a value that only
     * appears past a file's share is not seen at planning.
     * <p>
     * The narrower sample decides only how much of a file planning reads, so it must not change
     * {@link Configured#identity()}: that string is also the fingerprint a data node stamps on the statistics it
     * harvests, and the data node reads with the unshared configuration.
     * <p>
     * Returns {@code this} when sharing changes nothing, which callers rely on to tell whether it applies. Default
     * no-op: formats that read a file's schema from its own metadata (Parquet, ORC) sample no rows.
     *
     * @param files how many files share the sample; {@code 1} for the whole sample
     */
    default FormatReader withSchemaSampleShare(int files) {
        return this;
    }

    /**
     * The maximum rows (lines) this configured reader samples for schema inference, or {@code 0} when it does not
     * sample. A reader that overrides {@link #withSchemaSampleShare} must override this too: the planner keys a shared
     * inference by the effective sample size, so two file-count shares that both hit the per-file floor reuse one
     * cache entry.
     */
    default int schemaSampleSize() {
        return 0;
    }

    /**
     * Decoded-byte cap this configured reader samples for schema inference, or {@code 0} when it does not sample.
     */
    default long schemaSampleBytes() {
        return 0;
    }

    /**
     * Rows (lines) each of {@code files} files samples out of a {@code sampleSize} budget: an even share, but at least
     * {@link #MIN_SHARED_SCHEMA_SAMPLE_SIZE}, and never more than {@code sampleSize}.
     */
    static int sharedSchemaSampleSize(int sampleSize, int files) {
        if (files <= 1) {
            return sampleSize;
        }
        return Math.min(sampleSize, Math.max(MIN_SHARED_SCHEMA_SAMPLE_SIZE, Math.ceilDiv(sampleSize, files)));
    }

    /**
     * Decoded bytes each of {@code files} files samples out of a {@code sampleBytes} budget: an even share, but at
     * least {@link #MIN_SHARED_SCHEMA_SAMPLE_BYTES}, and never more than {@code sampleBytes}.
     */
    static long sharedSchemaSampleBytes(long sampleBytes, int files) {
        if (files <= 1) {
            return sampleBytes;
        }
        return Math.min(sampleBytes, Math.max(MIN_SHARED_SCHEMA_SAMPLE_BYTES, Math.ceilDiv(sampleBytes, files)));
    }

    /**
     * Whether every file this reader reads begins with a header line naming its columns (CSV/TSV with
     * {@code header_row}). Split planning keeps such files whole while a node that cannot receive
     * {@link #fileHeaderColumns} may read one of their splits.
     */
    default boolean readsHeaderLine() {
        return false;
    }

    /**
     * The names a headered text file gives its columns, in file order, read from its leading bytes. An empty list for a
     * file with no header line (empty, or only blank and comment lines): it has no columns, which is an answer, and
     * distinct from {@code null}, which is reserved for a reader that does not read a header line ({@link
     * #readsHeaderLine} is false: headerless text, NDJSON, columnar formats). Passed to the splits of a file through
     * {@link FormatReadContext#fileHeaderColumns}, so that none reads it from its own bytes.
     * <p>
     * Must close the sample stream when done; the leaf decides drain vs drop.
     *
     * @param file the whole file, positioned at its first byte (not a range of it)
     */
    default List<String> fileHeaderColumns(StorageObject file) throws IOException {
        return null;
    }

    /**
     * Returns the filter pushdown support for this format, or null if not supported.
     * <p>
     * When non-null, the optimizer can translate ESQL filter expressions into format-specific
     * predicates (e.g., Parquet FilterPredicate) that enable row-group skipping via statistics,
     * dictionary, and bloom filter checks.
     *
     * @return FilterPushdownSupport for this format, or null if not supported
     */
    default FilterPushdownSupport filterPushdownSupport() {
        return null;
    }

    /**
     * Whether this reader still drops rows for {@link ErrorPolicy.Mode#SKIP_ROW} on the decode path it
     * takes once a filter has been pushed into it.
     * <p>
     * A columnar reader honours {@code skip_row} by accumulating the positions that failed a declared-type
     * coercion across the batch and compacting every block at the page emit point. A reader that evaluates
     * a pushed predicate on a <em>separate</em> decode path (late materialization, two-phase decode) may
     * never reach that emit point, in which case the failed cell is merely nulled and the row survives —
     * silently serving {@code null_field} semantics for a {@code skip_row} read.
     * <p>
     * The default is therefore {@code false}: a reader is assumed <em>not</em> to drop rows once filtered
     * until it declares that it does, so a new reader is correct while silent and only an explicit
     * override can trade correctness for speed. On {@code false}, {@code PushFiltersToSource} withholds the
     * pushdown and leaves the predicate in a {@code FilterExec} above the source; results stay correct on
     * both counts (the filter still runs, just one level up, and every batch stays on the path that drops
     * rows) and the only cost is the row-group / page-index skipping the pushdown would have bought.
     * Overriding to {@code true} is a promise about a specific decode path and has to be demonstrated —
     * see {@code OrcFormatReaderTests#testDropsRowsUnderPushedFilter}.
     * <p>
     * Only consulted when the read actually combines {@code skip_row} with declared-type columns — see
     * {@code DeclaredReadSpec#dropsRowsOnCoercionFailure}. With no declared types there is nothing to
     * coerce, hence no row to drop, and pushdown is always allowed.
     */
    default boolean dropsRowsUnderPushedFilter() {
        return false;
    }

    default boolean supportsNativeAsync() {
        return false;
    }

    /**
     * Returns a fresh, zeroed counter struct for one operator driver, or {@code null} when this
     * reader tracks no format-specific counters. Called once per {@code get(DriverContext)} by
     * {@code AsyncExternalSourceOperatorFactory}; the returned struct is passed to every
     * {@link #read} / {@link RangeAwareFormatReader#readRange} call via
     * {@link FormatReadContext#readCounters()} / {@link RangeReadContext#readCounters()}.
     * <p>
     * The default returns {@code null}. Readers that track format-specific counters override this
     * and return an instance of their format-specific {@link FormatReadCounters} implementation.
     */
    default FormatReadCounters newReadCounters() {
        return null;
    }

    /**
     * Whether this format supports being wrapped in a whole-file, stream-only decompressor
     * (e.g. {@code .parquet.zst} or {@code .orc.gz}). Sequential formats (CSV, NDJSON) return
     * the default {@code true}. Tail/footer-based formats (Parquet, ORC) must override to
     * {@code false} because they require random access and a known decompressed length. This
     * flag does NOT affect a format's own internal compression (e.g. Parquet column-chunk zstd).
     */
    default boolean supportsWholeFileCompression() {
        return true;
    }

    /**
     * Binds this reader to the node's admission stall tracker. The registry calls this once on
     * the lazily created singleton. Default is a no-op; Parquet forwards it to the byte watermark.
     */
    default void bindAdmissionTracker(AdmissionTracker tracker) {}

    /**
     * Whether this reader supports coercing a column stored as {@code from} into an explicitly
     * declared target type {@code to} at read time. Defaults to {@link DeclaredTypeCoercions#supports};
     * formats with a format-specific read-time coercion beyond the shared ingest set override this
     * without widening {@link DeclaredTypeCoercions#supports} for other formats or mapper parity
     * (e.g., Parquet {@code UINT_32} widens to {@code LONG} and may carry IPv4 addresses, whereas
     * ingest mappers and ORC signed {@code bigint -> ip} remain rejected).
     */
    default boolean supportsDeclaredCoercion(DataType from, DataType to) {
        return DeclaredTypeCoercions.supports(from, to);
    }

    /**
     * Returns this reader's {@link RowPositionStrategy} — the dispatcher applies it polymorphically
     * to wrap (or pass through) the reader's emitted page iterator so each page has the
     * {@code _rowPosition} slot populated. Every reader must explicitly declare a strategy:
     * a {@link PassThroughRowPositionStrategy} when the reader natively fills the slot in its own
     * iterator (parquet-mr, ORC, CSV, NDJSON), a {@link NullSpliceRowPositionStrategy} when the
     * reader has no row-position channel and the slot must surface NULL, or a future
     * strategy that injects the column from per-page reader state. There is no default — readers
     * that "don't care" still participate, by returning {@link PassThroughRowPositionStrategy}.
     */
    RowPositionStrategy rowPositionStrategy();

}
