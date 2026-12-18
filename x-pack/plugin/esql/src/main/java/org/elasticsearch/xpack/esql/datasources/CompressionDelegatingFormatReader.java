/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadCounters;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedFilter;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntSupplier;

/**
 * Delegating {@link FormatReader} that wraps the raw {@link StorageObject} in a
 * {@link DecompressingStorageObject} before delegating to the inner reader.
 * Used for compound extensions like .csv.gz or .ndjson.gz.
 */
final class CompressionDelegatingFormatReader implements FormatReader {

    private final FormatReader inner;
    private final DecompressionCodec codec;
    private final IntSupplier maxDecompressionRatio;

    CompressionDelegatingFormatReader(FormatReader inner, DecompressionCodec codec) {
        this(inner, codec, () -> 0);
    }

    /**
     * @param maxDecompressionRatio read per object so dynamic setting updates apply to the next read
     */
    CompressionDelegatingFormatReader(FormatReader inner, DecompressionCodec codec, IntSupplier maxDecompressionRatio) {
        Check.notNull(inner, "inner reader cannot be null");
        Check.notNull(codec, "codec cannot be null");
        this.inner = inner;
        this.codec = codec;
        this.maxDecompressionRatio = maxDecompressionRatio;
    }

    int maxDecompressionRatio() {
        return maxDecompressionRatio.getAsInt();
    }

    @Override
    public SourceMetadata metadata(StorageObject object) throws IOException {
        return inner.metadata(new DecompressingStorageObject(object, codec, null, maxDecompressionRatio()));
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
        return inner.read(new DecompressingStorageObject(object, codec, context.breaker(), maxDecompressionRatio()), context);
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, List<String> projectedColumns, int batchSize) throws IOException {
        return read(object, FormatReadContext.of(projectedColumns, batchSize));
    }

    @Override
    public ErrorPolicy defaultErrorPolicy() {
        return inner.defaultErrorPolicy();
    }

    @Override
    public String formatName() {
        return inner.formatName();
    }

    @Override
    public List<String> fileExtensions() {
        return inner.fileExtensions();
    }

    @Override
    public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
        Configured<FormatReader> configured = inner.withConfigTrackingConsumedKeys(config);
        FormatReader wrapped = configured.value() == inner
            ? this
            : new CompressionDelegatingFormatReader(configured.value(), codec, maxDecompressionRatio);
        return new Configured<>(wrapped, configured.consumedKeys(), configured.identity(), configured.secretIdentity());
    }

    @Override
    public List<String> configWarnings() {
        return inner.configWarnings();
    }

    @Override
    public FormatReader withPushedFilter(Object pushedFilter) {
        FormatReader filtered = inner.withPushedFilter(pushedFilter);
        return filtered == inner ? this : new CompressionDelegatingFormatReader(filtered, codec, maxDecompressionRatio);
    }

    @Override
    public FormatReader withPruningConditions(List<Expression> pruningConditions) {
        FormatReader configured = inner.withPruningConditions(pruningConditions);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public FormatReader withExpansion(List<DatasetField> columns) {
        FormatReader configured = inner.withExpansion(columns);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public FormatReader withNestedFilters(List<NestedFilter> filters) {
        FormatReader configured = inner.withNestedFilters(filters);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public FormatReader withSchema(List<DatasetField> schema) {
        FormatReader configured = inner.withSchema(schema);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public FormatReader withDeclaredDateFormats(Map<String, String> physicalNameToPattern) {
        // Delegate to the wrapped text reader (a compressed .csv.gz / .ndjson.gz still text-parses); without this the
        // interface default would return the wrapper and the declared per-column formats would be silently dropped.
        FormatReader configured = inner.withDeclaredDateFormats(physicalNameToPattern);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public FormatReader withDeclaredTypeColumns(Set<String> physicalDeclaredColumns) {
        // Forward for symmetry with the other declared withers; the wrapped text readers no-op on it (they gate per-field
        // via ErrorPolicy, not on a whole-column type check), so this is inert today but keeps the wrapper transparent.
        FormatReader configured = inner.withDeclaredTypeColumns(physicalDeclaredColumns);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public FormatReader withReadConfig(String readConfig) {
        // Delegate: a compressed .csv.gz is read exactly like the plain file, so its harvest must carry the same
        // read configuration. Without this the interface default returns the wrapper, the inner reader stamps nothing, and its
        // contribution can no longer match the entry the resolver seeded — the warm rail dies for compressed files
        // only.
        FormatReader configured = inner.withReadConfig(readConfig);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public FormatReader withBlockFactory(@Nullable BlockFactory blockFactory) {
        // Delegate: a compressed .csv.gz builds pages on the same factory as the plain file. Without this the
        // interface default returns the wrapper and per-read allocations stay on the node ctor factory.
        FormatReader configured = inner.withBlockFactory(blockFactory);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public FormatReader withSchemaSampleShare(int files) {
        // Delegate: a compressed .csv.gz is sampled exactly like the plain file, so it must share the budget too.
        FormatReader configured = inner.withSchemaSampleShare(files);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public int schemaSampleSize() {
        return inner.schemaSampleSize();
    }

    @Override
    public long schemaSampleBytes() {
        return inner.schemaSampleBytes();
    }

    @Override
    public FormatReader withDeclaredProvenanceBinding(boolean declaredProvenanceBinding) {
        // Delegate to the wrapped text reader: a compressed .csv.gz binds its declared columns exactly like the plain
        // file. Without this the interface default would return the wrapper and every compressed read would silently
        // fall back to positional binding — the very bug this flag exists to fix.
        FormatReader configured = inner.withDeclaredProvenanceBinding(declaredProvenanceBinding);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public FormatReader withHeaderBindingByProvenance(boolean byProvenance) {
        FormatReader configured = inner.withHeaderBindingByProvenance(byProvenance);
        return configured == inner ? this : new CompressionDelegatingFormatReader(configured, codec, maxDecompressionRatio);
    }

    @Override
    public boolean readsHeaderLine() {
        return inner.readsHeaderLine();
    }

    @Override
    public List<String> fileHeaderColumns(StorageObject file) throws IOException {
        // The inner reader aborts the stream, which DecompressingStorageObject routes to the raw GET without draining it.
        return inner.fileHeaderColumns(new DecompressingStorageObject(file, codec, null, maxDecompressionRatio()));
    }

    @Override
    public boolean dropsRowsUnderPushedFilter() {
        // Inert today (the text readers this wraps offer no filter pushdown), but forwarded so the wrapper stays
        // transparent: wrapping a reader that had opted into the pushdown would otherwise silently answer the
        // interface default and cost it every pushed filter.
        return inner.dropsRowsUnderPushedFilter();
    }

    @Override
    public boolean supportsDeclaredCoercion(DataType from, DataType to) {
        return inner.supportsDeclaredCoercion(from, to);
    }

    @Override
    public RowPositionStrategy rowPositionStrategy() {
        return inner.rowPositionStrategy();
    }

    @Override
    public FormatReadCounters newReadCounters() {
        return inner.newReadCounters();
    }

    FormatReader unwrap() {
        return inner;
    }

    DecompressionCodec codec() {
        return codec;
    }

    @Override
    public void close() {
        // Inner is owned by the registry prototype or the query-minted copy this wraps.
        // Closing it here would double-close that shared instance on every per-file wrap.
    }
}
