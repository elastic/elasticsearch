/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.NodeByteBudgetService;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.ParsedFooterCache;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RelatedFileReader;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.LongAdder;

/** Resolves immutable manifest fragments into independent scans using the query's validated storage resolver. */
final class LanceFormatReader implements RelatedFileReader, RangeAwareFormatReader {
    private final BlockFactory blocks;
    @Nullable
    private final RelatedFileReader.ObjectResolver objects;
    @Nullable
    private final ParsedFooterCache<LanceManifest> manifests;
    @Nullable
    private final NodeByteBudget pageCacheBudget;
    private final LongAdder transientFallbacks;

    LanceFormatReader(BlockFactory blocks, @Nullable RelatedFileReader.ObjectResolver objects) {
        this(blocks, objects, null, null, new LongAdder());
    }

    LanceFormatReader(
        BlockFactory blocks,
        @Nullable RelatedFileReader.ObjectResolver objects,
        @Nullable ParsedFooterCache<LanceManifest> manifests
    ) {
        this(blocks, objects, manifests, null, new LongAdder());
    }

    LanceFormatReader(
        BlockFactory blocks,
        @Nullable RelatedFileReader.ObjectResolver objects,
        @Nullable ParsedFooterCache<LanceManifest> manifests,
        @Nullable NodeByteBudget pageCacheBudget
    ) {
        this(blocks, objects, manifests, pageCacheBudget, new LongAdder());
    }

    private LanceFormatReader(
        BlockFactory blocks,
        @Nullable RelatedFileReader.ObjectResolver objects,
        @Nullable ParsedFooterCache<LanceManifest> manifests,
        @Nullable NodeByteBudget pageCacheBudget,
        LongAdder transientFallbacks
    ) {
        this.blocks = blocks;
        this.objects = objects;
        this.manifests = manifests;
        this.pageCacheBudget = pageCacheBudget;
        this.transientFallbacks = transientFallbacks;
    }

    @Override
    public FormatReader withRelatedObjects(RelatedFileReader.ObjectResolver resolver) {
        return new LanceFormatReader(blocks, resolver, manifests, pageCacheBudget, transientFallbacks);
    }

    @Override
    public FormatReader withBlockFactory(BlockFactory factory) {
        return factory == null || blocks == factory
            ? this
            : new LanceFormatReader(factory, objects, manifests, pageCacheBudget, transientFallbacks);
    }

    @Override
    public void bindAdmissionTracker(AdmissionTracker tracker) {
        if (pageCacheBudget instanceof NodeByteBudgetService service) {
            service.bindTracker(tracker);
        }
    }

    long transientFallbacks() {
        return transientFallbacks.sum();
    }

    @Override
    public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
        return Configured.fromKnownSubset(this, config, Set.of(LanceSnapshots.VERSION));
    }

    @Override
    public String formatName() {
        return "lance";
    }

    @Override
    public List<String> fileExtensions() {
        return List.of();
    }

    @Override
    public boolean supportsWholeFileCompression() {
        return false;
    }

    @Override
    public RowPositionStrategy rowPositionStrategy() {
        return PassThroughRowPositionStrategy.INSTANCE;
    }

    private CircuitBreaker ioBreaker() {
        return blocks == null ? NoopCircuitBreaker.INSTANCE : LocalCircuitBreaker.forAsyncIo(blocks.breaker());
    }

    private static void checkCancelled(StorageObject object) {
        if (StorageRetryCancellation.isCancelled()) {
            closeQuietly(object);
            throw new TaskCancelledException(LanceScan.CANCELLED_MESSAGE);
        }
    }

    private static void closeQuietly(StorageObject object) {
        try {
            object.close();
        } catch (IOException ignored) {}
    }

    private static LanceInput input(StorageObject object) throws IOException {
        checkCancelled(object);
        long length = object.length();
        return new LanceInput() {
            @Override
            public long length() {
                return length;
            }

            @Override
            public void read(long position, ByteBuffer destination) throws IOException {
                while (destination.hasRemaining()) {
                    checkCancelled(object);
                    int before = destination.position();
                    int read = object.readBytes(position, destination);
                    if (read <= 0 || read != destination.position() - before) {
                        throw new IOException("Short read in Lance object");
                    }
                    position += read;
                }
            }

            @Override
            public void close() throws IOException {
                object.close();
            }
        };
    }

    private LanceManifest manifest(StorageObject object) throws IOException {
        long expected = LanceSnapshots.version(object.path());
        FooterByteCache.Key key = manifests == null ? null : FooterByteCache.Key.keyFor(object);
        LanceManifest manifest;
        if (key != null) {
            try {
                manifest = manifests.getOrLoad(key, ignored -> loadManifest(object, expected));
            } catch (ExecutionException e) {
                Throwable cause = ParsedFooterCache.rethrowStructural(e);
                if (cause instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new IOException("Failed to read Lance manifest", cause);
            }
        } else {
            manifest = loadManifest(object, expected);
            if (manifests != null) {
                FooterByteCache.Key acquired = FooterByteCache.Key.keyFor(object);
                if (acquired != null) {
                    manifests.put(acquired, manifest);
                }
            }
        }
        return verifyManifestVersion(manifest, expected);
    }

    private static LanceManifest loadManifest(StorageObject object, long expected) throws IOException {
        return verifyManifestVersion(LanceManifest.open(input(object)), expected);
    }

    private static LanceManifest verifyManifestVersion(LanceManifest manifest, long expected) throws IOException {
        if (manifest.version() != expected) {
            throw new IOException("Lance manifest version differs from its file name");
        }
        return manifest;
    }

    private void loadManifestAsync(StorageObject object, Executor executor, ActionListener<LanceManifest> listener) {
        if (StorageRetryCancellation.isCancelled()) {
            closeQuietly(object);
            listener.onFailure(new TaskCancelledException(LanceScan.CANCELLED_MESSAGE));
            return;
        }
        final long expected;
        final FooterByteCache.Key cacheKey;
        final long size;
        try {
            expected = LanceSnapshots.version(object.path());
            cacheKey = manifests == null ? null : FooterByteCache.Key.keyFor(object);
            size = cacheKey != null ? cacheKey.fileLength() : object.lengthForFooterCacheKey();
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        if (size < 16) {
            listener.onFailure(new IOException("Invalid Lance manifest size"));
            return;
        }
        if (cacheKey != null) {
            // Warm parsed-manifest hit: complete inline with zero storage I/O and zero extra executor hops.
            LanceManifest cached = manifests.get(cacheKey);
            if (cached != null) {
                final LanceManifest verified;
                try {
                    verified = verifyManifestVersion(cached, expected);
                } catch (Exception e) {
                    listener.onFailure(e);
                    return;
                }
                listener.onResponse(verified);
                return;
            }
            manifests.getOrLoadAsync(
                cacheKey,
                executor,
                flight -> readManifestBytesAsync(object, size, expected, null, executor, flight),
                ActionListener.wrap(manifest -> {
                    final LanceManifest verified;
                    try {
                        verified = verifyManifestVersion(manifest, expected);
                    } catch (Exception e) {
                        listener.onFailure(e);
                        return;
                    }
                    listener.onResponse(verified);
                }, listener::onFailure)
            );
            return;
        }
        readManifestBytesAsync(object, size, expected, manifests, executor, listener);
    }

    private void readManifestBytesAsync(
        StorageObject object,
        long size,
        long expected,
        @Nullable ParsedFooterCache<LanceManifest> seedCache,
        Executor executor,
        ActionListener<LanceManifest> listener
    ) {
        int tailSize = (int) Math.min(size, LanceManifest.TAIL_PREFETCH_BYTES);
        long tailStart = size - tailSize;
        DirectBufferFactory factory = DirectBufferFactory.forBreaker(ioBreaker());
        object.startReadBytesAsync(tailStart, tailSize, factory, executor, ActionListener.wrap(tail -> {
            LanceManifest inlineParsed = null;
            long offset = -1L;
            try (DirectReadBuffer closeTail = tail) {
                checkCancelled(object);
                ByteBuffer buf = closeTail.buffer().order(ByteOrder.LITTLE_ENDIAN);
                if (buf.remaining() != tailSize) {
                    throw new IOException("Short read in Lance object");
                }
                offset = LanceManifest.parseFooterOffset(size, buf);
                if (offset >= tailStart) {
                    inlineParsed = verifyManifestVersion(LanceManifest.parseTailManifest(size, tailStart, buf, offset), expected);
                }
            } catch (Exception e) {
                listener.onFailure(e);
                return;
            }
            if (inlineParsed != null) {
                seedAcquiredKey(object, size, seedCache, inlineParsed);
                listener.onResponse(inlineParsed);
                return;
            }
            long spanToFooter = size - 16 - offset;
            if (spanToFooter <= LanceManifest.MAX_MANIFEST_BYTES + 4L) {
                int window = Math.toIntExact(spanToFooter);
                long bodyStart = offset;
                object.startReadBytesAsync(bodyStart, window, factory, executor, ActionListener.wrap(prefixed -> {
                    final LanceManifest parsed;
                    try (DirectReadBuffer closePrefixed = prefixed) {
                        checkCancelled(object);
                        ByteBuffer buf = closePrefixed.buffer().order(ByteOrder.LITTLE_ENDIAN);
                        if (buf.remaining() != window) {
                            throw new IOException("Short read in Lance object");
                        }
                        parsed = verifyManifestVersion(LanceManifest.parsePrefixedBody(size, bodyStart, buf), expected);
                    } catch (Exception e) {
                        listener.onFailure(e);
                        return;
                    }
                    seedAcquiredKey(object, size, seedCache, parsed);
                    listener.onResponse(parsed);
                }, listener::onFailure));
                return;
            }
            long prefixOffset = offset;
            object.startReadBytesAsync(prefixOffset, 4, factory, executor, ActionListener.wrap(prefix -> {
                final int length;
                try (DirectReadBuffer closePrefix = prefix) {
                    checkCancelled(object);
                    ByteBuffer buf = closePrefix.buffer().order(ByteOrder.LITTLE_ENDIAN);
                    if (buf.remaining() != 4) {
                        throw new IOException("Short read in Lance object");
                    }
                    length = buf.getInt(buf.position());
                    LanceManifest.validateBodyLength(size, prefixOffset, length);
                } catch (Exception e) {
                    listener.onFailure(e);
                    return;
                }
                object.startReadBytesAsync(prefixOffset + 4, length, factory, executor, ActionListener.wrap(body -> {
                    final LanceManifest parsed;
                    try (DirectReadBuffer closeBody = body) {
                        checkCancelled(object);
                        ByteBuffer buf = closeBody.buffer().order(ByteOrder.LITTLE_ENDIAN);
                        if (buf.remaining() != length) {
                            throw new IOException("Short read in Lance object");
                        }
                        ByteBuffer slice = buf.slice(buf.position(), length).order(ByteOrder.LITTLE_ENDIAN);
                        parsed = verifyManifestVersion(LanceManifest.parseBody(slice, prefixOffset + 4), expected);
                    } catch (Exception e) {
                        listener.onFailure(e);
                        return;
                    }
                    seedAcquiredKey(object, size, seedCache, parsed);
                    listener.onResponse(parsed);
                }, listener::onFailure));
            }, listener::onFailure));
        }, listener::onFailure));
    }

    private static void seedAcquiredKey(
        StorageObject object,
        long size,
        @Nullable ParsedFooterCache<LanceManifest> seedCache,
        LanceManifest manifest
    ) {
        if (seedCache != null) {
            FooterByteCache.Key acquired = FooterByteCache.Key.keyFor(object, size);
            if (acquired != null) {
                seedCache.put(acquired, manifest);
            }
        }
    }

    private SourceMetadata buildSourceMetadata(StorageObject object, LanceManifest manifest) {
        List<Attribute> schema = new ArrayList<>(manifest.fields().size());
        for (var field : manifest.fields()) {
            DataType type = switch (field.type()) {
                case "bool" -> DataType.BOOLEAN;
                case "int32" -> DataType.INTEGER;
                case "int64" -> DataType.LONG;
                case "float", "double" -> DataType.DOUBLE;
                case "string" -> DataType.KEYWORD;
                default -> DataType.UNSUPPORTED;
            };
            schema.add(new ReferenceAttribute(Source.EMPTY, null, field.name(), type, Nullability.TRUE, null, false));
        }
        return new SimpleSourceMetadata(schema, formatName(), object.path().toString());
    }

    @Override
    public SourceMetadata metadata(StorageObject object) throws IOException {
        return buildSourceMetadata(object, manifest(object));
    }

    @Override
    public void metadataAsync(StorageObject object, Executor executor, ActionListener<SourceMetadata> listener) {
        loadManifestAsync(object, executor, listener.map(manifest -> buildSourceMetadata(object, manifest)));
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
        return read(object, manifest(object), context.projectedColumns(), context.batchSize(), context.rowLimit());
    }

    @Override
    public List<SplitRange> cachedSplitRanges(StorageObject object) {
        if (manifests == null) {
            return null;
        }
        final FooterByteCache.Key key;
        try {
            key = FooterByteCache.Key.keyFor(object);
        } catch (Exception e) {
            return null;
        }
        if (key == null) {
            return null;
        }
        LanceManifest cached = manifests.get(key);
        return cached == null ? null : toSplitRanges(cached);
    }

    @Override
    public List<SplitRange> discoverSplitRanges(StorageObject object) throws IOException {
        return toSplitRanges(manifest(object));
    }

    @Override
    public void discoverSplitRangesAsync(StorageObject object, Executor executor, ActionListener<List<SplitRange>> listener) {
        loadManifestAsync(object, executor, listener.map(LanceFormatReader::toSplitRanges));
    }

    private static List<SplitRange> toSplitRanges(LanceManifest manifest) {
        return manifest.fragments().stream().map(f -> new SplitRange(f.offset(), f.length())).toList();
    }

    @Override
    public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) throws IOException {
        long start = context.rangeStart();
        long end = context.rangeEnd();
        if (start < 0 || end < start || end > object.length()) {
            throw new IOException("Invalid Lance manifest range");
        }
        LanceManifest snapshot = context.fileContext() instanceof LanceManifest cached ? cached : manifest(object);
        context.setFileContext(snapshot);
        List<LanceManifest.Fragment> selected = selectFragments(snapshot.fragments(), start, end);
        return read(
            object,
            new LanceManifest(snapshot.version(), snapshot.fields(), selected),
            context.projectedColumns(),
            context.batchSize(),
            context.rowLimit()
        );
    }

    private static List<LanceManifest.Fragment> selectFragments(List<LanceManifest.Fragment> fragments, long start, long end)
        throws IOException {
        if (start == end || fragments.isEmpty()) {
            return List.of();
        }
        // Fragments are stored in strictly increasing manifest wire order; binary-search the first overlapping entry.
        int low = 0;
        int high = fragments.size();
        while (low < high) {
            int mid = (low + high) >>> 1;
            LanceManifest.Fragment candidate = fragments.get(mid);
            if (candidate.offset() + candidate.length() <= start) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        var selected = new ArrayList<LanceManifest.Fragment>();
        for (int i = low; i < fragments.size(); i++) {
            LanceManifest.Fragment fragment = fragments.get(i);
            if (fragment.offset() >= end) {
                break;
            }
            long fragmentEnd = fragment.offset() + fragment.length();
            if (fragment.offset() < start || fragmentEnd > end) {
                throw new IOException("Lance range cuts through a fragment entry");
            }
            selected.add(fragment);
        }
        return List.copyOf(selected);
    }

    private CloseableIterator<Page> read(StorageObject object, LanceManifest snapshot, List<String> projection, int batchSize, int rowLimit)
        throws IOException {
        if (objects == null) {
            throw new IOException("Missing query-scoped storage resolver for Lance fragments");
        }
        StoragePath versions = object.path().parentDirectory();
        if (versions == null || "_versions".equals(versions.objectName()) == false) {
            throw new IOException("Lance requires an immutable _versions/<version>.manifest path");
        }
        String versionsUri = versions.toString();
        StoragePath data = StoragePath.of(versionsUri.substring(0, versionsUri.length() - "_versions".length())).appendPath("data");
        CircuitBreaker breaker = ioBreaker();
        var scan = new LanceScan(snapshot, (basename, expectedSize) -> {
            StorageObject child = objects.open(data.appendPath(basename), expectedSize);
            try {
                return input(child);
            } catch (IOException | RuntimeException failure) {
                try {
                    child.close();
                } catch (IOException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
                throw failure;
            }
        }, projection, batchSize, rowLimit, breaker, pageCacheBudget, transientFallbacks);
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return scan.hasNext();
            }

            @Override
            public Page next() {
                try {
                    return scan.nextBatch((rows, reader) -> buildPage(scan.projection(), rows, reader));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            public void close() throws IOException {
                scan.close();
            }
        };
    }

    private Page buildPage(List<LanceManifest.Field> projection, int rows, LanceScan.ColumnReader reader) throws IOException {
        Block[] result = new Block[projection.size()];
        boolean success = false;
        try {
            for (int c = 0; c < result.length; c++) {
                result[c] = reader.readBlock(c, blocks);
            }
            var page = new Page(rows, result);
            success = true;
            return page;
        } finally {
            if (success == false) {
                Releasables.close(result);
            }
        }
    }

    @Override
    public void close() {}
}
