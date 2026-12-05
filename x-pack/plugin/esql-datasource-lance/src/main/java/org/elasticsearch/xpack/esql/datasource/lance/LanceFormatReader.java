/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** Resolves immutable manifest fragments into independent scans using the query's validated storage resolver. */
final class LanceFormatReader implements RelatedFileReader, RangeAwareFormatReader {
    private final BlockFactory blocks;
    private final Function<StoragePath, StorageObject> objects;

    LanceFormatReader(BlockFactory blocks, Function<StoragePath, StorageObject> objects) {
        this.blocks = blocks;
        this.objects = objects;
    }

    @Override
    public FormatReader withRelatedObjects(Function<StoragePath, StorageObject> resolver) {
        return new LanceFormatReader(blocks, resolver);
    }

    @Override
    public FormatReader withBlockFactory(BlockFactory factory) {
        return factory == null || blocks == factory ? this : new LanceFormatReader(factory, objects);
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

    private static LanceInput input(StorageObject object) throws IOException {
        long length = object.length();
        return new LanceInput() {
            @Override
            public long length() {
                return length;
            }

            @Override
            public void read(long position, ByteBuffer destination) throws IOException {
                while (destination.hasRemaining()) {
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

    private static LanceManifest manifest(StorageObject object) throws IOException {
        long expected = LanceSnapshots.version(object.path());
        LanceManifest manifest = LanceManifest.open(input(object));
        if (manifest.version() != expected) {
            throw new IOException("Lance manifest version differs from its file name");
        }
        return manifest;
    }

    @Override
    public SourceMetadata metadata(StorageObject object) throws IOException {
        List<Attribute> schema = new ArrayList<>();
        for (var field : manifest(object).fields()) {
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
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
        return read(object, manifest(object), context.projectedColumns(), context.batchSize(), context.rowLimit());
    }

    @Override
    public List<SplitRange> discoverSplitRanges(StorageObject object) throws IOException {
        return manifest(object).fragments().stream().map(f -> new SplitRange(f.offset(), f.length())).toList();
    }

    @Override
    public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) throws IOException {
        long start = context.rangeStart();
        long end = context.rangeEnd();
        if (start < 0 || end < start || end > object.length()) {
            throw new IOException("Invalid Lance manifest range");
        }
        var snapshot = manifest(object);
        var selected = new ArrayList<LanceManifest.Fragment>();
        for (var fragment : snapshot.fragments()) {
            long fragmentEnd = fragment.offset() + fragment.length();
            if (start < end && fragment.offset() < end && fragmentEnd > start) {
                if (fragment.offset() < start || fragmentEnd > end) {
                    throw new IOException("Lance range cuts through a fragment entry");
                }
                selected.add(fragment);
            }
        }
        return read(
            object,
            new LanceManifest(snapshot.version(), snapshot.fields(), List.copyOf(selected)),
            context.projectedColumns(),
            context.batchSize(),
            context.rowLimit()
        );
    }

    private CloseableIterator<Page> read(StorageObject object, LanceManifest snapshot, List<String> projection, int batchSize, int rowLimit)
        throws IOException {
        if (objects == null) {
            throw new IOException("Missing query-scoped storage resolver for Lance fragments");
        }
        StoragePath data = object.path().parentDirectory().parentDirectory().appendPath("data");
        var scan = new LanceScan(snapshot, basename -> {
            StorageObject child = objects.apply(data.appendPath(basename));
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
        }, projection, batchSize, rowLimit);
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return scan.hasNext();
            }

            @Override
            public Page next() {
                try {
                    return page(scan, scan.next());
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

    private Page page(LanceScan scan, LanceScan.Batch batch) {
        Block[] result = new Block[batch.columns().length];
        boolean success = false;
        try {
            for (int c = 0; c < result.length; c++) {
                String type = scan.projection().get(c).type();
                ElementType element = switch (type) {
                    case "bool" -> ElementType.BOOLEAN;
                    case "int32" -> ElementType.INT;
                    case "int64" -> ElementType.LONG;
                    case "float", "double" -> ElementType.DOUBLE;
                    case "string" -> ElementType.BYTES_REF;
                    default -> throw new IllegalArgumentException("Unsupported Lance scalar [" + type + "]");
                };
                try (var builder = element.newBlockBuilder(batch.rows(), blocks)) {
                    for (Object value : batch.columns()[c]) {
                        if (value == null) {
                            builder.appendNull();
                        } else {
                            switch (element) {
                                case BOOLEAN -> ((BooleanBlock.Builder) builder).appendBoolean((boolean) value);
                                case INT -> ((IntBlock.Builder) builder).appendInt((int) value);
                                case LONG -> ((LongBlock.Builder) builder).appendLong((long) value);
                                case DOUBLE -> ((DoubleBlock.Builder) builder).appendDouble((double) value);
                                case BYTES_REF -> ((BytesRefBlock.Builder) builder).appendBytesRef(new BytesRef((byte[]) value));
                                default -> throw new IllegalArgumentException("Unsupported Lance element [" + element + "]");
                            }
                        }
                    }
                    result[c] = builder.build();
                }
            }
            var page = new Page(batch.rows(), result);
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
