/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.LongAdder;

/** Reads exactly one manifest version in bounded batches and only opens projected physical columns. */
final class LanceScan implements Closeable {
    static final Set<String> SCALARS = Set.of("bool", "int32", "int64", "float", "double", "string");
    static final String ROW_POSITION = "_rowPosition";
    static final String CANCELLED_MESSAGE = "ES|QL Lance scan cancelled";

    @FunctionalInterface
    interface OpenFile {
        LanceInput open(String basename) throws IOException;
    }

    @FunctionalInterface
    interface OpenSizedFile {
        LanceInput open(String basename, long expectedSize) throws IOException;
    }

    interface ColumnReader {
        void read(int column, LanceColumnSink sink) throws IOException;

        Block readBlock(int column, BlockFactory blocks) throws IOException;
    }

    @FunctionalInterface
    interface BatchConsumer<T> {
        T accept(int rows, ColumnReader columns) throws IOException;
    }

    record Batch(int rows, Object[][] columns) {}

    private final List<LanceManifest.Fragment> fragments;
    private final OpenSizedFile openFile;
    private final CircuitBreaker breaker;
    @Nullable
    private final NodeByteBudget pageCacheBudget;
    @Nullable
    private final LongAdder transientFallbacks;
    private final List<LanceManifest.Field> projection;
    private final int batchSize;
    private long remaining;
    private int nextFragment;
    private long fragmentRow;
    private long fragmentRows;
    private long globalRow;
    private LanceInput input;
    private List<LanceDataFile.Column> columns = List.of();

    LanceScan(LanceManifest manifest, OpenFile openFile, List<String> names, int batchSize, int rowLimit) throws IOException {
        this(manifest, (basename, ignored) -> openFile.open(basename), names, batchSize, rowLimit, NoopCircuitBreaker.INSTANCE, null, null);
    }

    LanceScan(LanceManifest manifest, OpenSizedFile openFile, List<String> names, int batchSize, int rowLimit, CircuitBreaker breaker)
        throws IOException {
        this(manifest, openFile, names, batchSize, rowLimit, breaker, null, null);
    }

    LanceScan(
        LanceManifest manifest,
        OpenSizedFile openFile,
        List<String> names,
        int batchSize,
        int rowLimit,
        CircuitBreaker breaker,
        @Nullable NodeByteBudget pageCacheBudget,
        @Nullable LongAdder transientFallbacks
    ) throws IOException {
        if (batchSize <= 0 || rowLimit < -1) {
            throw new IllegalArgumentException("Invalid Lance batch size or row limit");
        }
        this.fragments = manifest.fragments();
        this.openFile = openFile;
        this.breaker = breaker;
        this.pageCacheBudget = pageCacheBudget;
        this.transientFallbacks = transientFallbacks;
        this.batchSize = Math.min(batchSize, 8192);
        this.remaining = rowLimit == -1 ? Long.MAX_VALUE : rowLimit;
        var schema = new HashMap<String, LanceManifest.Field>();
        for (var field : manifest.fields()) {
            schema.put(field.name(), field);
        }
        var fields = new ArrayList<LanceManifest.Field>();
        for (String name : names == null ? manifest.fields().stream().map(LanceManifest.Field::name).toList() : names) {
            if (ROW_POSITION.equals(name)) {
                fields.add(new LanceManifest.Field(-1, name, "int64"));
                continue;
            }
            var field = schema.get(name);
            if (field == null || SCALARS.contains(field.type()) == false) {
                throw new IOException("Unsupported or missing Lance column [" + name + "]");
            }
            fields.add(field);
        }
        this.projection = List.copyOf(fields);
    }

    List<LanceManifest.Field> projection() {
        return projection;
    }

    boolean hasNext() {
        if (remaining == 0) {
            return false;
        }
        while (fragmentRow == fragmentRows && nextFragment < fragments.size() && fragments.get(nextFragment).rows() == 0) {
            nextFragment++;
        }
        return fragmentRow < fragmentRows || nextFragment < fragments.size();
    }

    <T> T nextBatch(BatchConsumer<T> consumer) throws IOException {
        checkCancelled();
        if (hasNext() == false) {
            throw new NoSuchElementException();
        }
        if (fragmentRow == fragmentRows) {
            closeInput();
            var fragment = fragments.get(nextFragment++);
            fragmentRows = fragment.rows();
            fragmentRow = 0;
            globalRow = fragment.firstRow();
            boolean opened = false;
            try {
                LanceDataFile file = null;
                columns = new ArrayList<>(projection.size());
                for (var field : projection) {
                    checkCancelled();
                    if (field.id() == -1) {
                        columns.add(null);
                        continue;
                    }
                    Integer physical = fragment.columns().get(field.id());
                    if (physical == null) {
                        throw new IOException("Missing field [" + field.name() + "] in Lance fragment");
                    }
                    if (file == null) {
                        input = openFile.open(fragment.file(), fragment.fileSize());
                        if (fragment.fileSize() >= 0 && input.length() != fragment.fileSize()) {
                            throw new IOException("Lance fragment size differs from its manifest");
                        }
                        file = new LanceDataFile(input, fragment.minor(), fragmentRows, breaker, pageCacheBudget, transientFallbacks);
                    }
                    columns.add(file.column(physical, field.id(), field.type()));
                }
                opened = true;
            } finally {
                if (opened == false) {
                    fragmentRow = fragmentRows;
                    closeInput();
                }
            }
        }
        int count = (int) Math.min(Math.min(remaining, fragmentRows - fragmentRow), batchSize);
        long rowStart = fragmentRow;
        long globalStart = globalRow;
        T result = consumer.accept(count, new ColumnReader() {
            @Override
            public void read(int c, LanceColumnSink sink) throws IOException {
                checkCancelled();
                LanceDataFile.Column column = columns.get(c);
                if (column == null) {
                    for (int i = 0; i < count; i++) {
                        sink.appendLong(globalStart + i);
                    }
                } else {
                    column.read(rowStart, count, sink);
                }
            }

            @Override
            public Block readBlock(int c, BlockFactory blocks) throws IOException {
                checkCancelled();
                LanceDataFile.Column column = columns.get(c);
                if (column == null) {
                    long preAdjusted = blocks.preAdjustBreakerForLong(count);
                    boolean transferred = false;
                    try {
                        long[] positions = new long[count];
                        for (int i = 0; i < count; i++) {
                            positions[i] = globalStart + i;
                        }
                        Block block = blocks.newLongArrayVector(positions, count, preAdjusted).asBlock();
                        transferred = true;
                        return block;
                    } finally {
                        if (transferred == false) {
                            blocks.adjustBreaker(-preAdjusted);
                        }
                    }
                }
                return column.readBlock(rowStart, count, blocks);
            }
        });
        globalRow = Math.addExact(globalRow, count);
        fragmentRow += count;
        remaining -= count;
        if (fragmentRow == fragmentRows || remaining == 0) {
            closeInput();
        }
        return result;
    }

    Batch next() throws IOException {
        return nextBatch((rows, reader) -> {
            Object[][] result = new Object[projection.size()][];
            for (int c = 0; c < result.length; c++) {
                Object[] values = new Object[rows];
                reader.read(c, LanceColumnSink.objects(values));
                result[c] = values;
            }
            return new Batch(rows, result);
        });
    }

    private void checkCancelled() throws IOException {
        if (StorageRetryCancellation.isCancelled()) {
            close();
            throw new TaskCancelledException(CANCELLED_MESSAGE);
        }
    }

    private void closeColumns() {
        for (LanceDataFile.Column column : columns) {
            if (column != null) {
                column.close();
            }
        }
        columns = List.of();
    }

    private void closeInput() throws IOException {
        closeColumns();
        if (input != null) {
            try {
                input.close();
            } finally {
                input = null;
            }
        }
    }

    @Override
    public void close() throws IOException {
        remaining = 0;
        closeInput();
    }
}
