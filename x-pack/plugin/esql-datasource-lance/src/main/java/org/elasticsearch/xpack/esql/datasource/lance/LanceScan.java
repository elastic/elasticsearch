/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;

/** Reads exactly one manifest version in bounded batches and only opens projected physical columns. */
final class LanceScan implements Closeable {
    static final Set<String> SCALARS = Set.of("bool", "int32", "int64", "float", "double", "string");
    static final String ROW_POSITION = "_rowPosition";

    @FunctionalInterface
    interface OpenFile {
        LanceInput open(String basename) throws IOException;
    }

    record Batch(int rows, Object[][] columns) {}

    private final List<LanceManifest.Fragment> fragments;
    private final OpenFile openFile;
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
        if (batchSize <= 0 || rowLimit < -1) {
            throw new IllegalArgumentException("Invalid Lance batch size or row limit");
        }
        this.fragments = manifest.fragments();
        this.openFile = openFile;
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

    Batch next() throws IOException {
        if (hasNext() == false) {
            throw new java.util.NoSuchElementException();
        }
        if (fragmentRow == fragmentRows) {
            closeInput();
            var fragment = fragments.get(nextFragment++);
            fragmentRows = fragment.rows();
            fragmentRow = 0;
            globalRow = fragment.firstRow();
            LanceDataFile file = null;
            columns = new ArrayList<>(projection.size());
            for (var field : projection) {
                if (field.id() == -1) {
                    columns.add(null);
                    continue;
                }
                Integer physical = fragment.columns().get(field.id());
                if (physical == null) {
                    throw new IOException("Missing field [" + field.name() + "] in Lance fragment");
                }
                if (file == null) {
                    input = openFile.open(fragment.file());
                    file = new LanceDataFile(input, fragment.minor(), fragmentRows);
                }
                columns.add(file.column(physical, field.id(), field.type()));
            }
        }
        int count = (int) Math.min(Math.min(remaining, fragmentRows - fragmentRow), batchSize);
        Object[][] result = new Object[columns.size()][];
        for (int c = 0; c < result.length; c++) {
            if (columns.get(c) == null) {
                Object[] positions = new Object[count];
                for (int i = 0; i < count; i++) {
                    positions[i] = globalRow + i;
                }
                result[c] = positions;
            } else {
                result[c] = columns.get(c).read(fragmentRow, count);
            }
        }
        globalRow = Math.addExact(globalRow, count);
        fragmentRow += count;
        remaining -= count;
        return new Batch(count, result);
    }

    private void closeInput() throws IOException {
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
