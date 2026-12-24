/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.ReleasableBytesStreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AbstractPageMappingOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.action.ResponseValueUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.ZoneId;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;

/**
 * Appends the value of a column of the {@link DataType#NESTED} type: for each parent, its child documents as a json array with
 * one object per child, from the name of each child field that has a value to that value, or null for a parent without children.
 * Like a {@link DataType#FLATTENED} value, the json is what the result returns. The values are written as the result writes a
 * column of their type, see {@link ResponseValueUtils#valueExtractorFor}. One input position stays one output position, and a
 * parent repeated in the page, as {@code NESTED_EXPAND} repeats it, gets its whole array in every position. The children come from
 * {@link NestedChildren}, the reader {@code NESTED_EXPAND} uses.
 */
public final class NestedJsonPackOperator extends AbstractPageMappingOperator {
    /** The most bytes the json of a single parent's children may take, which bounds one value of a column of the nested type. */
    public static final int MAX_BYTES = 1 << 20;

    /**
     * The order of the keys of each object: the order of the UTF-8 bytes of the child field names, the order of the keys of a
     * {@link DataType#FLATTENED} value. Every value of a column writes the same keys in the same order, so equal objects are equal bytes.
     */
    public static List<String> keyOrder(Collection<String> names) {
        return names.stream().sorted(Comparator.comparing(BytesRef::new)).toList();
    }

    /** Writes the child fields {@code names} of {@code types}, which {@code children} reads in that order. */
    public record Factory(
        int docChannel,
        @Nullable NestedChildren.Factory children,
        List<String> names,
        List<DataType> types,
        ZoneId zoneId,
        int maxBytes
    ) implements Operator.OperatorFactory {
        @Override
        public Operator get(DriverContext context) {
            return new NestedJsonPackOperator(context, this);
        }

        @Override
        public String describe() {
            return "NestedJsonPackOperator[columns=" + types.size() + "]";
        }
    }

    private final DriverContext context;
    private final Factory factory;
    private final ResponseValueUtils.BlockValueExtractor[] extractors;
    @Nullable
    private final NestedChildren children;

    private NestedJsonPackOperator(DriverContext context, Factory factory) {
        this.context = context;
        this.factory = factory;
        this.extractors = new ResponseValueUtils.BlockValueExtractor[factory.types().size()];
        for (int c = 0; c < extractors.length; c++) {
            extractors[c] = ResponseValueUtils.valueExtractorFor(factory.types().get(c), factory.zoneId());
        }
        this.children = factory.children() == null ? null : factory.children().get(context);
    }

    @Override
    protected Page process(Page page) {
        Block values = null;
        Page result = null;
        try {
            values = pack(page);
            result = page.appendBlocks(new Block[] { values });
            values = null;
            return result;
        } finally {
            if (result == null) {
                Releasables.closeExpectNoException(values);
                page.releaseBlocks();
            }
        }
    }

    private Block pack(Page page) {
        try (BytesRefBlock.Builder packed = context.blockFactory().newBytesRefBlockBuilder(page.getPositionCount())) {
            if (children == null) {
                for (int p = 0; p < page.getPositionCount(); p++) {
                    packed.appendNull();
                }
                return packed.build();
            }
            DocVector docs = ((DocBlock) page.getBlock(factory.docChannel())).asVector();
            try (Writer writer = new Writer(packed)) {
                children.read(docs, p -> true, writer::write);
                writer.finish(page.getPositionCount());
            }
            return packed.build();
        }
    }

    /** Writes the json of one parent at a time, from the pages of children {@link NestedChildren#read} gives in parent order. */
    private final class Writer implements AutoCloseable {
        private final BytesRefBlock.Builder packed;
        private final BytesRef scratch = new BytesRef();
        private int next;
        private int parent = -1;
        @Nullable
        private ReleasableBytesStreamOutput bytes;
        @Nullable
        private XContentBuilder json;

        private Writer(BytesRefBlock.Builder packed) {
            this.packed = packed;
        }

        private void write(Page loaded) {
            IntVector parents = loaded.<IntBlock>getBlock(0).asVector();
            try {
                for (int row = 0; row < loaded.getPositionCount(); row++) {
                    int rowParent = parents.getInt(row);
                    if (rowParent != parent) {
                        flush();
                        open(rowParent);
                    }
                    json.startObject();
                    for (int c = 0; c < extractors.length; c++) {
                        Object value = ResponseValueUtils.valueAtPosition(extractors[c], loaded.getBlock(c + 1), row, scratch);
                        if (value != null) {
                            json.field(factory.names().get(c), value);
                        }
                    }
                    json.endObject();
                    checkSize();
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /** Writes the last parent, and nulls for the parents after it that have no children, up to {@code positions}. */
        private void finish(int positions) {
            try {
                flush();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            nullsUntil(positions);
        }

        private void open(int newParent) throws IOException {
            bytes = new ReleasableBytesStreamOutput(context.bigArrays());
            json = new XContentBuilder(JsonXContent.jsonXContent, bytes);
            json.startArray();
            parent = newParent;
        }

        private void flush() throws IOException {
            if (parent < 0) {
                return;
            }
            nullsUntil(parent);
            json.endArray();
            checkSize();
            packed.appendBytesRef(bytes.bytes().toBytesRef());
            // The array is complete, so the builder closes cleanly, and closing it closes the stream, which gives its pages back
            json.close();
            json = null;
            bytes = null;
            next = parent + 1;
            parent = -1;
        }

        private void nullsUntil(int position) {
            for (; next < position; next++) {
                packed.appendNull();
            }
        }

        private void checkSize() throws IOException {
            json.flush();
            if (bytes.size() > factory.maxBytes()) {
                throw new IllegalArgumentException(
                    "the nested objects of one document take more than [" + factory.maxBytes() + "] bytes as json"
                );
            }
        }

        /**
         * Gives back the pages of a parent that failed while it was written. Its builder is left open: closing it with an
         * unfinished array fails, and it holds nothing but the stream.
         */
        @Override
        public void close() {
            Releasables.close(bytes);
            json = null;
            bytes = null;
        }
    }

    @Override
    public String toString() {
        return factory.describe();
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(children, super::close);
    }
}
