/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.timeseries;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Evaluates {@link TimeSeriesMetadataSet}: the metadata with every field but the key copied, and the key written with
 * the value at its path, at its sorted position in every object on the way; no value removes it.
 */
final class TimeSeriesMetadataSetEvaluator extends AbstractTimeSeriesMetadataFunction.AbstractEvaluator {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(TimeSeriesMetadataSetEvaluator.class);

    private final ExpressionEvaluator metadata;
    private final String key;
    private final List<String> path;
    private final ExpressionEvaluator value;
    private final boolean unsignedLong;
    private final Set<String> roots;

    TimeSeriesMetadataSetEvaluator(
        DriverContext driverContext,
        ExpressionEvaluator metadata,
        String key,
        List<String> path,
        ExpressionEvaluator value,
        boolean unsignedLong,
        Set<String> roots
    ) {
        super(driverContext, metadata, value);
        this.metadata = metadata;
        this.key = key;
        this.path = path;
        this.value = value;
        this.unsignedLong = unsignedLong;
        this.roots = roots;
    }

    @Override
    protected void eval(
        @Nullable BytesRef container,
        Block[] arguments,
        int position,
        BytesRefBlock.Builder result,
        BreakingBytesRefBuilder scratch
    ) throws IOException {
        List<Object> values = written(arguments[0], position);
        scratch.clear();
        try (XContentBuilder builder = jsonBuilder(scratch)) {
            builder.startObject();
            MetadataWriter writer = new MetadataWriter(builder);
            if (container != null) {
                try (XContentParser parser = parser(container)) {
                    copy(parser, "", "", values.isEmpty() ? -1 : 0, writer, values);
                    end(parser);
                }
            } else if (values.isEmpty() == false) {
                write(writer, 0, values);
            }
            builder.endObject();
        }
        result.appendBytesRef(scratch.bytesRefView());
    }

    /**
     * Copies the object {@code parser} is in, at path {@code prefix} with the label name prefix {@code label}, leaving the key
     * out wherever a field holds it and writing it at its path. {@code depth} is the number of path keys leading to this
     * object, or -1 when the object is off the path or there is no value to write, so an object at the path is no conflict.
     */
    private void copy(XContentParser parser, String prefix, String label, int depth, MetadataWriter writer, List<Object> values)
        throws IOException {
        boolean write = depth >= 0 && values.isEmpty() == false;
        while (parser.nextToken() == XContentParser.Token.FIELD_NAME) {
            String name = parser.currentName();
            XContentParser.Token token = parser.nextToken();
            int order = depth >= 0 ? name.compareTo(path.get(depth)) : -1;
            if (order == 0 && (token == XContentParser.Token.START_OBJECT) != (depth + 1 < path.size())) {
                throw new IllegalArgumentException("time-series dimension [" + prefix + name + "] conflicts with key path " + path);
            }
            if (write && order > 0) {
                write(writer, depth, values);
                write = false;
            }
            if (token == XContentParser.Token.START_OBJECT) {
                String object = prefix + name;
                writer.startObject(name);
                copy(parser, object + ".", labelPrefix(object, label + name, roots), order == 0 ? depth + 1 : -1, writer, values);
                writer.endObject();
                write &= order != 0;
            } else if (isLabel(key, label, name)) {
                parser.skipChildren();
            } else {
                writer.field(name).copyCurrentStructure(parser);
            }
        }
        if (write) {
            write(writer, depth, values);
        }
    }

    /** Writes the key at the rest of its path, from {@code depth} on. */
    private void write(MetadataWriter writer, int depth, List<Object> values) throws IOException {
        for (int i = depth; i < path.size() - 1; i++) {
            writer.startObject(path.get(i));
        }
        writer.field(path.getLast(), values);
        for (int i = depth; i < path.size() - 1; i++) {
            writer.endObject();
        }
    }

    /**
     * The values at {@code position}, each a string or the value of its type. PromQL reads an empty value as an absent key, so an
     * empty or missing string writes none.
     */
    private List<Object> written(Block values, int position) {
        if (values.isNull(position)) {
            return List.of();
        }
        BytesRef scratch = new BytesRef();
        int first = values.getFirstValueIndex(position);
        var written = new ArrayList<>(values.getValueCount(position));
        for (int i = first; i < first + values.getValueCount(position); i++) {
            switch (values) {
                case BytesRefBlock strings -> {
                    BytesRef value = strings.getBytesRef(i, scratch);
                    if (value.length > 0) {
                        written.add(value.utf8ToString());
                    }
                }
                case BooleanBlock booleans -> written.add(booleans.getBoolean(i));
                case DoubleBlock doubles -> written.add(doubles.getDouble(i));
                case IntBlock ints -> written.add(ints.getInt(i));
                case LongBlock longs -> written.add(unsignedLong ? NumericUtils.unsignedLongAsNumber(longs.getLong(i)) : longs.getLong(i));
                default -> throw new IllegalArgumentException("unsupported value block [" + values + "]");
            }
        }
        return written;
    }

    @Override
    protected long shallowRamBytesUsed() {
        long bytes = BASE_RAM_BYTES_USED + RamUsageEstimator.sizeOf(key) + RamUsageEstimator.shallowSizeOf(path);
        for (String part : path) {
            bytes += RamUsageEstimator.sizeOf(part);
        }
        return bytes;
    }

    @Override
    public String toString() {
        return describe(metadata, key, path, value);
    }

    private static String describe(Object metadata, String key, List<String> path, Object value) {
        return "TimeSeriesMetadataSetEvaluator[metadata=" + metadata + ", key=" + key + ", path=" + path + ", value=" + value + "]";
    }

    record Factory(
        ExpressionEvaluator.Factory metadata,
        String key,
        List<String> path,
        ExpressionEvaluator.Factory value,
        boolean unsignedLong,
        Set<String> roots
    ) implements ExpressionEvaluator.Factory {
        @Override
        public ExpressionEvaluator get(DriverContext context) {
            return new TimeSeriesMetadataSetEvaluator(context, metadata.get(context), key, path, value.get(context), unsignedLong, roots);
        }

        @Override
        public String toString() {
            return describe(metadata, key, path, value);
        }
    }
}
