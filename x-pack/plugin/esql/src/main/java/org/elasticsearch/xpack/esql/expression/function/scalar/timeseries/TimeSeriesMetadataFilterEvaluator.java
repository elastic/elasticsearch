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
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Evaluates {@link TimeSeriesMetadataFilter}: the metadata of the listed keys, or of every other key when
 * {@code exclude}, in their order, or with {@code labelSet} the label set of those keys.
 */
final class TimeSeriesMetadataFilterEvaluator extends AbstractTimeSeriesMetadataFunction.AbstractEvaluator {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(TimeSeriesMetadataFilterEvaluator.class);

    private final ExpressionEvaluator metadata;
    private final List<String> keys;
    private final Set<String> keySet;
    private final boolean exclude;
    private final boolean labelSet;
    private final Set<String> roots;

    TimeSeriesMetadataFilterEvaluator(
        DriverContext driverContext,
        ExpressionEvaluator metadata,
        List<String> keys,
        boolean exclude,
        boolean labelSet,
        Set<String> roots
    ) {
        super(driverContext, metadata);
        this.metadata = metadata;
        this.keys = keys;
        this.keySet = Set.copyOf(keys);
        this.exclude = exclude;
        this.labelSet = labelSet;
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
        scratch.clear();
        try (XContentBuilder builder = jsonBuilder(scratch)) {
            builder.startObject();
            if (container != null) {
                try (XContentParser parser = parser(container)) {
                    if (labelSet) {
                        Map<String, List<String>> labels = collect(parser);
                        MetadataWriter writer = new MetadataWriter(builder);
                        for (Map.Entry<String, List<String>> label : labels.entrySet()) {
                            if (label.getValue().isEmpty() == false) {
                                writer.field(label.getKey(), label.getValue());
                            }
                        }
                    } else {
                        copy(parser, new MetadataWriter(builder));
                    }
                    end(parser);
                }
            }
            builder.endObject();
        }
        result.appendBytesRef(scratch.bytesRefView());
    }

    /** Copies the metadata {@code parser} is in with the keys this filter keeps. */
    private void copy(XContentParser parser, MetadataWriter writer) throws IOException {
        walk(parser, "", "", roots, new Visitor() {
            @Override
            public void startObject(String name) {
                writer.startObject(name);
            }

            @Override
            public void endObject() throws IOException {
                writer.endObject();
            }

            @Override
            public boolean field(XContentParser p, String label, String name) throws IOException {
                if (keySet.contains(label + name) != exclude) {
                    writer.field(name).copyCurrentStructure(p);
                } else {
                    p.skipChildren();
                }
                return false;
            }
        });
    }

    /**
     * The text values of the keys this filter keeps in the metadata {@code parser} is in, by label name, sorted. Where two
     * fields have one label name, the first holds the label, as {@link TimeSeriesMetadataPath} reads it.
     */
    private Map<String, List<String>> collect(XContentParser parser) throws IOException {
        Map<String, List<String>> labels = new TreeMap<>();
        walk(parser, "", "", roots, (p, label, name) -> {
            if (keySet.contains(label + name) != exclude) {
                labels.putIfAbsent(label + name, textValues(p));
            } else {
                p.skipChildren();
            }
            return false;
        });
        return labels;
    }

    @Override
    protected long shallowRamBytesUsed() {
        long bytes = BASE_RAM_BYTES_USED + RamUsageEstimator.shallowSizeOf(keys);
        for (String key : keys) {
            bytes += RamUsageEstimator.sizeOf(key);
        }
        return bytes;
    }

    @Override
    public String toString() {
        return describe(metadata, keys, exclude, labelSet);
    }

    private static String describe(Object metadata, List<String> keys, boolean exclude, boolean labelSet) {
        return "TimeSeriesMetadataFilterEvaluator[metadata="
            + metadata
            + ", keys="
            + keys
            + ", exclude="
            + exclude
            + (labelSet ? ", labelSet=true" : "")
            + "]";
    }

    record Factory(ExpressionEvaluator.Factory metadata, List<String> keys, boolean exclude, boolean labelSet, Set<String> roots)
        implements
            ExpressionEvaluator.Factory {
        @Override
        public ExpressionEvaluator get(DriverContext context) {
            return new TimeSeriesMetadataFilterEvaluator(context, metadata.get(context), keys, exclude, labelSet, roots);
        }

        @Override
        public String toString() {
            return describe(metadata, keys, exclude, labelSet);
        }
    }
}
