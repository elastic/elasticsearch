/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockSourceReader;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper.IgnoredSourceFormat;
import org.elasticsearch.index.mapper.SourceValueFetcher;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * Reads the value of a column of the {@link DataType#NESTED} type, the parent of nested objects, from {@code _source}, as a
 * {@code flattened} field reads its value from {@code _source}: one json array per document, with one object per nested object.
 * <p>
 * The keys of an object are the dotted paths of its leaves, such as {@code meta.source}, in the order of their UTF-8 bytes, which is
 * the order of the keys of a {@code flattened} value. The json is compact, so equal objects are equal bytes. A leaf with one value
 * is written bare and one with several as an array, in the order of the source. Nulls are left out. The values are written as the
 * source holds them. A nested object inside a nested object is a key whose value is the array of its objects, written the same way.
 * The objects of an array that is not nested merge their values under their dotted paths, as they do in a {@code flattened} value.
 * <p>
 * A document read again right after itself, as a parent that {@code NESTED_EXPAND} repeats is, gets the value it got the first
 * time: synthetic {@code _source} loses the nested objects of a document that it reads twice in a row.
 */
public final class NestedValueSourceFetcher extends SourceValueFetcher {
    private final String path;
    private final Set<String> innerNestedPaths;
    private int lastDoc = -1;
    private List<Object> lastValues;

    /**
     * @param path the full path of the parent of the nested objects
     * @param innerNestedPaths the paths of the nested objects inside them, relative to {@code path}
     */
    NestedValueSourceFetcher(String path, Set<String> innerNestedPaths, IgnoredSourceFormat ignoredSourceFormat) {
        super(Set.of(path), null, ignoredSourceFormat);
        this.path = path;
        this.innerNestedPaths = Set.copyOf(innerNestedPaths);
    }

    /**
     * Loads the value at {@code path} from {@code _source} with a fetcher of its own for each segment, as a document repeats only
     * within one segment.
     */
    public static BlockLoader blockLoader(String path, Set<String> innerNestedPaths, IgnoredSourceFormat ignoredSourceFormat) {
        return new Loader(() -> new NestedValueSourceFetcher(path, innerNestedPaths, ignoredSourceFormat), false);
    }

    private static final class Loader extends BlockSourceReader.BytesRefsBlockLoader {
        private final Supplier<NestedValueSourceFetcher> fetchers;
        private final boolean ofOneSegment;

        private Loader(Supplier<NestedValueSourceFetcher> fetchers, boolean ofOneSegment) {
            super(fetchers.get(), BlockSourceReader.lookupMatchingAll());
            this.fetchers = fetchers;
            this.ofOneSegment = ofOneSegment;
        }

        @Override
        protected RowStrideReader rowStrideReader(CircuitBreaker breaker, LeafReaderContext context, DocIdSetIterator iter)
            throws IOException {
            if (ofOneSegment) {
                return super.rowStrideReader(breaker, context, iter);
            }
            return new Loader(fetchers, true).rowStrideReader(breaker, context, iter);
        }
    }

    @Override
    public List<Object> fetchValues(Source source, int doc, List<Object> ignoredValues) {
        if (doc != lastDoc) {
            lastValues = read(source, ignoredValues);
            lastDoc = doc;
        }
        return lastValues;
    }

    private List<Object> read(Source source, List<Object> ignoredValues) {
        List<Map<?, ?>> objects = new ArrayList<>();
        collectObjects(source.extractValue(path, null), objects, ignoredValues);
        if (objects.isEmpty()) {
            return List.of();
        }
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            writeObjects(builder, "", objects, ignoredValues);
            return List.of(Strings.toString(builder));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    protected Object parseSourceValue(Object value) {
        throw new UnsupportedOperationException("fetchValues is overridden, parseSourceValue is unused");
    }

    private static void collectObjects(Object value, List<Map<?, ?>> objects, List<Object> ignoredValues) {
        if (value instanceof Map<?, ?> object) {
            objects.add(object);
        } else if (value instanceof List<?> list) {
            for (Object item : list) {
                collectObjects(item, objects, ignoredValues);
            }
        } else if (value != null) {
            ignoredValues.add(value);
        }
    }

    /** Writes {@code objects}, those of the nested object at {@code nestedPath} relative to the parent, as a json array. */
    private void writeObjects(XContentBuilder builder, String nestedPath, List<Map<?, ?>> objects, List<Object> ignoredValues)
        throws IOException {
        builder.startArray();
        for (Map<?, ?> object : objects) {
            TreeMap<BytesRef, List<Object>> fields = new TreeMap<>();
            collectFields(nestedPath, "", object, fields, ignoredValues);
            builder.startObject();
            for (Map.Entry<BytesRef, List<Object>> field : fields.entrySet()) {
                String key = field.getKey().utf8ToString();
                builder.field(key);
                String innerPath = join(nestedPath, key);
                if (innerNestedPaths.contains(innerPath)) {
                    List<Map<?, ?>> inner = new ArrayList<>();
                    for (Object value : field.getValue()) {
                        inner.add((Map<?, ?>) value);
                    }
                    writeObjects(builder, innerPath, inner, ignoredValues);
                } else if (field.getValue().size() == 1) {
                    builder.value(field.getValue().getFirst());
                } else {
                    builder.value(field.getValue());
                }
            }
            builder.endObject();
        }
        builder.endArray();
    }

    /**
     * Collects the leaves of {@code object} by their dotted path from the nested object at {@code nestedPath}, which starts with
     * {@code prefix}, and the objects of the nested objects inside it by their path. A key without values is left out.
     */
    private void collectFields(
        String nestedPath,
        String prefix,
        Map<?, ?> object,
        TreeMap<BytesRef, List<Object>> fields,
        List<Object> ignoredValues
    ) {
        for (Map.Entry<?, ?> entry : object.entrySet()) {
            String key = join(prefix, entry.getKey().toString());
            if (innerNestedPaths.contains(join(nestedPath, key))) {
                List<Map<?, ?>> inner = new ArrayList<>();
                collectObjects(entry.getValue(), inner, ignoredValues);
                if (inner.isEmpty() == false) {
                    fields.computeIfAbsent(new BytesRef(key), k -> new ArrayList<>()).addAll(inner);
                }
            } else {
                collectValues(nestedPath, key, entry.getValue(), fields, ignoredValues);
            }
        }
    }

    private void collectValues(
        String nestedPath,
        String key,
        Object value,
        TreeMap<BytesRef, List<Object>> fields,
        List<Object> ignoredValues
    ) {
        switch (value) {
            case null -> {
            }
            case Map<?, ?> object -> collectFields(nestedPath, key, object, fields, ignoredValues);
            case List<?> list -> {
                for (Object item : list) {
                    collectValues(nestedPath, key, item, fields, ignoredValues);
                }
            }
            default -> fields.computeIfAbsent(new BytesRef(key), k -> new ArrayList<>()).add(value);
        }
    }

    private static String join(String prefix, String name) {
        return prefix.isEmpty() ? name : prefix + "." + name;
    }
}
