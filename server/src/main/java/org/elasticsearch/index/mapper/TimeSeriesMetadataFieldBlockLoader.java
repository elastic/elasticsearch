/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Loads {@code _timeseries} metadata into blocks.
 */
public final class TimeSeriesMetadataFieldBlockLoader implements BlockLoader {

    private final Set<String> metadataFields;
    @Nullable
    private final SourceFilter sourceFilter;
    /** The metadata fields, sorted, when every one is a keyword with doc values: then a page loads column at a time. */
    @Nullable
    private final String[] keywordFields;

    public TimeSeriesMetadataFieldBlockLoader(MappedFieldType.BlockLoaderContext context, boolean loadMetrics) {
        this.metadataFields = lookupTimeSeriesMetadataFieldNames(context, loadMetrics);
        this.sourceFilter = metadataFields.isEmpty() ? null : new SourceFilter(metadataFields.toArray(String[]::new), null);
        String[] keywords = metadataFields.toArray(String[]::new);
        java.util.Arrays.sort(keywords);
        for (String name : keywords) {
            MappedFieldType type = context.mappingLookup().getFieldType(name);
            if (type instanceof KeywordFieldMapper.KeywordFieldType == false || type.hasDocValues() == false) {
                keywords = null;
                break;
            }
        }
        // stored _source keeps the document's own key order, which only the source itself can reproduce
        boolean synthetic = context.mappingLookup().isSourceSynthetic();
        this.keywordFields = synthetic == false || keywords == null || keywords.length == 0 ? null : keywords;
    }

    private static Set<String> lookupTimeSeriesMetadataFieldNames(MappedFieldType.BlockLoaderContext context, boolean loadMetrics) {
        assert context.blockLoaderFunctionConfig() instanceof BlockLoaderFunctionConfig.TimeSeriesMetadata;

        if (context.indexSettings().getMode().isTsdb() == false) {
            throw new IllegalStateException(
                TimeSeriesMetadataFieldBlockLoader.class.getSimpleName() + " requires index mode: [ " + IndexMode.TIME_SERIES + " ]"
            );
        }

        var config = (BlockLoaderFunctionConfig.TimeSeriesMetadata) context.blockLoaderFunctionConfig();
        MappingLookup mappingLookup = context.mappingLookup();

        var dimensionMappers = mappingLookup.dimensionFieldMappers();
        var result = new LinkedHashSet<String>(dimensionMappers.size());
        for (var m : dimensionMappers.values()) {
            result.add(m.fieldType().name());
        }

        for (var skip : config.skipFieldNames()) {
            // Resolve field name (e.g. `cpu`) to canonical form (e.g. `attributes.cpu`)
            var f = mappingLookup.getFieldType(skip);
            result.remove(f != null ? f.name() : skip);
        }

        if (loadMetrics) {
            // Metrics are disjoint from dimensions by TSDB mapping validation and are never excluded.
            for (var m : mappingLookup.metricFieldMappers().values()) {
                result.add(m.fieldType().name());
            }
        }

        return result;
    }

    @Override
    public Builder builder(BlockFactory factory, int expectedCount) {
        return factory.bytesRefs(expectedCount);
    }

    @Override
    public IOFunction<CircuitBreaker, ColumnAtATimeReader> columnAtATimeReader(LeafReaderContext context) {
        if (keywordFields == null) {
            return null;
        }
        return breaker -> new ColumnarReader(context, keywordFields);
    }

    /**
     * Builds the containers of a page of documents (one per series) column at a time: the ordinal of every document per
     * field, each distinct ordinal looked up once in ascending order, then the canonical JSON written as bytes, objects by
     * path with sorted keys and empty objects left out, as the synthetic source of these fields reads. Keeps nothing across
     * pages.
     */
    private static final class ColumnarReader implements ColumnAtATimeReader {
        private final LeafReaderContext context;
        private final String[] fields;
        private final String[][] paths;
        private final Thread creationThread = Thread.currentThread();
        private int lastDoc = -1;

        ColumnarReader(LeafReaderContext context, String[] fields) {
            this.context = context;
            this.fields = fields;
            this.paths = new String[fields.length][];
            for (int f = 0; f < fields.length; f++) {
                paths[f] = fields[f].split("\\.");
            }
        }

        @Override
        public boolean canReuse(int startingDocID) {
            return creationThread == Thread.currentThread() && startingDocID > lastDoc;
        }

        @Override
        public BlockLoader.Block read(BlockFactory factory, Docs docs, int offset, boolean nullsFiltered) throws IOException {
            int n = docs.count() - offset;
            // per field: the ordinals of document i are flat[f][start[f][i] .. start[f][i + 1])
            int[][] start = new int[fields.length][n + 1];
            int[][] flat = new int[fields.length][];
            BytesRef[][] values = new BytesRef[fields.length][];
            int[][] distinct = new int[fields.length][];
            for (int f = 0; f < fields.length; f++) {
                SortedSetDocValues dv = org.apache.lucene.index.DocValues.getSortedSet(context.reader(), fields[f]);
                int[] column = new int[n];
                int size = 0;
                for (int i = 0; i < n; i++) {
                    int doc = docs.get(offset + i);
                    start[f][i] = size;
                    if (dv.advanceExact(doc)) {
                        int count = dv.docValueCount();
                        if (size + count > column.length) {
                            column = java.util.Arrays.copyOf(column, Math.max(column.length * 2, size + count));
                        }
                        for (int c = 0; c < count; c++) {
                            column[size++] = Math.toIntExact(dv.nextOrd());
                        }
                    }
                }
                start[f][n] = size;
                flat[f] = column;
                // distinct ordinals, ascending, each looked up once
                int[] sorted = java.util.Arrays.copyOf(column, size);
                java.util.Arrays.sort(sorted);
                int u = 0;
                for (int i = 0; i < size; i++) {
                    if (u == 0 || sorted[u - 1] != sorted[i]) {
                        sorted[u++] = sorted[i];
                    }
                }
                distinct[f] = java.util.Arrays.copyOf(sorted, u);
                values[f] = new BytesRef[u];
                for (int i = 0; i < u; i++) {
                    values[f][i] = BytesRef.deepCopyOf(dv.lookupOrd(distinct[f][i]));
                }
            }
            if (n > 0) {
                lastDoc = docs.get(offset + n - 1);
            }
            org.apache.lucene.util.BytesRefBuilder json = new org.apache.lucene.util.BytesRefBuilder();
            try (BytesRefBuilder builder = factory.bytesRefs(n)) {
                for (int i = 0; i < n; i++) {
                    json.clear();
                    json.append((byte) '{');
                    write(json, i, 0, fields.length, 0, start, flat, distinct, values);
                    json.append((byte) '}');
                    builder.appendBytesRef(json.get());
                }
                return builder.build();
            }
        }

        /** Writes the fields [from, to) that share the first {@code depth} path parts, as members of one object. */
        private boolean write(
            org.apache.lucene.util.BytesRefBuilder json,
            int doc,
            int from,
            int to,
            int depth,
            int[][] start,
            int[][] flat,
            int[][] distinct,
            BytesRef[][] values
        ) {
            boolean wrote = false;
            int f = from;
            while (f < to) {
                String part = paths[f][depth];
                int end = f + 1;
                while (end < to && paths[end].length > depth && paths[end][depth].equals(part)) {
                    end++;
                }
                if (paths[f].length == depth + 1) {
                    int first = start[f][doc], last = start[f][doc + 1];
                    if (last > first) {
                        if (wrote) {
                            json.append((byte) ',');
                        }
                        string(json, part);
                        json.append((byte) ':');
                        if (last - first > 1) {
                            json.append((byte) '[');
                        }
                        for (int v = first; v < last; v++) {
                            if (v > first) {
                                json.append((byte) ',');
                            }
                            quote(json, values[f][java.util.Arrays.binarySearch(distinct[f], flat[f][v])]);
                        }
                        if (last - first > 1) {
                            json.append((byte) ']');
                        }
                        wrote = true;
                    }
                    f++;
                } else {
                    int mark = json.length();
                    if (wrote) {
                        json.append((byte) ',');
                    }
                    string(json, part);
                    json.append((byte) ':');
                    json.append((byte) '{');
                    if (write(json, doc, f, end, depth + 1, start, flat, distinct, values)) {
                        json.append((byte) '}');
                        wrote = true;
                    } else {
                        json.setLength(mark);
                    }
                    f = end;
                }
            }
            return wrote;
        }

        private static void string(org.apache.lucene.util.BytesRefBuilder json, String s) {
            quote(json, new BytesRef(s));
        }

        private static void quote(org.apache.lucene.util.BytesRefBuilder json, BytesRef v) {
            json.append((byte) '"');
            for (int i = v.offset; i < v.offset + v.length; i++) {
                byte b = v.bytes[i];
                if (b == '"' || b == '\\') {
                    json.append((byte) '\\');
                    json.append(b);
                } else if (b >= 0 && b < 0x20) {
                    String hex = String.format(java.util.Locale.ROOT, "\\u%04x", b);
                    json.append(new BytesRef(hex));
                } else {
                    json.append(b);
                }
            }
            json.append((byte) '"');
        }

        @Override
        public void close() {}

        @Override
        public String toString() {
            return "TimeSeriesMetadata.Columnar";
        }
    }

    @Override
    public RowStrideReader rowStrideReader(CircuitBreaker breaker, LeafReaderContext context) throws IOException {
        return new TimeSeriesReader(breaker, metadataFields, sourceFilter);
    }

    @Override
    public StoredFieldsSpec rowStrideStoredFieldSpec() {
        return StoredFieldsSpec.withSourcePaths(
            IgnoredSourceFieldMapper.IgnoredSourceFormat.COALESCED_SINGLE_IGNORED_SOURCE,
            metadataFields
        );
    }

    @Override
    public boolean supportsOrdinals() {
        return false;
    }

    @Override
    public SortedSetDocValues ordinals(LeafReaderContext context) {
        throw new UnsupportedOperationException("_timeseries metadata does not support ordinals");
    }

    @Override
    public String toString() {
        return "TimeSeriesMetadata";
    }

    private static final class TimeSeriesReader extends BlockStoredFieldsReader {
        /** Already JSON, so {@link #toJson} would pass it through unchanged. */
        private static final BytesReference EMPTY_JSON_OBJECT = Source.empty(XContentType.JSON).internalSourceRef();

        private final Set<String> metadataFields;
        /** {@code null} when {@link #metadataFields} is empty, where the column is an empty object, see {@link #read}. */
        @Nullable
        private final SourceFilter sourceFilter;
        /** The paths of the source last read from, and whether it has to be narrowed, see {@link #read}. */
        @Nullable
        private Set<String> cachedSourcePaths;
        private boolean cachedNarrowSource = true;

        private TimeSeriesReader(CircuitBreaker breaker, Set<String> metadataFields, @Nullable SourceFilter sourceFilter) {
            super(breaker);
            this.metadataFields = metadataFields;
            this.sourceFilter = sourceFilter;
        }

        /**
         * Returns source bytes normalized to JSON.
         *
         * The {@code _timeseries} keyword column is documented as a JSON-encoded object containing
         * the dimension key/value pairs that identify a time series. Synthetic source already
         * reconstructs as JSON, but stored source preserves the original content type. For example,
         * documents written through the Prometheus remote-write endpoint may be stored as CBOR.
         *
         * If the source is already JSON, this method returns the original bytes to avoid an
         * unnecessary parser/builder round trip.
         */
        private static BytesReference toJson(Source source) throws IOException {
            BytesReference bytes = source.internalSourceRef();
            XContentType contentType = source.sourceContentType();

            if (contentType == XContentType.JSON) {
                return bytes;
            }

            try (
                XContentParser parser = XContentHelper.createParserNotCompressed(XContentParserConfiguration.EMPTY, bytes, contentType);
                XContentBuilder json = XContentFactory.jsonBuilder()
            ) {
                parser.nextToken();
                json.copyCurrentStructure(parser);
                return BytesReference.bytes(json);
            }
        }

        @Override
        public void read(int docId, StoredFields storedFields, Builder builder) throws IOException {
            if (sourceFilter == null) {
                // Every dimension is excluded, so there is nothing left to identify the series by.
                ((BytesRefBuilder) builder).appendBytesReference(EMPTY_JSON_OBJECT);
                return;
            }
            Source source = storedFields.source();
            // We expect that read() is called many times with the same sourcePaths() Set and we assume it is immutable
            // So we cache it to avoid an expensive Set equality check on every read
            // In general we check that we only apply the source filter if the paths don't match, as SourceFilter is expensive
            if (storedFields.sourcePaths() != cachedSourcePaths) {
                cachedSourcePaths = storedFields.sourcePaths();
                cachedNarrowSource = metadataFields.equals(cachedSourcePaths) == false;
            }
            if (cachedNarrowSource) {
                source = sourceFilter.filterBytes(source);
            }
            ((BytesRefBuilder) builder).appendBytesReference(toJson(source));
        }

        @Override
        public String toString() {
            return BlockStoredFieldsReader.class.getSimpleName() + ".TimeSeries";
        }
    }
}
