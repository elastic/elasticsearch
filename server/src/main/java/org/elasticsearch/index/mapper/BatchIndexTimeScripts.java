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
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.search.lookup.FieldValues;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.sourcebatch.SourceRowXContentParser;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Runs the index-time scripts of a mapping for the documents of one chunk on the batch path, a script for all the documents before
 * the next one, and maps the values that each emits as a column, where the row path runs every script for each document in turn
 * ({@link DocumentParser}). A script reads the fields of the chunk through a {@link BatchColumnsLeafReader}, which serves what the
 * mappers have attached so far, so the scripts run after all the mappers of the source's fields, and a script that reads a field
 * that another script computes has that script run first.
 *
 * <p>The batch path cannot fail one document of a chunk or serve a read that the row path serves, so when it meets such a case it
 * throws a {@link FallbackException} and the chunk is mapped again by the row path, which does both: a script that fails with
 * {@code on_script_error: fail}, a loop between the scripts, and a read that the {@link BatchColumnsLeafReader} does not serve. A
 * script can catch the exception that the reader throws, so a case is also recorded in a flag that is checked after every document.
 */
final class BatchIndexTimeScripts {

    private BatchIndexTimeScripts() {}

    /**
     * The batch path cannot map this chunk the way the row path would, so the row path has to: not an error of the system, and
     * usually caused by a document or a script, so it is not worth a stack trace.
     */
    static final class FallbackException extends RuntimeException {
        FallbackException(String message) {
            super(message, null, false, false);
        }

        FallbackException(String message, Throwable cause) {
            super(message, cause, false, false);
        }
    }

    /**
     * Fields whose value the engine assigns after the chunk is mapped, so that the batch path has no value for a script to read
     * while the row path gives it a placeholder.
     */
    private static final Set<String> ENGINE_ASSIGNED_FIELDS = Set.of(
        VersionFieldMapper.NAME,
        SeqNoFieldMapper.NAME,
        SeqNoFieldMapper.PRIMARY_TERM_NAME
    );

    /**
     * Computes the field of every index-time script of the mapping for the documents of {@code context} and maps its column.
     * Every mapper of the mapping's index-time scripts has to {@link FieldMapper#supportsColumnarScript support} it.
     *
     * @throws FallbackException when the chunk has to be mapped by the row path
     */
    static void run(BatchMappingContext context) {
        if (context.mappingLookup().indexTimeScriptMappers().isEmpty()) {
            return;
        }
        new Run(context).computeAll();
    }

    private static final class Run implements BatchColumnsLeafReader.Host {
        private final BatchMappingContext context;
        private final SearchLookup lookup;
        private final Map<String, FieldMapper> scripted = new HashMap<>();
        private final Set<String> computed = new HashSet<>();
        /** The fields whose scripts are running, from the outermost, to find a loop between them. */
        private final Set<String> running = new LinkedHashSet<>();
        private SourceRowXContentParser.SchemaNode schemaTree;
        private int sourceDoc = -1;
        private BytesReference sourceBytes;
        /** Why the chunk has to fall back, set when a script could not be told, as it can catch the exception that reports it. */
        private String unsupported;

        Run(BatchMappingContext context) {
            this.context = context;
            for (FieldMapper mapper : context.mappingLookup().indexTimeScriptMappers()) {
                scripted.put(mapper.fullPath(), mapper);
            }
            this.lookup = IndexTimeScripts.searchLookup(context.mappingLookup(), context.indexSettings(), this::source);
        }

        /**
         * The source of a document of the chunk, as the row path gives it to a script that reads {@code params._source}. Only its
         * bytes are kept for the document, as a script can change the map that a {@link Source} parses them into.
         */
        private Source source(LeafReaderContext leaf, int doc) {
            if (doc != sourceDoc) {
                BytesReference bytes = context.sources()[doc];
                if (bytes == null) {
                    // a document that arrived as a row of the batch has no source bytes until they are asked for
                    SourceBatch batch = context.sourceBatch();
                    if (schemaTree == null) {
                        schemaTree = SourceRowXContentParser.buildSchemaTree(batch.schema());
                    }
                    bytes = new RowSource(schemaTree, batch.row(doc), context.contentTypes()[doc]).originalBytes();
                }
                sourceBytes = bytes;
                sourceDoc = doc;
            }
            // parsed again for every access, as the row path does, because a script can change the map that it gets
            return Source.fromBytes(sourceBytes, context.contentTypes()[doc]);
        }

        void computeAll() {
            for (FieldMapper mapper : context.mappingLookup().indexTimeScriptMappers()) {
                compute(mapper);
            }
        }

        @Override
        public void beforeRead(String field) {
            if (ENGINE_ASSIGNED_FIELDS.contains(field)) {
                throw unsupported("reading [" + field + "], which the engine assigns after the chunk is mapped");
            }
            FieldMapper mapper = scripted.get(field);
            if (mapper == null || computed.contains(field)) {
                return;
            }
            if (running.contains(field)) {
                unsupported = "loop in field resolution: " + String.join("->", running) + "->" + field;
                return;
            }
            try {
                compute(mapper);
            } catch (RuntimeException e) {
                // The script that reads this field can catch the failure, and must not go on to run for the other documents.
                if (unsupported == null) {
                    unsupported = "the script of [" + field + "] failed";
                }
                throw e;
            }
        }

        @Override
        public RuntimeException unsupported(String what) {
            if (unsupported == null) {
                unsupported = what;
            }
            return new FallbackException("the batch path does not support " + what);
        }

        private void checkSupported() {
            if (unsupported != null) {
                throw new FallbackException(unsupported);
            }
        }

        private void compute(FieldMapper mapper) {
            String name = mapper.fullPath();
            if (computed.contains(name)) {
                return;
            }
            running.add(name);
            try {
                BatchColumnsLeafReader reader = new BatchColumnsLeafReader(context, this);
                ScriptColumn column = new ScriptColumn(context.docCount(), context);
                try {
                    runScript(mapper, mapper.indexTimeScriptValues(), reader.getContext(), column);
                    EscfColumnData data = column.finish();
                    context.addResource(data);
                    mapper.mapScriptColumnBatch(context, EscfColumn.from(data));
                } finally {
                    column.close();
                }
                computed.add(name);
            } finally {
                running.remove(name);
            }
        }

        private <T> void runScript(FieldMapper mapper, FieldValues<T> values, LeafReaderContext leaf, ScriptColumn column) {
            Consumer<T> sink = column::add;
            for (int doc = 0; doc < context.docCount(); doc++) {
                column.startDoc(doc);
                try {
                    values.valuesForDoc(lookup, leaf, doc, sink);
                } catch (Exception e) {
                    checkSupported();
                    if (mapper.onScriptError() != OnScriptError.CONTINUE) {
                        // The row path fails this document only, which a chunk cannot, so it maps the chunk.
                        throw new FallbackException("the script of [" + mapper.fullPath() + "] failed for document [" + doc + "]", e);
                    }
                    // as the row path does: the script emits its values only once it has run, so a script that fails emits none
                    context.addIgnoredFieldColumnar(doc, mapper.fullPath());
                }
                checkSupported();
            }
        }
    }

    /**
     * The values that a script emits for each document of a chunk, as one column of a single shape: a document with more than one
     * value makes every document with a value an array, because a column that holds both scalars and arrays is a union that the
     * mappers refuse. A boolean is written as the string that the row path's {@code Booleans.parseBoolean} reads.
     */
    private static final class ScriptColumn {
        private enum Kind {
            LONG,
            DOUBLE,
            STRING
        }

        private final int docCount;
        private final BatchMappingContext context;
        /** {@code starts[d]} is the index in the values of the first value of document {@code d}; has {@code docCount + 1} entries. */
        private final int[] starts;
        private long[] bits = null;
        private BytesRef[] strings = null;
        private int size = 0;
        private int currentDoc = -1;
        private boolean multiValued = false;
        private Kind kind = null;
        private EscfColumnBuilder builder;

        ScriptColumn(int docCount, BatchMappingContext context) {
            this.docCount = docCount;
            this.context = context;
            this.starts = new int[docCount + 1];
        }

        void startDoc(int doc) {
            assert doc == currentDoc + 1;
            currentDoc = doc;
            starts[doc] = size;
        }

        void add(Object value) {
            Kind valueKind;
            if (value instanceof Boolean || value instanceof String) {
                valueKind = Kind.STRING;
            } else if (value instanceof Double || value instanceof Float) {
                valueKind = Kind.DOUBLE;
            } else if (value instanceof Number) {
                valueKind = Kind.LONG;
            } else {
                throw new IllegalArgumentException("unexpected script value [" + value + "]");
            }
            if (kind == null) {
                kind = valueKind;
                if (valueKind == Kind.STRING) {
                    strings = new BytesRef[16];
                } else {
                    bits = new long[16];
                }
            }
            assert kind == valueKind : "a script of one type emitted [" + kind + "] and [" + valueKind + "] values";
            switch (valueKind) {
                case LONG -> {
                    bits = ArrayUtil.grow(bits, size + 1);
                    bits[size] = ((Number) value).longValue();
                }
                case DOUBLE -> {
                    bits = ArrayUtil.grow(bits, size + 1);
                    bits[size] = Double.doubleToRawLongBits(((Number) value).doubleValue());
                }
                case STRING -> {
                    strings = ArrayUtil.grow(strings, size + 1);
                    strings[size] = new BytesRef(value instanceof Boolean b ? Boolean.toString(b) : (String) value);
                }
            }
            size++;
            if (size - starts[currentDoc] > 1) {
                multiValued = true;
            }
        }

        EscfColumnData finish() {
            starts[docCount] = size;
            builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, context.recycler());
            for (int doc = 0; doc < docCount; doc++) {
                int from = starts[doc];
                int to = starts[doc + 1];
                if (from == to) {
                    continue;
                }
                if (multiValued) {
                    builder.beginArray(doc);
                    for (int i = from; i < to; i++) {
                        append(i);
                    }
                    builder.endArray();
                } else {
                    set(doc, from);
                }
            }
            return builder.finish(docCount);
        }

        private void set(int doc, int i) {
            switch (kind) {
                case LONG -> builder.setLong(doc, bits[i]);
                case DOUBLE -> builder.setDouble(doc, Double.longBitsToDouble(bits[i]));
                case STRING -> builder.setString(doc, strings[i]);
            }
        }

        private void append(int i) {
            switch (kind) {
                case LONG -> builder.appendLong(bits[i]);
                case DOUBLE -> builder.appendDouble(Double.longBitsToDouble(bits[i]));
                case STRING -> builder.appendString(strings[i]);
            }
        }

        /** Releases what the builder still holds when the column was not finished, as it is when the script fails. */
        void close() {
            if (builder != null) {
                builder.close();
            }
        }
    }
}
