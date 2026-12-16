/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.index.mapper.BlockLoader.BytesRefBuilder;
import org.elasticsearch.index.mapper.BlockLoader.DoubleBuilder;
import org.elasticsearch.index.mapper.BlockLoader.IntBuilder;
import org.elasticsearch.index.mapper.BlockLoader.LongBuilder;
import org.elasticsearch.index.mapper.blockloader.docvalues.BlockDocValuesReader;
import org.elasticsearch.search.fetch.StoredFieldsSpec;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.function.ToDoubleFunction;

import static org.elasticsearch.index.mapper.BlockSourceReader.ESTIMATED_SIZE;

/**
 * Loads values from {@link LeafReader#storedFields}. This whole process is very slow
 * and cast-tastic, so it doesn't really try to avoid megamorphic invocations. It's
 * just going to be slow.
 *
 * Note that this extends {@link BlockDocValuesReader} because it pretends to load
 * doc values because, for now, ESQL only knows how to load things in a doc values
 * order.
 */
public abstract class BlockStoredFieldsReader implements BlockLoader.RowStrideReader {
    private final CircuitBreaker breaker;

    protected BlockStoredFieldsReader(CircuitBreaker breaker) {
        breaker.addEstimateBytesAndMaybeBreak(ESTIMATED_SIZE, "load blocks");
        this.breaker = breaker;
    }

    @Override
    public boolean canReuse(int startingDocID) {
        return true;
    }

    @Override
    public final void close() {
        breaker.addWithoutBreaking(-ESTIMATED_SIZE);
    }

    public abstract static class StoredFieldsBlockLoader implements BlockLoader {
        protected final String field;

        public StoredFieldsBlockLoader(String field) {
            this.field = field;
        }

        @Override
        public final IOFunction<CircuitBreaker, ColumnAtATimeReader> columnAtATimeReader(LeafReaderContext context) {
            return null;
        }

        @Override
        public final StoredFieldsSpec rowStrideStoredFieldSpec() {
            return new StoredFieldsSpec(false, false, Set.of(field));
        }

        @Override
        public final boolean supportsOrdinals() {
            return false;
        }

        @Override
        public final SortedSetDocValues ordinals(LeafReaderContext context) {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * Load {@link BytesRef} blocks from stored {@link BytesRef}s.
     */
    public static class BytesFromBytesRefsBlockLoader extends StoredFieldsBlockLoader {
        public BytesFromBytesRefsBlockLoader(String field) {
            super(field);
        }

        @Override
        public Builder builder(BlockFactory factory, int expectedCount) {
            return factory.bytesRefs(expectedCount);
        }

        @Override
        public RowStrideReader rowStrideReader(CircuitBreaker breaker, LeafReaderContext context) throws IOException {
            return new Bytes(breaker, field) {
                @Override
                protected BytesRef toBytesRef(Object v) {
                    return (BytesRef) v;
                }
            };
        }
    }

    /**
     * Load {@link BytesRef} blocks from stored {@link String}s.
     */
    public static class BytesFromStringsBlockLoader extends StoredFieldsBlockLoader {
        public BytesFromStringsBlockLoader(String field) {
            super(field);
        }

        public Builder builder(BlockFactory factory, int expectedCount) {
            return factory.bytesRefs(expectedCount);
        }

        @Override
        public RowStrideReader rowStrideReader(CircuitBreaker breaker, LeafReaderContext context) {
            return new Bytes(breaker, field) {
                private final BytesRef scratch = new BytesRef();

                @Override
                protected BytesRef toBytesRef(Object v) {
                    return BlockSourceReader.toBytesRef(scratch, (String) v);
                }
            };
        }
    }

    public abstract static class Bytes extends BlockStoredFieldsReader {
        private final String field;

        public Bytes(CircuitBreaker breaker, String field) {
            super(breaker);
            this.field = field;
        }

        protected abstract BytesRef toBytesRef(Object v);

        @Override
        public void read(int docId, BlockLoader.StoredFields storedFields, BlockLoader.Builder builder) throws IOException {
            List<Object> values = storedFields.storedFields().get(field);
            if (values == null) {
                builder.appendNull();
                return;
            }
            if (values.size() == 1) {
                ((BytesRefBuilder) builder).appendBytesRef(toBytesRef(values.get(0)));
                return;
            }
            builder.beginPositionEntry();
            for (Object v : values) {
                ((BytesRefBuilder) builder).appendBytesRef(toBytesRef(v));
            }
            builder.endPositionEntry();
        }

        @Override
        public String toString() {
            return "BlockStoredFieldsReader.Bytes";
        }
    }

    /**
     * Load integer blocks from stored {@link Number}s.
     */
    public static class IntsFromNumbersBlockLoader extends StoredFieldsBlockLoader {
        public IntsFromNumbersBlockLoader(String field) {
            super(field);
        }

        @Override
        public Builder builder(BlockFactory factory, int expectedCount) {
            return factory.ints(expectedCount);
        }

        @Override
        public RowStrideReader rowStrideReader(CircuitBreaker breaker, LeafReaderContext context) {
            return new Numbers(breaker, field) {
                @Override
                protected void append(Builder builder, Number value) {
                    ((IntBuilder) builder).appendInt(value.intValue());
                }
            };
        }
    }

    /**
     * Load long blocks from stored {@link Number}s.
     */
    public static class LongsFromNumbersBlockLoader extends StoredFieldsBlockLoader {
        public LongsFromNumbersBlockLoader(String field) {
            super(field);
        }

        @Override
        public Builder builder(BlockFactory factory, int expectedCount) {
            return factory.longs(expectedCount);
        }

        @Override
        public RowStrideReader rowStrideReader(CircuitBreaker breaker, LeafReaderContext context) {
            return new Numbers(breaker, field) {
                @Override
                protected void append(Builder builder, Number value) {
                    ((LongBuilder) builder).appendLong(value.longValue());
                }
            };
        }
    }

    /**
     * Load double blocks from stored {@link Number}s.
     */
    public static class DoublesFromNumbersBlockLoader extends StoredFieldsBlockLoader {
        private final ToDoubleFunction<Number> toDouble;

        public DoublesFromNumbersBlockLoader(String field, ToDoubleFunction<Number> toDouble) {
            super(field);
            this.toDouble = toDouble;
        }

        @Override
        public Builder builder(BlockFactory factory, int expectedCount) {
            return factory.doubles(expectedCount);
        }

        @Override
        public RowStrideReader rowStrideReader(CircuitBreaker breaker, LeafReaderContext context) {
            return new Numbers(breaker, field) {
                @Override
                protected void append(Builder builder, Number value) {
                    ((DoubleBuilder) builder).appendDouble(toDouble.applyAsDouble(value));
                }
            };
        }
    }

    private abstract static class Numbers extends BlockStoredFieldsReader {
        private final String field;

        private Numbers(CircuitBreaker breaker, String field) {
            super(breaker);
            this.field = field;
        }

        protected abstract void append(BlockLoader.Builder builder, Number value);

        @Override
        public void read(int docId, BlockLoader.StoredFields storedFields, BlockLoader.Builder builder) throws IOException {
            List<Object> values = storedFields.storedFields().get(field);
            if (values == null) {
                builder.appendNull();
                return;
            }
            if (values.size() == 1) {
                append(builder, (Number) values.getFirst());
                return;
            }
            builder.beginPositionEntry();
            for (Object value : values) {
                append(builder, (Number) value);
            }
            builder.endPositionEntry();
        }

        @Override
        public String toString() {
            return "BlockStoredFieldsReader.Numbers";
        }
    }

    /**
     * Load {@link BytesRef} blocks from stored {@link String}s.
     */
    public static class IdBlockLoader extends StoredFieldsBlockLoader {
        private final boolean stripSlice;

        /**
         * @param stripSlice whether the stored {@code _id} is the compound {@code id#slice} identity term of a
         *                   slice-enabled index, from which the slice must be removed to expose the plain {@code _id}
         */
        public IdBlockLoader(boolean stripSlice) {
            super(IdFieldMapper.NAME);
            this.stripSlice = stripSlice;
        }

        @Override
        public Builder builder(BlockFactory factory, int expectedCount) {
            return factory.bytesRefs(expectedCount);
        }

        @Override
        public RowStrideReader rowStrideReader(CircuitBreaker breaker, LeafReaderContext context) throws IOException {
            return new Id(breaker, stripSlice);
        }
    }

    private static class Id extends BlockStoredFieldsReader {
        private final BytesRef scratch = new BytesRef();
        private final boolean stripSlice;

        protected Id(CircuitBreaker breaker, boolean stripSlice) {
            super(breaker);
            this.stripSlice = stripSlice;
        }

        @Override
        public void read(int docId, BlockLoader.StoredFields storedFields, BlockLoader.Builder builder) throws IOException {
            String id = storedFields.id();
            if (stripSlice) {
                id = SliceIdFieldMapper.stripSlice(id);
            }
            ((BytesRefBuilder) builder).appendBytesRef(BlockSourceReader.toBytesRef(scratch, id));
        }

        @Override
        public String toString() {
            return "BlockStoredFieldsReader.Id";
        }
    }
}
