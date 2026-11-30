/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnReadStore;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElementColumns;
import org.elasticsearch.xpack.esql.datasources.spi.NestedRead;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.TypeWidening;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.Supplier;

/**
 * The Parquet half of a read's {@link NestedRead}s: the requested element leaves of each collection, decoded beside the
 * rows through the same column-read store as the row's own repeated columns, and folded into the
 * {@link NestedElementColumns} layout, one position per row of the batch. That store holds one stateful page reader per
 * column, so each collection is decoded once per scan, beside the rows rather than in a second pass that would need a
 * reader of its own.
 * <p>
 * An iterator decodes every row of a batch ({@link #decodeBatch}), reads its own columns, and then has the element
 * columns built into its block array ({@link #finish}) before it applies the batch's drops and filters, so they narrow
 * the element columns as they narrow any column.
 * <p>
 * What an element is comes from {@link ParquetCollections.Shape}, the levels at which a list has an element and the
 * element is not null: a null element is dropped and announced, an empty or null list has no elements, a leaf the file
 * lacks is null on every element, and a list inside the element is that leaf's multivalue.
 */
final class ParquetNestedColumns {
    private static final Logger logger = LogManager.getLogger(ParquetNestedColumns.class);

    /**
     * What one file's read of its {@link NestedRead}s needs before an iterator exists.
     *
     * @param collections   per read, in read order
     * @param parentColumns the leading blocks of the iterator's page that are the projection; any after them are the
     *                      pushed filter's own columns, which a read with nested reads does not emit
     */
    record Spec(
        List<CollectionSpec> collections,
        int parentColumns,
        String fileLocation,
        ErrorPolicy errorPolicy,
        @Nullable Consumer<String> warningSink
    ) {

        static Spec of(
            MessageType fileSchema,
            int maxLeaves,
            List<NestedRead> reads,
            int parentColumns,
            String fileLocation,
            ErrorPolicy errorPolicy,
            @Nullable Consumer<String> warningSink
        ) {
            List<CollectionSpec> collections = new ArrayList<>(reads.size());
            for (NestedRead read : reads) {
                collections.add(CollectionSpec.of(fileSchema, maxLeaves, read, fileLocation, warningSink));
            }
            return new Spec(List.copyOf(collections), parentColumns, fileLocation, errorPolicy, warningSink);
        }

        /** The dotted names of what the reads ask for and this file lacks, announced as an absent column is. */
        List<String> absent() {
            List<String> absent = new ArrayList<>();
            for (CollectionSpec collection : collections) {
                absent.addAll(collection.absent());
            }
            return absent;
        }

        /** The columns the reads add to the file's projection, as the dotted paths of their descriptors. */
        List<String> projectedColumns(MessageType fileSchema) {
            List<String> columns = new ArrayList<>();
            for (CollectionSpec collection : collections) {
                columns.addAll(collection.projectedColumns(fileSchema));
            }
            return columns;
        }

        /** The blocks the reads add to each page. */
        int blocks() {
            int blocks = 0;
            for (CollectionSpec collection : collections) {
                blocks += collection.read().blocks();
            }
            return blocks;
        }
    }

    /**
     * One {@link NestedRead} resolved against one file: the collection's shape, taken from the FILE schema, and the leaves
     * read as null because this file cannot supply them at the requested type.
     * <p>
     * The shape must come from the file schema, never the projected one: the projection keeps only the requested leaves
     * of the element, and a legacy two-level list whose element is a group of several fields, pruned to one, reads as a
     * list of that one primitive. Levels do not depend on sibling fields, so the shape stays valid for the projection.
     *
     * @param shape  the collection's shape in the file, or {@code null} when the file has no such collection
     * @param nulled requested leaves this file stores at a type that does not widen to the requested one, read as null
     *               under every error policy
     * @param absent the dotted names of what the read asks for and this file lacks, the collection itself or some of its
     *               leaves
     */
    record CollectionSpec(NestedRead read, @Nullable ParquetCollections.Shape shape, Set<String> nulled, List<String> absent) {

        /**
         * Resolves {@code read} against {@code fileSchema}. A leaf's requested type is the one schema discovery merged
         * across the files ({@link TypeWidening#join}): an inferred type, not a declared one. So a leaf is handled as an
         * inferred column is: a file storing a type that widens to the requested one converts each value, as the
         * reconciliation cast the merge implies does, and a file storing any other type reads the leaf as null, with a
         * warning, under every error policy, as the reader does for an inferred column
         * ({@code ParquetFormatReader#validatePlannerTypesAgainstFile}). A value the widening cannot represent is the
         * error policy's; see {@link #finish}.
         */
        static CollectionSpec of(
            MessageType fileSchema,
            int maxLeaves,
            NestedRead read,
            String fileLocation,
            @Nullable Consumer<String> warningSink
        ) {
            ParquetCollections.Shape shape = ParquetCollections.shape(fileSchema, read.path(), maxLeaves);
            Set<String> nulled = new HashSet<>();
            List<String> absent = new ArrayList<>();
            if (shape == null) {
                absent.add(read.path());
            } else {
                // An element wider than the reader's field cap, which discovery described as unreadable: the analyzer
                // refuses its expansion at the command, so only a file wider than the ones discovery read reaches here
                if (shape.collection().unsupported() != null) {
                    throw new IllegalArgumentException(shape.collection().unsupported());
                }
                List<String> nullDetails = new ArrayList<>();
                for (NestedRead.Leaf wanted : read.leaves()) {
                    String name = read.path() + "." + wanted.name();
                    ParquetCollections.Leaf inFile = shape.leaf(wanted.name());
                    if (inFile == null) {
                        absent.add(name);
                        continue;
                    }
                    // A leaf no file can supply reads as nulls, as an unsupported column does; one this file cannot supply
                    // but another can is nulled with a warning below, as a column of a type that does not widen is
                    if (wanted.type() == DataType.UNSUPPORTED
                        || (inFile.type() != DataType.UNSUPPORTED && widens(inFile.type(), wanted.type()))) {
                        continue;
                    }
                    nullDetails.add(DeclaredTypeCoercions.uncoercibleColumnDetail(name, inFile.type(), wanted.type()));
                    logger.warn(
                        "Column [{}] in [{}] is [{}] in the file, [{}] in the query; returning null",
                        name,
                        fileLocation,
                        inFile.type().typeName(),
                        wanted.type().typeName()
                    );
                    nulled.add(wanted.name());
                }
                if (nullDetails.isEmpty() == false) {
                    SkipWarnings nullWarnings = new SkipWarnings(
                        DeclaredTypeCoercions.uncoercibleColumnsNullSummary(fileLocation),
                        warningSink
                    );
                    nullDetails.forEach(nullWarnings::add);
                }
            }
            return new CollectionSpec(read, shape, Set.copyOf(nulled), List.copyOf(absent));
        }

        /**
         * Whether a leaf the file stores as {@code inFile} reads as {@code wanted}: the same type, or a widening the merge
         * across files produces, which a reconciliation cast converts value by value. A narrowing or an unrelated type
         * is not what discovery merged for a file storing it, so the leaf reads as null, as an inferred column does.
         */
        static boolean widens(DataType inFile, DataType wanted) {
            return inFile == wanted || (TypeWidening.join(inFile, wanted) == wanted && DeclaredTypeCoercions.supports(inFile, wanted));
        }

        /**
         * The columns the read adds to the file's projection, as the dotted paths of their descriptors: each requested
         * leaf the file has and can supply, or, when there is none, one other leaf whose levels alone say where the
         * elements are.
         */
        List<String> projectedColumns(MessageType fileSchema) {
            if (shape == null) {
                return List.of();
            }
            List<String> columns = new ArrayList<>();
            for (NestedRead.Leaf leaf : read.leaves()) {
                if (decodes(leaf)) {
                    columns.add(String.join(".", shape.descriptor(fileSchema, leaf.name()).getPath()));
                }
            }
            if (columns.isEmpty()) {
                columns.add(String.join(".", structuralDescriptor(fileSchema, shape.elementPath()).getPath()));
            }
            return columns;
        }

        private boolean decodes(NestedRead.Leaf leaf) {
            ParquetCollections.Leaf inFile = shape.leaf(leaf.name());
            return inFile != null
                && nulled.contains(leaf.name()) == false
                && inFile.type() != DataType.UNSUPPORTED
                && leaf.type() != DataType.UNSUPPORTED;
        }
    }

    private final Spec spec;
    private final BlockFactory blockFactory;
    private final List<Collection> collections;
    private final Consumer<String> nullElements;
    /** The rows of the batch {@link #decodeBatch} decoded and {@link #finish} has not yet built; {@code -1} for none. */
    private int batchRows = -1;

    private ParquetNestedColumns(Spec spec, BlockFactory blockFactory, List<Collection> collections, Consumer<String> nullElements) {
        this.spec = spec;
        this.blockFactory = blockFactory;
        this.collections = collections;
        this.nullElements = nullElements;
    }

    /**
     * The decode of {@code spec}, its descriptors resolved against {@code projectedSchema}, the schema the iterator
     * reads, which {@link Spec#projectedColumns} widened by exactly the leaves to decode.
     *
     * @param nullElements told a collection's or an inner list's path whenever a null element of it is dropped
     * @throws IllegalArgumentException when two collections would decode the same column, whose one page reader they
     *                                  could not share
     */
    static ParquetNestedColumns of(Spec spec, MessageType projectedSchema, BlockFactory blockFactory, Consumer<String> nullElements) {
        List<Collection> collections = new ArrayList<>(spec.collections().size());
        Map<ColumnDescriptor, String> owners = new HashMap<>();
        for (CollectionSpec collectionSpec : spec.collections()) {
            Collection collection = Collection.of(collectionSpec, projectedSchema, blockFactory);
            for (ElementLeaf leaf : collection.decoded) {
                String owner = owners.putIfAbsent(leaf.descriptor, collectionSpec.read().path());
                if (owner != null) {
                    throw new IllegalArgumentException(
                        "collections ["
                            + owner
                            + "] and ["
                            + collectionSpec.read().path()
                            + "] cannot both read column ["
                            + String.join(".", leaf.descriptor.getPath())
                            + "]"
                    );
                }
            }
            collections.add(collection);
        }
        return new ParquetNestedColumns(spec, blockFactory, List.copyOf(collections), nullElements);
    }

    /** Every column the reads decode, for the prefetch and the column-read store. */
    List<ColumnDescriptor> descriptors() {
        List<ColumnDescriptor> descriptors = new ArrayList<>();
        for (Collection collection : collections) {
            for (ElementLeaf leaf : collection.decoded) {
                descriptors.add(leaf.descriptor);
            }
        }
        return descriptors;
    }

    /** The blocks {@link #finish} adds to each page. */
    int blocks() {
        return spec.blocks();
    }

    /** Binds the column readers of a new row group, all from {@code store}, the one the row's repeated columns use. */
    void bind(
        ColumnReadStore store,
        ParquetColumnDecoding.ListCorruptionHandler corruptionHandler,
        String fileLocation,
        int rowGroupOrdinal,
        long rowsBeforeGroup
    ) {
        for (Collection collection : collections) {
            for (ElementLeaf leaf : collection.decoded) {
                leaf.bind(
                    ParquetColumnDecoding.ListColumnReader.bind(
                        store.getColumnReader(leaf.descriptor),
                        leaf.descriptor,
                        corruptionHandler,
                        leaf.columnName,
                        fileLocation,
                        rowGroupOrdinal,
                        rowsBeforeGroup
                    )
                );
            }
        }
    }

    /**
     * Decodes the elements of the batch's {@code rows} rows, every one of them, whatever the batch's filters later keep:
     * the leaves' readers advance in step with the row's columns. {@link #finish} then builds the batch's element
     * columns, or {@link #discardBatch} drops it when the rest of the batch fails.
     */
    void decodeBatch(int rows) {
        if (batchRows >= 0) {
            throw new IllegalStateException("the elements of the previous batch were never built");
        }
        try {
            for (Collection collection : collections) {
                for (int row = 0; row < rows; row++) {
                    collection.readRow(row);
                }
            }
        } catch (RuntimeException e) {
            discardBatch();
            throw e;
        }
        batchRows = rows;
    }

    /**
     * Builds the element columns of the batch {@link #decodeBatch} decoded into {@code into}, from {@code offset}, one
     * position per row of the batch. The caller owns the blocks once they are there, also when this throws after some
     * are written.
     * <p>
     * An element value that cannot be converted to its leaf's type is null, with a warning, under a lenient policy, and
     * fails the read under a strict one. When {@code failedRows} is given, as it is under {@code skip_row}, it is also
     * told the row of each such element, so the caller drops the row with every column of it, as a column value that
     * cannot be converted drops its row.
     */
    void finish(Block[] into, int offset, @Nullable IntConsumer failedRows) {
        int rows = batchRows;
        batchRows = -1;
        try {
            if (rows < 0) {
                throw new IllegalStateException("no elements were decoded for this batch");
            }
            for (Collection collection : collections) {
                Block[] folded = collection.finish(rows, failedRows, spec, blockFactory);
                System.arraycopy(folded, 0, into, offset, folded.length);
                offset += folded.length;
            }
        } catch (RuntimeException e) {
            discardBatch();
            throw e;
        }
        announceNullElements();
    }

    /**
     * The page of a batch whose {@code blocks} are the iterator's {@code columns} column blocks followed by the
     * {@link #blocks()} element columns: the projection and the element columns, without the pushed filter's own columns,
     * which are released. Takes ownership of {@code blocks}.
     */
    Page page(Block[] blocks, int columns, int positions) {
        int parentColumns = spec.parentColumns();
        int nested = blocks();
        Block[] kept = new Block[parentColumns + nested];
        System.arraycopy(blocks, 0, kept, 0, parentColumns);
        System.arraycopy(blocks, columns, kept, parentColumns, nested);
        Page page = kept.length == 0 ? new Page(positions) : new Page(positions, kept);
        Releasables.closeExpectNoException(Arrays.copyOfRange(blocks, parentColumns, columns));
        return page;
    }

    /** Announces, once per batch and only for a batch that was built, the null elements the decode dropped. */
    private void announceNullElements() {
        for (Collection collection : collections) {
            if (collection.primary != null && collection.primary.droppedNullElement) {
                nullElements.accept(collection.spec.read().path());
            }
            for (ElementLeaf leaf : collection.decoded) {
                if (leaf.droppedNullInnerValue) {
                    nullElements.accept(leaf.columnName);
                }
                leaf.droppedNullElement = false;
                leaf.droppedNullInnerValue = false;
            }
        }
    }

    /**
     * Where a failure to decode or build the element columns of a batch happened, for its message: the same words from
     * both iterators, so a failure reads alike whichever one the read took.
     */
    String failureContext(int rowGroupOrdinal, int pageBatchIndex, String fileLocation) {
        List<String> paths = new ArrayList<>(collections.size());
        for (Collection collection : collections) {
            paths.add(collection.spec.read().path());
        }
        return "Failed to read the elements of "
            + paths
            + " at row group ["
            + (rowGroupOrdinal + 1)
            + "] page batch ["
            + pageBatchIndex
            + "] in file ["
            + fileLocation
            + "]";
    }

    /** Drops the batch in progress, if any. */
    void discardBatch() {
        batchRows = -1;
        for (Collection collection : collections) {
            for (ElementLeaf leaf : collection.decoded) {
                leaf.discard();
            }
        }
    }

    void validateExhausted() {
        for (Collection collection : collections) {
            for (ElementLeaf leaf : collection.decoded) {
                leaf.input.validateExhausted();
            }
        }
    }

    /** Releases everything, the batch in progress included. Safe to call more than once. */
    void close() {
        discardBatch();
    }

    /** One column of the element when the file has none of the requested ones, read for its levels. */
    private static ColumnDescriptor structuralDescriptor(MessageType schema, String[] elementPath) {
        for (ColumnDescriptor column : schema.getColumns()) {
            String[] columnPath = column.getPath();
            if (columnPath.length > elementPath.length
                && Arrays.equals(columnPath, 0, elementPath.length, elementPath, 0, elementPath.length)) {
                return column;
            }
        }
        throw new IllegalStateException("collection element [" + String.join(".", elementPath) + "] has no columns");
    }

    /** The decode of one collection: its requested leaves, and the one whose levels number the elements. */
    private static final class Collection {
        private final CollectionSpec spec;
        /** Per requested leaf; {@code null} for a leaf this file lacks or cannot supply. */
        private final ElementLeaf[] leaves;
        /** The leaf whose levels number the elements and record their rows; {@code null} when the file lacks the collection. */
        @Nullable
        private final ElementLeaf primary;
        /** Decoded leaves: the present requested ones, or the structural one alone. */
        private final List<ElementLeaf> decoded;
        /** Created on the first value a leaf cannot be converted with; see {@link #castWarnings}. */
        @Nullable
        private SkipWarnings castWarnings;

        private Collection(CollectionSpec spec, ElementLeaf[] leaves, @Nullable ElementLeaf primary, List<ElementLeaf> decoded) {
            this.spec = spec;
            this.leaves = leaves;
            this.primary = primary;
            this.decoded = decoded;
        }

        static Collection of(CollectionSpec spec, MessageType projectedSchema, BlockFactory blockFactory) {
            NestedRead read = spec.read();
            ParquetCollections.Shape shape = spec.shape();
            ElementLeaf[] leaves = new ElementLeaf[read.leaves().size()];
            if (shape == null) {
                // A file without the collection has no elements for it, as a file without a column has nulls for it
                return new Collection(spec, leaves, null, List.of());
            }
            List<ElementLeaf> decoded = new ArrayList<>();
            for (int l = 0; l < leaves.length; l++) {
                NestedRead.Leaf wanted = read.leaves().get(l);
                if (spec.decodes(wanted) == false) {
                    continue;
                }
                leaves[l] = new ElementLeaf(
                    read.path() + "." + wanted.name(),
                    shape.descriptor(projectedSchema, wanted.name()),
                    shape,
                    shape.leaf(wanted.name()).type(),
                    wanted.type(),
                    true,
                    blockFactory
                );
                decoded.add(leaves[l]);
            }
            if (decoded.isEmpty()) {
                ColumnDescriptor structural = structuralDescriptor(projectedSchema, shape.elementPath());
                decoded.add(new ElementLeaf(read.path(), structural, shape, null, null, false, blockFactory));
            }
            ElementLeaf primary = decoded.getFirst();
            primary.recordParents();
            return new Collection(spec, leaves, primary, List.copyOf(decoded));
        }

        /** Decodes row {@code row} on every leaf, which must agree on its element count. */
        void readRow(int row) {
            int elements = -1;
            for (ElementLeaf leaf : decoded) {
                int count = leaf.readRow(row);
                if (elements < 0) {
                    elements = count;
                } else if (elements != count) {
                    // Only a corrupt file has this; a decoding failure, so the iterator's wrapping names where it happened
                    throw new ParquetDecodingException("the leaves of collection [" + spec.read().path() + "] disagree on its elements");
                }
            }
        }

        /**
         * The sink for values of a leaf that cannot be converted to the requested type, or {@code null} under a strict
         * policy, which fails the read instead. Its own sink rather than the iterator's, which names the file's columns:
         * this one names the collection.
         */
        @Nullable
        private SkipWarnings castWarnings(Spec reads) {
            if (reads.errorPolicy().isStrict()) {
                return null;
            }
            if (castWarnings == null) {
                String prefix = "Some values of ["
                    + spec.read().path()
                    + "] in ["
                    + reads.fileLocation()
                    + "] cannot be read as their merged type; ";
                castWarnings = new SkipWarnings(
                    reads.errorPolicy().mode() == ErrorPolicy.Mode.SKIP_ROW ? prefix + "skipping their rows" : prefix + "returning null",
                    prefix + SkipWarnings.REMOVED_FROM_MULTI_VALUE_OUTCOME,
                    reads.warningSink()
                );
            }
            return castWarnings;
        }

        /** The batch's element columns in the {@link NestedElementColumns} layout; the caller owns them. */
        Block[] finish(int rows, @Nullable IntConsumer failedRows, Spec reads, BlockFactory blockFactory) {
            IntVector elementRows = null;
            Block[] values = new Block[leaves.length];
            try {
                elementRows = primary == null ? blockFactory.newConstantIntVector(0, 0) : primary.finishRows();
                IntVector rowsOfElements = elementRows;
                IntConsumer failedElements = failedRows == null ? null : e -> failedRows.accept(rowsOfElements.getInt(e));
                for (int l = 0; l < leaves.length; l++) {
                    values[l] = leaves[l] == null
                        ? blockFactory.newConstantNullBlock(elementRows.getPositionCount())
                        : leaves[l].finishValues(() -> castWarnings(reads), failedElements, reads.warningSink());
                }
                return NestedElementColumns.fold(elementRows, values, rows, blockFactory);
            } finally {
                Releasables.closeExpectNoException(elementRows);
                Releasables.closeExpectNoException(values);
            }
        }
    }

    /**
     * One decoded column of an element, appending each element's values to one block builder per batch at the file's
     * type. A structural leaf appends no values. The primary leaf also records each element's row.
     */
    private static final class ElementLeaf {
        private final String columnName;
        private final ColumnDescriptor descriptor;
        /** The repetition level of a new element of the collection. */
        private final int collectionRep;
        /** The definition level at which the collection has an element at all. */
        private final int existsDef;
        /** The definition level at which that element is not null. */
        private final int elementDef;
        private final int maxDef;
        private final boolean emitsValues;
        @Nullable
        private final DataType fileType;
        @Nullable
        private final DataType emitType;
        private final PrimitiveType primitive;
        private final BlockFactory blockFactory;

        private boolean recordsRows;
        /** Whether the batch dropped a null element of the collection; see {@link #announceNullElements}. */
        private boolean droppedNullElement;
        /** Whether the batch dropped a null value of a list inside the element. */
        private boolean droppedNullInnerValue;
        /** The definition level of a null value of a list inside the element, or {@code -1} when the leaf is in none. */
        private final int nullInnerValueDef;
        /** Whether the batch held a value out of its type's range, read as null; see {@link #appendValue}. */
        private boolean outOfRange;
        private ParquetColumnDecoding.ListColumnReader input;
        @Nullable
        private Block.Builder builder;
        @Nullable
        private IntVector.Builder rowBuilder;
        private int valuesInElement;

        ElementLeaf(
            String columnName,
            ColumnDescriptor descriptor,
            ParquetCollections.Shape shape,
            @Nullable DataType fileType,
            @Nullable DataType emitType,
            boolean emitsValues,
            BlockFactory blockFactory
        ) {
            this.columnName = columnName;
            this.descriptor = descriptor;
            this.collectionRep = shape.collectionRep();
            this.existsDef = shape.existsDef();
            this.elementDef = shape.elementDef();
            this.maxDef = descriptor.getMaxDefinitionLevel();
            this.emitsValues = emitsValues;
            this.fileType = fileType;
            this.emitType = emitType;
            this.primitive = descriptor.getPrimitiveType();
            // A leaf repeated below the collection's own repetition is a list inside the element; an optional value of it
            // one level short of present is a null element of that list, which a list column announces when it drops it
            this.nullInnerValueDef = descriptor.getMaxRepetitionLevel() > collectionRep && primitive.isRepetition(Type.Repetition.OPTIONAL)
                ? maxDef - 1
                : -1;
            this.blockFactory = blockFactory;
        }

        void recordParents() {
            this.recordsRows = true;
        }

        void bind(ParquetColumnDecoding.ListColumnReader input) {
            this.input = input;
        }

        /**
         * Reads one row's levels, opening an element at each repetition level that starts one. Returns the row's element
         * count. The walk runs on a cursor that validates the levels and charges a malformed list to the read's error
         * budget.
         */
        int readRow(int row) {
            input.ensureRowStart();
            int elements = 0;
            boolean open = false;
            boolean first = true;
            while (first || input.hasRemaining() && input.currentRepetitionLevel() > 0) {
                first = false;
                int rep = input.currentRepetitionLevel();
                int def = input.currentDefinitionLevel();
                if (def < existsDef) {
                    // A null or empty collection: no elements
                    input.skipCurrentValue();
                    continue;
                }
                if (rep <= collectionRep) {
                    if (open) {
                        closeElement();
                    }
                    if (def < elementDef) {
                        droppedNullElement = true;
                        open = false;
                        input.skipCurrentValue();
                        continue;
                    }
                    openElement(row);
                    open = true;
                    elements++;
                }
                if (open && emitsValues && def == maxDef) {
                    appendValue(input.reader());
                    input.consumeAfterRead();
                } else {
                    if (open && emitsValues && def == nullInnerValueDef) {
                        droppedNullInnerValue = true;
                    }
                    input.skipCurrentValue();
                }
            }
            if (open) {
                closeElement();
            }
            input.rowCompleted();
            return elements;
        }

        private void openElement(int row) {
            if (recordsRows) {
                if (rowBuilder == null) {
                    rowBuilder = blockFactory.newIntVectorBuilder(16);
                }
                rowBuilder.appendInt(row);
            }
            if (emitsValues && builder == null) {
                builder = newBuilder();
            }
            valuesInElement = 0;
        }

        /** An element with no value is a null rather than an empty position, as in a list column. */
        private void closeElement() {
            if (emitsValues == false) {
                return;
            }
            if (valuesInElement > 0) {
                builder.endPositionEntry();
            } else {
                builder.appendNull();
            }
        }

        /** Decodes the value {@code reader} is on as a column of the leaf's type does; see {@link ParquetColumnDecoding}. */
        private void appendValue(ColumnReader reader) {
            if (fileType == DataType.DATE_NANOS) {
                // The column's range rule: a microsecond value with no nanosecond instant is skipped, and an element left
                // without a value is null (closeElement)
                LogicalTypeAnnotation logical = primitive.getLogicalTypeAnnotation();
                long raw = reader.getLong();
                if (ParquetColumnDecoding.isMicrosTemporal(logical) && ParquetColumnDecoding.microsOverflowsNanos(raw)) {
                    outOfRange = true;
                    return;
                }
                beginValue();
                ((LongBlock.Builder) builder).appendLong(ParquetColumnDecoding.convertTemporalToNanos(raw, logical));
                return;
            }
            beginValue();
            ParquetColumnDecoding.appendInferredValue(reader, primitive, fileType, builder);
        }

        private void beginValue() {
            if (valuesInElement == 0) {
                builder.beginPositionEntry();
            }
            valuesInElement++;
        }

        private Block.Builder newBuilder() {
            int size = 16;
            return switch (fileType) {
                case BOOLEAN -> blockFactory.newBooleanBlockBuilder(size);
                case INTEGER -> blockFactory.newIntBlockBuilder(size);
                case LONG, UNSIGNED_LONG, DATETIME, DATE_NANOS -> blockFactory.newLongBlockBuilder(size);
                case DOUBLE -> blockFactory.newDoubleBlockBuilder(size);
                case KEYWORD -> blockFactory.newBytesRefBlockBuilder(size);
                default -> throw new IllegalStateException("unsupported collection leaf type [" + fileType + "]");
            };
        }

        /** The row of every element of the batch, in element order; the caller owns it. */
        IntVector finishRows() {
            IntVector.Builder rows = rowBuilder;
            rowBuilder = null;
            if (rows == null) {
                return blockFactory.newConstantIntVector(0, 0);
            }
            try (rows) {
                return rows.build();
            }
        }

        /**
         * The values of every element of the batch at the requested type, one position per element; the caller owns the
         * block. A value the cast cannot represent is null, and its element is told to {@code failed} when one is given.
         */
        Block finishValues(Supplier<SkipWarnings> castWarnings, @Nullable IntConsumer failed, @Nullable Consumer<String> warningSink) {
            if (outOfRange) {
                outOfRange = false;
                // Named as the query names the column, not by the file's path through the list
                ParquetColumnDecoding.warnTimestampOutOfRange(columnName, warningSink);
            }
            Block.Builder values = builder;
            builder = null;
            if (values == null) {
                return blockFactory.newConstantNullBlock(0);
            }
            Block physical;
            try (values) {
                physical = values.build();
            }
            if (fileType == emitType) {
                return physical;
            }
            try (physical) {
                return DeclaredTypeCoercions.castBlock(
                    physical,
                    fileType,
                    emitType,
                    null,
                    blockFactory,
                    columnName,
                    castWarnings.get(),
                    failed
                );
            }
        }

        void discard() {
            outOfRange = false;
            droppedNullElement = false;
            droppedNullInnerValue = false;
            Releasables.closeExpectNoException(builder, rowBuilder);
            builder = null;
            rowBuilder = null;
        }
    }
}
