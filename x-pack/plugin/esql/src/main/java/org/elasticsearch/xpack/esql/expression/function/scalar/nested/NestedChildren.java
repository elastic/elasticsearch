/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.util.BitSet;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.AlwaysReferencedIndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.AbstractScriptFieldType;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.FallbackSyntheticSourceBlockLoader;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NestedObjectMapper;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.BlockLoaderWarnings;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

/**
 * Reads the hidden child documents Lucene stores before each parent, with the block loaders top-level fields use, so a
 * child field of any type a block loader reads gets the same values it would get as a top-level field. Holds an
 * operator, so each driver needs its own instance.
 */
public final class NestedChildren implements Releasable {
    static final String BREAKER_LABEL = "nested_children";

    /** Children {@link #read} gives its consumer in one page. */
    static final int PAGE_SIZE = 1024;

    private static final int MIN_BUFFER_ROWS = 16;

    /** Rows an {@link Expansion} takes between checks for cancellation, as {@link #read} checks once per {@link #PAGE_SIZE} children. */
    private static final int CANCELLATION_CHECK_ROWS = PAGE_SIZE;

    /**
     * One shard's filters selecting parents and the children of this nested field, both {@code null} where it is not mapped.
     */
    public record Shard(IndexReader reader, @Nullable BitSetProducer parents, @Nullable BitSetProducer children) {}

    /** {@code reader} is {@code null} when no child field is read, and the children are only counted. */
    public record Factory(IndexedByShardId<Shard> shards, @Nullable ValuesSourceReaderOperator.Factory reader) {
        public NestedChildren get(DriverContext context) {
            if (reader == null) {
                return new NestedChildren(context, shards, null, new ElementType[0]);
            }
            ElementType[] types = reader.fields().stream().map(ValuesSourceReaderOperator.FieldInfo::type).toArray(ElementType[]::new);
            return new NestedChildren(context, shards, (ValuesSourceReaderOperator) reader.get(context), types);
        }
    }

    /**
     * Reads the child fields {@code paths}, relative to the nested field {@code path}, as {@code types}. A field without doc
     * values reads the child's object from the parent's {@code _source}, as a top-level field reads its document's. A shard
     * that does not map {@code path} as nested gives its parents no children, and one that does not map a field, or holds it in
     * a nested object inside the children, gives nulls for it. Each shard is only looked at once a page of its parents is read:
     * a driver may get the factory after the shards of other drivers are released. The children load with the same
     * {@code settings} as their parents. A shard that holds a field as a key of a {@code flattened} field converts its keyword
     * values to the field's type with the field's {@code keyCasts} entry, and gives nulls without one.
     */
    public static Factory factory(
        IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts,
        String path,
        List<String> paths,
        List<DataType> types,
        List<UnionTypeEsField> unionTypes,
        PlannerSettings settings,
        Configuration configuration
    ) {
        List<String> fields = paths.stream().map(p -> path + "." + p).toList();
        IndexedByShardId<Shard> shards = shardContexts.map(shard -> {
            if (shard instanceof EsPhysicalOperationProviders.DefaultShardContext == false) {
                return new Shard(shard.searcher().getIndexReader(), null, null);
            }
            SearchExecutionContext context = ((EsPhysicalOperationProviders.DefaultShardContext) shard).executionContext();
            NestedObjectMapper nested = context.nestedLookup().getNestedMappers().get(path);
            if (nested == null) {
                return new Shard(shard.searcher().getIndexReader(), null, null);
            }
            return new Shard(
                shard.searcher().getIndexReader(),
                context.bitsetFilter(Queries.newNonNestedFilter(context.indexVersionCreated())),
                context.bitsetFilter(nested.nestedTypeFilter())
            );
        });
        if (fields.isEmpty()) {
            return new Factory(shards, null);
        }
        List<ValuesSourceReaderOperator.FieldInfo> infos = new ArrayList<>(fields.size());
        for (int f = 0; f < fields.size(); f++) {
            String name = fields.get(f);
            DataType type = types.get(f);
            UnionTypeEsField union = unionTypes.get(f);
            infos.add(new ValuesSourceReaderOperator.FieldInfo(name, PlannerUtils.toElementType(type), false, (driverContext, shard) -> {
                var context = (EsPhysicalOperationProviders.DefaultShardContext) shardContexts.get(shard);
                if (type == DataType.UNSUPPORTED) {
                    // As for a top-level column, an unsupported child reads as nulls without asking its mapper for a loader
                    return ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS;
                }
                if (path.equals(context.executionContext().nestedLookup().getNestedParent(name)) == false) {
                    // This shard holds the field in a nested object inside the children, which its _source would otherwise leak
                    return ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS;
                }
                MappedFieldType fieldType = context.fieldType(name);
                if (fieldType instanceof FlattenedFieldMapper.KeyedFlattenedFieldType) {
                    return keyChild(context, driverContext, name, type, union, settings, configuration);
                }
                if (fieldType instanceof AbstractScriptFieldType) {
                    // A script field type, such as a runtime field, runs on the parent documents, so this shard has no such child
                    return ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS;
                }
                BlockLoader loader = context.nestedChildBlockLoader(
                    name,
                    new BlockLoaderWarnings(driverContext, Source.EMPTY),
                    settings.blockLoaderSizeOrdinals(),
                    settings.blockLoaderSizeScript()
                );
                if (loader instanceof FallbackSyntheticSourceBlockLoader fallback) {
                    // The child's own _ignored_source misses the values the nested object or an object above it keeps whole, so
                    // they are read from the _source. It holds them under the paths of the field, not of an alias to it, and
                    // under those of the fields that copy to it.
                    Set<String> sourcePaths = context.executionContext().sourcePath(fieldType.name());
                    loader = new NestedChildSourceBlockLoader(fallback, sourcePaths.isEmpty() ? Set.of(fieldType.name()) : sourcePaths);
                }
                if (loader.rowStrideStoredFieldSpec().requiresSource() && context.storesFilteredSource()) {
                    driverContext.addWarning(
                        Strings.format(
                            "Field [%s] cannot be retrieved from the filtered _source of index [%s]; returning null",
                            name,
                            context.executionContext().getFullyQualifiedIndex().getName()
                        )
                    );
                    loader = ConstantNull.INSTANCE;
                }
                if (union != null) {
                    return context.convertedNestedChild(union, name, loader);
                }
                return ValuesSourceReaderOperator.load(loader);
            }));
        }
        var readers = shardContexts.map(
            s -> new ValuesSourceReaderOperator.ShardContext(
                s.searcher().getIndexReader(),
                sourcePaths -> ((EsPhysicalOperationProviders.DefaultShardContext) s).newNestedChildSourceLoader(),
                s.storedFieldsSequentialProportion()
            )
        );
        return new Factory(
            shards,
            // The reader splits the children of a chunk that hold more bytes than a page may when they are in one segment and their
            // docs do not decrease. Otherwise it loads the chunk in one page, which still has at most as many rows as the chunk.
            new ValuesSourceReaderOperator.Factory(
                settings.valuesLoadingJumboSize(),
                infos,
                readers,
                true,
                0,
                settings.sourceReservationFactor(),
                () -> 0
            )
        );
    }

    /**
     * Reads {@code name} as the key of a {@code flattened} field, a {@code keyword}, as a top-level column does: a column of another
     * type, or one that indices map with different types, reads it through a cast, and a shard that does not read keys gives nulls.
     */
    private static ValuesSourceReaderOperator.LoaderAndConverter keyChild(
        EsPhysicalOperationProviders.DefaultShardContext context,
        DriverContext driverContext,
        String name,
        DataType type,
        @Nullable UnionTypeEsField union,
        PlannerSettings settings,
        Configuration configuration
    ) {
        if (context.readsKey(name) == false) {
            return ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS;
        }
        BlockLoader keys = context.nestedChildBlockLoader(
            name,
            new BlockLoaderWarnings(driverContext, Source.EMPTY),
            settings.blockLoaderSizeOrdinals(),
            settings.blockLoaderSizeScript()
        );
        if (union == null && DataType.isString(type)) {
            return ValuesSourceReaderOperator.load(keys);
        }
        return context.convertedNestedKey(union, name, type, keys, configuration);
    }

    private final DriverContext context;
    private final IndexedByShardId<Shard> shards;
    @Nullable
    private final ValuesSourceReaderOperator reader;
    /** The reader still holds children of an expansion that was closed before it read them. */
    private boolean readerBusy;
    private final ElementType[] types;
    /** Block 0 of each page the reader gives is the child documents and the child fields follow it. */
    private final int[] fieldsProjection;
    /** Block 0 of each page {@link #read} loads is the parent positions, the child fields follow it, and the child documents end it. */
    private final int[] readProjection;
    @Nullable
    private Buffers buffers;
    private boolean expanding;

    private NestedChildren(
        DriverContext context,
        IndexedByShardId<Shard> shards,
        @Nullable ValuesSourceReaderOperator reader,
        ElementType[] types
    ) {
        this.context = context;
        this.shards = shards;
        this.reader = reader;
        this.types = types;
        this.fieldsProjection = IntStream.range(1, 1 + types.length).toArray();
        this.readProjection = IntStream.concat(IntStream.range(1, 2 + types.length), IntStream.of(0)).toArray();
    }

    /**
     * Reads the children of the parents at the positions of {@code parents} that are {@code included} and hands them, in
     * parent order, to {@code consumer} in pages of at most {@link #PAGE_SIZE} children. Block 0 of each page is an
     * {@link IntVector} of each child's parent position, the child fields follow it, and the last block is the {@link DocBlock} of
     * the child documents, which a search of the children runs on. Each page is released once
     * {@code consumer} returns.
     */
    void read(DocVector parents, IntPredicate included, Consumer<Page> consumer) {
        read(parents, included, position -> true, consumer);
    }

    /**
     * As {@link #read(DocVector, IntPredicate, Consumer)}, but a parent's remaining children are skipped once
     * {@code keepReading} says its position needs no more. It is asked after each page is consumed, so a parent whose
     * children fit in one page is read whole.
     */
    void read(DocVector parents, IntPredicate included, IntPredicate keepReading, Consumer<Page> consumer) {
        parents.ensureAttached("NESTED");
        int[] shardIds = new int[PAGE_SIZE];
        int[] segments = new int[PAGE_SIZE];
        int[] docs = new int[PAGE_SIZE];
        int[] positions = new int[PAGE_SIZE];
        int count = 0;
        try {
            for (int p = 0; p < parents.getPositionCount(); p++) {
                if (included.test(p) == false) {
                    continue;
                }
                int shardId = parents.shards().getInt(p);
                Shard shard = shards.get(shardId);
                int segment = parents.segments().getInt(p);
                int parent = parents.docs().getInt(p);
                if (shard.children() == null || parent == 0) {
                    continue;
                }
                BitSet children = childBits(shard, segment);
                if (children == null) {
                    continue;
                }
                int child = firstChild(shard, segment, children, parent);
                while (child < parent && keepReading.test(p)) {
                    shardIds[count] = shardId;
                    segments[count] = segment;
                    docs[count] = child;
                    positions[count] = p;
                    if (++count == PAGE_SIZE) {
                        emit(shardIds, segments, docs, positions, count, parents.mayContainDuplicates(), consumer);
                        count = 0;
                    }
                    child = children.nextSetBit(child + 1);
                }
            }
            if (count > 0) {
                emit(shardIds, segments, docs, positions, count, parents.mayContainDuplicates(), consumer);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void emit(
        int[] shardIds,
        int[] segments,
        int[] docs,
        int[] positions,
        int count,
        boolean mayContainDuplicates,
        Consumer<Page> consumer
    ) {
        context.checkForEarlyTermination();
        BlockFactory blockFactory = context.blockFactory();
        IntVector shardVector = null;
        IntVector segmentVector = null;
        IntVector docVector = null;
        IntVector positionVector = null;
        DocVector children = null;
        try {
            shardVector = blockFactory.newIntArrayVector(Arrays.copyOf(shardIds, count), count);
            segmentVector = blockFactory.newIntArrayVector(Arrays.copyOf(segments, count), count);
            docVector = blockFactory.newIntArrayVector(Arrays.copyOf(docs, count), count);
            positionVector = blockFactory.newIntArrayVector(Arrays.copyOf(positions, count), count);
            children = childDocs(shardVector, segmentVector, docVector, mayContainDuplicates);
            shardVector = segmentVector = docVector = null;
            Page input = new Page(children.asBlock(), positionVector.asBlock());
            children = null;
            positionVector = null;
            if (reader == null) {
                Page counted;
                try {
                    counted = input.projectBlocks(readProjection);
                } finally {
                    input.releaseBlocks();
                }
                accept(counted, consumer);
                return;
            }
            reader.addInput(input);
            for (Page out = reader.getOutput(); out != null; out = reader.getOutput()) {
                Page loaded;
                try {
                    loaded = out.projectBlocks(readProjection);
                } finally {
                    out.releaseBlocks();
                }
                accept(loaded, consumer);
            }
        } finally {
            Releasables.closeExpectNoException(shardVector, segmentVector, docVector, positionVector, children);
        }
    }

    /** The bitset of the child documents in {@code segment} of {@code shard}, or {@code null} when it has none. */
    @Nullable
    private static BitSet childBits(Shard shard, int segment) throws IOException {
        return shard.children().getBitSet(shard.reader().leaves().get(segment));
    }

    /** The first child document of the parent {@code parentDoc}, or a doc id at or after it when the parent has none. */
    private static int firstChild(Shard shard, int segment, BitSet children, int parentDoc) throws IOException {
        int first = shard.parents().getBitSet(shard.reader().leaves().get(segment)).prevSetBit(parentDoc - 1) + 1;
        return children.nextSetBit(first);
    }

    /**
     * The parent page holds the shards while its children are read. A parent repeated by a join or an expansion repeats
     * its children.
     */
    private static DocVector childDocs(IntVector shards, IntVector segments, IntVector docs, boolean mayContainDuplicates) {
        return new DocVector(
            AlwaysReferencedIndexedByShardId.INSTANCE,
            shards,
            segments,
            docs,
            DocVector.config().mayContainDuplicates(mayContainDuplicates)
        );
    }

    private static void accept(Page page, Consumer<Page> consumer) {
        try {
            consumer.accept(page);
        } finally {
            page.releaseBlocks();
        }
    }

    /**
     * A page of rows {@link Expansion#next} gives: row {@code i} of the page belongs to the parent at position
     * {@code positions[offset + i]}. {@code fields} holds a block of {@code count} rows for each child field and is owned
     * by the caller, as is {@code childDocs}, a block of the document each row reads (its child, or its parent when it has no
     * children) that is only there when the expansion was asked for it. {@code positions} is only valid until the next call to
     * {@link Expansion#next}, as is {@code children}, which {@link #isChild} reads.
     */
    record Rows(int[] positions, int[] children, int offset, int count, Block[] fields, @Nullable Block childDocs) {
        /** Whether row {@code row} of the page is a child, and not the row of nulls of a parent without children. */
        boolean isChild(int row) {
            return children[offset + row] >= 0;
        }
    }

    /**
     * Expands the parents of {@code parents} into at most {@code maxRows} rows per call, one row per child in parent order,
     * and one row of nulls for a parent without children. It keeps its place in the parents, so a parent with more
     * children than {@code maxRows} is read over several calls. Only one expansion is open at a time, and its buffers are
     * reused by the next one.
     */
    Expansion expand(DocVector parents, int maxRows) {
        return expand(parents, maxRows, false);
    }

    /** As above, and each {@link Rows} also gives the document each row reads when {@code appendChildDocs} is set. */
    Expansion expand(DocVector parents, int maxRows, boolean appendChildDocs) {
        parents.ensureAttached("NESTED");
        if (maxRows < 1) {
            throw new IllegalArgumentException("maxRows must be positive but was [" + maxRows + "]");
        }
        if (expanding) {
            throw new IllegalStateException("the previous expansion is still open");
        }
        if (readerBusy) {
            throw new IllegalStateException("the previous expansion was closed before the reader gave all its children");
        }
        if (buffers == null) {
            buffers = new Buffers();
        }
        expanding = true;
        return new Expansion(parents, maxRows, appendChildDocs, buffers);
    }

    /** The arrays an {@link Expansion} fills, which grow with the rows it takes and stay reserved on the breaker until this is closed. */
    private final class Buffers implements Releasable {
        private static final int ARRAYS = 5;

        private long reserved;
        /** Parent position of each row of the batch. */
        private int[] rowParents = new int[0];
        /** Index in {@link #docs} of the child each row of the batch holds, or -1 for the row of a parent without children. */
        private int[] rowChildren = new int[0];
        private int[] childShards = new int[0];
        private int[] childSegments = new int[0];
        private int[] docs = new int[0];

        int capacity() {
            return rowParents.length;
        }

        void grow(int rows) {
            long replacement = (long) ARRAYS * rows * Integer.BYTES;
            long replaced = (long) ARRAYS * capacity() * Integer.BYTES;
            context.breaker().addEstimateBytesAndMaybeBreak(replacement, BREAKER_LABEL);
            boolean grown = false;
            try {
                int[] grownParents = Arrays.copyOf(rowParents, rows);
                int[] grownChildren = Arrays.copyOf(rowChildren, rows);
                int[] grownShards = Arrays.copyOf(childShards, rows);
                int[] grownSegments = Arrays.copyOf(childSegments, rows);
                int[] grownDocs = Arrays.copyOf(docs, rows);
                rowParents = grownParents;
                rowChildren = grownChildren;
                childShards = grownShards;
                childSegments = grownSegments;
                docs = grownDocs;
                grown = true;
            } finally {
                if (grown) {
                    context.breaker().addWithoutBreaking(-replaced);
                    reserved += replacement - replaced;
                } else {
                    context.breaker().addWithoutBreaking(-replacement);
                }
            }
        }

        @Override
        public void close() {
            context.breaker().addWithoutBreaking(-reserved);
            reserved = 0;
        }
    }

    final class Expansion implements ChildRows {
        private DocVector parents;
        private final int maxRows;
        private final boolean appendChildDocs;
        private final Buffers buffers;
        private int[] rowParents;
        private int[] rowChildren;
        private int[] childShards;
        private int[] childSegments;
        private int[] docs;
        private int rows;
        private int children;
        private int nextRow;
        private int pendingChildren;
        private boolean closed;

        private int parent;
        private boolean entered;
        @Nullable
        private BitSet siblings;
        private int parentDoc;
        private int nextChild;
        private int shardId;
        private int segment;

        private Expansion(DocVector parents, int maxRows, boolean appendChildDocs, Buffers buffers) {
            this.parents = parents;
            this.maxRows = maxRows;
            this.appendChildDocs = appendChildDocs;
            this.buffers = buffers;
            useBuffers();
        }

        private void useBuffers() {
            this.rowParents = buffers.rowParents;
            this.rowChildren = buffers.rowChildren;
            this.childShards = buffers.childShards;
            this.childSegments = buffers.childSegments;
            this.docs = buffers.docs;
        }

        @Override
        public boolean hasNext() {
            return closed == false && (nextRow < rows || parent < parents.getPositionCount());
        }

        /**
         * The next rows, at most {@code maxRows} of them, fewer when the reader splits the children it loaded into several pages.
         */
        @Override
        public Rows next() {
            context.checkForEarlyTermination();
            if (nextRow == rows) {
                fill();
            }
            int start = nextRow;
            if (reader == null) {
                nextRow = rows;
                return rows(start, rows, new Block[0]);
            }
            if (pendingChildren == 0) {
                nextRow = rows;
                return rows(start, rows, nulls(rows - start));
            }
            Page loaded = loadNext();
            try {
                int available = loaded.getPositionCount();
                int end = start;
                for (int taken = 0; end < rows && (rowChildren[end] < 0 || taken < available); end++) {
                    if (rowChildren[end] >= 0) {
                        taken++;
                    }
                }
                pendingChildren -= available;
                nextRow = end;
                Block[] fields = fields(loaded, start, end);
                loaded = null;
                return rows(start, end, fields);
            } finally {
                if (loaded != null) {
                    loaded.releaseBlocks();
                }
            }
        }

        private Rows rows(int start, int end, Block[] fields) {
            Block docs = null;
            boolean built = false;
            try {
                if (appendChildDocs) {
                    docs = childDocBlock(start, end);
                }
                built = true;
            } finally {
                if (built == false) {
                    Releasables.closeExpectNoException(fields);
                }
            }
            return new Rows(rowParents, rowChildren, start, end - start, fields, docs);
        }

        /** The document each row of {@code start} to {@code end} reads: its child, or the parent when it has none. */
        private Block childDocBlock(int start, int end) {
            int count = end - start;
            int[] shardIds = new int[count];
            int[] segmentIds = new int[count];
            int[] docIds = new int[count];
            for (int i = 0; i < count; i++) {
                int row = start + i;
                int child = rowChildren[row];
                if (child >= 0) {
                    shardIds[i] = childShards[child];
                    segmentIds[i] = childSegments[child];
                    docIds[i] = docs[child];
                } else {
                    int parentPosition = rowParents[row];
                    shardIds[i] = parents.shards().getInt(parentPosition);
                    segmentIds[i] = parents.segments().getInt(parentPosition);
                    docIds[i] = parents.docs().getInt(parentPosition);
                }
            }
            BlockFactory blockFactory = context.blockFactory();
            IntVector shardVector = null;
            IntVector segmentVector = null;
            IntVector docVector = null;
            try {
                shardVector = blockFactory.newIntArrayVector(shardIds, count);
                segmentVector = blockFactory.newIntArrayVector(segmentIds, count);
                docVector = blockFactory.newIntArrayVector(docIds, count);
                Block block = childDocs(shardVector, segmentVector, docVector, true).asBlock();
                shardVector = segmentVector = docVector = null;
                return block;
            } finally {
                Releasables.closeExpectNoException(shardVector, segmentVector, docVector);
            }
        }

        private Block[] nulls(int count) {
            Block[] nulls = new Block[types.length];
            try {
                for (int f = 0; f < nulls.length; f++) {
                    nulls[f] = context.blockFactory().newConstantNullBlock(count);
                }
                Block[] result = nulls;
                nulls = null;
                return result;
            } finally {
                if (nulls != null) {
                    Releasables.closeExpectNoException(nulls);
                }
            }
        }

        /** The fields of rows {@code start} to {@code end}, which take their children from {@code loaded} in order. */
        private Block[] fields(Page loaded, int start, int end) {
            int count = end - start;
            if (count == loaded.getPositionCount()) {
                Block[] blocks = new Block[types.length];
                for (int f = 0; f < blocks.length; f++) {
                    blocks[f] = loaded.getBlock(f);
                    blocks[f].incRef();
                }
                loaded.releaseBlocks();
                return blocks;
            }
            Block.Builder[] builders = new Block.Builder[types.length];
            Block[] blocks = new Block[types.length];
            try {
                for (int f = 0; f < builders.length; f++) {
                    builders[f] = types[f].newBlockBuilder(count, context.blockFactory());
                }
                int from = 0;
                for (int row = start; row < end;) {
                    if (rowChildren[row] < 0) {
                        for (Block.Builder builder : builders) {
                            builder.appendNull();
                        }
                        row++;
                        continue;
                    }
                    int run = row;
                    while (row < end && rowChildren[row] >= 0) {
                        row++;
                    }
                    for (int f = 0; f < builders.length; f++) {
                        builders[f].copyFrom(loaded.getBlock(f), from, from + row - run);
                    }
                    from += row - run;
                }
                for (int f = 0; f < blocks.length; f++) {
                    blocks[f] = builders[f].build();
                }
                loaded.releaseBlocks();
                Block[] result = blocks;
                blocks = null;
                return result;
            } finally {
                Releasables.closeExpectNoException(builders);
                if (blocks != null) {
                    Releasables.closeExpectNoException(blocks);
                }
            }
        }

        private Page loadNext() {
            Page out = reader.getOutput();
            if (out == null) {
                throw new IllegalStateException("the reader gave fewer children than were asked for");
            }
            try {
                return out.projectBlocks(fieldsProjection);
            } finally {
                out.releaseBlocks();
            }
        }

        /**
         * Takes the rows of the next {@code maxRows} children and parents without children, and hands the children to the reader.
         * A parent is split across batches only when it has more than {@code maxRows} children. It then starts a batch of its own, and
         * the batch holding its last children ends with it, so it never shares a batch with another parent.
         */
        private void fill() {
            boolean resumed = entered;
            int parentStartRows = 0;
            int parentStartChildren = 0;
            rows = 0;
            children = 0;
            nextRow = 0;
            try {
                while (rows < maxRows && parent < parents.getPositionCount()) {
                    if (rows > 0 && rows % CANCELLATION_CHECK_ROWS == 0) {
                        context.checkForEarlyTermination();
                    }
                    if (entered == false) {
                        if (resumed) {
                            break;
                        }
                        enter();
                        parentStartRows = rows;
                        parentStartChildren = children;
                    }
                    if (rows == rowParents.length) {
                        buffers.grow(Math.min(maxRows, Math.max(MIN_BUFFER_ROWS, rows * 2)));
                        useBuffers();
                    }
                    rowParents[rows] = parent;
                    if (siblings == null) {
                        rowChildren[rows++] = -1;
                        parent++;
                        entered = false;
                        continue;
                    }
                    rowChildren[rows++] = children;
                    childShards[children] = shardId;
                    childSegments[children] = segment;
                    docs[children++] = nextChild;
                    nextChild = siblings.nextSetBit(nextChild + 1);
                    if (nextChild >= parentDoc) {
                        parent++;
                        entered = false;
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            if (entered && parentStartRows > 0) {
                rows = parentStartRows;
                children = parentStartChildren;
                entered = false;
            }
            pendingChildren = children;
            if (reader != null && children > 0) {
                feed();
            }
        }

        /** Finds the first child of the parent at {@link #parent}, if it has one. */
        private void enter() throws IOException {
            entered = true;
            siblings = null;
            shardId = parents.shards().getInt(parent);
            segment = parents.segments().getInt(parent);
            parentDoc = parents.docs().getInt(parent);
            Shard shard = shards.get(shardId);
            if (shard.children() == null || parentDoc == 0) {
                return;
            }
            BitSet bits = childBits(shard, segment);
            if (bits == null) {
                return;
            }
            int child = firstChild(shard, segment, bits, parentDoc);
            if (child < parentDoc) {
                siblings = bits;
                nextChild = child;
            }
        }

        private void feed() {
            BlockFactory blockFactory = context.blockFactory();
            IntVector shardVector = null;
            IntVector segmentVector = null;
            IntVector docVector = null;
            DocVector childDocs = null;
            try {
                shardVector = sameOrArray(childShards);
                segmentVector = sameOrArray(childSegments);
                docVector = blockFactory.newIntArrayVector(Arrays.copyOf(docs, children), children);
                childDocs = childDocs(shardVector, segmentVector, docVector, parents.mayContainDuplicates());
                shardVector = segmentVector = docVector = null;
                Page input = new Page(childDocs.asBlock());
                childDocs = null;
                reader.addInput(input);
            } finally {
                Releasables.closeExpectNoException(shardVector, segmentVector, docVector, childDocs);
            }
        }

        /**
         * The first {@link #children} of {@code values}, as a constant vector when they are all the same. The reader only
         * splits the children it loads into pages of bounded bytes when their shards and segments are constant and their
         * docs do not decrease.
         */
        private IntVector sameOrArray(int[] values) {
            for (int i = 1; i < children; i++) {
                if (values[i] != values[0]) {
                    return context.blockFactory().newIntArrayVector(Arrays.copyOf(values, children), children);
                }
            }
            return context.blockFactory().newConstantIntVector(values[0], children);
        }

        @Override
        public void close() {
            if (closed == false) {
                closed = true;
                expanding = false;
                parents = null;
                readerBusy = reader != null && pendingChildren > 0;
            }
        }
    }

    @Override
    public void close() {
        Releasables.close(buffers, reader);
    }
}
