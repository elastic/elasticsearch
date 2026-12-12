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
     * that does not map {@code path} as nested gives its parents no children, and one that does not map a field gives nulls
     * for it. Each shard is only looked at once a page of its parents is read: a driver may get the factory after the
     * shards of other drivers are released. The children load with the same {@code settings} as their parents. A shard that
     * holds a field as a key of a {@code flattened} field converts its keyword values to the field's type with the field's
     * {@code keyCasts} entry, and gives nulls without one.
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
    /** Block 0 of each page the reader gives is the child documents and the child fields follow it. */
    private final int[] fieldsProjection;
    /** Block 0 of each page {@link #read} loads is the parent positions, the child fields follow it, and the child documents end it. */
    private final int[] readProjection;
    private final NestedExpander expander;
    private final DocCursor cursor = new DocCursor();

    private NestedChildren(
        DriverContext context,
        IndexedByShardId<Shard> shards,
        @Nullable ValuesSourceReaderOperator reader,
        ElementType[] types
    ) {
        this.context = context;
        this.shards = shards;
        this.reader = reader;
        this.expander = new NestedExpander(context, BREAKER_LABEL, types, DocCursor.HANDLE_INTS);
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
     * The children of the parents in the {@link DocBlock} at {@code docChannel} of each page, as a {@link NestedChildSource}
     * whose expansions repeat the page itself. Closing it closes this.
     */
    NestedChildSource at(int docChannel) {
        return new PageSource(docChannel);
    }

    private final class PageSource implements NestedChildSource {
        private final int docChannel;

        private PageSource(int docChannel) {
            this.docChannel = docChannel;
        }

        @Override
        public NestedExpansion expand(Page page, int maxRows) {
            DocVector parents = ((DocBlock) page.getBlock(docChannel)).asVector();
            parents.ensureAttached("NESTED");
            return expander.expand(parents.getPositionCount(), maxRows, () -> cursor.open(parents));
        }

        @Override
        public Page repeated(Page page) {
            return page;
        }

        @Override
        public void close() {
            NestedChildren.this.close();
        }
    }

    /**
     * Finds the child documents of each parent and loads their fields with the reader. It records the shard, the segment and the
     * doc of each child it takes.
     */
    private final class DocCursor implements NestedChildCursor {
        private static final int HANDLE_INTS = 3;

        @Nullable
        private DocVector parents;
        /** Children handed to the reader that it has not given back yet. */
        private int pendingChildren;

        @Nullable
        private BitSet siblings;
        private int parentDoc;
        private int nextChild;
        private int shardId;
        private int segment;

        /**
         * Opens the cursor on {@code parents}. Refuses once an expansion was closed before the reader gave all the children it was
         * handed, as they are still in the reader.
         */
        NestedChildCursor open(DocVector parents) {
            if (pendingChildren > 0) {
                throw new IllegalStateException("the previous expansion was closed before the reader gave all its children");
            }
            this.parents = parents;
            return this;
        }

        @Override
        public boolean enter(int position) {
            siblings = null;
            shardId = parents.shards().getInt(position);
            segment = parents.segments().getInt(position);
            parentDoc = parents.docs().getInt(position);
            Shard shard = shards.get(shardId);
            if (shard.children() == null || parentDoc == 0) {
                return false;
            }
            try {
                BitSet bits = childBits(shard, segment);
                if (bits == null) {
                    return false;
                }
                int child = firstChild(shard, segment, bits, parentDoc);
                if (child < parentDoc) {
                    siblings = bits;
                    nextChild = child;
                    return true;
                }
                return false;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public boolean take(int ordinal, int[][] handles) {
            handles[0][ordinal] = shardId;
            handles[1][ordinal] = segment;
            handles[2][ordinal] = nextChild;
            nextChild = siblings.nextSetBit(nextChild + 1);
            return nextChild < parentDoc;
        }

        /**
         * Hands the children to the reader.
         */
        @Override
        public void load(int children, int[][] handles) {
            pendingChildren = children;
            BlockFactory blockFactory = context.blockFactory();
            IntVector shardVector = null;
            IntVector segmentVector = null;
            IntVector docVector = null;
            DocVector childDocs = null;
            try {
                shardVector = sameOrArray(handles[0], children);
                segmentVector = sameOrArray(handles[1], children);
                docVector = blockFactory.newIntArrayVector(Arrays.copyOf(handles[2], children), children);
                childDocs = childDocs(shardVector, segmentVector, docVector, parents.mayContainDuplicates());
                shardVector = segmentVector = docVector = null;
                Page input = new Page(childDocs.asBlock());
                childDocs = null;
                reader.addInput(input);
            } finally {
                Releasables.closeExpectNoException(shardVector, segmentVector, docVector, childDocs);
            }
        }

        @Override
        public Block[] loaded() {
            Page out = reader.getOutput();
            if (out == null) {
                throw new IllegalStateException("the reader gave fewer children than were asked for");
            }
            Page loaded;
            try {
                loaded = out.projectBlocks(fieldsProjection);
            } finally {
                out.releaseBlocks();
            }
            pendingChildren -= loaded.getPositionCount();
            Block[] blocks = new Block[loaded.getBlockCount()];
            for (int f = 0; f < blocks.length; f++) {
                blocks[f] = loaded.getBlock(f);
            }
            return blocks;
        }

        /**
         * Releases nothing: children handed to the reader and not given back stay in the reader, which this source closes, and the
         * next {@link #open} refuses while they are there.
         */
        @Override
        public void expansionClosed() {}

        /**
         * The first {@code children} of {@code values}, as a constant vector when they are all the same. The reader only
         * splits the children it loads into pages of bounded bytes when their shards and segments are constant and their
         * docs do not decrease.
         */
        private IntVector sameOrArray(int[] values, int children) {
            for (int i = 1; i < children; i++) {
                if (values[i] != values[0]) {
                    return context.blockFactory().newIntArrayVector(Arrays.copyOf(values, children), children);
                }
            }
            return context.blockFactory().newConstantIntVector(values[0], children);
        }
    }

    @Override
    public void close() {
        Releasables.close(expander, reader);
    }
}
