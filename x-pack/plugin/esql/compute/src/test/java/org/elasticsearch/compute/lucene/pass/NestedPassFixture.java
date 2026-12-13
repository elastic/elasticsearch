/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KeywordField;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.store.Directory;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.test.ESTestCase;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * A block-join index in the layout Elasticsearch gives nested documents: the children of a document come before it, a nested
 * object inside a child comes before that child, and every doc of a block carries the block's id, which is what a delete by id
 * removes the whole block with. Root docs have {@code root=1}. Child docs have a {@code path} of {@code items}, and the docs
 * nested in them {@code items.sub}. Both levels have a {@code tag}, and values {@code x} and {@code y} that can be missing or
 * multivalued. The model is what a brute-force check compares a stage with.
 */
final class NestedPassFixture implements Closeable {
    static final long THRESHOLD = 20;

    /** A nested doc: a tag, the values of {@code x} and {@code y}, and the docs nested in it. */
    record Child(String tag, long[] x, long[] y, List<Child> subs) {
        Child(String tag, long[] x, long[] y) {
            this(tag, x, y, List.of());
        }

        /** {@code x * y > THRESHOLD}, or {@code null} where either has no value or more than one. */
        Boolean expensiveState() {
            return x.length == 1 && y.length == 1 ? x[0] * y[0] > THRESHOLD : null;
        }

        boolean expensive() {
            return Boolean.TRUE.equals(expensiveState());
        }

        boolean tagged(String value) {
            return tag.equals(value);
        }
    }

    /** A root doc with its children; a deleted one is removed from the index with all of them. */
    record Block(int id, List<Child> children, boolean deleted) {}

    final List<Block> blocks;
    final Directory directory;
    final DirectoryReader reader;
    final IndexSearcher searcher;
    final BitSetProducer roots = new QueryBitSetProducer(new TermQuery(new Term("root", "1")));
    /** The global doc id of each block's root doc, or {@code -1} for a block whose segment was dropped because every doc was deleted. */
    final int[] rootDocs;

    NestedPassFixture(List<Block> blocks, int docsPerSegment) throws IOException {
        this.blocks = blocks;
        rootDocs = new int[blocks.size()];
        Arrays.fill(rootDocs, -1);
        directory = ESTestCase.newDirectory();
        try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
            int inSegment = 0;
            for (Block block : blocks) {
                List<Document> documents = new ArrayList<>();
                for (Child child : block.children()) {
                    for (Child sub : child.subs()) {
                        documents.add(document(block.id(), "items.sub", sub));
                    }
                    documents.add(document(block.id(), "items", child));
                }
                Document root = new Document();
                root.add(new StringField("block", Integer.toString(block.id()), Field.Store.NO));
                root.add(new StringField("root", "1", Field.Store.NO));
                root.add(new LongField("pid", block.id(), Field.Store.NO));
                root.add(new KeywordField("parity", block.id() % 2 == 0 ? "even" : "odd", Field.Store.NO));
                documents.add(root);
                writer.addDocuments(documents);
                inSegment += documents.size();
                if (inSegment >= docsPerSegment) {
                    writer.commit();
                    inSegment = 0;
                }
            }
            for (Block block : blocks) {
                if (block.deleted()) {
                    writer.deleteDocuments(new Term("block", Integer.toString(block.id())));
                }
            }
            writer.commit();
        }
        reader = DirectoryReader.open(directory);
        searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);
        for (LeafReaderContext leaf : reader.leaves()) {
            SortedNumericDocValues pids = leaf.reader().getSortedNumericDocValues("pid");
            for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
                if (pids.advanceExact(doc)) {
                    rootDocs[(int) pids.nextValue()] = leaf.docBase + doc;
                }
            }
        }
    }

    private static Document document(int block, String path, Child child) {
        Document document = new Document();
        document.add(new StringField("block", Integer.toString(block), Field.Store.NO));
        document.add(new StringField("path", path, Field.Store.NO));
        document.add(new KeywordField("tag", child.tag(), Field.Store.NO));
        for (long x : child.x()) {
            document.add(new LongField("x", x, Field.Store.NO));
        }
        for (long y : child.y()) {
            document.add(new LongField("y", y, Field.Store.NO));
        }
        return document;
    }

    static NestedPassFixture random(int blocks, int maxChildren, int docsPerSegment) throws IOException {
        List<Block> all = new ArrayList<>();
        for (int id = 0; id < blocks; id++) {
            int children = ESTestCase.randomInt(4) == 0 ? 0 : ESTestCase.randomIntBetween(0, maxChildren);
            List<Child> list = new ArrayList<>();
            for (int c = 0; c < children; c++) {
                List<Child> subs = new ArrayList<>();
                for (int s = ESTestCase.randomInt(2); s > 0; s--) {
                    subs.add(randomChild(List.of()));
                }
                list.add(randomChild(subs));
            }
            all.add(new Block(id, list, ESTestCase.randomInt(9) == 0));
        }
        return new NestedPassFixture(all, docsPerSegment);
    }

    private static Child randomChild(List<Child> subs) {
        return new Child(ESTestCase.randomBoolean() ? "a" : "b", values(), values(), subs);
    }

    private static long[] values() {
        int count = switch (ESTestCase.randomInt(9)) {
            case 0 -> 0;
            case 1 -> 2;
            default -> 1;
        };
        long[] values = new long[count];
        for (int i = 0; i < count; i++) {
            values[i] = ESTestCase.randomIntBetween(1, 12);
        }
        return values;
    }

    /**
     * The global doc ids of the root docs of live blocks whose children at {@code path} are all definitely false under {@code state},
     * where {@code null} is unknown: the parents {@code NOT NESTED_ANY} keeps.
     */
    TreeSet<Integer> expectedAllFalse(String path, Function<Child, Boolean> state) {
        TreeSet<Integer> docs = new TreeSet<>();
        for (Block block : blocks) {
            if (block.deleted() == false && at(block, path).stream().allMatch(child -> Boolean.FALSE.equals(state.apply(child)))) {
                docs.add(rootDocs[block.id()]);
            }
        }
        return docs;
    }

    BitSetProducer children(String path) {
        return new QueryBitSetProducer(new TermQuery(new Term("path", path)));
    }

    /** The children of {@code block} at {@code path}, which is {@code items} or {@code items.sub}. */
    static List<Child> at(Block block, String path) {
        if (path.equals("items")) {
            return block.children();
        }
        List<Child> subs = new ArrayList<>();
        block.children().forEach(child -> subs.addAll(child.subs()));
        return subs;
    }

    /** The global doc ids of the root docs of live blocks that have a child at {@code path} for which {@code matches} is true. */
    TreeSet<Integer> expected(String path, Predicate<Child> matches, boolean negated) {
        TreeSet<Integer> docs = new TreeSet<>();
        for (Block block : blocks) {
            if (block.deleted()) {
                continue;
            }
            boolean any = at(block, path).stream().anyMatch(matches);
            if (any != negated) {
                docs.add(rootDocs[block.id()]);
            }
        }
        return docs;
    }

    boolean isRoot(LeafReaderContext leaf, int doc) throws IOException {
        return roots.getBitSet(leaf).get(doc);
    }

    NativeStage tag(String value) throws IOException {
        return tag(searcher, value);
    }

    static NativeStage tag(IndexSearcher searcher, String value) throws IOException {
        return PassOperators.nativeStage(searcher, new TermQuery(new Term("tag", value)));
    }

    static Query rootQuery() {
        return new TermQuery(new Term("root", "1"));
    }

    NativeStage evenRoots() throws IOException {
        return PassOperators.nativeStage(searcher, new TermQuery(new Term("parity", "even")));
    }

    NativeStage rootsOnly() throws IOException {
        return PassOperators.nativeStage(searcher, rootQuery());
    }

    /** The id of the block whose root doc is the global doc id {@code rootDoc}. */
    int blockOf(int rootDoc) {
        for (int id = 0; id < rootDocs.length; id++) {
            if (rootDocs[id] == rootDoc) {
                return id;
            }
        }
        throw new AssertionError("no block has root doc [" + rootDoc + "]");
    }

    /** The id of the block that the child doc at the global doc id {@code doc} belongs to: the block of the next root doc. */
    int blockOfChild(int doc) {
        int best = -1;
        for (int id = 0; id < rootDocs.length; id++) {
            if (rootDocs[id] >= doc && (best < 0 || rootDocs[id] < rootDocs[best])) {
                best = id;
            }
        }
        return best;
    }

    int segments() {
        return reader.leaves().size();
    }

    @Override
    public void close() throws IOException {
        reader.close();
        directory.close();
    }

    /** Loads a long column from doc values, with a null where there is no value or more than one, and records the docs it was asked for. */
    static final class Columns implements DocColumns {
        private final BlockFactory factory;
        final List<Integer> loaded = new ArrayList<>();
        int closed;

        Columns(BlockFactory factory) {
            this.factory = factory;
        }

        @Override
        public org.elasticsearch.compute.data.Block load(String field, LeafReaderContext leaf, int[] docs) throws IOException {
            SortedNumericDocValues values = leaf.reader().getSortedNumericDocValues(field);
            try (LongBlock.Builder builder = factory.newLongBlockBuilder(docs.length)) {
                for (int doc : docs) {
                    if (field.equals("x")) {
                        loaded.add(leaf.docBase + doc);
                    }
                    if (values != null && values.advanceExact(doc) && values.docValueCount() == 1) {
                        builder.appendLong(values.nextValue());
                    } else {
                        builder.appendNull();
                    }
                }
                return builder.build();
            }
        }

        @Override
        public void close() {
            closed++;
        }
    }

    /** {@code x * y > THRESHOLD} as an expression stage over the child columns. */
    static ExpressionStage expensive(BlockFactory factory) {
        return new ExpressionStage(new SourcePassFixture.ProductGreaterThan(factory, THRESHOLD), List.of("x", "y"));
    }

    static ExpressionStage expensiveKeepingUnknown(BlockFactory factory) {
        return ExpressionStage.keepingUnknown(new SourcePassFixture.ProductGreaterThan(factory, THRESHOLD), List.of("x", "y"));
    }

    static PassStage both(BlockFactory factory, NativeStage tag) {
        return new AndStage(tag, expensive(factory));
    }
}
