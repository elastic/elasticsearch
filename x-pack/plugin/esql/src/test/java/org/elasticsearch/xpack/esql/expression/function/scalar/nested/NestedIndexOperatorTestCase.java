/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.store.Directory;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromList;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.NoOpReleasable;
import org.elasticsearch.compute.test.OperatorTestCase;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.junit.After;
import org.junit.Before;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.hasSize;

/**
 * Runs an operator that reads nested children over a real index, so the circuit breaker and random allocation failures
 * reach the child reads through {@link NestedChildren}, including the text field that loads from the parent's source.
 * Parent {@code i} has {@code i % 4} children, child {@code j} with price {@code 10 * i + j}, note {@code "n<j>"}, the
 * {@link #tags} of {@code (i + j) % 3} values and, unless {@code (i + j) % 3 == 0}, score {@code 10 * i + j}. With
 * {@link #childrenHaveParts}, a child also has nested objects of its own.
 * Parents are in one segment of one shard, unless a subclass overrides {@link #parentsPerSegment} or {@link #shardCount}.
 */
public abstract class NestedIndexOperatorTestCase extends OperatorTestCase {
    protected static final int PARENTS = 1_000;
    private static final long SHARD_PRICE_OFFSET = 1_000_000L;
    private static final String MAPPING = """
        {
          "_doc": {
            "properties": {
              "items": {
                "type": "nested",
                "properties": {
                  "price": { "type": "long" },
                  "score": { "type": "long" },
                  "note": { "type": "text" },
                  "tags": { "type": "keyword" },
                  "parts": {
                    "type": "nested",
                    "properties": {
                      "n": { "type": "long" }
                    }
                  }
                }
              }
            }
          }
        }
        """;

    private final List<Directory> directories = new ArrayList<>();
    private final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
    private MapperService mapperService;
    private final List<DirectoryReader> readers = new ArrayList<>();
    protected EsPhysicalOperationProviders.DefaultShardContext shard;
    private final List<EsPhysicalOperationProviders.DefaultShardContext> shardContexts = new ArrayList<>();
    /** The doc id of each parent in its segment of its shard, which follows its children. */
    private final int[] parentDocs = new int[PARENTS];
    private final int[] parentSegments = new int[PARENTS];
    private final Map<DocKey, Integer> parentOfDoc = new HashMap<>();

    /** How many parents each segment holds. */
    protected int parentsPerSegment() {
        return PARENTS;
    }

    /**
     * How many shards the parents are spread over, parent {@code i} in shard {@code i % shardCount()}. Every shard has its own
     * reader over an index of every parent. A shard gives the parents of the other shards {@code (i + 1) % 4} children, so its
     * doc ids differ from theirs, and raises its prices by {@link #SHARD_PRICE_OFFSET} for each shard before it. A lookup or a
     * read in the wrong shard gives the wrong children or the wrong price.
     */
    protected int shardCount() {
        return 1;
    }

    /**
     * Whether child {@code j} of each parent has {@code j} nested objects of its own under {@code parts}. They are documents
     * before the child's, so {@link #childDoc} doesn't hold.
     */
    protected boolean childrenHaveParts() {
        return false;
    }

    /** The price of child {@code child} of {@code parent}, which depends on the shard of the parent. */
    protected final long price(int parent, int child) {
        return 10L * parent + child + (long) (parent % shardCount()) * SHARD_PRICE_OFFSET;
    }

    @Before
    public void buildIndex() throws IOException {
        mapperService = mapperHelper.createMapperService(MAPPING);
        for (int s = 0; s < shardCount(); s++) {
            Directory directory = newDirectory();
            directories.add(directory);
            int segments = writeShard(directory, s);
            DirectoryReader reader = ElasticsearchDirectoryReader.wrap(
                DirectoryReader.open(directory),
                new ShardId(mapperService.index(), s)
            );
            readers.add(reader);
            assertThat(reader.leaves(), hasSize(segments));
            SearchExecutionContext context = mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader, false));
            shardContexts.add(new EsPhysicalOperationProviders.DefaultShardContext(s, new NoOpReleasable(), context, AliasFilter.EMPTY));
        }
        shard = shardContexts.getFirst();
    }

    /** Writes every parent to {@code directory}, as it is in {@code shardId}, and returns the number of segments. */
    private int writeShard(Directory directory, int shardId) throws IOException {
        IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE)
            .setMaxBufferedDocs(IndexWriterConfig.DISABLE_AUTO_FLUSH)
            .setRAMBufferSizeMB(256);
        int doc = 0;
        int segment = 0;
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            for (int i = 0; i < PARENTS; i++) {
                int parent = i;
                ParsedDocument parsed = mapperService.documentMapper().parse(mapperHelper.source(b -> {
                    b.startArray("items");
                    int children = parent % shardCount() == shardId ? parent % 4 : (parent + 1) % 4;
                    for (int j = 0; j < children; j++) {
                        b.startObject();
                        b.field("price", 10L * parent + j + (long) shardId * SHARD_PRICE_OFFSET).field("note", "n" + j);
                        if (score(parent, j) != null) {
                            b.field("score", score(parent, j));
                        }
                        List<String> tags = tags(parent, j);
                        if (tags.isEmpty() == false) {
                            b.field("tags", tags);
                        }
                        if (childrenHaveParts()) {
                            b.startArray("parts");
                            for (int n = 0; n < j; n++) {
                                b.startObject().field("n", n).endObject();
                            }
                            b.endArray();
                        }
                        b.endObject();
                    }
                    b.endArray();
                }));
                writer.addDocuments(parsed.docs());
                doc += parsed.docs().size();
                if (i % shardCount() == shardId) {
                    parentDocs[i] = doc - 1;
                    parentSegments[i] = segment;
                    parentOfDoc.put(new DocKey(shardId, segment, doc - 1), i);
                }
                if ((i + 1) % parentsPerSegment() == 0 && i + 1 < PARENTS) {
                    writer.flush();
                    segment++;
                    doc = 0;
                }
            }
        }
        return segment + 1;
    }

    protected final IndexedByShardId<EsPhysicalOperationProviders.DefaultShardContext> shards() {
        return shardContexts.size() == 1 ? new IndexedByShardIdFromSingleton<>(shard) : new IndexedByShardIdFromList<>(shardContexts);
    }

    private record DocKey(int shard, int segment, int doc) {}

    @After
    public void closeIndex() throws IOException {
        List<Closeable> closeables = new ArrayList<>(readers);
        closeables.add(mapperService);
        closeables.addAll(directories);
        IOUtils.close(closeables);
    }

    @Override
    protected int largeInputSize() {
        return PARENTS;
    }

    /** The first {@code size} parents, in doc order, in pages of random size. */
    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        List<Page> pages = new ArrayList<>();
        int parents = Math.min(size, PARENTS);
        for (int start = 0; start < parents;) {
            int count = Math.min(between(1, 200), parents - start);
            pages.add(parents(blockFactory, start, count));
            start += count;
        }
        return new CannedSourceOperator(pages.iterator());
    }

    /** One page of the {@code count} parents from {@code start}, in doc order. */
    protected final Page parents(BlockFactory blockFactory, int start, int count) {
        try (DocBlock.Builder builder = DocBlock.newBlockBuilder(blockFactory, count)) {
            for (int i = start; i < start + count; i++) {
                appendParent(builder, i);
            }
            return new Page(builder.build());
        }
    }

    /** The score of child {@code j} of parent {@code i}, or {@code null} where the child has none. */
    protected static Long score(int parent, int child) {
        return (parent + child) % 3 == 0 ? null : 10L * parent + child;
    }

    /** The tags of child {@code j} of parent {@code i}: {@code (i + j) % 3} of them, in the order doc values keep. */
    protected static List<String> tags(int parent, int child) {
        return IntStream.range(0, (parent + child) % 3).mapToObj(t -> "t" + t).toList();
    }

    /** One page of the parents at {@code indexes}, in that order, which may repeat a parent. */
    protected final Page parentsAt(BlockFactory blockFactory, int... indexes) {
        try (DocBlock.Builder builder = DocBlock.newBlockBuilder(blockFactory, indexes.length)) {
            for (int i : indexes) {
                appendParent(builder, i);
            }
            return new Page(builder.build(DocVector.config().mayContainDuplicates(true)));
        }
    }

    /** The shard, segment and doc id of child {@code child} of {@code parent}, which precede the parent in its segment. */
    protected final int[] childDoc(int parent, int child) {
        assert childrenHaveParts() == false : "the nested objects of the children come before them";
        return new int[] { parent % shardCount(), parentSegments[parent], parentDocs[parent] - parent % 4 + child };
    }

    /** The shard, segment and doc id of {@code parent}. */
    protected final int[] parentDoc(int parent) {
        return new int[] { parent % shardCount(), parentSegments[parent], parentDocs[parent] };
    }

    private void appendParent(DocBlock.Builder builder, int parent) {
        builder.appendShard(parent % shardCount()).appendSegment(parentSegments[parent]).appendDoc(parentDocs[parent]);
    }

    /** The parent at each position of {@code page}, whose block 0 holds the parents' doc ids. */
    protected final int parent(Page page, int position) {
        DocVector docs = page.<DocBlock>getBlock(0).asVector();
        return parentOfDoc.get(new DocKey(docs.shards().getInt(position), docs.segments().getInt(position), docs.docs().getInt(position)));
    }
}
