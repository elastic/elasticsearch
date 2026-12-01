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
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.NoOpReleasable;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * PROTOTYPE (map type). The shard-level gather of struct fields, for both kinds of {@code map}, on the edges: a document without the
 * map, an empty map, a struct without the field, a null value and a multivalued value. Each parent gets one position: the field's
 * values across its structs, or null when there are none. Blocks are accounted to a real breaker that must end at zero.
 */
public class NestedGatherTests extends ESTestCase {
    /** Fields of the map {@code path} of each parent, as {@link #gather} reads them. */
    private record Gathered(List<List<Object>> columns, List<String> warnings) {
        Object get(int field, int parent) {
            return columns.get(field).get(parent);
        }
    }

    public void testNested() throws IOException {
        String mapping = """
            { "_doc": { "properties": { "items": { "type": "nested", "properties": {
              "sku": { "type": "keyword" }, "qty": { "type": "long" } } } } } }
            """;
        List<CheckedConsumer<XContentBuilder, IOException>> docs = List.of(
            // two structs, one with a multivalued qty
            b -> b.startArray("items")
                .startObject()
                .field("sku", "a")
                .field("qty", 1)
                .endObject()
                .startObject()
                .field("sku", "b")
                .array("qty", 2, 3)
                .endObject()
                .endArray(),
            // an empty list of structs
            b -> b.startArray("items").endArray(),
            // no map at all
            b -> b.field("other", "x"),
            // a null value, and a struct without the field
            b -> b.startArray("items")
                .startObject()
                .nullField("sku")
                .field("qty", 4)
                .endObject()
                .startObject()
                .field("sku", "c")
                .endObject()
                .endArray(),
            // one empty struct
            b -> b.startArray("items").startObject().endObject().endArray()
        );
        Gathered gathered = gather(mapping, docs, "items", List.of("sku", "qty"), List.of(DataType.KEYWORD, DataType.LONG));
        assertThat(strings(gathered.get(0, 0)), containsInAnyOrder("a", "b"));
        assertThat(gathered.get(1, 0), equalTo(List.of(1L, 2L, 3L)));
        for (int parent : new int[] { 1, 2, 4 }) {
            assertThat("parent " + parent, gathered.get(0, parent), nullValue());
            assertThat("parent " + parent, gathered.get(1, parent), nullValue());
        }
        assertThat(strings(gathered.get(0, 3)), containsInAnyOrder("c"));
        assertThat(gathered.get(1, 3), equalTo(4L));
    }

    public void testFlattened() throws IOException {
        String mapping = """
            { "_doc": { "properties": { "attrs": { "type": "flattened" } } } }
            """;
        List<CheckedConsumer<XContentBuilder, IOException>> docs = List.of(
            b -> b.startObject("attrs").field("host", "a").field("env", "prod").endObject(),
            // an empty object
            b -> b.startObject("attrs").endObject(),
            // no map at all
            b -> b.field("other", "x"),
            // a multivalued value, a null value, and a real key named _key, which the struct field _key does not read
            b -> b.startObject("attrs").array("size", "m", "l").nullField("gone").field("_key", "k").endObject()
        );
        Gathered gathered = gather(
            mapping,
            docs,
            "attrs",
            List.of(NestedScopeField.KEY, NestedScopeField.VALUE_FIELD),
            List.of(DataType.KEYWORD, DataType.KEYWORD)
        );
        assertThat(strings(gathered.get(0, 0)), containsInAnyOrder("env", "host"));
        assertThat(strings(gathered.get(1, 0)), containsInAnyOrder("a", "prod"));
        for (int parent : new int[] { 1, 2 }) {
            assertThat("parent " + parent, gathered.get(0, parent), nullValue());
            assertThat("parent " + parent, gathered.get(1, parent), nullValue());
        }
        assertThat(strings(gathered.get(0, 3)), containsInAnyOrder("_key", "size"));
        assertThat(strings(gathered.get(1, 3)), containsInAnyOrder("k", "m", "l"));
    }

    /** The reader goes by the role the planner gives each field, not by its place: the value first and the key second reads the same. */
    public void testEntriesReadByRoleInEitherOrder() throws IOException {
        String mapping = """
            { "_doc": { "properties": { "attrs": { "type": "flattened" } } } }
            """;
        List<CheckedConsumer<XContentBuilder, IOException>> docs = List.of(
            b -> b.startObject("attrs").field("host", "a").field("env", "prod").endObject()
        );
        Gathered keyFirst = gather(
            mapping,
            docs,
            "attrs",
            List.of(NestedScopeField.KEY, NestedScopeField.VALUE_FIELD),
            List.of(DataType.KEYWORD, DataType.KEYWORD)
        );
        Gathered valueFirst = gather(
            mapping,
            docs,
            "attrs",
            List.of(NestedScopeField.VALUE_FIELD, NestedScopeField.KEY),
            List.of(DataType.KEYWORD, DataType.KEYWORD)
        );
        assertThat(strings(keyFirst.get(0, 0)), containsInAnyOrder("env", "host"));
        assertThat(strings(keyFirst.get(1, 0)), containsInAnyOrder("a", "prod"));
        assertThat(strings(valueFirst.get(0, 0)), containsInAnyOrder("a", "prod"));
        assertThat(strings(valueFirst.get(1, 0)), containsInAnyOrder("env", "host"));
        Gathered expanded = expand(
            mapping,
            docs,
            "attrs",
            List.of(NestedScopeField.VALUE_FIELD, NestedScopeField.KEY),
            List.of(DataType.KEYWORD, DataType.KEYWORD)
        );
        assertThat(strings(expanded.columns().get(1)), containsInAnyOrder("env", "host"));
        assertThat(strings(expanded.columns().get(0)), containsInAnyOrder("a", "prod"));
    }

    /** A root whose entries the reader cannot see gives null with a warning, never a silent empty answer. */
    public void testFlattenedWithoutDocValuesWarns() throws IOException {
        String mapping = """
            { "_doc": { "properties": { "attrs": { "type": "flattened", "doc_values": false } } } }
            """;
        List<CheckedConsumer<XContentBuilder, IOException>> docs = List.of(b -> b.startObject("attrs").field("host", "a").endObject());
        Gathered gathered = gather(mapping, docs, "attrs", List.of(NestedScopeField.KEY), List.of(DataType.KEYWORD));
        assertThat(gathered.get(0, 0), nullValue());
        assertThat(
            gathered.warnings(),
            contains("Field [attrs] cannot be read as entries: it has no doc values or has mapped sub-fields; returning null")
        );
    }

    /**
     * A map in a map: gathering {@code items.parts} from the row's document gives all the parts of all its items, one multivalue
     * per row, as the projection {@code items.parts.n} reads it.
     */
    public void testAMapInAMap() throws IOException {
        String mapping = """
            { "_doc": { "properties": { "items": { "type": "nested", "properties": {
              "sku": { "type": "keyword" },
              "parts": { "type": "nested", "properties": { "n": { "type": "long" } } } } } } } }
            """;
        List<CheckedConsumer<XContentBuilder, IOException>> docs = List.of(
            b -> b.startArray("items")
                .startObject()
                .field("sku", "a")
                .startArray("parts")
                .startObject()
                .field("n", 1)
                .endObject()
                .startObject()
                .field("n", 2)
                .endObject()
                .endArray()
                .endObject()
                .startObject()
                .field("sku", "b")
                .startArray("parts")
                .startObject()
                .field("n", 3)
                .endObject()
                .endArray()
                .endObject()
                .endArray(),
            // an item without parts
            b -> b.startArray("items").startObject().field("sku", "c").endObject().endArray(),
            // no items
            b -> b.field("other", "x")
        );
        Gathered parts = gather(mapping, docs, "items.parts", List.of("n"), List.of(DataType.LONG));
        assertThat(parts.get(0, 0), equalTo(List.of(1L, 2L, 3L)));
        assertThat(parts.get(0, 1), nullValue());
        assertThat(parts.get(0, 2), nullValue());
        // the outer map's own field, from the same rows
        Gathered items = gather(mapping, docs, "items", List.of("sku"), List.of(DataType.KEYWORD));
        assertThat(strings(items.get(0, 0)), containsInAnyOrder("a", "b"));
        assertThat(strings(items.get(0, 1)), containsInAnyOrder("c"));
        // NESTED_EXPAND items.parts from the row: one row per part of every item, and one null row for each row without parts
        Gathered expanded = expand(mapping, docs, "items.parts", List.of("n"), List.of(DataType.LONG));
        assertThat(expanded.columns().getFirst(), equalTo(Arrays.asList(1L, 2L, 3L, null, null)));
    }

    /** A shard whose index does not map the map gives each parent no structs: null, with no error and no warning. */
    public void testAShardThatDoesNotMapTheFieldGivesNoStructs() throws IOException {
        String mapping = """
            { "_doc": { "properties": { "other": { "type": "keyword" } } } }
            """;
        List<CheckedConsumer<XContentBuilder, IOException>> docs = List.of(b -> b.field("other", "x"), b -> b.field("other", "y"));
        Gathered nested = gather(mapping, docs, "items", List.of("sku"), List.of(DataType.KEYWORD));
        Gathered entries = gather(mapping, docs, "attrs", List.of(NestedScopeField.KEY), List.of(DataType.KEYWORD));
        for (Gathered gathered : List.of(nested, entries)) {
            assertThat(gathered.get(0, 0), nullValue());
            assertThat(gathered.get(0, 1), nullValue());
            assertThat(gathered.warnings(), empty());
        }
    }

    private Gathered gather(
        String mapping,
        List<CheckedConsumer<XContentBuilder, IOException>> docs,
        String path,
        List<String> fields,
        List<DataType> types
    ) throws IOException {
        return read(mapping, docs, path, fields, types, false);
    }

    /** As {@link #gather}, through {@code NESTED_EXPAND}'s operator: one row per struct, a parent without structs one null row. */
    private Gathered expand(
        String mapping,
        List<CheckedConsumer<XContentBuilder, IOException>> docs,
        String path,
        List<String> fields,
        List<DataType> types
    ) throws IOException {
        return read(mapping, docs, path, fields, types, true);
    }

    private Gathered read(
        String mapping,
        List<CheckedConsumer<XContentBuilder, IOException>> docs,
        String path,
        List<String> fields,
        List<DataType> types,
        boolean expand
    ) throws IOException {
        MapperServiceTestCase helper = new MapperServiceTestCase() {};
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking();
        BlockFactory blockFactory = BlockFactory.builder(bigArrays).build();
        CircuitBreaker breaker = blockFactory.breaker();
        try (Directory directory = newDirectory(); MapperService mapperService = helper.createMapperService(mapping)) {
            IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
            try (IndexWriter writer = new IndexWriter(directory, config)) {
                for (CheckedConsumer<XContentBuilder, IOException> doc : docs) {
                    writer.addDocuments(mapperService.documentMapper().parse(helper.source(doc)).docs());
                }
            }
            try (
                DirectoryReader reader = ElasticsearchDirectoryReader.wrap(
                    DirectoryReader.open(directory),
                    new ShardId(mapperService.index(), 0)
                )
            ) {
                assertThat(reader.leaves().size(), equalTo(1));
                SearchExecutionContext context = helper.createSearchExecutionContext(mapperService, newSearcher(reader, false));
                var shard = new EsPhysicalOperationProviders.DefaultShardContext(0, new NoOpReleasable(), context, AliasFilter.EMPTY);
                BitSetProducer parents = context.bitsetFilter(Queries.newNonNestedFilter(context.indexVersionCreated()));
                BitSet parentDocs = parents.getBitSet(reader.leaves().getFirst());
                Page page;
                try (DocBlock.Builder builder = DocBlock.newBlockBuilder(blockFactory, docs.size())) {
                    for (int doc = 0; doc < parentDocs.length(); doc++) {
                        if (parentDocs.get(doc)) {
                            builder.appendShard(0).appendSegment(0).appendDoc(doc);
                        }
                    }
                    page = new Page(builder.build());
                }
                assertThat(page.getPositionCount(), equalTo(docs.size()));
                List<ElementType> elementTypes = types.stream().map(PlannerUtils::toElementType).toList();
                NestedChildren.Factory children = NestedChildren.factory(
                    new IndexedByShardIdFromSingleton<>(shard),
                    path,
                    fields,
                    types,
                    Collections.nCopies(fields.size(), (UnionTypeEsField) null),
                    PlannerSettings.DEFAULTS,
                    EsqlTestUtils.TEST_CFG,
                    // the key the planner gives the read of a flattened column, from its map type; a nested read ignores it
                    NestedScopeField.KEY
                );
                DriverContext driverContext = new DriverContext(bigArrays, blockFactory, null);
                List<List<Object>> columns = new ArrayList<>();
                Operator.OperatorFactory factory = expand
                    ? new NestedExpandOperator.Factory(0, children, path, types)
                    : new NestedGatherOperator.Factory(0, children, path, elementTypes);
                try (Operator operator = factory.get(driverContext)) {
                    operator.addInput(page);
                    operator.finish();
                    Page out = operator.getOutput();
                    try {
                        if (expand == false) {
                            assertThat(out.getPositionCount(), equalTo(docs.size()));
                        }
                        for (int f = 0; f < fields.size(); f++) {
                            List<Object> column = new ArrayList<>();
                            for (int p = 0; p < out.getPositionCount(); p++) {
                                column.add(BlockUtils.toJavaObject(out.getBlock(1 + f), p));
                            }
                            columns.add(column);
                        }
                    } finally {
                        out.releaseBlocks();
                    }
                }
                assertThat(breaker.getUsed(), equalTo(0L));
                driverContext.finish();
                return new Gathered(columns, driverContext.warnings());
            }
        }
    }

    private static List<String> strings(Object value) {
        List<String> strings = new ArrayList<>();
        if (value instanceof List<?> list) {
            list.forEach(v -> strings.add(((BytesRef) v).utf8ToString()));
        } else {
            strings.add(((BytesRef) value).utf8ToString());
        }
        return strings;
    }
}
