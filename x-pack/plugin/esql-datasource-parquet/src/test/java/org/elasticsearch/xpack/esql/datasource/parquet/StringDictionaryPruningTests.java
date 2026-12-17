/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Contains;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.EndsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;

/**
 * Dictionary-page drop for string predicates that are not an exact {@code FilterPredicate}.
 */
public class StringDictionaryPruningTests extends ESTestCase {

    private static final EncodingStats PURE = new EncodingStats.Builder().addDictEncoding(Encoding.PLAIN)
        .addDataEncoding(Encoding.PLAIN_DICTIONARY)
        .build();
    private static final EncodingStats PLAIN_FALLBACK = new EncodingStats.Builder().addDictEncoding(Encoding.PLAIN)
        .addDataEncoding(Encoding.PLAIN_DICTIONARY)
        .addDataEncoding(Encoding.PLAIN)
        .build();

    public void testContainsDropsWhenNoEntryMatchesAndKeepsWhenOneDoes() throws IOException {
        BlockMetaData block = block("url");
        ParquetPushedExpressions miss = pushed(contains("url", "google"));
        RecordingStore unread = store("url", strings("https://example.com", "https://elastic.co"));
        assertEquals(Set.of("url"), StringDictionaryPruning.columns(miss, schema("url"), block));
        assertTrue(StringDictionaryPruning.canDrop(miss, schema("url"), block, unread, null));
        assertEquals(List.of("url"), unread.reads);

        RecordingStore hit = store("url", strings("https://example.com", "https://google.com/a"));
        assertFalse(StringDictionaryPruning.canDrop(miss, schema("url"), block, hit, null));
        assertEquals(List.of("url"), hit.reads);
    }

    public void testEndsWithAndLikeUseTheSameProbe() throws IOException {
        BlockMetaData block = block("url");
        MessageType schema = schema("url");
        ParquetPushedExpressions ends = pushed(new EndsWith(Source.EMPTY, attr("url"), lit("com")));
        RecordingStore store = store("url", strings("https://example.org", "https://elastic.co"));
        assertTrue(StringDictionaryPruning.canDrop(ends, schema, block, store, null));

        ParquetPushedExpressions like = pushed(new WildcardLike(Source.EMPTY, attr("url"), new WildcardPattern("*google*")));
        RecordingStore likeStore = store("url", strings("https://example.org"));
        assertTrue(StringDictionaryPruning.canDrop(like, schema, block, likeStore, null));
        assertEquals(List.of("url"), likeStore.reads);
    }

    public void testStartsWithDropsAPrefixThatSitsBetweenEntries() throws IOException {
        // min "aaa" / max "zzz" overlaps [mmm, mmz), so neither range bound drops the group.
        // No entry actually starts with "mmm".
        BlockMetaData block = block("url");
        ParquetPushedExpressions starts = pushed(new StartsWith(Source.EMPTY, attr("url"), lit("mmm")));
        RecordingStore store = store("url", strings("aaa", "zzz"));
        assertEquals(Set.of("url"), StringDictionaryPruning.columns(starts, schema("url"), block));
        assertTrue(StringDictionaryPruning.canDrop(starts, schema("url"), block, store, null));

        RecordingStore hit = store("url", strings("mmm-1", "zzz"));
        assertFalse(StringDictionaryPruning.canDrop(starts, schema("url"), block, hit, null));
    }

    public void testPlainFallbackIsNotRead() {
        BlockMetaData block = block("url", PLAIN_FALLBACK);
        ParquetPushedExpressions pushed = pushed(contains("url", "google"));
        RecordingStore store = store("url", strings("https://example.com"));
        assertThat(StringDictionaryPruning.columns(pushed, schema("url"), block), empty());
        assertFalse(StringDictionaryPruning.canDrop(pushed, schema("url"), block, store, null));
        assertThat(store.reads, empty());
    }

    public void testAndDropsOnTheFirstMissAndOrDoesNotReadASideThatMightMatch() throws IOException {
        BlockMetaData block = block("url", "host");
        MessageType schema = schema("url", "host");
        ParquetPushedExpressions and = pushed(
            new And(Source.EMPTY, contains("url", "google"), new EndsWith(Source.EMPTY, attr("host"), lit("com")))
        );
        RecordingStore andStore = store(Map.of("url", strings("https://example.com"), "host", strings("elastic.co")));
        assertTrue(StringDictionaryPruning.canDrop(and, schema, block, andStore, null));
        assertEquals(List.of("url"), andStore.reads);

        ParquetPushedExpressions or = pushed(new Or(Source.EMPTY, contains("url", "google"), new IsNotNull(Source.EMPTY, attr("url"))));
        RecordingStore orStore = store("url", strings("https://example.com"));
        assertThat(StringDictionaryPruning.columns(or, schema, block), empty());
        assertFalse(StringDictionaryPruning.canDrop(or, schema, block, orStore, null));
        assertThat(orStore.reads, empty());

        ParquetPushedExpressions both = pushed(
            new Or(Source.EMPTY, contains("url", "google"), new EndsWith(Source.EMPTY, attr("host"), lit("zz")))
        );
        RecordingStore bothStore = store(Map.of("url", strings("https://example.com"), "host", strings("elastic.co")));
        assertThat(StringDictionaryPruning.columns(both, schema, block), containsInAnyOrder("url", "host"));
        assertTrue(StringDictionaryPruning.canDrop(both, schema, block, bothStore, null));
        assertEquals(List.of("url", "host"), bothStore.reads);
    }

    public void testOrStopsAfterTheFirstHit() throws IOException {
        BlockMetaData block = block("url", "host");
        ParquetPushedExpressions or = pushed(
            new Or(Source.EMPTY, contains("url", "google"), new EndsWith(Source.EMPTY, attr("host"), lit("zz")))
        );
        RecordingStore store = store(Map.of("url", strings("https://google.com"), "host", strings("elastic.co")));
        assertFalse(StringDictionaryPruning.canDrop(or, schema("url", "host"), block, store, null));
        assertEquals(List.of("url"), store.reads);
    }

    public void testNotAndEmptyAndNullLiteralAreNotProbed() {
        BlockMetaData block = block("url");
        MessageType schema = schema("url");
        RecordingStore store = store("url", strings("https://example.com"));
        ParquetPushedExpressions not = pushed(new Not(Source.EMPTY, contains("url", "google")));
        assertThat(StringDictionaryPruning.columns(not, schema, block), empty());
        assertFalse(StringDictionaryPruning.canDrop(not, schema, block, store, null));

        ParquetPushedExpressions empty = pushed(contains("url", ""));
        assertThat(StringDictionaryPruning.columns(empty, schema, block), empty());
        ParquetPushedExpressions nil = pushed(new Contains(Source.EMPTY, attr("url"), new Literal(Source.EMPTY, null, DataType.KEYWORD)));
        assertThat(StringDictionaryPruning.columns(nil, schema, block), empty());
        assertThat(store.reads, empty());
    }

    public void testVirtualColumnAndListAndDecimalDoNotDrop() throws IOException {
        BlockMetaData block = block("url");
        MessageType schema = schema("url");
        ParquetPushedExpressions virtual = pushed(new And(Source.EMPTY, contains("url", "example"), contains("_file", "x")));
        RecordingStore store = store("url", strings("https://example.com"));
        assertFalse(StringDictionaryPruning.canDrop(virtual, schema, block, store, null));
        assertEquals(List.of("url"), store.reads);

        MessageType list = Types.buildMessage()
            .optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .repeatedGroup()
            .optional(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("element")
            .named("list")
            .named("tags")
            .named("s");
        // The chunk is the list leaf. An empty column set here is the repeated path, not a missing column.
        BlockMetaData tags = block(ColumnPath.get("tags", "list", "element"));
        RecordingStore tagStore = store("tags.list.element", strings("nope"));
        ParquetPushedExpressions tagFilter = pushed(contains("tags", "a"));
        assertThat(StringDictionaryPruning.columns(tagFilter, list, tags), empty());
        assertFalse(StringDictionaryPruning.canDrop(tagFilter, list, tags, tagStore, null));
        assertThat(tagStore.reads, empty());

        MessageType decimal = Types.buildMessage().required(BINARY).as(LogicalTypeAnnotation.decimalType(2, 10)).named("amount").named("s");
        BlockMetaData amount = block("amount");
        RecordingStore amountStore = store("amount", strings("12"));
        assertThat(StringDictionaryPruning.columns(pushed(contains("amount", "12")), decimal, amount), empty());
        assertFalse(StringDictionaryPruning.canDrop(pushed(contains("amount", "12")), decimal, amount, amountStore, null));
        assertThat(amountStore.reads, empty());
    }

    public void testMalformedUtf8IsMatchedAfterSanitizing() throws IOException {
        BlockMetaData block = block("url");
        MessageType schema = schema("url");
        byte[] broken = new byte[] { (byte) 0xFF };
        RecordingStore store = store("url", bytes(broken));
        ParquetPushedExpressions fffd = pushed(contains("url", "\uFFFD"));
        assertFalse(StringDictionaryPruning.canDrop(fffd, schema, block, store, null));

        RecordingStore other = store("url", bytes(broken));
        assertTrue(StringDictionaryPruning.canDrop(pushed(contains("url", "google")), schema, block, other, null));
    }

    public void testCaseInsensitiveLike() throws IOException {
        BlockMetaData block = block("url");
        MessageType schema = schema("url");
        WildcardLike like = new WildcardLike(Source.EMPTY, attr("url"), new WildcardPattern("*GOOGLE*"), true);
        RecordingStore hit = store("url", strings("https://google.com/a"));
        assertFalse(StringDictionaryPruning.canDrop(pushed(like), schema, block, hit, null));
        RecordingStore miss = store("url", strings("https://example.com/a"));
        assertTrue(StringDictionaryPruning.canDrop(pushed(like), schema, block, miss, null));
    }

    public void testVirtualAttributeIsNotProbed() throws IOException {
        MetadataAttribute virtual = new MetadataAttribute(Source.EMPTY, "url", DataType.KEYWORD, false);
        BlockMetaData block = block("url");
        MessageType schema = schema("url");
        RecordingStore store = store("url", strings("https://example.com/a"));
        ParquetPushedExpressions pushed = pushed(new Contains(Source.EMPTY, virtual, lit("google")));
        assertThat(StringDictionaryPruning.columns(pushed, schema, block), empty());
        assertFalse(StringDictionaryPruning.canDrop(pushed, schema, block, store, null));
        assertThat(store.reads, empty());
    }

    public void testUnprewarmedDictionaryIsNotRead() throws IOException {
        BlockMetaData block = block("url");
        RecordingStore store = store("url", strings("https://example.com/a"));
        assertFalse(StringDictionaryPruning.canDrop(pushed(contains("url", "google")), schema("url"), block, store, new TreeMap<>()));
        assertThat(store.reads, empty());
    }

    public void testMissingDictionaryPageDoesNotDrop() throws IOException {
        BlockMetaData block = block("url");
        RecordingStore store = store("url", () -> null);
        assertFalse(StringDictionaryPruning.canDrop(pushed(contains("url", "google")), schema("url"), block, store, null));
    }

    private static ParquetPushedExpressions pushed(Expression expr) {
        return new ParquetPushedExpressions(List.of(expr));
    }

    private static Contains contains(String column, String needle) {
        return new Contains(Source.EMPTY, attr(column), lit(needle));
    }

    private static ReferenceAttribute attr(String name) {
        return new ReferenceAttribute(Source.EMPTY, name, DataType.KEYWORD);
    }

    private static Literal lit(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }

    private static MessageType schema(String... names) {
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (String name : names) {
            builder.required(BINARY).as(LogicalTypeAnnotation.stringType()).named(name);
        }
        return builder.named("s");
    }

    private static BlockMetaData block(String... names) {
        return block(PURE, names);
    }

    private static BlockMetaData block(ColumnPath path) {
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(10);
        block.addColumn(chunk(path, PURE));
        return block;
    }

    private static BlockMetaData block(String name, EncodingStats stats) {
        return block(stats, name);
    }

    private static BlockMetaData block(EncodingStats stats, String... names) {
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(10);
        for (String name : names) {
            block.addColumn(chunk(name, stats));
        }
        return block;
    }

    private static ColumnChunkMetaData chunk(String name, EncodingStats encodingStats) {
        return chunk(ColumnPath.get(name), encodingStats);
    }

    private static ColumnChunkMetaData chunk(ColumnPath path, EncodingStats encodingStats) {
        String[] parts = path.toArray();
        PrimitiveType type = Types.required(BINARY).named(parts[parts.length - 1]);
        // A repeated leaf (list element) is still BINARY here. The schema, not this type, rejects it.
        Statistics<?> stats = Statistics.createStats(type);
        return ColumnChunkMetaData.get(
            path,
            type,
            CompressionCodecName.UNCOMPRESSED,
            encodingStats,
            EnumSet.of(Encoding.PLAIN, Encoding.PLAIN_DICTIONARY),
            stats,
            100L,
            1L,
            100L,
            200L,
            200L
        );
    }

    private static Supplier<DictionaryPage> strings(String... values) {
        byte[][] raw = new byte[values.length][];
        for (int i = 0; i < values.length; i++) {
            raw[i] = values[i].getBytes(StandardCharsets.UTF_8);
        }
        return bytes(raw);
    }

    private static Supplier<DictionaryPage> bytes(byte[]... values) {
        int size = 0;
        for (byte[] value : values) {
            size += Integer.BYTES + value.length;
        }
        ByteBuffer buf = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
        for (byte[] value : values) {
            buf.putInt(value.length);
            buf.put(value);
        }
        byte[] raw = buf.array();
        DictionaryPage page = new DictionaryPage(BytesInput.from(raw), raw.length, values.length, Encoding.PLAIN);
        return () -> page;
    }

    private static RecordingStore store(String column, Supplier<DictionaryPage> page) {
        return store(Map.of(column, page));
    }

    private static RecordingStore store(Map<String, Supplier<DictionaryPage>> pages) {
        return new RecordingStore(pages);
    }

    private static final class RecordingStore implements DictionaryPageReadStore {
        private final Map<String, Supplier<DictionaryPage>> pages;
        private final List<String> reads = new ArrayList<>();

        RecordingStore(Map<String, Supplier<DictionaryPage>> pages) {
            this.pages = new HashMap<>(pages);
        }

        @Override
        public DictionaryPage readDictionaryPage(ColumnDescriptor descriptor) {
            String path = String.join(".", descriptor.getPath());
            reads.add(path);
            Supplier<DictionaryPage> page = pages.get(path);
            return page == null ? null : page.get();
        }
    }
}
