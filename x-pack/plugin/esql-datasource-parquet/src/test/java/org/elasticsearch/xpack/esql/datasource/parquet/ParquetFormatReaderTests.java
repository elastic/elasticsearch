/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.ValuesType;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.NanoTime;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.UninitializedArrays;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.ExternalIoExecutors;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.FormatNameResolver;
import org.elasticsearch.xpack.esql.datasources.NodeByteBudgetService;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SplitStats;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.SplitMatch.AMBIGUOUS;
import static org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.SplitMatch.MATCH;
import static org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.classifyExpression;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

public class ParquetFormatReaderTests extends ESTestCase {

    /**
     * Footer byte cache handed to every adapter this test constructs. In production the owning
     * format reader supplies its instance; a fresh per-test-class cache gives the same sharing
     * within a test and automatic isolation between tests.
     */
    private final FooterByteCache footerByteCache = FooterByteCache.fromSettings(Settings.EMPTY);

    static final byte[] ARROW_GH_45185 = Base64.getDecoder()
        .decode(
            "UEFSMRUAFWoVaiwVFBUAFQYVBhwAAAADAAAABVUBAgAAABQBAAAAAAEAAAACAAAAAwAAAAQAAAAFAAAABgAAAAcAAAAIAAAACQAAABUEGUw1"
                + "ABgEcm9vdBUCADUAGAF4FQIVBkw8AAAANQQYBGxpc3QVAgAVAiUAGAdlbGVtZW50JSJMrBMgEQAAABYKGRwZHCYAHBUCGSUGABk4AXgEb"
                + "GlzdAdlbGVtZW50FQAWFBaQARaQASYISRwVABUAFQIAAAAWkAEWCiYIFpABFAAAKClwYXJxdWV0LWNwcC1hcnJvdyB2ZXJzaW9uIDE5Lj"
                + "AuMC1TTkFQU0hPVBkcHAAAALQAAABQQVIx"
        );

    @BeforeClass
    public static void assertUninitializedArraysFastPath() {
        // The parquet read path relies on UninitializedArrays' Unsafe-backed allocation;
        // fail loudly rather than silently exercising the zero-initialized fallback.
        UninitializedArrays.ensureUnsafeEnabled();
    }

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * A reader that treats the given columns as declared-type — the ones whose target came from an explicit declaration
     * and are therefore licensed to coerce (including narrow) toward it. Mirrors what {@code FileSourceFactory} threads
     * from a dataset mapping in production; without it a lossy narrowing (e.g. declared {@code integer} over an
     * {@code int64} file) is treated as an inferred clash and the whole column null-fills.
     */
    private ParquetFormatReader declaredReader(String... declaredColumns) {
        return (ParquetFormatReader) new ParquetFormatReader(blockFactory).withDeclaredTypeColumns(Set.of(declaredColumns));
    }

    /**
     * The schema-vs-planner mismatch fallback in {@code ParquetFormatReader} now emits a response
     * Warning header alongside the existing {@code logger.warn}. Drop accumulated warnings so the
     * parent {@code ensureNoWarnings} post-check passes; tests that assert on them call
     * {@code drainWarnings()} from inside the test method.
     */
    @After
    public void clearWarningHeaders() {
        if (threadContext != null) {
            // Swap in a fresh empty context (we deliberately do not restore() - the parent
            // ESTestCase provides a fresh threadContext for the next test, so the stashed one
            // can be discarded).
            threadContext.stashContext();
        }
    }

    public void testFormatName() {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        assertEquals("parquet", reader.formatName());
    }

    public void testFileExtensions() {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<String> extensions = reader.fileExtensions();
        assertEquals(2, extensions.size());
        assertTrue(extensions.contains(".parquet"));
        assertTrue(extensions.contains(".parq"));
    }

    public void testReadSchemaFromSimpleParquet() throws Exception {
        // Create a simple parquet file with known schema
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("age")
            .required(PrimitiveType.PrimitiveTypeName.BOOLEAN)
            .named("active")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group1 = factory.newGroup();
            group1.add("id", 1L);
            group1.add("name", "Alice");
            group1.add("age", 30);
            group1.add("active", true);
            return List.of(group1);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        List<DatasetField> attributes = metadata.schema();

        assertEquals(4, attributes.size());

        assertEquals("id", attributes.get(0).name());
        assertEquals(DataType.LONG, attributes.get(0).dataType());

        assertEquals("name", attributes.get(1).name());
        assertEquals(DataType.KEYWORD, attributes.get(1).dataType());

        assertEquals("age", attributes.get(2).name());
        assertEquals(DataType.INTEGER, attributes.get(2).dataType());

        assertEquals("active", attributes.get(3).name());
        assertEquals(DataType.BOOLEAN, attributes.get(3).dataType());
    }

    /**
     * A top-level list column must be published under its attribute name (so
     * {@code findColumn} hits) but with an <em>unknown</em> null count, which makes {@code COUNT} /
     * {@code IS NOT NULL} decline the footer fast path and scan. Before the fix the list stats were
     * keyed by the leaf path {@code ints.list.element}, never matching the attribute {@code ints}, so
     * the column was published under no name at all. The flat control keeps its concrete null count.
     */
    public void testListColumnPublishedWithUnknownNullCount() throws Exception {
        Type intList = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("ints");
        Type id = Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id");
        MessageType schema = new MessageType("test_schema", id, intList);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 5; r++) {
                Group g = factory.newGroup();
                g.add("id", (long) r);
                Group list = g.addGroup("ints");
                // Row 2 is a genuinely-null (empty) list; the rest are non-null 2-element lists.
                if (r != 2) {
                    list.addGroup("list").append("element", r * 10);
                    list.addGroup("list").append("element", r * 10 + 1);
                }
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        assertTrue(metadata.statistics().isPresent());
        assertTrue(metadata.statistics().get().columnStatistics().isPresent());
        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();

        // The list column is registered under its attribute name (not the leaf "ints.list.element")
        // so findColumn hits, but with an unknown null count so COUNT/IS NOT NULL fall back to scan.
        assertTrue("list column must be registered under its attribute name", cols.containsKey("ints"));
        assertEquals("list column null count must be unknown", OptionalLong.empty(), cols.get("ints").nullCount());
        assertEquals("list column value_count must be unknown", OptionalLong.empty(), cols.get("ints").valueCount());

        // The flat control keeps a concrete null count — the footer fast path is preserved for it.
        assertTrue(cols.containsKey("id"));
        assertEquals(OptionalLong.of(0L), cols.get("id").nullCount());
        assertEquals("required scalar value_count equals rowCount", OptionalLong.of(5L), cols.get("id").valueCount());

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(createStorageObject(parquetData));
        assertFalse(ranges.isEmpty());
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            Map<String, Object> stats = range.statistics();
            assertFalse(
                "LIST leaf must not publish value_count",
                stats.containsKey(SourceStatisticsSerializer.columnValueCountKey("ints"))
            );
            assertFalse("LIST leaf must not publish null_count", stats.containsKey(SourceStatisticsSerializer.columnNullCountKey("ints")));
            assertEquals(5L, stats.get(SourceStatisticsSerializer.columnValueCountKey("id")));
        }
    }

    /**
     * A list nested in a STRUCT is surfaced by the flattener at its logical dotted
     * name {@code s.blist} (not the struct root {@code s}, and not the raw leaf {@code s.blist.list.element}).
     * The stats must therefore publish under {@code s.blist} with an <em>unknown</em> null count — like a
     * top-level list, a stats-based {@code rowCount - nullCount} count is wrong for a leaf with
     * several values per row, so COUNT falls back to a scan. No phantom marker is published under the
     * struct root {@code s}, and the flat struct leaf {@code s.a} keeps its concrete null count.
     */
    public void testStructNestedListPublishedWithUnknownNullCount() throws Exception {
        Type blist = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("blist");
        Type structS = Types.optionalGroup().required(PrimitiveType.PrimitiveTypeName.INT64).named("a").addField(blist).named("s");
        MessageType schema = new MessageType("test_schema", structS);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                Group s = g.addGroup("s");
                s.add("a", (long) r);
                Group list = s.addGroup("blist");
                list.addGroup("list").append("element", r * 10);
                list.addGroup("list").append("element", r * 10 + 1);
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        assertTrue(metadata.statistics().isPresent());
        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();

        // No phantom marker under the struct root: the leaf keys at its logical name, not path[0].
        assertFalse("must not publish a marker under the struct root", cols.containsKey("s"));
        // The nested list is published under its flattener name with an unknown null count (#1055).
        assertTrue("nested list must be registered under its logical name", cols.containsKey("s.blist"));
        assertEquals("nested list null count must be unknown", OptionalLong.empty(), cols.get("s.blist").nullCount());
        assertEquals("nested list value_count must be unknown", OptionalLong.empty(), cols.get("s.blist").valueCount());
        // The flat struct leaf still publishes normally with a concrete null count.
        assertTrue(cols.containsKey("s.a"));
        assertEquals(OptionalLong.of(0L), cols.get("s.a").nullCount());
        assertEquals(OptionalLong.of(3L), cols.get("s.a").valueCount());
    }

    /**
     * Regression for the Parquet MAP footer-stats crash: a {@code MAP<K,V>} has two physical leaves
     * ({@code m.key_value.key}, {@code m.key_value.value}) that the flattener collapses to one logical
     * name {@code m}. Folding their heterogeneously typed footer stats (String key vs Long value) into
     * one entry threw {@link ClassCastException} in the min/max merge, surfacing as an HTTP 500 before
     * type resolution — so even {@code STATS COUNT(*)} failed. {@code isMapOrVariantDescendedLeaf} now skips
     * every map-descended leaf, so metadata resolves, the map surfaces as {@code UNSUPPORTED} (never
     * published as a stat), and the sibling scalar keeps its concrete stats.
     */
    public void testMapColumnDoesNotCrashAndPublishesNoMapStats() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              required int64 id;
              optional group m (MAP) {
                repeated group key_value {
                  required binary key (UTF8);
                  optional int64 value;
                }
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 5; r++) {
                Group g = factory.newGroup();
                g.add("id", (long) r);
                Group m = g.addGroup("m");
                m.addGroup("key_value").append("key", "k" + r).append("value", (long) (r * 10));
                m.addGroup("key_value").append("key", "j" + r).append("value", (long) (r * 10 + 1));
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));

        // The map column is surfaced but UNSUPPORTED downstream.
        DatasetField mapAttr = metadata.schema().stream().filter(a -> a.name().equals("m")).findFirst().orElseThrow();
        assertEquals(DataType.UNSUPPORTED, mapAttr.dataType());

        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();
        // No folded key/value stats are published under the map's logical name.
        assertFalse("no stats must be published for the map column", cols.containsKey("m"));
        // The sibling scalar keeps concrete stats — the footer fast path is preserved for it.
        assertTrue(cols.containsKey("id"));
        assertEquals(OptionalLong.of(0L), cols.get("id").nullCount());
        assertEquals(Optional.of(0L), cols.get("id").minValue());
        assertEquals(Optional.of(4L), cols.get("id").maxValue());
    }

    /**
     * Reversed key/value ordering ({@code map<int,string>}): the fold is still heterogeneous (Long key
     * vs String value). Metadata must resolve without a 500 and publish no map stats.
     */
    public void testMapColumnReversedKeyValueDoesNotCrash() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              required int64 id;
              optional group m (MAP) {
                repeated group key_value {
                  required int64 key;
                  optional binary value (UTF8);
                }
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                g.add("id", (long) r);
                g.addGroup("m").addGroup("key_value").append("key", (long) r).append("value", "v" + r);
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();
        assertFalse(cols.containsKey("m"));
        assertTrue(cols.containsKey("id"));
    }

    /**
     * A third value type ({@code map<string,double>}) folds a String key extremum against a Double
     * value extremum. Metadata must resolve and publish no map stats.
     */
    public void testMapColumnDoubleValueDoesNotCrash() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              required int64 id;
              optional group m (MAP) {
                repeated group key_value {
                  required binary key (UTF8);
                  optional double value;
                }
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                g.add("id", (long) r);
                g.addGroup("m").addGroup("key_value").append("key", "k" + r).append("value", r + 0.5);
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();
        assertFalse(cols.containsKey("m"));
        assertTrue(cols.containsKey("id"));
    }

    /**
     * A MAP nested inside a STRUCT ({@code struct<map<string,int>>}): the skip must reach map leaves at
     * any depth. Metadata resolves, no {@code s.m} stats are published, and the sibling struct leaf
     * {@code s.a} keeps its concrete stats.
     */
    public void testStructNestedMapDoesNotCrash() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              optional group s {
                required int64 a;
                optional group m (MAP) {
                  repeated group key_value {
                    required binary key (UTF8);
                    optional int32 value;
                  }
                }
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                Group s = g.addGroup("s");
                s.add("a", (long) r);
                s.addGroup("m").addGroup("key_value").append("key", "k" + r).append("value", r);
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();
        assertFalse("no stats for the nested map", cols.containsKey("s.m"));
        assertTrue(cols.containsKey("s.a"));
        assertEquals(OptionalLong.of(0L), cols.get("s.a").nullCount());
    }

    /**
     * A MAP whose value is a LIST ({@code map<string,list<int>>}): a nested-collection variant that must
     * also resolve without a 500 and publish no map stats.
     */
    public void testMapWithListValueDoesNotCrash() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              required int64 id;
              optional group m (MAP) {
                repeated group key_value {
                  required binary key (UTF8);
                  optional group value (LIST) {
                    repeated group list {
                      optional int32 element;
                    }
                  }
                }
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                g.add("id", (long) r);
                Group kv = g.addGroup("m").addGroup("key_value");
                kv.append("key", "k" + r);
                Group value = kv.addGroup("value");
                value.addGroup("list").append("element", r);
                value.addGroup("list").append("element", r + 1);
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();
        assertFalse(cols.containsKey("m"));
        assertTrue(cols.containsKey("id"));
    }

    /**
     * A homogeneous {@code map<string,string>} does not throw (both leaves compare as String), so the
     * {@code metadata()} path is uninteresting — a MAP is UNSUPPORTED there and dropped by the publish
     * filter regardless of the fix. The path this case actually corrupts is the split/row-group stats
     * ({@link ParquetFormatReader#discoverSplitRanges} &rarr; {@code buildRowGroupStats}), which has no
     * UNSUPPORTED filter: before the skip it {@code put} the value leaf's min/max over the key leaf's
     * under the folded name {@code m}, serializing wrong per-split stats. Assert those keys are absent so
     * this is a genuine regression guard (RED before the fix). The sibling scalar keeps its min/max.
     */
    public void testHomogeneousMapPublishesNoFoldedSplitStat() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              required int64 id;
              optional group m (MAP) {
                repeated group key_value {
                  required binary key (UTF8);
                  optional binary value (UTF8);
                }
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                g.add("id", (long) r);
                g.addGroup("m").addGroup("key_value").append("key", "k" + r).append("value", "v" + r);
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(createStorageObject(parquetData));
        assertEquals(1, ranges.size());
        Map<String, Object> stats = ranges.getFirst().statistics();
        // No folded key/value stats are serialized for the map under any of its stat keys.
        assertNull("no folded map min in split stats", stats.get("_stats.columns.m.min"));
        assertNull("no folded map max in split stats", stats.get("_stats.columns.m.max"));
        assertNull("no folded map null_count in split stats", stats.get("_stats.columns.m.null_count"));
        assertNull("no folded map value_count in split stats", stats.get("_stats.columns.m.value_count"));
        assertNull("no folded map size in split stats", stats.get("_stats.columns.m.size_bytes"));
        // The sibling scalar still publishes its real per-split stats.
        assertEquals(0L, stats.get("_stats.columns.id.min"));
        assertEquals(2L, stats.get("_stats.columns.id.max"));
        assertEquals(3L, stats.get("_stats.columns.id.value_count"));
    }

    /**
     * Control against a regression on the working LIST path: a repeated (struct-nested) {@code list<int>}
     * leaf must still read and keep its element-spanning min/max (only its null count is unknown, per
     * #1055). Guards against the map skip accidentally widening to non-map repeated leaves. A top-level
     * list publishes only a size marker (no min/max, per #1056), so a struct-nested list is used here to
     * exercise the min/max-preserving branch.
     */
    public void testListControlKeepsMinMax() throws Exception {
        Type blist = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("blist");
        Type structS = Types.optionalGroup().required(PrimitiveType.PrimitiveTypeName.INT64).named("a").addField(blist).named("s");
        MessageType schema = new MessageType("test_schema", structS);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 5; r++) {
                Group g = factory.newGroup();
                Group s = g.addGroup("s");
                s.add("a", (long) r);
                Group list = s.addGroup("blist");
                list.addGroup("list").append("element", r * 10);
                list.addGroup("list").append("element", r * 10 + 1);
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();
        assertTrue("nested list column must still be registered", cols.containsKey("s.blist"));
        assertEquals("nested list null count must be unknown", OptionalLong.empty(), cols.get("s.blist").nullCount());
        assertEquals("list min spans every element", Optional.of(0), cols.get("s.blist").minValue());
        assertEquals("list max spans every element", Optional.of(41), cols.get("s.blist").maxValue());
    }

    /**
     * {@link ParquetFormatReader#compareStatExtremum} must never surface a raw {@link ClassCastException}
     * for heterogeneously typed extrema (the shape a MAP fold would have produced). Reaching it with a
     * mismatched pair is an upstream regression, so it fails loudly under {@code -ea} (tests run with
     * assertions enabled) via {@link AssertionError}; in production it returns a safe {@code 0} instead of
     * crashing. Same-typed extrema keep their natural ordering.
     */
    public void testCompareStatExtremumHeterogeneousAsserts() {
        expectThrows(AssertionError.class, () -> ParquetFormatReader.compareStatExtremum("a", 1L));
        expectThrows(AssertionError.class, () -> ParquetFormatReader.compareStatExtremum(1L, "a"));
        assertTrue(ParquetFormatReader.compareStatExtremum(1L, 2L) < 0);
        assertTrue(ParquetFormatReader.compareStatExtremum(2L, 1L) > 0);
        assertEquals(0, ParquetFormatReader.compareStatExtremum(1L, 1L));
        assertTrue(ParquetFormatReader.compareStatExtremum("a", "b") < 0);
    }

    /**
     * Reverse nesting ({@code list<map<string,int64>>}): a MAP reached through an enclosing LIST rather
     * than being the outermost group. This exercises the ordering of the {@code isMapOrVariantDescendedLeaf} check
     * ahead of the top-level-list-leaf branch — the map leaves must be skipped (not mis-keyed as a
     * top-level list size marker), metadata must resolve, and no stats are published for the list-of-map
     * column while the sibling scalar keeps its stats.
     */
    public void testTopLevelListOfMapDoesNotCrash() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              required int64 id;
              optional group ml (LIST) {
                repeated group list {
                  optional group element (MAP) {
                    repeated group key_value {
                      required binary key (UTF8);
                      optional int64 value;
                    }
                  }
                }
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                g.add("id", (long) r);
                Group element = g.addGroup("ml").addGroup("list").addGroup("element");
                element.addGroup("key_value").append("key", "k" + r).append("value", (long) (r * 10));
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();
        assertFalse("no stats for the list-of-map column", cols.containsKey("ml"));
        assertTrue(cols.containsKey("id"));
        assertEquals(OptionalLong.of(0L), cols.get("id").nullCount());
    }

    /**
     * A VARIANT column must surface as a single UNSUPPORTED attribute at the group's own name, not be
     * flattened like a STRUCT into the Variant encoding's internals. Before the fix the flattener
     * descended into an unshredded variant and emitted {@code var.metadata} / {@code var.value} as
     * {@code keyword} (both are un-annotated BINARY), so a query returned the raw Variant binary
     * encoding instead of the user's data.
     */
    public void testUnshreddedVariantColumnIsUnsupported() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              required int64 id;
              optional group var (VARIANT(1)) {
                required binary metadata;
                optional binary value;
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                g.add("id", (long) r);
                Group var = g.addGroup("var");
                var.append("metadata", Binary.fromConstantByteArray(new byte[] { 1, 0, 0 }));
                var.append("value", Binary.fromConstantByteArray(new byte[] { 12, (byte) r }));
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));

        Map<String, DataType> types = metadata.schema().stream().collect(Collectors.toMap(DatasetField::name, DatasetField::dataType));
        assertEquals("the variant surfaces at its own name, UNSUPPORTED", DataType.UNSUPPORTED, types.get("var"));
        // The regression this pins: the encoding's internals must not be addressable as keyword columns.
        assertFalse("the variant must not be flattened into its internals", types.containsKey("var.metadata"));
        assertFalse("the variant must not be flattened into its internals", types.containsKey("var.value"));
        assertEquals("only id and var", Set.of("id", "var"), types.keySet());

        // The flattener's logical name for a variant leaf is the variant group itself, which is what keeps
        // the statistics producers and buildColumnInfos keyed on a name an attribute actually has.
        assertEquals("var", ParquetFormatReader.logicalLeafName(schema, new String[] { "var", "metadata" }));
        assertEquals("var", ParquetFormatReader.logicalLeafName(schema, new String[] { "var", "value" }));

        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();
        assertFalse("no stats must be published for the variant column", cols.containsKey("var"));
        assertTrue(cols.containsKey("id"));
        assertEquals(Optional.of(0L), cols.get("id").minValue());
        assertEquals(Optional.of(2L), cols.get("id").maxValue());
    }

    /**
     * An unshredded VARIANT is homogeneously typed (both internals are BINARY), so the {@code metadata()}
     * path is uninteresting — the variant is UNSUPPORTED there and dropped by the publish filter either
     * way. The path it actually corrupts is the split/row-group stats
     * ({@link ParquetFormatReader#discoverSplitRanges} &rarr; {@code buildRowGroupStats}), which has no
     * UNSUPPORTED filter: once the flattener stops at the variant group, {@code metadata} and {@code value}
     * collapse onto the single name {@code var} and {@code put} last-writer-wins min/max/null_count/size
     * under it, serializing wrong per-split stats. Assert those keys are absent so this is a genuine
     * regression guard, mirroring {@link #testHomogeneousMapPublishesNoFoldedSplitStat}.
     */
    public void testVariantPublishesNoFoldedSplitStat() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              required int64 id;
              optional group var (VARIANT(1)) {
                required binary metadata;
                optional binary value;
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                g.add("id", (long) r);
                Group var = g.addGroup("var");
                var.append("metadata", Binary.fromConstantByteArray(new byte[] { 1, 0, 0 }));
                var.append("value", Binary.fromConstantByteArray(new byte[] { 12, (byte) r }));
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(createStorageObject(parquetData));
        assertEquals(1, ranges.size());
        Map<String, Object> stats = ranges.getFirst().statistics();
        assertNull("no folded variant min in split stats", stats.get("_stats.columns.var.min"));
        assertNull("no folded variant max in split stats", stats.get("_stats.columns.var.max"));
        assertNull("no folded variant null_count in split stats", stats.get("_stats.columns.var.null_count"));
        assertNull("no folded variant value_count in split stats", stats.get("_stats.columns.var.value_count"));
        assertNull("no folded variant size in split stats", stats.get("_stats.columns.var.size_bytes"));
        // Nothing under the variant may be published either. Asserting on the folded "var" keys alone would
        // pass on a fully pre-fix tree, where the leaves keep their own distinct names
        // (_stats.columns.var.metadata.size_bytes) and so trip none of the assertions above.
        assertEquals(
            "no variant-descended leaf may publish split stats",
            Set.of(),
            stats.keySet().stream().filter(k -> k.startsWith("_stats.columns.var")).collect(Collectors.toSet())
        );
        // The sibling scalar still publishes its real per-split stats.
        assertEquals(0L, stats.get("_stats.columns.id.min"));
        assertEquals(2L, stats.get("_stats.columns.id.max"));
        assertEquals(3L, stats.get("_stats.columns.id.value_count"));
    }

    /**
     * A shredded VARIANT, whose {@code typed_value} subtree carries the values in typed form. Two things
     * must hold: the whole group is still one UNSUPPORTED attribute (nothing under {@code var.typed_value}
     * is addressable), and its heterogeneously typed leaves must not be folded into one stats entry.
     * <p>
     * The BINARY {@code metadata} normalizes to a {@code String} extremum while the INT32
     * {@code typed_value} normalizes to an {@code Integer}; both collapse onto the name {@code var}, so
     * without the {@code isMapOrVariantDescendedLeaf} skip they meet in the min/max merge and trip the
     * heterogeneity net in {@link ParquetFormatReader#compareStatExtremum} — an {@code AssertionError}
     * under {@code -ea} (so, here), and a meaningless {@code 0} comparison in production. The real
     * {@code shredded_variant/case-046.parquet} fixture cannot pin this because its INT32 leaf is
     * all-null and never reaches the merge, hence the non-null {@code typed_value} written below.
     */
    public void testShreddedVariantColumnIsUnsupported() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              required int64 id;
              optional group var (VARIANT(1)) {
                required binary metadata;
                optional binary value;
                optional group typed_value {
                  required group a {
                    optional binary value;
                    optional int32 typed_value;
                  }
                }
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                g.add("id", (long) r);
                Group var = g.addGroup("var");
                var.append("metadata", Binary.fromConstantByteArray(new byte[] { 1, 0, 0 }));
                // Shredded: the value lives in typed_value, and is deliberately non-null so that its
                // INT32 extremum actually reaches the min/max merge against the BINARY metadata's.
                var.addGroup("typed_value").addGroup("a").append("typed_value", r);
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));

        Map<String, DataType> types = metadata.schema().stream().collect(Collectors.toMap(DatasetField::name, DatasetField::dataType));
        assertEquals(DataType.UNSUPPORTED, types.get("var"));
        assertEquals("only id and var", Set.of("id", "var"), types.keySet());
        assertEquals("var", ParquetFormatReader.logicalLeafName(schema, new String[] { "var", "typed_value", "a", "typed_value" }));

        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();
        assertFalse("no stats must be published for the variant column", cols.containsKey("var"));
        assertTrue(cols.containsKey("id"));
    }

    /**
     * A VARIANT nested inside a STRUCT: the flattener must stop at the variant at any depth, surfacing
     * {@code s.var} as UNSUPPORTED, and the statistics skip must be depth-driven too. The sibling struct
     * leaf {@code s.a} keeps its concrete stats. Mirrors {@link #testStructNestedMapDoesNotCrash}.
     */
    public void testStructNestedVariantColumnIsUnsupported() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              optional group s {
                required int64 a;
                optional group var (VARIANT(1)) {
                  required binary metadata;
                  optional binary value;
                }
              }
            }
            """);

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                Group s = g.addGroup("s");
                s.add("a", (long) r);
                Group var = s.addGroup("var");
                var.append("metadata", Binary.fromConstantByteArray(new byte[] { 1, 0, 0 }));
                var.append("value", Binary.fromConstantByteArray(new byte[] { 12, (byte) r }));
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));

        Map<String, DataType> types = metadata.schema().stream().collect(Collectors.toMap(DatasetField::name, DatasetField::dataType));
        assertEquals(DataType.UNSUPPORTED, types.get("s.var"));
        assertFalse("the nested variant must not be flattened", types.containsKey("s.var.metadata"));
        assertEquals("only s.a and s.var", Set.of("s.a", "s.var"), types.keySet());

        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();
        assertFalse("no stats for the nested variant", cols.containsKey("s.var"));
        assertTrue(cols.containsKey("s.a"));
        assertEquals(OptionalLong.of(0L), cols.get("s.a").nullCount());
    }

    /**
     * Parity: {@link ParquetFormatReader#metadataAsync} must resolve the same schema as the
     * synchronous {@link ParquetFormatReader#metadata}. The async path prefetches the footer tail via
     * {@code readBytesAsync} (completed here on a separate probe pool), seeds the footer-byte cache and
     * then runs the CPU-only parse; the resulting {@link SourceMetadata} must be indistinguishable
     * from the fully-synchronous path.
     */
    public void testMetadataAsyncMatchesSync() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("age")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("id", 7L);
            g.add("name", "Alice");
            g.add("age", 30);
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // Synchronous baseline against its own object.
        SourceMetadata syncMeta = reader.metadata(createStorageObject(parquetData));
        List<DatasetField> syncSchema = syncMeta.schema();

        // Async path over an object whose reads complete on a separate pool. Clear the reader's
        // caches so the async object's footer is genuinely fetched rather than served from the
        // sync baseline's seed (both objects share the same (path, length) key).
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null);
            PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, future);
            SourceMetadata asyncMeta = future.actionGet(30, TimeUnit.SECONDS);

            assertEquals("footer tail should be prefetched exactly once", 1, asyncReadCount.get());
            List<DatasetField> asyncSchema = asyncMeta.schema();
            assertEquals(syncSchema.size(), asyncSchema.size());
            for (int i = 0; i < syncSchema.size(); i++) {
                assertEquals(syncSchema.get(i).name(), asyncSchema.get(i).name());
                assertEquals(syncSchema.get(i).dataType(), asyncSchema.get(i).dataType());
            }
            // The async path parses via TailBackedInputFile, a different open path than the sync
            // ParquetStorageObjectAdapter — statistics are part of the metadata contract, so assert
            // row count, byte size and per-column stats match, not just the schema.
            assertStatisticsEqual(syncMeta, asyncMeta);

            FooterByteCache.Key key = FooterByteCache.Key.keyFor(asyncObject, asyncObject.length());
            ParquetMetadata seeded = reader.parsedFooterForTests(key);
            assertNotNull("async tail parse must seed the parsed-footer cache", seeded);
            reader.discoverSplitRanges(asyncObject);
            assertSame("Phase-2 loadFooter must reuse the Phase-1 instance", seeded, reader.parsedFooterForTests(key));
            ParquetReaderCounters readRangeCounters = (ParquetReaderCounters) reader.newReadCounters();
            try (
                CloseableIterator<Page> iterator = reader.readRange(
                    asyncObject,
                    new RangeReadContext(
                        List.of("id", "name", "age"),
                        10,
                        0,
                        parquetData.length,
                        List.of(),
                        ErrorPolicy.STRICT,
                        null,
                        FormatReader.NO_LIMIT,
                        null,
                        readRangeCounters
                    )
                )
            ) {
                assertTrue(iterator.hasNext());
                Page page = iterator.next();
                assertEquals(1, page.getPositionCount());
                assertEquals(7L, ((LongBlock) page.getBlock(0)).getLong(0));
                BytesRef scratch = new BytesRef();
                assertEquals("Alice", ((BytesRefBlock) page.getBlock(1)).getBytesRef(0, scratch).utf8ToString());
                assertEquals(30, ((IntBlock) page.getBlock(2)).getInt(0));
            }
            assertEquals("readRange over the seeded footer is a cache hit", 1, readRangeCounters.snapshot().footerCacheHits());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * Bytes the cache served are not stored back into it. The executor below holds the parse past the
     * entry's expiry, so the absent-key case is the one under test: the parse must work from the array it
     * was handed, and must not revive a key the cache has since released.
     */
    public void testBytesServedFromTheFooterCacheAreNotStoredAgain() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        TimeValue ttl = TimeValue.timeValueSeconds(2);
        Settings settings = Settings.builder().put(ExternalSourceCacheSettings.FOOTER_CACHE_TTL.getKey(), ttl).build();
        ParquetFormatReader reader = new ParquetFormatReader(settings, blockFactory);
        StorageObject object = createStorageObject(parquetData);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(object, object.length());

        // Seed the byte cache alone: the whole file is a suffix of itself, so the parse reads nothing more.
        reader.footerByteCacheForTests().put(key, parquetData);
        assertNotNull("the seeded tail must be live when the resolve reaches it", reader.footerByteCacheForTests().get(key));

        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Executor afterTheSeededEntryExpires = runnable -> pool.execute(() -> {
                safeSleep(ttl.millis() * 2);
                runnable.run();
            });
            PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
            reader.metadataAsync(object, afterTheSeededEntryExpires, future);

            assertNotNull("the footer must parse from the bytes the cache served", future.actionGet(30, TimeUnit.SECONDS));
            assertNull(
                "bytes served from the cache must not be stored again, so the entry stays expired",
                reader.footerByteCacheForTests().get(key)
            );
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * An object overwritten in place with a file of the same length keeps its {@code (path, length)} footer key. The
     * second read must report the new file's statistics, not the footer cached for the first file. See
     * elastic/esql-planning#2094.
     */
    public void testSameLengthOverwriteReadsNewFooterStatistics() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("overwritten");
        byte[] before = createParquetFile(schema, factory -> valueGroups(factory, 0, 100));
        byte[] after = createParquetFile(schema, factory -> valueGroups(factory, 1_000_000, 100));
        assertEquals("the overwrite must keep the file length", before.length, after.length);

        String location = "memory://overwrite/same-length.parquet";
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        assertEquals(Optional.of(0L), valueColumn(readMetadata(reader, createStorageObject(before, location))).minValue());
        assertEquals(
            "the second read must report the new file's statistics",
            Optional.of(1_000_000L),
            valueColumn(readMetadata(reader, createStorageObject(after, location, "v2"))).minValue()
        );
    }

    /** An overwrite that changes the length has its own footer key, so the new statistics are read. */
    public void testDifferentLengthOverwriteReadsNewFooterStatistics() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("overwritten");
        byte[] before = createParquetFile(schema, factory -> valueGroups(factory, 0, 100));
        byte[] after = createParquetFile(schema, factory -> valueGroups(factory, 1_000_000, 101));
        assertNotEquals(before.length, after.length);

        String location = "memory://overwrite/different-length.parquet";
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        assertEquals(Optional.of(0L), valueColumn(readMetadata(reader, createStorageObject(before, location))).minValue());
        assertEquals(Optional.of(1_000_000L), valueColumn(readMetadata(reader, createStorageObject(after, location, "v2"))).minValue());
    }

    /**
     * An object with no version has no footer-cache key, so its footer is read from storage on every read and never
     * cached. A versioned object's second read is served from the cache; see the footer cache hit tests.
     */
    public void testUnversionedObjectReadsFooterFromStorageEveryTime() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        try {
            AtomicInteger asyncReadCount = new AtomicInteger();
            StorageObject unversioned = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null, null, null);
            metadataAsyncDirect(reader, unversioned);
            int firstRead = asyncReadCount.get();
            assertTrue("the first read must reach storage", firstRead > 0);
            metadataAsyncDirect(reader, unversioned);
            assertEquals(
                "the second read must reach storage again: nothing is cached without a version",
                2 * firstRead,
                asyncReadCount.get()
            );
        } finally {
            probePool.shutdownNow();
        }
    }

    private static List<Group> valueGroups(SimpleGroupFactory factory, long firstValue, int rows) {
        List<Group> groups = new ArrayList<>();
        for (int i = 0; i < rows; i++) {
            Group group = factory.newGroup();
            group.add("v", firstValue + i);
            groups.add(group);
        }
        return groups;
    }

    private SourceMetadata readMetadata(ParquetFormatReader reader, StorageObject object) throws Exception {
        PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
        reader.metadataAsync(object, Runnable::run, future);
        return future.actionGet(30, TimeUnit.SECONDS);
    }

    private static SourceStatistics.ColumnStatistics valueColumn(SourceMetadata metadata) {
        return metadata.statistics().get().columnStatistics().get().get("v");
    }

    /**
     * Fourteen concurrent metadata callers per file share one tail GET. Distinct
     * {@link StorageObject} instances per caller still coalesce on {@code (path, length)}.
     */
    public void testMetadataAsyncCoalescesFourteenCallersPerFile() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata sync = reader.metadata(createStorageObject(parquetData, "memory://coalesce/sync.parquet"));
        reader.clearFooterCachesForTests();

        int files = 5;
        int callers = 14;
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger gets = new AtomicInteger();
        ExecutorService io = Executors.newFixedThreadPool(files);
        try {
            List<PlainActionFuture<SourceMetadata>> futures = new ArrayList<>(files * callers);
            for (int f = 0; f < files; f++) {
                String path = "memory://coalesce/f" + f + ".parquet";
                for (int c = 0; c < callers; c++) {
                    StorageObject object = gatedAsyncStorageObject(parquetData, path, io, gets, release, null);
                    PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
                    reader.metadataAsync(object, Runnable::run, future);
                    futures.add(future);
                }
            }
            assertEquals("one GET per file while 14 callers attach", files, gets.get());
            release.countDown();
            for (PlainActionFuture<SourceMetadata> future : futures) {
                SourceMetadata async = future.actionGet(30, TimeUnit.SECONDS);
                assertEquals(sync.schema().size(), async.schema().size());
                assertStatisticsEqual(sync, async);
            }
            assertEquals(files, gets.get());
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /**
     * Split-range callers coalesce the same way metadata callers do: 5 files × 14 callers → 5 GETs.
     */
    public void testDiscoverSplitRangesAsyncCoalescesFourteenCallersPerFile() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<RangeAwareFormatReader.SplitRange> sync = reader.discoverSplitRanges(
            createStorageObject(parquetData, "memory://coalesce/sync.parquet")
        );
        reader.clearFooterCachesForTests();

        int files = 5;
        int callers = 14;
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger gets = new AtomicInteger();
        ExecutorService io = Executors.newFixedThreadPool(files);
        try {
            List<PlainActionFuture<List<RangeAwareFormatReader.SplitRange>>> futures = new ArrayList<>(files * callers);
            for (int f = 0; f < files; f++) {
                String path = "memory://coalesce/split-" + f + ".parquet";
                for (int c = 0; c < callers; c++) {
                    StorageObject object = gatedAsyncStorageObject(parquetData, path, io, gets, release, null);
                    PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> future = new PlainActionFuture<>();
                    reader.discoverSplitRangesAsync(object, Runnable::run, future);
                    futures.add(future);
                }
            }
            assertEquals(files, gets.get());
            release.countDown();
            for (var future : futures) {
                assertSplitRangesEqual(sync, future.actionGet(30, TimeUnit.SECONDS));
            }
            assertEquals(files, gets.get());
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /**
     * Mixed metadata and split-range callers on the same files still pay one GET per file.
     */
    public void testMixedMetadataAndSplitCallersCoalesce() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject syncObject = createStorageObject(parquetData, "memory://coalesce/sync.parquet");
        SourceMetadata syncMeta = reader.metadata(syncObject);
        List<RangeAwareFormatReader.SplitRange> syncRanges = reader.discoverSplitRanges(syncObject);
        reader.clearFooterCachesForTests();

        int files = 5;
        int callers = 14;
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger gets = new AtomicInteger();
        ExecutorService io = Executors.newFixedThreadPool(files);
        try {
            List<PlainActionFuture<SourceMetadata>> metaFutures = new ArrayList<>();
            List<PlainActionFuture<List<RangeAwareFormatReader.SplitRange>>> rangeFutures = new ArrayList<>();
            for (int f = 0; f < files; f++) {
                String path = "memory://coalesce/mix-" + f + ".parquet";
                for (int c = 0; c < callers; c++) {
                    StorageObject object = gatedAsyncStorageObject(parquetData, path, io, gets, release, null);
                    if ((c & 1) == 0) {
                        PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
                        reader.metadataAsync(object, Runnable::run, future);
                        metaFutures.add(future);
                    } else {
                        PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> future = new PlainActionFuture<>();
                        reader.discoverSplitRangesAsync(object, Runnable::run, future);
                        rangeFutures.add(future);
                    }
                }
            }
            assertEquals(files, gets.get());
            release.countDown();
            for (var future : metaFutures) {
                assertStatisticsEqual(syncMeta, future.actionGet(30, TimeUnit.SECONDS));
            }
            for (var future : rangeFutures) {
                assertSplitRangesEqual(syncRanges, future.actionGet(30, TimeUnit.SECONDS));
            }
            assertEquals(files, gets.get());
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /**
     * A waiter attached to a failed leader flight retries with its own object: two GETs, waiter OK.
     */
    public void testFooterLoadWaiterRetriesAfterLeaderReadFailure() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        SourceMetadata expected = reader.metadata(createStorageObject(parquetData, "memory://coalesce/ok.parquet"));
        reader.clearFooterCachesForTests();

        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger gets = new AtomicInteger();
        AtomicBoolean failFirst = new AtomicBoolean(true);
        ExecutorService io = Executors.newSingleThreadExecutor();
        String path = "memory://coalesce/retry.parquet";
        try {
            PlainActionFuture<SourceMetadata> leader = new PlainActionFuture<>();
            PlainActionFuture<SourceMetadata> waiter = new PlainActionFuture<>();
            reader.metadataAsync(gatedAsyncStorageObject(parquetData, path, io, gets, release, failFirst), Runnable::run, leader);
            reader.metadataAsync(gatedAsyncStorageObject(parquetData, path, io, gets, release, failFirst), Runnable::run, waiter);
            assertEquals(1, gets.get());
            release.countDown();
            expectThrows(Exception.class, () -> leader.actionGet(30, TimeUnit.SECONDS));
            SourceMetadata recovered = waiter.actionGet(30, TimeUnit.SECONDS);
            assertStatisticsEqual(expected, recovered);
            assertEquals("leader GET plus waiter retry GET", 2, gets.get());
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /** A corrupt footer fails every coalesced waiter and is not cached. */
    public void testCorruptFooterFailsAllCallersAndIsNotCached() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        byte[] corrupt = parquetData.clone();
        Arrays.fill(corrupt, 0, Math.max(0, corrupt.length - 8), (byte) 0);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();

        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger gets = new AtomicInteger();
        ExecutorService io = Executors.newSingleThreadExecutor();
        String path = "memory://coalesce/corrupt.parquet";
        try {
            List<PlainActionFuture<SourceMetadata>> futures = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
                reader.metadataAsync(gatedAsyncStorageObject(corrupt, path, io, gets, release, null), Runnable::run, future);
                futures.add(future);
            }
            assertEquals(1, gets.get());
            release.countDown();
            for (var future : futures) {
                expectThrows(Exception.class, () -> future.actionGet(30, TimeUnit.SECONDS));
            }
            StorageObject keyObject = createStorageObject(corrupt, path);
            assertNull(reader.parsedFooterForTests(FooterByteCache.Key.keyFor(keyObject, keyObject.length())));
            assertEquals("leader GET plus one waiter retry GET", 2, gets.get());
            PlainActionFuture<SourceMetadata> fresh = new PlainActionFuture<>();
            reader.metadataAsync(gatedAsyncStorageObject(corrupt, path, io, gets, release, null), Runnable::run, fresh);
            expectThrows(Exception.class, () -> fresh.actionGet(30, TimeUnit.SECONDS));
            assertNull(reader.parsedFooterForTests(FooterByteCache.Key.keyFor(keyObject, keyObject.length())));
            assertEquals("uncached corrupt footer is loaded again by a fresh caller", 3, gets.get());
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /**
     * The waiter executor restores header B even though the leader parse completes under header A.
     */
    public void testFooterWaiterExecutorRestoresCallerHeader() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();

        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader("x-esql-footer", "A");
        var restorableA = threadContext.newRestorableContext(true);
        threadContext.stashContext();
        threadContext.putHeader("x-esql-footer", "B");
        var restorableB = threadContext.newRestorableContext(true);
        threadContext.stashContext();

        Executor execA = ExternalIoExecutors.restoring(Runnable::run, restorableA, null);
        Executor execB = ExternalIoExecutors.restoring(Runnable::run, restorableB, null);

        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger gets = new AtomicInteger();
        ExecutorService io = Executors.newSingleThreadExecutor();
        String path = "memory://coalesce/ctx.parquet";
        AtomicReference<String> headerOnLeader = new AtomicReference<>();
        AtomicReference<String> headerOnWaiter = new AtomicReference<>();
        try {
            PlainActionFuture<SourceMetadata> leader = new PlainActionFuture<>();
            PlainActionFuture<SourceMetadata> waiter = new PlainActionFuture<>();
            reader.metadataAsync(gatedAsyncStorageObject(parquetData, path, io, gets, release, null), execA, ActionListener.wrap(meta -> {
                headerOnLeader.set(threadContext.getHeader("x-esql-footer"));
                leader.onResponse(meta);
            }, leader::onFailure));
            reader.metadataAsync(gatedAsyncStorageObject(parquetData, path, io, gets, release, null), execB, ActionListener.wrap(meta -> {
                headerOnWaiter.set(threadContext.getHeader("x-esql-footer"));
                waiter.onResponse(meta);
            }, waiter::onFailure));
            assertEquals(1, gets.get());
            release.countDown();
            leader.actionGet(30, TimeUnit.SECONDS);
            waiter.actionGet(30, TimeUnit.SECONDS);
            assertEquals("A", headerOnLeader.get());
            assertEquals("B", headerOnWaiter.get());
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /**
     * After {@code metadataAsync} on a file that fits in the 64 KiB footer prefetch, a later
     * optimized scan must reuse the cached whole-file tail: still one GET, rows intact.
     */
    public void testTinyFileMetadataThenScanIsOneGet() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        assertThat(parquetData.length, lessThanOrEqualTo(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));
        assertFooterThenScanGetCount(parquetData, 1);
    }

    /**
     * A file larger than the 64 KiB tail still needs a data GET: only the suffix is cached.
     */
    public void testLargeFileMetadataThenScanStillDataGet() throws Exception {
        byte[] parquetData = createPaddedParquet(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES + 16 * 1024);
        assertThat(parquetData.length, greaterThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null);
            metadataAsyncDirect(reader, asyncObject);
            assertEquals(1, asyncReadCount.get());
            int rows = drainAllRows(reader, asyncObject);
            assertEquals(1, rows);
            assertEquals("metadata plus one coalesced data GET", 2, asyncReadCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * A refill that cannot read must leave the query working, not break it. This is the claim the swallow in
     * {@code ParquetStorageObjectAdapter.refillWholeFileFooter} rests on, and the adapter's own failure tests
     * only assert cache state: nothing stored, no stream leaked, charges refunded. Here the whole query runs
     * with the refill's route to storage ({@code newStream}) failing and the scan's route
     * ({@code readBytesAsync}) healthy, so the scan must fall back to ranged data GETs and still return the
     * rows. The two routes are separate in production too — the refill opens a stream while the preload and
     * the column-chunk prefetch read asynchronously — which is why a failure on one need not condemn the other.
     */
    public void testQueryStillRunsWhenTheFooterRefillCannotRead() throws Exception {
        assertRefillFailureLeavesTheQueryRunning(path -> new IOException("simulated stream failure"));
    }

    /**
     * The same guarantee for the class a real provider actually raises. {@code GcsStorageObject.mapReadFailure}
     * turns a retryable status (5xx, 429) into an {@link ExternalUnavailableException}, which is unchecked —
     * it extends {@code ExternalException} through {@code QlException} — so a catch of {@code IOException}
     * alone would absorb a local read error and let a store throttle fail the query. This is the cell that
     * matters in production, and it is the one no test covered.
     */
    public void testQueryStillRunsWhenTheFooterRefillIsThrottled() throws Exception {
        assertRefillFailureLeavesTheQueryRunning(
            path -> new ExternalUnavailableException(ExternalException.Condition.STORE_THROTTLED, path, "HTTP 429", "", true, 100L)
        );
    }

    private void assertRefillFailureLeavesTheQueryRunning(java.util.function.Function<StoragePath, Exception> failure) throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        assertThat(parquetData.length, lessThanOrEqualTo(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamAttempts = new AtomicInteger();
        try {
            StorageObject healthy = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null);
            // Same bytes and the same cache key, but every stream open fails. readBytesAsync still works.
            StorageObject streamsFail = new StorageObject() {
                @Override
                public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

                @Override
                public StorageIdentity storageIdentity() {
                    return AbstractTestStorageObject.NOOP;
                }

                @Override
                public String version() {
                    // The same key as the healthy object, which is what makes this the same cache entry.
                    return healthy.version();
                }

                @Override
                public InputStream newStream() throws IOException {
                    streamAttempts.incrementAndGet();
                    throw rethrow(failure.apply(path()));
                }

                @Override
                public InputStream newStream(long position, long length) throws IOException {
                    streamAttempts.incrementAndGet();
                    throw rethrow(failure.apply(path()));
                }

                @Override
                public void readBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor ignored,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    healthy.readBytesAsync(position, length, factory, ignored, listener);
                }

                @Override
                public long length() {
                    return parquetData.length;
                }

                @Override
                public Instant lastModified() {
                    return Instant.ofEpochMilli(0);
                }

                @Override
                public boolean exists() {
                    return true;
                }

                @Override
                public boolean supportsNativeAsync() {
                    return true;
                }

                @Override
                public StoragePath path() {
                    return healthy.path();
                }
            };

            FooterByteCache.Key key = FooterByteCache.Key.keyFor(healthy);
            metadataAsyncDirect(reader, healthy);
            assertEquals("the async prefetch stores the whole small object", 1, asyncReadCount.get());
            assertNotNull(reader.footerByteCacheForTests().get(key));

            // The state the refill exists for: byte entry gone, parsed entry still warm.
            reader.footerByteCacheForTests().invalidateAll();
            assertNotNull("the parsed entry must survive the byte expiry", reader.parsedFooterForTests(key));

            assertEquals("the query still returns its rows", 1, drainAllRows(reader, streamsFail));
            assertThat("the refill tried to read and failed", streamAttempts.get(), greaterThan(0));
            assertNull("a failed refill stores nothing", reader.footerByteCacheForTests().get(key));
            assertThat("with no entry to serve it, the scan fetched its data with ranged GETs", asyncReadCount.get(), greaterThan(1));
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * The scan path only peeks the footer byte cache ({@code CoalescedRangeReader.lookupFooterCacheHit}) and a
     * parsed-footer hit reads no bytes, so once a small file's byte entry has expired while its parsed entry
     * stays warm nothing would write it back: every later scan would issue ranged data GETs for the life of
     * the parsed entry. The next scan must instead re-read the whole object once and store it, and the scan
     * after that must issue no storage request at all. Rows stay correct throughout.
     */
    public void testScanAfterFooterByteExpiryRefillsTheByteCache() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        assertThat(parquetData.length, lessThanOrEqualTo(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null, streamCount);
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(asyncObject);
            metadataAsyncDirect(reader, asyncObject);
            assertEquals(1, asyncReadCount.get());
            assertEquals(0, streamCount.get());
            assertNotNull("metadata stores the whole small object as its footer", reader.footerByteCacheForTests().get(key));

            // Expire the byte entry alone; the parsed entry stays warm.
            reader.footerByteCacheForTests().invalidateAll();
            assertNotNull("the parsed entry must survive the byte expiry", reader.parsedFooterForTests(key));

            assertEquals(1, drainAllRows(reader, asyncObject));
            assertEquals("the scan re-reads the whole object once through the adapter", 1, streamCount.get());
            assertEquals("no ranged data GET: the scan is served from the refilled entry", 1, asyncReadCount.get());
            byte[] refilled = reader.footerByteCacheForTests().get(key);
            assertNotNull("the scan must write the byte entry back", refilled);
            assertEquals(parquetData.length, refilled.length);

            assertEquals(1, drainAllRows(reader, asyncObject));
            assertEquals("a scan over the refilled entry opens no stream", 1, streamCount.get());
            assertEquals("a scan over the refilled entry issues no GET", 1, asyncReadCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * A filtered scan needs the refill as much as an unfiltered one, which is not obvious: row-group pruning
     * reads column indexes, so it looks like a window fill that the relaxed admission gate would re-seed on
     * its own. It is not — those reads are asynchronous and never touch the adapter window. Measured either
     * side of the refill on a small object with a pushed filter: with the refill removed the scan opens no
     * stream at all, issues three ranged GETs and leaves the entry absent; with it, one whole-object read
     * serves the scan and the entry is back. So this test is also the gate on the refill being reached from
     * the filtered path, and removing the call reddens the two counts below as well as the entry.
     */
    public void testFilteredScanAfterFooterByteExpiryAlsoRefills() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        assertThat(parquetData.length, lessThanOrEqualTo(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));
        FilterPredicate filter = FilterApi.gt(FilterApi.longColumn("i64_0"), -1L);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withPushedFilter(FilterCompat.get(filter));
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null, streamCount);
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(asyncObject);
            metadataAsyncDirect(reader, asyncObject);
            assertEquals("the metadata prefetch is the only GET so far", 1, asyncReadCount.get());

            // The state the refill exists for: byte entry gone, parsed entry still warm.
            reader.footerByteCacheForTests().invalidateAll();
            assertNotNull("the parsed entry must survive the byte expiry", reader.parsedFooterForTests(key));

            assertEquals("the filtered scan still returns its rows", 1, drainAllRows(reader, asyncObject));
            assertEquals("the refill reads the whole object once through the adapter", 1, streamCount.get());
            assertEquals("no ranged data GET: the filtered scan is served from the refilled entry", 1, asyncReadCount.get());
            byte[] refilled = reader.footerByteCacheForTests().get(key);
            assertNotNull("the filtered scan must write the byte entry back", refilled);
            assertEquals(parquetData.length, refilled.length);
        } finally {
            probePool.shutdownNow();
        }
    }

    public void testSyncFooterParseStoresSmallFileAsItsFooter() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        assertThat(parquetData.length, lessThanOrEqualTo(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        try {
            StorageObject object = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null, streamCount);
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);
            assertNotNull(reader.metadata(object));
            assertEquals("the sync parse is one whole-object stream read", 1, streamCount.get());
            assertEquals(0, asyncReadCount.get());
            byte[] stored = reader.footerByteCacheForTests().get(key);
            assertNotNull("the sync parse must store the whole small object as its footer", stored);
            assertEquals(parquetData.length, stored.length);

            assertEquals(1, drainAllRows(reader, object));
            assertEquals("the scan is served from the stored entry: no GET", 0, asyncReadCount.get());
            assertEquals("the scan is served from the stored entry: no stream", 1, streamCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * Cold sync footer load on a file larger than the sliding window must issue a single 64 KiB
     * tail GET when {@code footer + 8 <= 64 KiB}, and {@link FooterByteCache} must store the 64 KiB
     * tail read (matching the async loader policy).
     */
    public void testSyncLargeFileFooterLoadIssuesSingleTailGetAndCachesTail() throws Exception {
        byte[] parquetData = createPaddedParquet(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 128 * 1024);
        assertThat(parquetData.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        int footerRegion = parquetFooterRegion(parquetData);
        assertThat(footerRegion, lessThanOrEqualTo(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        List<long[]> streamReads = new ArrayList<>();
        StorageObject object = createRecordingSyncStorageObject(parquetData, streamReads);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);

        SourceMetadata meta = reader.metadata(object);
        assertEquals(1, meta.schema().size());
        assertEquals("sync footer load must issue a single tail GET", 1, streamReads.size());
        assertEquals((long) parquetData.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.getFirst()[0]);
        assertEquals(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.getFirst()[1]);

        byte[] expectedTail = Arrays.copyOfRange(
            parquetData,
            parquetData.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES,
            parquetData.length
        );
        byte[] cached = reader.footerByteCacheForTests().get(key);
        assertNotNull("FooterByteCache must retain the 64 KiB tail read", cached);
        assertEquals(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, cached.length);
        assertArrayEquals(expectedTail, cached);

        // Fresh reader sharing no ParsedFooterCache, exercising the cold sync scan path (read).
        ParquetFormatReader scanReader = new ParquetFormatReader(blockFactory);
        scanReader.clearFooterCachesForTests();
        streamReads.clear();
        assertEquals(1, drainAllRows(scanReader, object));
        assertThat(streamReads.size(), greaterThanOrEqualTo(1));
        assertEquals(
            "first GET on cold sync scan must be the 64 KiB tail prefetch, not an 8-byte trailer GET",
            ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES,
            streamReads.getFirst()[1]
        );
        byte[] scanCached = scanReader.footerByteCacheForTests().get(key);
        assertNotNull(scanCached);
        assertArrayEquals(expectedTail, scanCached);

        // Also exercise the cold sync readRange path.
        ParquetFormatReader rangeReader = new ParquetFormatReader(blockFactory);
        rangeReader.clearFooterCachesForTests();
        streamReads.clear();
        ParquetReaderCounters counters = (ParquetReaderCounters) rangeReader.newReadCounters();
        try (
            CloseableIterator<Page> it = rangeReader.readRange(
                object,
                new RangeReadContext(
                    List.of("payload"),
                    10,
                    0,
                    ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE,
                    List.of(),
                    ErrorPolicy.STRICT,
                    null,
                    FormatReader.NO_LIMIT,
                    null,
                    counters
                )
            )
        ) {
            int rows = 0;
            while (it.hasNext()) {
                Page page = it.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
            assertEquals(1, rows);
        }
        assertEquals(1, counters.snapshot().footerCacheMisses());
        assertThat(streamReads.size(), greaterThanOrEqualTo(1));
        assertEquals(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.getFirst()[1]);
        byte[] rangeCached = rangeReader.footerByteCacheForTests().get(key);
        assertNotNull(rangeCached);
        assertArrayEquals(expectedTail, rangeCached);
    }

    /**
     * Cold sync footer load on a file larger than the sliding window whose {@code footer + 8}
     * exceeds 64 KiB must fall back to a second exact GET and store only the exact {@code footer + 8}
     * bytes (never the partial 64 KiB tail).
     */
    public void testSyncLargeWideFooterIssuesTwoGetsAndCachesExactFooter() throws Exception {
        int columns = 2000;
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns - 1; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        builder.required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("payload");
        byte[] parquetData = createParquetFile(builder.named("wide_large_schema"), factory -> {
            Group g = factory.newGroup();
            g.add("col_0", 1L);
            g.add("payload", "x".repeat(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 128 * 1024));
            return List.of(g);
        });
        assertThat(parquetData.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        int footerRegion = parquetFooterRegion(parquetData);
        assertThat(footerRegion, greaterThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withSchemaMaxFields(
            ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS
        );
        reader.clearFooterCachesForTests();
        List<long[]> streamReads = new ArrayList<>();
        StorageObject object = createRecordingSyncStorageObject(parquetData, streamReads);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);

        SourceMetadata meta = reader.metadata(object);
        assertEquals(columns, meta.schema().size());
        assertEquals("wide footer > 64 KiB needs tail prefetch + exact footer GET", 2, streamReads.size());
        assertEquals((long) parquetData.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.get(0)[0]);
        assertEquals(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.get(0)[1]);
        assertEquals((long) parquetData.length - footerRegion, streamReads.get(1)[0]);
        assertEquals(footerRegion, streamReads.get(1)[1]);

        byte[] cached = reader.footerByteCacheForTests().get(key);
        assertNotNull(cached);
        assertEquals(footerRegion, cached.length);
        assertArrayEquals(Arrays.copyOfRange(parquetData, parquetData.length - footerRegion, parquetData.length), cached);
    }

    /**
     * An allowed Parquet footer larger than {@link ParquetStorageObjectAdapter#DEFAULT_WINDOW_SIZE}
     * (up to {@link ParquetFormatReader#MAX_FOOTER_READ_BYTES}) must fall back to a single exact
     * second GET through {@link ParquetFormatReader#metadata(StorageObject)}.
     */
    public void testSyncAllowedFooterLargerThanDefaultWindowUsesTwoGets() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("large_footer_schema");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withExtraMetaData(Map.of("pad", "x".repeat(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 256 * 1024)))
                .build()
        ) {
            Group g = groupFactory.newGroup();
            g.add("payload", "y");
            writer.write(g);
        }
        byte[] parquetData = out.toByteArray();
        int footerRegion = parquetFooterRegion(parquetData);
        assertThat(footerRegion, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        assertThat(footerRegion, lessThanOrEqualTo(ParquetFormatReader.MAX_FOOTER_READ_BYTES));

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        List<long[]> streamReads = new ArrayList<>();
        StorageObject object = createRecordingSyncStorageObject(parquetData, streamReads);

        SourceMetadata meta = reader.metadata(object);
        assertEquals(1, meta.schema().size());
        assertEquals("allowed footer > DEFAULT_WINDOW_SIZE must take exactly 2 GETs", 2, streamReads.size());
        assertEquals((long) parquetData.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.get(0)[0]);
        assertEquals((long) ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.get(0)[1]);
        assertEquals((long) parquetData.length - footerRegion, streamReads.get(1)[0]);
        assertEquals((long) footerRegion, streamReads.get(1)[1]);
    }

    /**
     * A file in {@code (64 KiB, SYNC_WHOLE_FILE_FOOTER_MAX_BYTES]} with a wide footer ({@code > 64 KiB})
     * still loads its footer in 1 sync GET and caches only the exact trailing {@code footer + 8}
     * slice in {@link FooterByteCache}. Larger files ({@code > 256 KiB}), including on {@code forRange},
     * never read the whole file on the sync footer path and instead issue a 64 KiB tail GET followed
     * by an exact {@code footer + 8} GET.
     */
    public void testSyncSmallWideFooterTakesSingleGetAndCachesExactSlice() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("within_window_wide_footer");
        byte[] smallWideData = createWideFooterParquet(schema, 1);
        int smallFooterRegion = parquetFooterRegion(smallWideData);
        assertThat(smallWideData.length, greaterThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));
        assertThat(smallWideData.length, lessThanOrEqualTo(ParquetFormatReader.SYNC_WHOLE_FILE_FOOTER_MAX_BYTES));
        assertThat(smallFooterRegion, greaterThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        List<long[]> smallReads = new ArrayList<>();
        StorageObject smallObj = createRecordingSyncStorageObject(smallWideData, smallReads);
        FooterByteCache.Key smallKey = FooterByteCache.Key.keyFor(smallObj);

        SourceMetadata initialSmall = reader.metadata(smallObj);
        assertEquals(1, initialSmall.schema().size());
        int initialSmallBlocks = reader.parsedFooterForTests(smallKey).getBlocks().size();
        assertEquals("small file <= 256 KiB with wide footer must take 1 GET", 1, smallReads.size());
        assertEquals(0L, smallReads.getFirst()[0]);
        assertEquals((long) smallWideData.length, smallReads.getFirst()[1]);
        byte[] cachedSmall = reader.footerByteCacheForTests().get(smallKey);
        assertNotNull("exact footer slice must be cached after whole-file sync footer read", cachedSmall);
        assertEquals(smallFooterRegion, cachedSmall.length);
        assertArrayEquals(Arrays.copyOfRange(smallWideData, smallWideData.length - smallFooterRegion, smallWideData.length), cachedSmall);

        reader.clearParsedFootersForTests();
        SourceMetadata reloadedSmall = reader.metadata(smallObj);
        assertEquals("reload after parsed-footer eviction must hit FooterByteCache with 0 GETs", 1, smallReads.size());
        assertEquals(initialSmall.schema(), reloadedSmall.schema());
        assertEquals(initialSmallBlocks, reader.parsedFooterForTests(smallKey).getBlocks().size());

        byte[] rangeWindowData = createWideFooterParquet(schema, ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 256 * 1024);
        int rangeFooterRegion = parquetFooterRegion(rangeWindowData);
        assertThat(rangeWindowData.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        assertThat(rangeWindowData.length, lessThanOrEqualTo(ParquetStorageObjectAdapter.MAX_WINDOW_SIZE));
        assertThat(rangeFooterRegion, greaterThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        reader.clearFooterCachesForTests();
        List<long[]> rangeReads = new ArrayList<>();
        StorageObject rangeObj = createRecordingSyncStorageObject(rangeWindowData, rangeReads);
        FooterByteCache.Key rangeKey = FooterByteCache.Key.keyFor(rangeObj);
        try (
            CloseableIterator<Page> it = reader.readRange(
                rangeObj,
                new RangeReadContext(List.of(), 10, 0, rangeWindowData.length, List.of(), ErrorPolicy.STRICT)
            )
        ) {
            int rows = 0;
            while (it.hasNext()) {
                Page page = it.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
            assertEquals(1, rows);
        }
        assertThat(
            "forRange on > 256 KiB wide-footer file must use 2 bounded footer GETs plus scan reads",
            rangeReads.size(),
            greaterThanOrEqualTo(2)
        );
        assertEquals((long) rangeWindowData.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, rangeReads.get(0)[0]);
        assertEquals((long) ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, rangeReads.get(0)[1]);
        assertEquals((long) rangeWindowData.length - rangeFooterRegion, rangeReads.get(1)[0]);
        assertEquals((long) rangeFooterRegion, rangeReads.get(1)[1]);

        byte[] cachedRange = reader.footerByteCacheForTests().get(rangeKey);
        assertNotNull(cachedRange);
        assertEquals(rangeFooterRegion, cachedRange.length);
        assertArrayEquals(
            Arrays.copyOfRange(rangeWindowData, rangeWindowData.length - rangeFooterRegion, rangeWindowData.length),
            cachedRange
        );

        int readsAfterScan = rangeReads.size();
        reader.clearParsedFootersForTests();
        SourceMetadata reloadedRange = reader.metadata(rangeObj);
        assertEquals("reload after parsed-footer eviction must hit FooterByteCache with 0 GETs", readsAfterScan, rangeReads.size());
        assertEquals(1, reloadedRange.schema().size());
        assertEquals(1, reader.parsedFooterForTests(rangeKey).getBlocks().size());
    }

    /**
     * Pins the exact {@link ParquetFormatReader#SYNC_WHOLE_FILE_FOOTER_MAX_BYTES} transition:
     * a wide-footer file of exact length 256 KiB reads in 1 whole-file GET, whereas 256 KiB + 1
     * byte reads the 64 KiB tail first followed by the exact {@code footer + 8} GET.
     */
    public void testSyncWideFooterExactThresholdTransition() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("threshold_wide_footer");
        int threshold = 256 * 1024;
        byte[] atThreshold = createWideFooterParquetExactSize(schema, threshold);
        byte[] overThreshold = createWideFooterParquetExactSize(schema, threshold + 1);

        int atFooterRegion = parquetFooterRegion(atThreshold);
        int overFooterRegion = parquetFooterRegion(overThreshold);
        assertEquals(threshold, atThreshold.length);
        assertEquals(threshold + 1, overThreshold.length);
        assertThat(atFooterRegion, greaterThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));
        assertThat(overFooterRegion, greaterThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();

        List<long[]> atReads = new ArrayList<>();
        StorageObject atObj = createRecordingSyncStorageObject(atThreshold, atReads);
        assertEquals(1, reader.metadata(atObj).schema().size());
        assertEquals("exact 256 KiB wide-footer file must take 1 GET", 1, atReads.size());
        assertEquals(0L, atReads.getFirst()[0]);
        assertEquals((long) atThreshold.length, atReads.getFirst()[1]);

        reader.clearFooterCachesForTests();
        List<long[]> overReads = new ArrayList<>();
        StorageObject overObj = createRecordingSyncStorageObject(overThreshold, overReads);
        assertEquals(1, reader.metadata(overObj).schema().size());
        assertEquals("256 KiB + 1 wide-footer file must take 2 GETs", 2, overReads.size());
        assertEquals((long) overThreshold.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, overReads.get(0)[0]);
        assertEquals((long) ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, overReads.get(0)[1]);
        assertEquals((long) overThreshold.length - overFooterRegion, overReads.get(1)[0]);
        assertEquals((long) overFooterRegion, overReads.get(1)[1]);
    }

    private byte[] createWideFooterParquet(MessageType schema, int payloadBytes) throws IOException {
        return createWideFooterParquet(schema, payloadBytes, 128 * 1024);
    }

    private byte[] createWideFooterParquet(MessageType schema, int payloadBytes, int padBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withExtraMetaData(Map.of("pad", "x".repeat(padBytes)))
                .build()
        ) {
            Group g = groupFactory.newGroup();
            g.add("payload", "y".repeat(payloadBytes));
            writer.write(g);
        }
        return out.toByteArray();
    }

    private byte[] createWideFooterParquetExactSize(MessageType schema, int targetLength) throws IOException {
        int payloadBytes = 1;
        byte[] data = createWideFooterParquet(schema, payloadBytes);
        for (int i = 0; i < 4 && data.length != targetLength; i++) {
            payloadBytes += targetLength - data.length;
            assertTrue("targetLength must exceed wide-footer overhead", payloadBytes > 0);
            data = createWideFooterParquet(schema, payloadBytes);
        }
        assertEquals("wide-footer fixture must match target length", targetLength, data.length);
        return data;
    }

    /**
     * A data-heavy file in {@code (SYNC_WHOLE_FILE_FOOTER_MAX_BYTES, DEFAULT_WINDOW_SIZE]} with a
     * normal {@code <= 64 KiB} footer must read only the 64 KiB tail (no multi-MiB over-read),
     * keep peak breaker usage bounded, populate {@link FooterByteCache}, and serve reloads after
     * parsed-footer eviction with 0 GETs.
     */
    public void testSyncMediumDataHeavyFileReadsOnlyTailAndCachesFooter() throws Exception {
        byte[] parquetData = createPaddedParquet(1024 * 1024);
        int footerRegion = parquetFooterRegion(parquetData);
        assertThat(parquetData.length, greaterThan(ParquetFormatReader.SYNC_WHOLE_FILE_FOOTER_MAX_BYTES));
        assertThat(parquetData.length, lessThanOrEqualTo(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        assertThat(footerRegion, lessThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        var breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        ParquetFormatReader reader = new ParquetFormatReader(new BlockFactory(breaker, this.blockFactory.bigArrays()));
        reader.clearFooterCachesForTests();

        List<long[]> streamReads = new ArrayList<>();
        AtomicLong peakBreakerUsed = new AtomicLong();
        StorageObject object = new StorageObject() {
            private final StorageObject delegate = createRecordingSyncStorageObject(parquetData, streamReads);

            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return delegate.version();
            }

            @Override
            public StorageIdentity storageIdentity() {
                return delegate.storageIdentity();
            }

            @Override
            public InputStream newStream() throws IOException {
                return delegate.newStream();
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                InputStream in = delegate.newStream(position, length);
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        peakBreakerUsed.accumulateAndGet(breaker.getUsed(), Math::max);
                        return in.read();
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        peakBreakerUsed.accumulateAndGet(breaker.getUsed(), Math::max);
                        return in.read(b, off, len);
                    }

                    @Override
                    public void close() throws IOException {
                        in.close();
                    }
                };
            }

            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public Instant lastModified() throws IOException {
                return delegate.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return delegate.exists();
            }

            @Override
            public StoragePath path() {
                return delegate.path();
            }
        };
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);

        SourceMetadata initial = reader.metadata(object);
        assertEquals(1, initial.schema().size());
        int initialBlocks = reader.parsedFooterForTests(key).getBlocks().size();
        assertEquals(1, streamReads.size());
        assertEquals((long) parquetData.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.getFirst()[0]);
        assertEquals((long) ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.getFirst()[1]);
        assertThat(
            "peak breaker footprint must stay bounded to the 64 KiB tail read",
            peakBreakerUsed.get(),
            lessThan(HeapFootprint.byteArrayBytes(128 * 1024))
        );
        assertEquals(0L, breaker.getUsed());

        byte[] cached = reader.footerByteCacheForTests().get(key);
        assertNotNull(cached);
        assertEquals(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, cached.length);

        reader.clearParsedFootersForTests();
        SourceMetadata reloaded = reader.metadata(object);
        assertEquals("reload after parsed-footer eviction must hit FooterByteCache with 0 GETs", 1, streamReads.size());
        assertEquals(initial.schema(), reloaded.schema());
        assertEquals(initialBlocks, reader.parsedFooterForTests(key).getBlocks().size());
    }

    /**
     * Green-on-main control: when a {@code (64 KiB, SYNC_WHOLE_FILE_FOOTER_MAX_BYTES]} file's exact
     * {@code footer + 8} exceeds {@link FooterByteCache#maxEntryBytes()}, sync load succeeds in 1
     * GET and skips byte caching cleanly.
     */
    public void testSyncSmallWideFooterSkipsCacheWhenExceedingEntryCap() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("small_wide_cap_control");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withExtraMetaData(Map.of("pad", "x".repeat(128 * 1024)))
                .build()
        ) {
            Group g = groupFactory.newGroup();
            g.add("payload", "y");
            writer.write(g);
        }
        byte[] parquetData = out.toByteArray();
        int footerRegion = parquetFooterRegion(parquetData);
        assertThat(parquetData.length, lessThanOrEqualTo(ParquetFormatReader.SYNC_WHOLE_FILE_FOOTER_MAX_BYTES));
        assertThat(footerRegion, greaterThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        Settings settings = Settings.builder().put(ExternalSourceCacheSettings.FOOTER_CACHE_SIZE.getKey(), "64kb").build();
        ParquetFormatReader reader = new ParquetFormatReader(settings, blockFactory);
        assertThat(reader.footerByteCacheForTests().maxEntryBytes(), equalTo(16L * 1024));

        List<long[]> streamReads = new ArrayList<>();
        StorageObject object = createRecordingSyncStorageObject(parquetData, streamReads);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);

        assertEquals(1, reader.metadata(object).schema().size());
        assertEquals(1, streamReads.size());
        assertNull("exact footer exceeding maxEntryBytes must not be cached", reader.footerByteCacheForTests().get(key));
    }

    /**
     * A {@link #testSyncFooterLoadMatrix} cell: a file-size band {@code (minLength, maxLength]}, the footer's width, and
     * whether its bytes fit a {@link FooterByteCache} entry.
     */
    private record FooterCell(
        String name,
        int minLength,
        int maxLength,
        boolean wideFooter,
        boolean bytesCached,
        CheckedSupplier<byte[], IOException> file
    ) {}

    /**
     * Sync footer load across the file sizes that change how it reads ({@code <= 64 KiB}, {@code <= 256 KiB}, larger) and
     * the scan windows ({@code <= 4 MiB}, {@code <= 8 MiB}, larger), each with a footer within and beyond the 64 KiB tail.
     * Per cell: the exact GETs (no silent over-read), the exact {@link FooterByteCache} slice, a reload after parsed-footer
     * eviction with no GET, and a range read that hits the parsed footer, then re-parses it from the byte cache with no
     * footer GET. A footer over the byte cache's entry cap is the designed exception: never cached, so read on every reload.
     */
    public void testSyncFooterLoadMatrix() throws Exception {
        Settings settings = Settings.builder()
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_SIZE.getKey(), "64mb")
            .put(ExternalSourceCacheSettings.FOOTER_PARSED_CACHE_SIZE.getKey(), "64mb")
            .build();
        int entryCap = Math.toIntExact(new ParquetFormatReader(settings, blockFactory).footerByteCacheForTests().maxEntryBytes());
        int tail = ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES;
        int whole = ParquetFormatReader.SYNC_WHOLE_FILE_FOOTER_MAX_BYTES;
        int window = ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE;
        int maxWindow = ParquetStorageObjectAdapter.MAX_WINDOW_SIZE;
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("footer_matrix");
        int medium = randomIntBetween(512 * 1024, 3 * 1024 * 1024);
        int large = randomIntBetween(window + 64 * 1024, maxWindow - 512 * 1024);
        int huge = randomIntBetween(maxWindow + 64 * 1024, maxWindow + 1024 * 1024);
        List<FooterCell> cells = List.of(
            new FooterCell("own footer", 0, tail, false, true, () -> createPaddedParquet(randomIntBetween(1, 16 * 1024))),
            new FooterCell("small", tail, whole, false, true, () -> createPaddedParquet(randomIntBetween(96 * 1024, 160 * 1024))),
            new FooterCell("small, wide", tail, whole, true, true, () -> createWideFooterParquet(schema, randomIntBetween(1, 64 * 1024))),
            new FooterCell("medium", whole, window, false, true, () -> createPaddedParquet(medium)),
            new FooterCell("medium, wide", whole, window, true, true, () -> createWideFooterParquet(schema, medium)),
            new FooterCell("large", window, maxWindow, false, true, () -> createPaddedParquet(large)),
            new FooterCell("large, wide", window, maxWindow, true, true, () -> createWideFooterParquet(schema, large)),
            new FooterCell("huge", maxWindow, Integer.MAX_VALUE, false, true, () -> createPaddedParquet(huge)),
            new FooterCell("huge, wide", maxWindow, Integer.MAX_VALUE, true, true, () -> createWideFooterParquet(schema, huge)),
            new FooterCell("over entry cap", whole, window, true, false, () -> createWideFooterParquet(schema, 1, entryCap + 64 * 1024))
        );
        for (FooterCell cell : cells) {
            byte[] data = cell.file().get();
            int footer = parquetFooterRegion(data);
            assertThat(cell.name(), data.length, allOf(greaterThan(cell.minLength()), lessThanOrEqualTo(cell.maxLength())));
            assertThat(cell.name(), footer, cell.wideFooter() ? greaterThan(tail) : lessThanOrEqualTo(tail));
            List<List<Long>> footerGets = expectedSyncFooterGets(data.length, footer);
            int cachedFrom = data.length <= tail ? 0 : data.length <= whole || footer > tail ? data.length - footer : data.length - tail;
            byte[] cached = data.length - cachedFrom > entryCap ? null : Arrays.copyOfRange(data, cachedFrom, data.length);
            assertEquals(cell.name(), cell.bytesCached(), cached != null);

            ParquetFormatReader reader = new ParquetFormatReader(settings, blockFactory);
            List<long[]> reads = new ArrayList<>();
            StorageObject object = createRecordingSyncStorageObject(data, reads);
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);
            SourceMetadata initial = reader.metadata(object);
            assertEquals(cell.name() + ": cold GETs", footerGets, gets(reads));
            assertArrayEquals(cell.name() + ": cached footer bytes", cached, reader.footerByteCacheForTests().get(key));

            reads.clear();
            reader.clearParsedFootersForTests();
            assertEquals(cell.name(), initial.schema(), reader.metadata(object).schema());
            assertEquals(cell.name() + ": reload after parsed-footer eviction", cached == null ? footerGets : List.of(), gets(reads));

            reads.clear();
            ParquetReaderStatus warm = readWholeRange(reader, object, data.length);
            assertEquals(cell.name() + ": range read hits the parsed footer", 1, warm.footerCacheHits());
            assertEquals(cell.name(), 0, warm.footerCacheMisses());
            List<List<Long>> scanGets = gets(reads);

            reads.clear();
            reader.clearParsedFootersForTests();
            ParquetReaderStatus reparsed = readWholeRange(reader, object, data.length);
            assertEquals(cell.name(), 0, reparsed.footerCacheHits());
            assertEquals(cell.name() + ": range read re-parses the footer", 1, reparsed.footerCacheMisses());
            List<List<Long>> expected = new ArrayList<>(cached == null ? footerGets : List.of());
            expected.addAll(scanGets);
            assertEquals(cell.name() + ": re-parse GETs", expected, gets(reads));
        }
    }

    /** The sync footer load's GETs: the whole file up to 256 KiB, else the 64 KiB tail and, for a wider footer, its exact range. */
    private static List<List<Long>> expectedSyncFooterGets(int length, int footer) {
        int tail = ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES;
        if (length <= ParquetFormatReader.SYNC_WHOLE_FILE_FOOTER_MAX_BYTES) {
            return List.of(List.of(0L, (long) length));
        }
        List<List<Long>> gets = new ArrayList<>(List.of(List.of((long) length - tail, (long) tail)));
        if (footer > tail) {
            gets.add(List.of((long) length - footer, (long) footer));
        }
        return gets;
    }

    private static List<List<Long>> gets(List<long[]> reads) {
        return reads.stream().map(r -> List.of(r[0], r[1])).toList();
    }

    /** Reads the single-row file through {@code readRange} and returns that read's counters. */
    private static ParquetReaderStatus readWholeRange(ParquetFormatReader reader, StorageObject object, int length) throws Exception {
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();
        RangeReadContext context = new RangeReadContext(
            List.of(),
            10,
            0,
            length,
            List.of(),
            ErrorPolicy.STRICT,
            null,
            FormatReader.NO_LIMIT,
            null,
            counters
        );
        int rows = 0;
        try (CloseableIterator<Page> it = reader.readRange(object, context)) {
            while (it.hasNext()) {
                Page page = it.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        assertEquals(1, rows);
        return counters.snapshot();
    }

    /**
     * Pinned ceiling for {@link #testWideFooterCachesEvictAtScale}: the per-column weight of one row group's cached split
     * ranges, which carry every column's harvested footer statistics. Today an INT64 column weighs ~880 B: 5 stat entries
     * (null count, value count, min, max, size) at ~150 B each (64 B entry, 32 B value, 2 B per key character), 64 B of
     * typed {@code SplitStats} and 64 B of file column type. 880 is exact for this fixture; one more stat entry trips 960.
     */
    private static final long WIDE_SPLIT_RANGE_BYTES_PER_COLUMN = 960;

    /**
     * 1000 files sharing one 200-column footer go through sync split discovery, which fills all three footer caches,
     * each budgeted well below the fan-out. Each keeps exactly the newest entries that fit its own budget: parsed footers
     * and split ranges share a size setting but not a budget, so they keep different counts. A file whose parsed footer
     * was evicted reloads from the byte cache with no GET; one evicted from both reads its footer again. The per-column
     * split-range weight is pinned: a heavier harvest fails here instead of silently shrinking how many files the warm
     * filtered-LIMIT tail can prune.
     */
    public void testWideFooterCachesEvictAtScale() throws Exception {
        int columns = 200;
        int files = 1000;
        int parsedKept = 50;
        int bytesKept = 150;
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int c = 0; c < columns; c++) {
            builder.required(PrimitiveType.PrimitiveTypeName.INT64).named("c" + c);
        }
        byte[] data = createParquetFile(builder.named("wide"), factory -> {
            Group g = factory.newGroup();
            for (int c = 0; c < columns; c++) {
                g.add("c" + c, (long) c);
            }
            return List.of(g);
        });
        List<List<Long>> footerGets = expectedSyncFooterGets(data.length, parquetFooterRegion(data));

        ParquetFormatReader probe = new ParquetFormatReader(blockFactory);
        StorageObject probeObject = createRecordingSyncStorageObject(data, new ArrayList<>(), "v1", -1, "wide/probe");
        probe.discoverSplitRanges(probeObject);
        long parsedBytes = ParquetFormatReader.estimateFooterWeightBytes(
            probe.parsedFooterForTests(FooterByteCache.Key.keyFor(probeObject))
        );
        long splitBytes = probe.splitRangesWeightBytesForTests();
        long footerBytes = probe.footerByteCacheForTests().weightBytes();
        assertThat(
            "per-column split-range weight grew; raise this ceiling only deliberately",
            splitBytes / columns,
            lessThanOrEqualTo(WIDE_SPLIT_RANGE_BYTES_PER_COLUMN)
        );

        long parsedBudget = parsedKept * parsedBytes;
        int splitKept = Math.toIntExact(parsedBudget / splitBytes);
        assertThat("split ranges must keep fewer files than parsed footers", splitKept, allOf(greaterThan(0), lessThan(parsedKept)));
        Settings settings = Settings.builder()
            .put(ExternalSourceCacheSettings.FOOTER_PARSED_CACHE_SIZE.getKey(), parsedBudget + "b")
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_SIZE.getKey(), bytesKept * footerBytes + "b")
            .build();
        ParquetFormatReader reader = new ParquetFormatReader(settings, blockFactory);
        List<StorageObject> objects = new ArrayList<>(files);
        List<List<long[]>> reads = new ArrayList<>(files);
        for (int f = 0; f < files; f++) {
            List<long[]> fileReads = new ArrayList<>();
            StorageObject object = createRecordingSyncStorageObject(data, fileReads, "v1", -1, "wide/part-" + f);
            reader.discoverSplitRanges(object);
            assertEquals("cold GETs of file " + f, footerGets, gets(fileReads));
            objects.add(object);
            reads.add(fileReads);
        }

        // Survivors are checked before any reload inserts an entry; a lookup promotes but never evicts.
        List<Integer> parsed = new ArrayList<>();
        List<Integer> split = new ArrayList<>();
        List<Integer> bytes = new ArrayList<>();
        for (int f = 0; f < files; f++) {
            StorageObject object = objects.get(f);
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);
            if (reader.parsedFooterForTests(key) != null) {
                parsed.add(f);
            }
            if (reader.peekSplitRanges(object, Integer.MAX_VALUE) != null) {
                split.add(f);
            }
            if (reader.footerByteCacheForTests().get(key) != null) {
                bytes.add(f);
            }
        }
        assertEquals("newest parsed footers", newest(files, parsedKept), parsed);
        assertEquals("newest split ranges", newest(files, splitKept), split);
        assertEquals("newest footer bytes", newest(files, bytesKept), bytes);

        int bytesOnly = files - parsedKept - 1;
        reads.get(bytesOnly).clear();
        reader.metadata(objects.get(bytesOnly));
        assertEquals("parsed footer evicted, bytes kept: re-parsed with no GET", List.of(), gets(reads.get(bytesOnly)));
        int neither = files - bytesKept - 1;
        reads.get(neither).clear();
        reader.metadata(objects.get(neither));
        assertEquals("evicted from both: the footer is read again", footerGets, gets(reads.get(neither)));
    }

    private static List<Integer> newest(int total, int kept) {
        return IntStream.range(total - kept, total).boxed().toList();
    }

    /**
     * Cold sync scan on a small file ({@code <= 64 KiB}) must load the whole file in 1 GET, store
     * it in {@link FooterByteCache}, and serve the scan with no further GETs.
     */
    public void testSyncSmallFileFooterAndScanTakesSingleGet() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        assertThat(parquetData.length, lessThanOrEqualTo(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        List<long[]> streamReads = new ArrayList<>();
        StorageObject object = createRecordingSyncStorageObject(parquetData, streamReads);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);

        assertEquals(1, drainAllRows(reader, object));
        assertEquals("cold sync scan on small file must take 1 GET total", 1, streamReads.size());
        assertEquals(0L, streamReads.getFirst()[0]);
        assertEquals((long) parquetData.length, streamReads.getFirst()[1]);
        byte[] stored = reader.footerByteCacheForTests().get(key);
        assertNotNull(stored);
        assertArrayEquals(parquetData, stored);
    }

    /**
     * An unversioned object ({@code version() == null}) has no cache key; sync footer load must
     * still take 1 tail GET when {@code footer + 8 <= 64 KiB} and cache nothing.
     */
    public void testSyncUnversionedObjectLoadsFooterWithoutCaching() throws Exception {
        byte[] parquetData = createPaddedParquet(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 128 * 1024);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        List<long[]> streamReads = new ArrayList<>();
        StorageObject unversioned = createRecordingSyncStorageObject(parquetData, streamReads, null, -1);

        assertEquals(1, reader.metadata(unversioned).schema().size());
        assertEquals(1, streamReads.size());
        assertEquals(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.getFirst()[1]);

        assertEquals(1, reader.metadata(unversioned).schema().size());
        assertEquals("unversioned object must hit storage again on the second read", 2, streamReads.size());
    }

    /**
     * When {@link FooterByteCache} is already warm (e.g. seeded by {@code metadataAsync}), a sync
     * footer load on a parsed-cache miss must issue 0 GETs for a complete tail and 1 exact GET
     * for an incomplete 64 KiB tail.
     */
    public void testSyncFooterByteCacheHitIssuesZeroGetsAndIncompleteHitIssuesExactGet() throws Exception {
        byte[] parquetData = createPaddedParquet(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 128 * 1024);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        List<long[]> streamReads = new ArrayList<>();
        StorageObject object = createRecordingSyncStorageObject(parquetData, streamReads);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);

        byte[] tail = Arrays.copyOfRange(
            parquetData,
            parquetData.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES,
            parquetData.length
        );
        reader.footerByteCacheForTests().put(key, tail);

        SourceMetadata meta = reader.metadata(object);
        assertEquals(1, meta.schema().size());
        assertEquals("FooterByteCache hit must issue 0 GETs", 0, streamReads.size());

        // Incomplete cached suffix for a wide footer skips the 64 KiB prefetch and issues 1 exact GET.
        int columns = 2000;
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns - 1; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        builder.required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("payload");
        byte[] wideData = createParquetFile(builder.named("wide_hit_schema"), factory -> {
            Group g = factory.newGroup();
            g.add("col_0", 1L);
            g.add("payload", "x".repeat(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 128 * 1024));
            return List.of(g);
        });
        int footerRegion = parquetFooterRegion(wideData);
        assertThat(footerRegion, greaterThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        ParquetFormatReader wideReader = new ParquetFormatReader(blockFactory).withSchemaMaxFields(
            ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS
        );
        wideReader.clearFooterCachesForTests();
        List<long[]> wideReads = new ArrayList<>();
        StorageObject wideObj = createRecordingSyncStorageObject(wideData, wideReads);
        FooterByteCache.Key wideKey = FooterByteCache.Key.keyFor(wideObj);
        wideReader.footerByteCacheForTests()
            .put(wideKey, Arrays.copyOfRange(wideData, wideData.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, wideData.length));

        SourceMetadata wideMeta = wideReader.metadata(wideObj);
        assertEquals(columns, wideMeta.schema().size());
        assertEquals("incomplete FooterByteCache hit must issue 1 exact GET", 1, wideReads.size());
        assertEquals((long) wideData.length - footerRegion, wideReads.getFirst()[0]);
        assertEquals((long) footerRegion, wideReads.getFirst()[1]);
    }

    /**
     * A short read from storage on the sync footer path must fail and must never store a truncated
     * prefix in {@link FooterByteCache} or the parsed-footer cache.
     */
    public void testSyncShortReadFailsAndStoresNothing() throws Exception {
        byte[] parquetData = createPaddedParquet(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 128 * 1024);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        List<long[]> streamReads = new ArrayList<>();
        StorageObject truncating = createRecordingSyncStorageObject(parquetData, streamReads, "v1", 1024);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(truncating);

        IOException ex = expectThrows(IOException.class, () -> reader.metadata(truncating));
        assertThat(ex.getMessage(), containsString("Unexpected end of stream"));
        assertNull("short read must not populate FooterByteCache", reader.footerByteCacheForTests().get(key));
        assertNull("short read must not populate ParsedFooterCache", reader.parsedFooterForTests(key));
    }

    /**
     * An encrypted {@code PARE} footer whose declared length exceeds the 64 KiB suffix (with a
     * valid in-file footer index) must still fail on the sync path with the legacy invalid-file
     * {@link IllegalArgumentException} ("No keys available"), not a tail-stream {@link IOException}.
     */
    public void testSyncRejectsLargeEncryptedPareFooterWithInvalidFileException() throws Exception {
        int fileLen = ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 16 * 1024;
        int footerLen = ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES + 1024;
        byte[] data = new byte[fileLen];
        data[0] = 'P';
        data[1] = 'A';
        data[2] = 'R';
        data[3] = 'E';
        int trailerPos = fileLen - 8;
        data[trailerPos] = (byte) (footerLen & 0xFF);
        data[trailerPos + 1] = (byte) ((footerLen >>> 8) & 0xFF);
        data[trailerPos + 2] = (byte) ((footerLen >>> 16) & 0xFF);
        data[trailerPos + 3] = (byte) ((footerLen >>> 24) & 0xFF);
        data[trailerPos + 4] = 'P';
        data[trailerPos + 5] = 'A';
        data[trailerPos + 6] = 'R';
        data[trailerPos + 7] = 'E';

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        List<long[]> streamReads = new ArrayList<>();
        StorageObject object = createRecordingSyncStorageObject(data, streamReads);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);

        IllegalArgumentException metaEx = expectThrows(IllegalArgumentException.class, () -> reader.metadata(object));
        assertEquals("Could not read the Parquet file: Trying to read file with encrypted footer. No keys available", metaEx.getMessage());
        assertEquals("PARE failure must not issue a second read", 1, streamReads.size());
        assertEquals((long) fileLen - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.getFirst()[0]);
        assertEquals((long) ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.getFirst()[1]);
        assertNull(reader.footerByteCacheForTests().get(key));
        assertNull(reader.parsedFooterForTests(key));

        IllegalArgumentException readEx = expectThrows(IllegalArgumentException.class, () -> reader.read(object, null, 10));
        assertEquals("Could not read the Parquet file: Trying to read file with encrypted footer. No keys available", readEx.getMessage());
    }

    /**
     * A valid footer larger than {@link ParquetStorageObjectAdapter#DEFAULT_WINDOW_SIZE} must fit
     * within the request-breaker headroom that the previous sliding-window path required: parsing
     * directly from a view of the exact read avoids allocating a second copy of the footer.
     */
    public void testSyncLargeFooterBreakerHeadroomMatchesWindowPath() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("large_footer_headroom_schema");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withExtraMetaData(Map.of("pad", "x".repeat(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 256 * 1024)))
                .build()
        ) {
            Group g = groupFactory.newGroup();
            g.add("payload", "y");
            writer.write(g);
        }
        byte[] parquetData = out.toByteArray();
        int footerRegion = parquetFooterRegion(parquetData);
        int footerLen = footerRegion - 8;
        assertThat(footerLen, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));

        long windowPathPeak = HeapFootprint.byteArrayBytes(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE) + HeapFootprint.byteArrayBytes(
            footerLen
        ) + (ParquetFormatReader.FOOTER_PARSE_EXPANSION - 1) * footerLen;
        var breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(windowPathPeak));
        var limitedFactory = new BlockFactory(breaker, this.blockFactory.bigArrays());
        ParquetFormatReader reader = new ParquetFormatReader(limitedFactory);
        reader.clearFooterCachesForTests();

        List<long[]> streamReads = new ArrayList<>();
        StorageObject object = createRecordingSyncStorageObject(parquetData, streamReads);
        SourceMetadata meta = reader.metadata(object);
        assertEquals(1, meta.schema().size());
        assertEquals(2, streamReads.size());
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * Direct sync footer reads must charge the node-wide {@link ParquetIoWatermark} (non-waiting)
     * so concurrent look-ahead admission sees the live open buffer, and must release both the
     * watermark and request breaker on every exit including {@link Error}.
     */
    public void testSyncFooterReadChargesAndReleasesIoWatermarkIncludingOnError() throws Exception {
        byte[] parquetData = createPaddedParquet(200 * 1024);
        assertThat(parquetData.length, lessThanOrEqualTo(ParquetFormatReader.SYNC_WHOLE_FILE_FOOTER_MAX_BYTES));
        long expectedFootprint = HeapFootprint.byteArrayBytes(parquetData.length);

        var breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        var limitedFactory = new BlockFactory(breaker, this.blockFactory.bigArrays());
        NodeByteBudgetService budget = new NodeByteBudgetService(expectedFootprint + 64L * 1024);
        ParquetFormatReader reader = new ParquetFormatReader(Settings.EMPTY, limitedFactory, budget);
        reader.clearFooterCachesForTests();

        AtomicLong watermarkDuringRead = new AtomicLong();
        AtomicBoolean lookAheadAdmittedDuringRead = new AtomicBoolean(true);
        StorageObject object = new StorageObject() {
            private final StorageObject delegate = createRecordingSyncStorageObject(parquetData, new ArrayList<>());

            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return delegate.version();
            }

            @Override
            public StorageIdentity storageIdentity() {
                return delegate.storageIdentity();
            }

            @Override
            public InputStream newStream() throws IOException {
                return delegate.newStream();
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                InputStream in = delegate.newStream(position, length);
                return new InputStream() {
                    private boolean probed;

                    private void probeOnce() {
                        if (probed == false) {
                            probed = true;
                            watermarkDuringRead.set(reader.ioWatermark().used());
                            ParquetIoWatermark.AdmitHold hold = reader.ioWatermark().tryAdmit(128L * 1024);
                            lookAheadAdmittedDuringRead.set(hold != null);
                            if (hold != null) {
                                hold.drop();
                            }
                        }
                    }

                    @Override
                    public int read() throws IOException {
                        probeOnce();
                        return in.read();
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        probeOnce();
                        return in.read(b, off, len);
                    }

                    @Override
                    public void close() throws IOException {
                        in.close();
                    }
                };
            }

            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public Instant lastModified() throws IOException {
                return delegate.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return delegate.exists();
            }

            @Override
            public StoragePath path() {
                return delegate.path();
            }
        };

        assertEquals(1, reader.metadata(object).schema().size());
        assertThat(
            "watermark must reflect retained sync footer buffer during read",
            watermarkDuringRead.get(),
            greaterThanOrEqualTo(expectedFootprint)
        );
        assertFalse("look-ahead exceeding remaining budget must be refused during sync footer read", lookAheadAdmittedDuringRead.get());
        assertEquals(0L, reader.ioWatermark().used());
        assertEquals(0L, breaker.getUsed());
        ParquetIoWatermark.AdmitHold postHold = reader.ioWatermark().tryAdmit(128L * 1024);
        assertNotNull("look-ahead must succeed once sync footer buffer is released", postHold);
        postHold.drop();

        // Error path during read must release both the watermark and the request breaker.
        StorageObject errorObject = new StorageObject() {
            private final StorageObject delegate = createRecordingSyncStorageObject(parquetData, new ArrayList<>(), "v-err", -1);

            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return delegate.version();
            }

            @Override
            public StorageIdentity storageIdentity() {
                return delegate.storageIdentity();
            }

            @Override
            public InputStream newStream() throws IOException {
                return delegate.newStream();
            }

            @Override
            public InputStream newStream(long position, long length) {
                return new InputStream() {
                    @Override
                    public int read() {
                        throw new Error("injected sync footer error");
                    }

                    @Override
                    public int read(byte[] b, int off, int len) {
                        throw new Error("injected sync footer error");
                    }
                };
            }

            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public Instant lastModified() throws IOException {
                return delegate.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return delegate.exists();
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://sync-footer-error.parquet");
            }
        };
        expectThrows(Error.class, () -> reader.metadata(errorObject));
        assertEquals("watermark must be released on Error", 0L, reader.ioWatermark().used());
        assertEquals("breaker must be released on Error", 0L, breaker.getUsed());

        // Stream close failure after a full successful read must also release both ledgers.
        StorageObject closeErrorObject = new StorageObject() {
            private final StorageObject delegate = createRecordingSyncStorageObject(parquetData, new ArrayList<>(), "v-close-err", -1);

            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return delegate.version();
            }

            @Override
            public StorageIdentity storageIdentity() {
                return delegate.storageIdentity();
            }

            @Override
            public InputStream newStream() throws IOException {
                return delegate.newStream();
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                InputStream in = delegate.newStream(position, length);
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        return in.read();
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        return in.read(b, off, len);
                    }

                    @Override
                    public void close() throws IOException {
                        in.close();
                        throw new IOException("injected close failure after full read");
                    }
                };
            }

            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public Instant lastModified() throws IOException {
                return delegate.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return delegate.exists();
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://sync-footer-close-error.parquet");
            }
        };
        expectThrows(IOException.class, () -> reader.metadata(closeErrorObject));
        assertEquals("watermark must be released when stream close throws after full read", 0L, reader.ioWatermark().used());
        assertEquals("breaker must be released when stream close throws after full read", 0L, breaker.getUsed());
    }

    /**
     * Direct sync footer reads must charge {@link HeapFootprint#byteArrayBytes(long)} (including G1
     * humongous region rounding) on the request breaker before allocating large arrays.
     */
    public void testSyncFooterReadChargesHeapFootprintForLargeArray() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("large_footer_footprint_schema");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withExtraMetaData(Map.of("pad", "x".repeat(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 256 * 1024)))
                .build()
        ) {
            Group g = groupFactory.newGroup();
            g.add("payload", "y");
            writer.write(g);
        }
        byte[] parquetData = out.toByteArray();
        int footerRegion = parquetFooterRegion(parquetData);
        assertThat(parquetData.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        assertThat(parquetData.length, lessThanOrEqualTo(ParquetStorageObjectAdapter.MAX_WINDOW_SIZE));
        long expectedFootprint = HeapFootprint.byteArrayBytes(footerRegion);
        assertThat(expectedFootprint, greaterThan((long) footerRegion));

        var roomyBreaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        ParquetFormatReader roomyReader = new ParquetFormatReader(new BlockFactory(roomyBreaker, this.blockFactory.bigArrays()));
        roomyReader.clearFooterCachesForTests();

        AtomicLong usedDuringRead = new AtomicLong();
        StorageObject probingObject = new StorageObject() {
            private final StorageObject delegate = createRecordingSyncStorageObject(parquetData, new ArrayList<>());

            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return delegate.version();
            }

            @Override
            public StorageIdentity storageIdentity() {
                return delegate.storageIdentity();
            }

            @Override
            public InputStream newStream() throws IOException {
                return delegate.newStream();
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                InputStream in = delegate.newStream(position, length);
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        usedDuringRead.accumulateAndGet(roomyBreaker.getUsed(), Math::max);
                        return in.read();
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        usedDuringRead.accumulateAndGet(roomyBreaker.getUsed(), Math::max);
                        return in.read(b, off, len);
                    }

                    @Override
                    public void close() throws IOException {
                        in.close();
                    }
                };
            }

            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public Instant lastModified() throws IOException {
                return delegate.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return delegate.exists();
            }

            @Override
            public StoragePath path() {
                return delegate.path();
            }
        };

        try (
            CloseableIterator<Page> it = roomyReader.readRange(
                probingObject,
                new RangeReadContext(List.of(), 10, 0, parquetData.length, List.of(), ErrorPolicy.STRICT)
            )
        ) {
            while (it.hasNext()) {
                it.next().releaseBlocks();
            }
        }
        assertThat(
            "direct read must charge HeapFootprint.byteArrayBytes before reading",
            usedDuringRead.get(),
            greaterThanOrEqualTo(expectedFootprint)
        );
        assertEquals(0L, roomyBreaker.getUsed());

        var tightBreaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(expectedFootprint - 1));
        ParquetFormatReader tightReader = new ParquetFormatReader(new BlockFactory(tightBreaker, this.blockFactory.bigArrays()));
        tightReader.clearFooterCachesForTests();
        StorageObject tightObject = createRecordingSyncStorageObject(parquetData, new ArrayList<>());
        expectThrows(
            CircuitBreakingException.class,
            () -> tightReader.readRange(
                tightObject,
                new RangeReadContext(List.of(), 10, 0, parquetData.length, List.of(), ErrorPolicy.STRICT)
            )
        );
        assertEquals(0L, tightBreaker.getUsed());
    }

    /**
     * When {@link FooterByteCache#maxEntryBytes()} is below {@link ParquetFormatReader#FOOTER_TAIL_PREFETCH_BYTES},
     * a cold sync load whose exact {@code footer + 8} fits the cap must store the exact footer
     * slice so a later parsed-cache miss hits the byte cache with 0 storage GETs.
     */
    public void testSyncFooterByteCacheStoresExactSliceWhenTailExceedsEntryCap() throws Exception {
        byte[] parquetData = createPaddedParquet(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 128 * 1024);
        int footerRegion = parquetFooterRegion(parquetData);
        assertThat(footerRegion, lessThan(16 * 1024));

        Settings settings = Settings.builder()
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_SIZE.getKey(), "64kb")
            .put(ExternalSourceCacheSettings.FOOTER_PARSED_CACHE_SIZE.getKey(), "1b")
            .build();
        ParquetFormatReader reader = new ParquetFormatReader(settings, blockFactory);
        assertThat(reader.footerByteCacheForTests().maxEntryBytes(), equalTo(16L * 1024));

        List<long[]> streamReads = new ArrayList<>();
        StorageObject object = createRecordingSyncStorageObject(parquetData, streamReads);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);

        assertEquals(1, reader.metadata(object).schema().size());
        assertEquals(1, streamReads.size());
        assertEquals(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, streamReads.getFirst()[1]);

        byte[] cached = reader.footerByteCacheForTests().get(key);
        assertNotNull("exact footer slice fitting entry cap must be cached", cached);
        assertEquals(footerRegion, cached.length);
        assertArrayEquals(Arrays.copyOfRange(parquetData, parquetData.length - footerRegion, parquetData.length), cached);

        // Parsed cache has 1b budget (misses); FooterByteCache hit must serve metadata with 0 new GETs.
        assertEquals(1, reader.metadata(object).schema().size());
        assertEquals("byte-cache hit on exact footer slice must issue 0 additional GETs", 1, streamReads.size());
    }

    private static StorageObject createRecordingSyncStorageObject(byte[] data, List<long[]> streamReads) {
        return createRecordingSyncStorageObject(data, streamReads, "v1", -1);
    }

    private static StorageObject createRecordingSyncStorageObject(
        byte[] data,
        List<long[]> streamReads,
        @Nullable String version,
        int maxBytesPerRead
    ) {
        return createRecordingSyncStorageObject(data, streamReads, version, maxBytesPerRead, "sync-footer-test-" + data.length);
    }

    private static StorageObject createRecordingSyncStorageObject(
        byte[] data,
        List<long[]> streamReads,
        @Nullable String version,
        int maxBytesPerRead,
        String name
    ) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return version;
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException("Full GET not supported");
            }

            @Override
            public InputStream newStream(long position, long length) {
                streamReads.add(new long[] { position, length });
                int pos = (int) position;
                int available = (int) Math.min(length, data.length - position);
                int len = maxBytesPerRead >= 0 ? Math.min(available, maxBytesPerRead) : available;
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.ofEpochMilli(0);
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://" + name + ".parquet");
            }
        };
    }

    private void assertFooterThenScanGetCount(byte[] parquetData, int expectedGets) throws Exception {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null);
            metadataAsyncDirect(reader, asyncObject);
            assertEquals("metadataAsync should prefetch the footer once", 1, asyncReadCount.get());
            int rows = drainAllRows(reader, asyncObject);
            assertEquals(1, rows);
            assertEquals(expectedGets, asyncReadCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /** Throws the injected failure as its own class: unchecked ones directly, checked ones as the declared IOException. */
    private static IOException rethrow(Exception e) throws IOException {
        if (e instanceof RuntimeException re) {
            throw re;
        }
        throw (IOException) e;
    }

    private static int drainAllRows(ParquetFormatReader reader, StorageObject object) throws Exception {
        int rows = 0;
        try (CloseableIterator<Page> iterator = reader.read(object, null, 10)) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        return rows;
    }

    private byte[] createPaddedParquet(int minBytes) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("padded");
        int payload = Math.max(1, minBytes);
        return createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("payload", "x".repeat(payload));
            return List.of(g);
        });
    }

    public void testDiscoverSplitRangesAsyncPrefetchesFooterOnMiss() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("age")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("id", 7L);
            g.add("name", "Alice");
            g.add("age", 30);
            return List.of(g);
        });
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<RangeAwareFormatReader.SplitRange> sync = reader.discoverSplitRanges(createStorageObject(parquetData));

        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null);
            PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> future = new PlainActionFuture<>();
            reader.discoverSplitRangesAsync(asyncObject, probePool, future);
            List<RangeAwareFormatReader.SplitRange> async = future.actionGet(30, TimeUnit.SECONDS);
            assertThat("miss path must prefetch the footer tail", asyncReadCount.get(), greaterThanOrEqualTo(1));
            assertEquals(sync, async);
        } finally {
            probePool.shutdownNow();
        }
    }

    public void testDiscoverSplitRangesAsyncHitsParsedFootersWithZeroGets() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("id", 1L);
            return List.of(g);
        });
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null);
            PlainActionFuture<SourceMetadata> meta = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, meta);
            meta.actionGet(30, TimeUnit.SECONDS);
            int getsAfterMetadata = asyncReadCount.get();
            assertThat(getsAfterMetadata, greaterThanOrEqualTo(1));

            List<RangeAwareFormatReader.SplitRange> syncAfterSeed = reader.discoverSplitRanges(asyncObject);
            PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> future = new PlainActionFuture<>();
            reader.discoverSplitRangesAsync(asyncObject, probePool, future);
            assertEquals(syncAfterSeed, future.actionGet(30, TimeUnit.SECONDS));
            assertEquals("PARSED_FOOTERS hit must not issue another GET", getsAfterMetadata, asyncReadCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * A {@link FooterByteCache} hit must complete {@code *Async} from the cached tail with zero GETs
     * and without {@code newStream}. Clear the reader's caches, then put, then async.
     */
    public void testAsyncFooterByteCacheHitIssuesNoGet() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("age")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("id", 7L);
            g.add("name", "Alice");
            g.add("age", 30);
            return List.of(g);
        });
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<RangeAwareFormatReader.SplitRange> syncRanges = reader.discoverSplitRanges(createStorageObject(parquetData));
        SourceMetadata syncMeta = reader.metadata(createStorageObject(parquetData));

        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null, streamCount);
            int tailLen = Math.min(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, parquetData.length);
            byte[] tail = Arrays.copyOfRange(parquetData, parquetData.length - tailLen, parquetData.length);
            reader.footerByteCacheForTests().put(FooterByteCache.Key.keyFor(asyncObject, asyncObject.length()), tail);

            PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> rangesFuture = new PlainActionFuture<>();
            reader.discoverSplitRangesAsync(asyncObject, probePool, rangesFuture);
            assertEquals(syncRanges, rangesFuture.actionGet(30, TimeUnit.SECONDS));
            assertEquals("FooterByteCache hit must not GET", 0, asyncReadCount.get());
            assertEquals("FooterByteCache hit must not open a stream", 0, streamCount.get());

            PlainActionFuture<SourceMetadata> metaFuture = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, metaFuture);
            SourceMetadata asyncMeta = metaFuture.actionGet(30, TimeUnit.SECONDS);
            assertEquals(0, asyncReadCount.get());
            assertEquals(0, streamCount.get());
            assertEquals(syncMeta.schema().size(), asyncMeta.schema().size());
            for (int i = 0; i < syncMeta.schema().size(); i++) {
                assertEquals(syncMeta.schema().get(i).name(), asyncMeta.schema().get(i).name());
                assertEquals(syncMeta.schema().get(i).dataType(), asyncMeta.schema().get(i).dataType());
            }
            assertStatisticsEqual(syncMeta, asyncMeta);
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * FooterByteCache hit whose cached suffix is shorter than {@code F+8} must issue one exact-range
     * {@code readBytesAsync} and never {@code newStream}.
     */
    public void testAsyncIncompleteFooterByteCacheHitIssuesExactGetNotStream() throws Exception {
        int columns = 2000;
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        MessageType schema = builder.named("wide_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("col_0", 1L);
            return List.of(g);
        });
        int footerLength = ByteBuffer.wrap(parquetData, parquetData.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        long footerRegion = (long) footerLength + 8;
        assertThat(footerRegion, greaterThan((long) ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withSchemaMaxFields(
            ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS
        );
        List<DatasetField> syncSchema = reader.metadata(createStorageObject(parquetData)).schema();
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        List<long[]> reads = new CopyOnWriteArrayList<>();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, reads, streamCount);
            int cachedTail = ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES;
            byte[] tail = Arrays.copyOfRange(parquetData, parquetData.length - cachedTail, parquetData.length);
            reader.footerByteCacheForTests().put(FooterByteCache.Key.keyFor(asyncObject, asyncObject.length()), tail);

            PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, future);
            SourceMetadata asyncMeta = future.actionGet(30, TimeUnit.SECONDS);

            assertEquals("incomplete FooterByteCache hit must issue one exact-range GET", 1, asyncReadCount.get());
            assertEquals(footerRegion, reads.get(0)[1]);
            assertEquals("incomplete FooterByteCache hit must not open a stream", 0, streamCount.get());
            assertEquals(syncSchema.size(), asyncMeta.schema().size());
        } finally {
            probePool.shutdownNow();
        }
    }

    /** Files shorter than the 8-byte Parquet trailer fail without a GET or {@code newStream}. */
    public void testAsyncRejectsFileShorterThanTrailerWithoutGet() throws Exception {
        byte[] tooShort = new byte[randomIntBetween(0, 7)];
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(tooShort, probePool, asyncReadCount, null, streamCount);
            PlainActionFuture<SourceMetadata> meta = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, meta);
            Exception metaEx = expectThrows(Exception.class, () -> meta.actionGet(30, TimeUnit.SECONDS));
            assertThat(ExceptionsHelper.stackTrace(metaEx), containsString("Could not read"));
            assertThat(ExceptionsHelper.stackTrace(metaEx), containsString("the Parquet file"));
            assertEquals(0, asyncReadCount.get());
            assertEquals(0, streamCount.get());

            PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> ranges = new PlainActionFuture<>();
            reader.discoverSplitRangesAsync(asyncObject, probePool, ranges);
            Exception rangeEx = expectThrows(Exception.class, () -> ranges.actionGet(30, TimeUnit.SECONDS));
            assertThat(ExceptionsHelper.stackTrace(rangeEx), containsString("Could not read"));
            assertEquals(0, asyncReadCount.get());
            assertEquals(0, streamCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /** Encrypted {@code PARE} magic fails the byte pipe; never {@code newStream}. */
    public void testAsyncRejectsEncryptedPareFooterWithoutStream() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("id", 1L);
            return List.of(g);
        });
        parquetData[parquetData.length - 4] = 'P';
        parquetData[parquetData.length - 3] = 'A';
        parquetData[parquetData.length - 2] = 'R';
        parquetData[parquetData.length - 1] = 'E';

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null, streamCount);
            PlainActionFuture<SourceMetadata> meta = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, meta);
            Exception metaEx = expectThrows(Exception.class, () -> meta.actionGet(30, TimeUnit.SECONDS));
            assertThat(ExceptionsHelper.stackTrace(metaEx), containsString("Could not read"));
            assertThat(ExceptionsHelper.stackTrace(metaEx), containsString("the Parquet file"));
            assertEquals(0, streamCount.get());

            PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> ranges = new PlainActionFuture<>();
            reader.discoverSplitRangesAsync(asyncObject, probePool, ranges);
            Exception rangeEx = expectThrows(Exception.class, () -> ranges.actionGet(30, TimeUnit.SECONDS));
            assertThat(ExceptionsHelper.stackTrace(rangeEx), containsString("Could not read"));
            assertEquals(0, streamCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * Trailer {@code F+8} above {@link FooterByteCache#maxEntryBytes()} is still fetched via an
     * exact-range GET (read-and-discard). Zeros fail inside parquet-mr; the cache is not populated;
     * {@code newStream} is never used. Cache size is pinned in settings so a tiny test heap cannot
     * drop {@code maxEntryBytes} to {@code ≤} the 64 KiB prefetch window.
     */
    public void testAsyncReadsFooterLargerThanCacheEntryThenDiscards() throws Exception {
        // 512 KiB budget → maxEntry = budget/4 = 128 KiB, which is above the 64 KiB prefetch.
        Settings settings = Settings.builder().put("esql.external.cache.footer.size", "512kb").build();
        ParquetFormatReader reader = new ParquetFormatReader(settings, blockFactory);
        reader.clearFooterCachesForTests();
        long cap = reader.footerByteCacheForTests().maxEntryBytes();
        assertEquals(128 * 1024L, cap);
        int footerRegion = Math.toIntExact(cap + 1);
        int footerLength = footerRegion - 8;
        int fileLen = footerRegion + 16;
        byte[] data = syntheticParquetTail(fileLen, footerLength);

        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        List<long[]> reads = new CopyOnWriteArrayList<>();
        try {
            StorageObject asyncObject = createAsyncStorageObject(data, probePool, asyncReadCount, reads, streamCount);
            PlainActionFuture<SourceMetadata> meta = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, meta);
            Exception metaEx = expectThrows(Exception.class, () -> meta.actionGet(30, TimeUnit.SECONDS));
            assertThat(ExceptionsHelper.stackTrace(metaEx), not(containsString("exceeds maximum")));
            assertEquals("oversized-for-cache footer must still issue an exact-range GET", 2, asyncReadCount.get());
            assertEquals(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, reads.get(0)[1]);
            assertEquals(footerRegion, reads.get(1)[1]);
            assertEquals(0, streamCount.get());
            assertNull(reader.footerByteCacheForTests().get(FooterByteCache.Key.keyFor(asyncObject)));

            PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> ranges = new PlainActionFuture<>();
            reader.discoverSplitRangesAsync(asyncObject, probePool, ranges);
            Exception rangeEx = expectThrows(Exception.class, () -> ranges.actionGet(30, TimeUnit.SECONDS));
            assertThat(ExceptionsHelper.stackTrace(rangeEx), not(containsString("exceeds maximum")));
            assertEquals(4, asyncReadCount.get());
            assertEquals(0, streamCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * Valid footer with {@code F+8} above {@link FooterByteCache#maxEntryBytes()} parses, metadata
     * succeeds, the byte cache stays empty ({@code put} skips), and a second {@code metadataAsync}
     * is a parsed-cache hit with no further GETs.
     */
    public void testAsyncReadsValidFooterLargerThanCacheEntryThenHitsParsedCache() throws Exception {
        int columns = 2000;
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        byte[] parquetData = createParquetFile(builder.named("wide_schema"), factory -> {
            Group g = factory.newGroup();
            g.add("col_0", 1L);
            return List.of(g);
        });
        int footerRegion = parquetFooterRegion(parquetData);
        // 256 KiB budget → maxEntry = 64 KiB, at the prefetch window so a wide footer is over cap.
        Settings settings = Settings.builder().put("esql.external.cache.footer.size", "256kb").build();
        ParquetFormatReader reader = new ParquetFormatReader(settings, blockFactory).withSchemaMaxFields(
            ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS
        );
        reader.clearFooterCachesForTests();
        long cap = reader.footerByteCacheForTests().maxEntryBytes();
        assertEquals(64 * 1024L, cap);
        assertThat("fixture must exceed byte-cache admission and take the two-GET path", (long) footerRegion, greaterThan(cap));
        assertThat((long) footerRegion, greaterThan((long) ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));

        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null, streamCount);
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(asyncObject);
            PlainActionFuture<SourceMetadata> meta = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, meta);
            SourceMetadata first = meta.actionGet(30, TimeUnit.SECONDS);
            assertEquals(columns, first.schema().size());
            assertEquals(2, asyncReadCount.get());
            assertEquals(0, streamCount.get());
            assertNull(reader.footerByteCacheForTests().get(key));
            ParquetMetadata parsed = reader.parsedFooterForTests(key);
            assertNotNull(parsed);

            PlainActionFuture<SourceMetadata> again = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, again);
            SourceMetadata second = again.actionGet(30, TimeUnit.SECONDS);
            assertEquals(first.schema().size(), second.schema().size());
            assertEquals("parsed-cache hit must not issue another GET", 2, asyncReadCount.get());
            assertEquals(0, streamCount.get());
            assertNull(reader.footerByteCacheForTests().get(key));
            assertSame(parsed, reader.parsedFooterForTests(key));
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * Trailer {@code F+8} above the sanity GET cap fails before the second GET. Message names the cap.
     */
    public void testAsyncRejectsFooterLargerThanSanityGetCapWithoutSecondRead() throws Exception {
        int cap = 1024;
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, cap);
        reader.clearFooterCachesForTests();
        int footerRegion = cap + 1;
        int footerLength = footerRegion - 8;
        byte[] data = syntheticParquetTail(footerRegion + 16, footerLength);

        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(data, probePool, asyncReadCount, null, streamCount);
            PlainActionFuture<SourceMetadata> meta = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, meta);
            Exception metaEx = expectThrows(Exception.class, () -> meta.actionGet(30, TimeUnit.SECONDS));
            Throwable cause = ExceptionsHelper.unwrapCause(metaEx);
            assertThat(cause, instanceOf(java.lang.IllegalArgumentException.class));
            assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(cause));
            assertThat(cause.getMessage(), containsString("exceeds maximum " + cap));
            assertEquals("sanity-cap reject must not issue an exact-range GET", 1, asyncReadCount.get());
            assertEquals(0, streamCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * The sync footer load applies the same sanity cap as the async one, before the parse allowance is charged, so a
     * declared footer above {@code maxFooterReadBytes} is the same 400 on both rails rather than a charge and a parse.
     */
    public void testSyncRejectsFooterLargerThanSanityGetCapBeforeCharging() {
        int cap = 1024;
        AtomicReference<String> charged = new AtomicReference<>();
        var breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(100)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (ParquetFormatReader.FOOTER_PARSE_BREAKER_LABEL.equals(label)) {
                    charged.set(label);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        ParquetFormatReader reader = new ParquetFormatReader(new BlockFactory(breaker, blockFactory.bigArrays()), cap);
        reader.clearFooterCachesForTests();
        int footerLength = cap + 1 - 8;
        byte[] data = syntheticParquetTail(cap + 1 + 16, footerLength);

        Exception e = expectThrows(Exception.class, () -> reader.metadata(createStorageObject(data)));
        Throwable cause = ExceptionsHelper.unwrapCause(e);
        assertThat(cause, instanceOf(IllegalArgumentException.class));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(cause));
        assertEquals("Could not read the Parquet file: footer length " + footerLength + " exceeds maximum " + cap, cause.getMessage());
        assertNull("the parse allowance must not be charged for a footer over the cap", charged.get());
        assertEquals(0, breaker.getUsed());
    }

    /**
     * The {@code with*} copy constructors must thread the SAME cache instances into every derived
     * reader. The registry hands out one root reader per format per node, and pushdown/overlay
     * paths derive copies from it, so a copy that dropped the shared caches would silently
     * reintroduce the per-consumer footer re-parse these caches exist to prevent.
     */
    public void testDerivedReadersShareFooterCaches() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        StorageObject file = vpcGlob(parquetData, 1).get(0);
        ParquetFormatReader root = new ParquetFormatReader(blockFactory);
        root.discoverSplitRanges(file);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(file, file.length());
        ParquetMetadata rootSeeded = root.parsedFooterForTests(key);
        assertNotNull("root discoverSplitRanges must seed the parsed-footer cache", rootSeeded);

        ParquetFormatReader derived = (ParquetFormatReader) root.withDeclaredTypeColumns(Set.of("i32_0"));
        assertSame(
            "derived copy must share the root's footer byte cache",
            root.footerByteCacheForTests(),
            derived.footerByteCacheForTests()
        );
        derived.discoverSplitRanges(file);
        assertSame("derived copy must hit the root's parsed-footer cache", rootSeeded, derived.parsedFooterForTests(key));

        BlockFactory otherFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        ParquetFormatReader perRead = root.withBlockFactory(otherFactory);
        assertSame(
            "withBlockFactory copy must share the root's footer byte cache",
            root.footerByteCacheForTests(),
            perRead.footerByteCacheForTests()
        );
        perRead.discoverSplitRanges(file);
        assertSame("withBlockFactory copy must hit the root's parsed-footer cache", rootSeeded, perRead.parsedFooterForTests(key));
    }

    public void testSsdByteCacheDelegationSkipsFooterByteHeapWhileKeepingParsedFootersWarm() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        AtomicInteger streamReads = new AtomicInteger();
        StorageObject delegate = vpcGlob(parquetData, 1).get(0);
        StorageObject counting = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
                delegate.attachMetrics(metrics, scheme);
            }

            @Override
            public StorageIdentity storageIdentity() {
                return delegate.storageIdentity();
            }

            @Override
            public InputStream newStream() throws IOException {
                streamReads.incrementAndGet();
                return delegate.newStream();
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                streamReads.incrementAndGet();
                return delegate.newStream(position, length);
            }

            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public Instant lastModified() throws IOException {
                return delegate.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return delegate.exists();
            }

            @Override
            public StoragePath path() {
                return delegate.path();
            }

            @Override
            public String version() {
                return delegate.version();
            }
        };

        Map<FooterByteCache.Key, byte[]> ssdStoreMap = new HashMap<>();
        ExternalByteCache ssdStore = new ExternalByteCache() {
            @Override
            public byte[] get(FooterByteCache.Key k) {
                return ssdStoreMap.get(k);
            }

            @Override
            public void put(FooterByteCache.Key k, byte[] bytes) {
                ssdStoreMap.put(k, bytes);
            }

            @Override
            public long weightBytes() {
                return ssdStoreMap.values().stream().mapToLong(b -> b.length).sum();
            }

            @Override
            public boolean isHeapBacked() {
                return false;
            }
        };

        ParquetFormatReader delegated = new ParquetFormatReader(Settings.EMPTY, blockFactory, null, ssdStore);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(counting, counting.length());

        List<RangeAwareFormatReader.SplitRange> first = delegated.discoverSplitRanges(counting);
        assertFalse(first.isEmpty());
        int readsAfterFirst = streamReads.get();
        assertThat(readsAfterFirst, greaterThan(0));
        assertEquals(0L, delegated.footerByteCacheForTests().weightBytes());
        assertThat("SSD ExternalByteCache must store raw bytes", ssdStoreMap.size(), greaterThan(0));
        assertNotNull("parsed footer must still be cached when raw bytes are delegated to SSD", delegated.parsedFooterForTests(key));
        assertThat("fill ratio must still reflect ParsedFooterCache", delegated.maxCacheFillRatio(), greaterThan(0.0));

        List<RangeAwareFormatReader.SplitRange> second = delegated.discoverSplitRanges(counting);
        assertEquals(first.size(), second.size());
        assertEquals("second call must hit ParsedFooterCache with zero storage reads", readsAfterFirst, streamReads.get());
        assertEquals(0L, delegated.footerByteCacheForTests().weightBytes());

        // A second reader sharing the same SSD ExternalByteCache with a cold ParsedFooterCache reads from SSD with 0 storage reads.
        ParquetFormatReader secondReader = new ParquetFormatReader(Settings.EMPTY, blockFactory, null, ssdStore);
        List<RangeAwareFormatReader.SplitRange> third = secondReader.discoverSplitRanges(counting);
        assertEquals(first.size(), third.size());
        assertEquals("cold parsed cache must still hit SSD ExternalByteCache with zero storage reads", readsAfterFirst, streamReads.get());
        assertEquals(0L, secondReader.footerByteCacheForTests().weightBytes());
    }

    public void testOversizedFooterReadRecordsMetadataSourceBytes() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        int trailerFooterLen = ByteBuffer.wrap(parquetData, parquetData.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        int exactFooterRegion = trailerFooterLen + 8;
        assertThat("fixture footer must exceed the 64-byte cap", exactFooterRegion, greaterThan(64));

        StorageObject obj = vpcGlob(parquetData, 1).get(0);
        Path oversizedDir = createTempDir("parquet-oversized-footer-apm");
        Path cachedDir = createTempDir("parquet-cached-footer-apm");
        RecordingMeterRegistry oversizedRegistry = new RecordingMeterRegistry();
        RecordingMeterRegistry cachedRegistry = new RecordingMeterRegistry();
        ExternalSourceMetrics oversizedMetrics = new ExternalSourceMetrics(oversizedRegistry);
        ExternalSourceMetrics cachedMetrics = new ExternalSourceMetrics(cachedRegistry);

        try (
            DiskSlabByteCache oversizedDisk = new DiskSlabByteCache(oversizedDir, 64L * 1024L);
            DiskSlabByteCache cachedDisk = new DiskSlabByteCache(cachedDir, 64L * 1024L)
        ) {
            oversizedDisk.attachMetrics(oversizedMetrics);
            cachedDisk.attachMetrics(cachedMetrics);

            // Force footerBytes.maxEntryBytes() below exactFooterRegion so ParquetFormatReader.putFooterBytes skips admission.
            ExternalByteCache cappedStore = new ExternalByteCache() {
                @Override
                public byte[] get(FooterByteCache.Key k) {
                    return oversizedDisk.get(k);
                }

                @Override
                public void put(FooterByteCache.Key k, byte[] bytes) {
                    oversizedDisk.put(k, bytes);
                }

                @Override
                public boolean putWithResult(FooterByteCache.Key k, byte[] bytes) {
                    return oversizedDisk.putWithResult(k, bytes);
                }

                @Override
                public void recordMetadataBytesFromSource(@Nullable FooterByteCache.Key k, long bytes) {
                    oversizedDisk.recordMetadataBytesFromSource(k, bytes);
                }

                @Override
                public long maxEntryBytes() {
                    return 64L;
                }

                @Override
                public boolean isHeapBacked() {
                    return false;
                }
            };

            ParquetFormatReader oversizedReader = new ParquetFormatReader(Settings.EMPTY, blockFactory, null, cappedStore);
            assertFalse(oversizedReader.discoverSplitRanges(obj).isEmpty());
            assertEquals(1L, metadataCounterSum(oversizedRegistry, ExternalSourceMetrics.DISK_CACHE_MISSES_TOTAL));
            assertEquals(0L, metadataCounterSum(oversizedRegistry, ExternalSourceMetrics.DISK_CACHE_WRITES_TOTAL));
            assertEquals(
                exactFooterRegion,
                metadataCounterSum(oversizedRegistry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_SOURCE_TOTAL)
            );

            // Normal footer: cold load records source bytes once; second reader hitting disk cache adds zero source bytes.
            ParquetFormatReader firstReader = new ParquetFormatReader(Settings.EMPTY, blockFactory, null, cachedDisk);
            assertFalse(firstReader.discoverSplitRanges(obj).isEmpty());
            assertBusy(() -> assertTrue(cachedDisk.writes() >= 1L));
            long sourceBytesAfterCold = metadataCounterSum(cachedRegistry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_SOURCE_TOTAL);
            assertThat(sourceBytesAfterCold, greaterThan(0L));

            ParquetFormatReader secondReader = new ParquetFormatReader(Settings.EMPTY, blockFactory, null, cachedDisk);
            assertFalse(secondReader.discoverSplitRanges(obj).isEmpty());
            assertEquals(
                sourceBytesAfterCold,
                metadataCounterSum(cachedRegistry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_SOURCE_TOTAL)
            );
            assertEquals(1L, metadataCounterSum(cachedRegistry, ExternalSourceMetrics.DISK_CACHE_HITS_TOTAL));
        }
    }

    private static long metadataCounterSum(RecordingMeterRegistry registry, String name) {
        return registry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, name)
            .stream()
            .filter(m -> ExternalSourceMetrics.CACHE_KIND_METADATA.equals(m.attributes().get(ExternalSourceMetrics.CACHE_KIND_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
    }

    /**
     * Every split range reports the file's own column types, keyed and typed exactly as schema inference flattens
     * the same footer, on the sync, async and cached paths. Split discovery relies on that parity to read a
     * first_file_wins sibling's stats without a captured inference snapshot.
     */
    public void testSplitRangesReportFileColumnTypesMatchingInference() throws Exception {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        StorageObject single = vpcGlob(createVpcFlowShapedParquet(), 1).get(0);
        assertSplitRangesCarryInferredTypes(reader, single, true);
        StorageObject multi = createStorageObject(createWideMultiRowGroupFile(500));
        assertTrue("fixture must span several row groups", reader.discoverSplitRanges(multi).size() > 1);
        assertSplitRangesCarryInferredTypes(reader, multi, false);
    }

    /**
     * Split discovery refuses a footer that {@link ParquetFormatReader#metadata} would refuse, before its types and
     * statistics are trusted: a covering aggregate answered from them would otherwise never open the bad page. The
     * footer is seeded into the parsed-footer cache, as the sync loader stores it without validating, and read back
     * through the sync discovery and the cached peek.
     */
    public void testSplitRangesRefuseCachedFooterFailingIntegrity() throws Exception {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        StorageObject file = vpcGlob(createVpcFlowShapedParquet(), 1).get(0);
        boolean requiredWithNulls = randomBoolean();
        CompressionCodecName codec = requiredWithNulls
            ? CompressionCodecName.UNCOMPRESSED
            : randomFrom(CompressionCodecName.BROTLI, CompressionCodecName.LZO);
        PrimitiveType type = requiredWithNulls
            ? Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id")
            : Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("id");
        MessageType schema = new MessageType("test_schema", type);
        org.apache.parquet.column.statistics.LongStatistics stats = new org.apache.parquet.column.statistics.LongStatistics();
        stats.setMinMax(1L, 100L);
        stats.setNumNulls(requiredWithNulls ? 5 : 0);
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(100);
        block.addColumn(
            org.apache.parquet.hadoop.metadata.ColumnChunkMetaData.get(
                org.apache.parquet.hadoop.metadata.ColumnPath.get("id"),
                type,
                codec,
                null,
                java.util.EnumSet.of(Encoding.PLAIN),
                stats,
                0L,
                0L,
                100L,
                0L,
                0L
            )
        );
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(file);
        assertNotNull(key);
        reader.seedParsedFooterForTests(key, new ParquetMetadata(new FileMetaData(schema, Map.of(), "test"), List.of(block)));

        String expected = requiredWithNulls ? "is declared required" : codec.name();
        IllegalArgumentException sync = expectThrows(IllegalArgumentException.class, () -> reader.discoverSplitRanges(file));
        assertThat(sync.getMessage(), containsString(expected));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(ExternalFailures.classify(sync)));
        IllegalArgumentException cached = expectThrows(IllegalArgumentException.class, () -> reader.cachedSplitRanges(file));
        assertThat(cached.getMessage(), containsString(expected));
    }

    private static void assertSplitRangesCarryInferredTypes(ParquetFormatReader reader, StorageObject file, boolean cacheable)
        throws Exception {
        Map<String, DataType> inferred = new HashMap<>();
        for (DatasetField attribute : reader.metadata(file).schema()) {
            inferred.put(attribute.name(), attribute.dataType());
        }
        assertFalse(inferred.isEmpty());
        List<List<RangeAwareFormatReader.SplitRange>> paths = new ArrayList<>();
        paths.add(reader.discoverSplitRanges(file));
        PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> async = new PlainActionFuture<>();
        reader.discoverSplitRangesAsync(file, Runnable::run, async);
        paths.add(async.actionGet(30, TimeUnit.SECONDS));
        if (cacheable) {
            paths.add(reader.cachedSplitRanges(file));
        }
        for (List<RangeAwareFormatReader.SplitRange> ranges : paths) {
            assertFalse(ranges.isEmpty());
            for (RangeAwareFormatReader.SplitRange range : ranges) {
                assertEquals(inferred, range.fileColumnTypes());
            }
        }
    }

    /** {@link ParquetFormatReader#cachedSplitRanges} is a hash-get after a parse, never a GET. */
    public void testCachedSplitRangesHitsParsedFooterWithoutGet() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        StorageObject file = vpcGlob(parquetData, 1).get(0);
        assertNull(reader.cachedSplitRanges(file));
        List<RangeAwareFormatReader.SplitRange> loaded = reader.discoverSplitRanges(file);
        List<RangeAwareFormatReader.SplitRange> cached = reader.cachedSplitRanges(file);
        assertNotNull(cached);
        assertEquals(loaded, cached);
        assertFalse(loaded.isEmpty());
        assertNotNull(loaded.get(0).splitStats());
        assertSame(loaded.get(0).splitStats(), cached.get(0).splitStats());
        assertSame(cached.get(0).splitStats(), reader.cachedSplitRanges(file).get(0).splitStats());
        // A copy with a tighter schema cap reuses the cached ranges and recomputes column types.
        ParquetFormatReader narrow = reader.withSchemaMaxFields(1);
        List<RangeAwareFormatReader.SplitRange> narrowed = narrow.cachedSplitRanges(file);
        assertNotNull(narrowed);
        assertSame(loaded.get(0).splitStats(), narrowed.get(0).splitStats());
        assertNull(narrowed.get(0).fileColumnTypes());
        reader.clearFooterCachesForTests();
        assertNull(reader.cachedSplitRanges(file));
        // Footer is gone, so this reloads it. The range cache must have been cleared too, or the old stats return.
        List<RangeAwareFormatReader.SplitRange> reloaded = reader.discoverSplitRanges(file);
        assertNotSame(loaded.get(0).splitStats(), reloaded.get(0).splitStats());
    }

    /**
     * Execution passes a range view ({@code length()} is the split span) but footer caches are keyed by
     * full file size. cachedSplitRanges must use lengthForFooterCacheKey(), not length().
     */
    public void testCachedSplitRangesHitsWhenObjectIsRangeLengthView() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.clearFooterCachesForTests();
        StorageObject file = vpcGlob(parquetData, 1).get(0);
        long fileLen = file.length();
        reader.discoverSplitRanges(file);
        StorageObject splitView = new SplitSpanStorageObject(file, fileLen / 2);
        List<RangeAwareFormatReader.SplitRange> cached = reader.cachedSplitRanges(splitView);
        assertNotNull(cached);
        assertFalse(cached.isEmpty());
    }

    /**
     * Globally staged Phase-1 {@code metadataAsync} then Phase-2 {@code discoverSplitRanges} must
     * reuse the seeded parsed footer for every file that fits the cache's byte budget (the default
     * budget holds far more than these). Phase 2 runs on a cache-sharing copy, mirroring production
     * where the registry's root reader and its derived copies share one cache. Not a COUNT(*)
     * skip-path test: skip-eligible aggregates never call {@code discoverSplitRanges}.
     */
    public void testAsyncFooterParseSeedsParsedCacheAcrossPhases() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        for (int n : new int[] { 8, 32 }) {
            List<StorageObject> files = vpcGlob(parquetData, n);
            ParquetFormatReader phase1 = new ParquetFormatReader(blockFactory);
            for (StorageObject file : files) {
                metadataAsyncDirect(phase1, file);
            }
            // All Phase-1 seeds must be in the parsed-footer cache.
            for (StorageObject file : files) {
                FooterByteCache.Key key = FooterByteCache.Key.keyFor(file, file.length());
                assertNotNull("Phase-1 metadataAsync must seed the parsed-footer cache for N=" + n, phase1.parsedFooterForTests(key));
            }
            for (StorageObject file : files) {
                ParquetMetadata before = phase1.parsedFooterForTests(FooterByteCache.Key.keyFor(file, file.length()));
                phase1.discoverSplitRanges(file);
                assertSame(
                    "Phase-2 discoverSplitRanges must reuse the Phase-1 seed for N=" + n,
                    before,
                    phase1.parsedFooterForTests(FooterByteCache.Key.keyFor(file, file.length()))
                );
            }
        }
    }

    /**
     * Key-value metadata is retained by ParquetMetadata for the cache entry's whole lifetime and
     * has no structural bound, so the weigher must measure it. Without that, a footer carrying a
     * writer's embedded schema document weighs the same as one carrying nothing and can occupy
     * many times its estimate, defeating both the budget and the per-entry admission ceiling.
     */
    public void testFooterWeightCountsKeyValueMetadata() {
        MessageType schema = Types.buildMessage().optional(PrimitiveType.PrimitiveTypeName.INT64).named("a").named("m");
        BlockMetaData rowGroup = new BlockMetaData();
        String blob = "x".repeat(100_000);

        long bare = ParquetFormatReader.estimateFooterWeightBytes(
            new ParquetMetadata(new FileMetaData(schema, Map.of(), "test"), List.of(rowGroup))
        );
        long withBlob = ParquetFormatReader.estimateFooterWeightBytes(
            new ParquetMetadata(
                new FileMetaData(schema, Map.of("org.apache.spark.sql.parquet.row.metadata", blob), "test"),
                List.of(rowGroup)
            )
        );

        assertThat(
            "embedded metadata must be priced at no less than its retained characters",
            withBlob - bare,
            greaterThanOrEqualTo(2L * blob.length())
        );
    }

    public void testNullKeyValueMetadataHasNoWeight() {
        assertEquals(0L, ParquetFormatReader.estimateKeyValueMetadataBytes(null));
    }

    /**
     * A footer with no row groups still retains the full MessageType, and the per-column-chunk
     * term that covers the schema for every other file contributes nothing here. Without a
     * width-scaled term such a footer weighs a flat base regardless of schema, so an arbitrarily
     * wide empty file is admitted and held at a fraction of its real cost.
     */
    public void testFooterWeightScalesWithSchemaWidthWhenThereAreNoRowGroups() {
        long narrow = ParquetFormatReader.estimateFooterWeightBytes(emptyFooterWithColumns(1));
        long wide = ParquetFormatReader.estimateFooterWeightBytes(emptyFooterWithColumns(2000));
        assertThat("a wide row-group-less footer must not weigh the same as a narrow one", wide, greaterThan(narrow * 100));
    }

    private static ParquetMetadata emptyFooterWithColumns(int columns) {
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        return new ParquetMetadata(new FileMetaData(builder.named("empty"), Map.of(), "test"), List.of());
    }

    /**
     * Encodes the byte-budget ceiling of the parsed-footer cache: with a budget sized (via the
     * {@code esql.external.cache.footer.parsed.size} setting and the reader's own weigher) for
     * exactly {@code window} of these footers, Phase-1 seeding of {@code 6 * window} unique keys
     * leaves the newest {@code window} cached. Same-order Phase-2 would evict those seeds on the
     * first misses, so this discovers the last {@code window} (hits) vs the first {@code window}
     * (misses) instead of asserting {@code ~N-window}.
     */
    public void testAsyncFooterParseWeightCeilingEvictsOlderFiles() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        List<StorageObject> probeFiles = vpcGlob(parquetData, 1);

        // Measure the real weight of one of these parsed footers, then budget for exactly `window`.
        ParquetFormatReader probe = new ParquetFormatReader(blockFactory);
        probe.discoverSplitRanges(probeFiles.get(0));
        FooterByteCache.Key probeKey = FooterByteCache.Key.keyFor(probeFiles.get(0), probeFiles.get(0).length());
        long weight = ParquetFormatReader.estimateFooterWeightBytes(probe.parsedFooterForTests(probeKey));

        int window = 4;
        int n = window * 6;
        Settings settings = Settings.builder().put("esql.external.cache.footer.parsed.size", (window * weight) + "b").build();
        List<StorageObject> files = vpcGlob(parquetData, n);

        ParquetFormatReader phase1Last = new ParquetFormatReader(settings, blockFactory);
        for (StorageObject file : files) {
            metadataAsyncDirect(phase1Last, file);
        }
        // Newest window: after Phase-1, the last `window` seeds should still be in the cache.
        for (int i = n - window; i < n; i++) {
            StorageObject file = files.get(i);
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(file, file.length());
            assertNotNull("newest seed must still be in cache", phase1Last.parsedFooterForTests(key));
        }
        // After discoverSplitRanges the same instance must still be there (cache hit).
        for (int i = n - window; i < n; i++) {
            StorageObject file = files.get(i);
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(file, file.length());
            ParquetMetadata before = phase1Last.parsedFooterForTests(key);
            phase1Last.discoverSplitRanges(file);
            assertSame("newest seeds must still be cached after discoverSplitRanges", before, phase1Last.parsedFooterForTests(key));
        }

        ParquetFormatReader phase1First = new ParquetFormatReader(settings, blockFactory);
        for (StorageObject file : files) {
            metadataAsyncDirect(phase1First, file);
        }
        // Oldest window: after Phase-1, the first `window` seeds should have been evicted.
        for (int i = 0; i < window; i++) {
            StorageObject file = files.get(i);
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(file, file.length());
            assertNull("oldest Phase-1 seeds must have been evicted", phase1First.parsedFooterForTests(key));
        }
    }

    /**
     * Tiny Parquet files must not reserve the 4 MiB sliding-window floor on the request breaker
     * during split discovery and a subsequent range read.
     */
    public void testTinyFileDiscoverAndReadRangePeakUsedBelowDefaultWindow() throws Exception {
        byte[] parquetData = createVpcFlowShapedParquet();
        assertThat((long) parquetData.length, lessThan((long) ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        StorageObject storageObject = createStorageObject(parquetData);
        var trackingBreaker = new PrefetchCircuitBreakerTests.TrackingBreaker("test", ByteSizeValue.ofMb(64));
        var localFactory = new BlockFactory(trackingBreaker, this.blockFactory.bigArrays());
        ParquetFormatReader reader = new ParquetFormatReader(localFactory);
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertFalse(ranges.isEmpty());
        RangeAwareFormatReader.SplitRange range = ranges.getFirst();
        try (
            CloseableIterator<Page> iterator = reader.readRange(
                storageObject,
                new RangeReadContext(
                    List.of("i32_0", "i64_0", "s_0"),
                    10,
                    range.offset(),
                    range.offset() + range.length(),
                    List.of(),
                    ErrorPolicy.STRICT
                )
            )
        ) {
            while (iterator.hasNext()) {
                iterator.next().releaseBlocks();
            }
        }
        assertThat(
            trackingBreaker.peakUsed.get(),
            allOf(greaterThanOrEqualTo((long) parquetData.length), lessThan(2L * parquetData.length + 256 * 1024L))
        );
        assertEquals(0, trackingBreaker.getUsed());
    }

    private byte[] createVpcFlowShapedParquet() throws IOException {
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < 10; i++) {
            builder.required(PrimitiveType.PrimitiveTypeName.INT32).named("i32_" + i);
        }
        for (int i = 0; i < 5; i++) {
            builder.required(PrimitiveType.PrimitiveTypeName.INT64).named("i64_" + i);
        }
        for (int i = 0; i < 5; i++) {
            builder.required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("s_" + i);
        }
        MessageType schema = builder.named("vpc_flow");
        return createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            for (int i = 0; i < 10; i++) {
                g.add("i32_" + i, i);
            }
            for (int i = 0; i < 5; i++) {
                g.add("i64_" + i, (long) i);
            }
            for (int i = 0; i < 5; i++) {
                g.add("s_" + i, "v" + i);
            }
            return List.of(g);
        });
    }

    private List<StorageObject> vpcGlob(byte[] parquetData, int n) {
        List<StorageObject> files = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            files.add(createStorageObject(parquetData, "memory://vpc/f" + i + ".parquet"));
        }
        return files;
    }

    /**
     * Runs {@code metadataAsync} on the calling thread. {@code Runnable::run} is load-bearing
     * for LRU tests: Phase-1 {@code put}s happen in file order, so "last 32" are the newest.
     */
    private static void metadataAsyncDirect(ParquetFormatReader reader, StorageObject object) {
        PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
        reader.metadataAsync(object, Runnable::run, future);
        future.actionGet(30, TimeUnit.SECONDS);
    }

    /** Asserts that two {@link SourceMetadata} carry identical row-count, byte-size and per-column statistics. */
    private static void assertStatisticsEqual(SourceMetadata expected, SourceMetadata actual) {
        assertEquals("statistics presence must match", expected.statistics().isPresent(), actual.statistics().isPresent());
        if (expected.statistics().isPresent() == false) {
            return;
        }
        SourceStatistics expectedStats = expected.statistics().get();
        SourceStatistics actualStats = actual.statistics().get();
        assertEquals("row count", expectedStats.rowCount(), actualStats.rowCount());
        assertEquals("size in bytes", expectedStats.sizeInBytes(), actualStats.sizeInBytes());
        assertEquals(
            "column-statistics presence",
            expectedStats.columnStatistics().isPresent(),
            actualStats.columnStatistics().isPresent()
        );
        if (expectedStats.columnStatistics().isPresent() == false) {
            return;
        }
        Map<String, SourceStatistics.ColumnStatistics> expectedCols = expectedStats.columnStatistics().get();
        Map<String, SourceStatistics.ColumnStatistics> actualCols = actualStats.columnStatistics().get();
        assertEquals("column-statistics keys", expectedCols.keySet(), actualCols.keySet());
        for (Map.Entry<String, SourceStatistics.ColumnStatistics> entry : expectedCols.entrySet()) {
            SourceStatistics.ColumnStatistics expectedCol = entry.getValue();
            SourceStatistics.ColumnStatistics actualCol = actualCols.get(entry.getKey());
            String col = entry.getKey();
            assertEquals("null count [" + col + "]", expectedCol.nullCount(), actualCol.nullCount());
            assertEquals("value count [" + col + "]", expectedCol.valueCount(), actualCol.valueCount());
            assertEquals("min value [" + col + "]", expectedCol.minValue(), actualCol.minValue());
            assertEquals("max value [" + col + "]", expectedCol.maxValue(), actualCol.maxValue());
            assertEquals("column size [" + col + "]", expectedCol.sizeInBytes(), actualCol.sizeInBytes());
        }
    }

    /**
     * Large footer: a file whose footer exceeds the {@link ParquetFormatReader#FOOTER_TAIL_PREFETCH_BYTES}
     * tail window must trigger a second, exact-range {@code readBytesAsync} covering the whole footer,
     * and still parse to the correct schema. A wide (many-column) schema inflates the footer well past
     * the 64 KiB tail while staying under the footer-byte cache's per-entry cap.
     */
    public void testMetadataAsyncLargeFooterIssuesSecondRead() throws Exception {
        int columns = 2000;
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        MessageType schema = builder.named("wide_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("col_0", 1L);
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withSchemaMaxFields(
            ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS
        );
        List<DatasetField> syncSchema = reader.metadata(createStorageObject(parquetData)).schema();

        // Clear the reader's own caches so the async path re-fetches rather than hitting the
        // sync baseline's seed (both objects share the same (path, length) key).
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        List<long[]> reads = new CopyOnWriteArrayList<>();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, reads);
            PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, future);
            SourceMetadata asyncMeta = future.actionGet(30, TimeUnit.SECONDS);

            assertEquals("footer larger than the tail window should trigger a second read", 2, asyncReadCount.get());
            assertEquals("first read is the bounded tail prefetch", ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, reads.get(0)[1]);
            assertThat(
                "second read must cover the full footer, larger than the tail window",
                reads.get(1)[1],
                greaterThan((long) ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES)
            );
            assertEquals(syncSchema.size(), asyncMeta.schema().size());
            assertEquals(columns, asyncMeta.schema().size());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * No-buffer-leak (success): every {@link DirectReadBuffer} handed to {@code metadataAsync} —
     * both the tail prefetch and the second full-footer read of a wide footer — must be closed by the
     * reader after parse. A file wide enough to force the two-read path exercises both allocations.
     */
    public void testMetadataAsyncReleasesBuffersOnSuccess() throws Exception {
        int columns = 2000;
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        byte[] parquetData = createParquetFile(builder.named("wide_schema"), factory -> {
            Group g = factory.newGroup();
            g.add("col_0", 1L);
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withSchemaMaxFields(
            ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS
        );
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger openBuffers = new AtomicInteger();
        AtomicInteger allocated = new AtomicInteger();
        try {
            StorageObject asyncObject = createBufferTrackingAsyncStorageObject(parquetData, probePool, openBuffers, allocated, -1);
            PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, future);
            future.actionGet(30, TimeUnit.SECONDS);

            assertThat("both reads must allocate a buffer", allocated.get(), equalTo(2));
            assertEquals("every prefetched buffer must be released after parse", 0, openBuffers.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * No-buffer-leak (failure): when the second (full-footer) read fails, the reader must already have
     * released the first (tail) buffer and must not leak any buffer, while surfacing the failure.
     */
    public void testMetadataAsyncReleasesBuffersOnReadFailure() throws Exception {
        int columns = 2000;
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        byte[] parquetData = createParquetFile(builder.named("wide_schema"), factory -> {
            Group g = factory.newGroup();
            g.add("col_0", 1L);
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger openBuffers = new AtomicInteger();
        AtomicInteger allocated = new AtomicInteger();
        try {
            // Fail the second read (index 1): the full-footer fetch that follows the tail prefetch.
            StorageObject asyncObject = createBufferTrackingAsyncStorageObject(parquetData, probePool, openBuffers, allocated, 1);
            PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, future);
            expectThrows(Exception.class, () -> future.actionGet(30, TimeUnit.SECONDS));

            assertEquals("the tail buffer must be released even though the follow-up read failed", 0, openBuffers.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * Exact-range GET of {@code F+8} that does not fit the request breaker is a
     * {@link CircuitBreakingException} (HTTP 429), not an invalid-file 400. Charge returns to 0.
     */
    public void testMetadataAsyncExactRangeGetTripsBreakerAs429() throws Exception {
        int footerRegion = 200 * 1024;
        byte[] data = syntheticParquetTail(footerRegion + 16, footerRegion - 8);
        var breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(100 * 1024));
        var limitedFactory = new BlockFactory(breaker, this.blockFactory.bigArrays());
        ParquetFormatReader reader = new ParquetFormatReader(limitedFactory);
        reader.clearFooterCachesForTests();

        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        List<long[]> reads = new CopyOnWriteArrayList<>();
        try {
            StorageObject asyncObject = createAsyncStorageObject(data, probePool, asyncReadCount, reads);
            PlainActionFuture<SourceMetadata> meta = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, meta);
            Exception metaEx = expectThrows(Exception.class, () -> meta.actionGet(30, TimeUnit.SECONDS));
            assertThat(metaEx, instanceOf(CircuitBreakingException.class));
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(metaEx));
            assertEquals(0, breaker.getUsed());
            assertEquals(2, asyncReadCount.get());
            assertEquals(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES, reads.get(0)[1]);
            assertEquals(footerRegion, reads.get(1)[1]);

            PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> ranges = new PlainActionFuture<>();
            reader.discoverSplitRangesAsync(asyncObject, probePool, ranges);
            Exception rangeEx = expectThrows(Exception.class, () -> ranges.actionGet(30, TimeUnit.SECONDS));
            assertThat(rangeEx, instanceOf(CircuitBreakingException.class));
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(rangeEx));
            assertEquals(0, breaker.getUsed());
            assertEquals(4, asyncReadCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * Successful two-GET wide footer: GET charge and parquet-mr allocator charge return to 0.
     */
    public void testMetadataAsyncTwoGetWideFooterReleasesBreaker() throws Exception {
        int columns = 2000;
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        byte[] parquetData = createParquetFile(builder.named("wide_schema"), factory -> {
            Group g = factory.newGroup();
            g.add("col_0", 1L);
            return List.of(g);
        });

        var breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        var limitedFactory = new BlockFactory(breaker, this.blockFactory.bigArrays());
        ParquetFormatReader reader = new ParquetFormatReader(limitedFactory).withSchemaMaxFields(
            ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS
        );
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null);
            PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, future);
            future.actionGet(30, TimeUnit.SECONDS);
            assertEquals(2, asyncReadCount.get());
            assertEquals(0, breaker.getUsed());
        } finally {
            probePool.shutdownNow();
        }
    }

    /**
     * GET of {@code F+8} fits, but parquet-mr's {@link CircuitBreakerByteBufferAllocator} trips
     * during {@code readFooter}. That must stay a {@link CircuitBreakingException} (HTTP 429), not
     * an invalid-file 400 from {@code parseParsedFooterFromTail}.
     */
    public void testMetadataAsyncParseTimeBreakerStays429() throws Exception {
        int columns = 2000;
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        byte[] parquetData = createParquetFile(builder.named("wide_schema"), factory -> {
            Group g = factory.newGroup();
            g.add("col_0", 1L);
            return List.of(g);
        });
        int footerRegion = parquetFooterRegion(parquetData);
        assertThat(
            "fixture must take the two-GET path so the exact-range GET is what fills the breaker",
            (long) footerRegion,
            greaterThan((long) ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES)
        );

        // Limit equals F+8: prefetch (64 KiB) and the exact GET both fit; the next parquet-mr
        // allocate during readFooter does not.
        var breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(footerRegion));
        var limitedFactory = new BlockFactory(breaker, this.blockFactory.bigArrays());
        ParquetFormatReader reader = new ParquetFormatReader(limitedFactory);
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        try {
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null);
            PlainActionFuture<SourceMetadata> meta = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, meta);
            Exception metaEx = expectThrows(Exception.class, () -> meta.actionGet(30, TimeUnit.SECONDS));
            assertThat(metaEx, instanceOf(CircuitBreakingException.class));
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(metaEx));
            assertThat(ExceptionsHelper.stackTrace(metaEx), not(containsString("Could not read")));
            assertEquals(2, asyncReadCount.get());
            assertEquals(0, breaker.getUsed());
        } finally {
            probePool.shutdownNow();
        }
    }

    private byte[] wideOptionalLongFile(int columns) throws IOException {
        Types.MessageTypeBuilder builder = Types.buildMessage();
        for (int i = 0; i < columns; i++) {
            builder.optional(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + i);
        }
        return createParquetFile(builder.named("wide_schema"), factory -> {
            Group g = factory.newGroup();
            g.add("col_0", 1L);
            return List.of(g);
        });
    }

    public void testSchemaWiderThanCapIsRefusedWithExternalClientException() throws Exception {
        int cap = 5;
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withSchemaMaxFields(cap);
        assertEquals(cap, reader.metadata(createStorageObject(wideOptionalLongFile(cap))).schema().size());

        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> reader.metadata(createStorageObject(wideOptionalLongFile(cap + 1)))
        );
        assertThat(e.getMessage(), containsString("more than [" + cap + "] fields"));
        assertThat(e.getMessage(), containsString("schema_max_fields"));
        assertEquals(RestStatus.BAD_REQUEST, e.status());
    }

    /** A schema of structs counts its leaves after flattening, so a few groups cannot slip past a cap on the footer's root fields. */
    public void testNestedSchemaIsCountedAfterFlatteningAgainstCap() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message nested {
              optional group a { optional int64 x; optional int64 y; optional int64 z; }
              optional group b { optional int64 x; optional int64 y; optional int64 z; }
            }
            """);
        byte[] data = createParquetFile(schema, factory -> List.of(factory.newGroup()));
        assertEquals(6, new ParquetFormatReader(blockFactory).withSchemaMaxFields(6).metadata(createStorageObject(data)).schema().size());
        expectThrows(
            ExternalClientException.class,
            () -> new ParquetFormatReader(blockFactory).withSchemaMaxFields(5).metadata(createStorageObject(data))
        );
    }

    /**
     * A declared dataset names the columns it reads, so a file wider than the cap is not refused, the same as for the
     * text formats. The flattened schema is bounded by the breaker instead
     * ({@link #testFlattenedSchemaIsChargedAndReleased}).
     */
    public void testDeclaredProvenanceLiftsTheWidthCap() throws Exception {
        byte[] data = wideOptionalLongFile(6);
        FormatReader declared = new ParquetFormatReader(blockFactory).withSchemaMaxFields(5).withDeclaredProvenanceBinding(true);
        assertEquals(6, declared.metadata(createStorageObject(data)).schema().size());
    }

    /**
     * The attributes a footer is flattened into are charged to the breaker while they are built and released on return.
     * A breaker that refuses that charge fails the resolution with a 429 and leaves nothing reserved.
     */
    public void testFlattenedSchemaIsChargedAndReleased() throws Exception {
        // Enough columns that the per-column allowance crosses one charge batch.
        byte[] data = wideOptionalLongFile(1_000);
        AtomicBoolean charged = new AtomicBoolean();
        LimitedBreaker roomy = new LimitedBreaker("test", ByteSizeValue.ofMb(64)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (ParquetFormatReader.SchemaBuilder.LABEL.equals(label)) {
                    charged.set(true);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        ParquetFormatReader reader = new ParquetFormatReader(new BlockFactory(roomy, blockFactory.bigArrays()))
            .withDeclaredProvenanceBinding(true);
        reader.clearFooterCachesForTests();
        assertEquals(1_000, reader.metadata(createStorageObject(data)).schema().size());
        assertTrue("the flattened schema must be charged", charged.get());
        assertEquals(0, roomy.getUsed());

        LimitedBreaker refusing = new LimitedBreaker("test", ByteSizeValue.ofMb(64)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (ParquetFormatReader.SchemaBuilder.LABEL.equals(label)) {
                    throw new CircuitBreakingException("refused [" + label + "]", CircuitBreaker.Durability.TRANSIENT);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        ParquetFormatReader tight = new ParquetFormatReader(new BlockFactory(refusing, blockFactory.bigArrays()))
            .withDeclaredProvenanceBinding(true);
        tight.clearFooterCachesForTests();
        CircuitBreakingException e = expectThrows(CircuitBreakingException.class, () -> tight.metadata(createStorageObject(data)));
        assertEquals(RestStatus.TOO_MANY_REQUESTS, e.status());
        assertEquals(0, refusing.getUsed());
    }

    /**
     * The fields a list of structs describes for its element are charged like columns and released on return. One list
     * column is the only top-level field, so the element fields alone must cross a charge batch.
     */
    public void testElementFieldsAreChargedAndReleased() throws Exception {
        int fieldCount = 1_000;
        Types.GroupBuilder<GroupType> element = Types.optionalGroup();
        for (int i = 0; i < fieldCount; i++) {
            element.addField(Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("element_field_with_a_long_name_" + i));
        }
        Type items = Types.optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .addField(Types.repeatedGroup().addField(element.named("element")).named("list"))
            .named("items");
        byte[] data = createParquetFile(new MessageType("test_schema", items), factory -> List.of(factory.newGroup()));
        AtomicBoolean charged = new AtomicBoolean();
        LimitedBreaker roomy = new LimitedBreaker("test", ByteSizeValue.ofMb(64)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (ParquetFormatReader.SchemaBuilder.LABEL.equals(label)) {
                    charged.set(true);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        ParquetFormatReader reader = new ParquetFormatReader(new BlockFactory(roomy, blockFactory.bigArrays())).withSchemaMaxFields(
            fieldCount + 2
        );
        reader.clearFooterCachesForTests();
        List<DatasetField> schema = reader.metadata(createStorageObject(data)).schema();
        assertEquals(1, schema.size());
        assertEquals(fieldCount, schema.get(0).element().children().size());
        assertTrue("the element fields must be charged", charged.get());
        assertEquals(0, roomy.getUsed());
    }

    /**
     * The trailer's footer length is untrusted. A small file that claims a footer far larger than itself must be
     * rejected as an invalid file, not charged to the breaker for a parse that cannot happen.
     */
    public void testCorruptTrailerLengthIsInvalidNotABreakerTrip() throws Exception {
        byte[] data = wideOptionalLongFile(4);
        // The trailer is [footerLength:int32-le][PAR1]; claim a footer of 1 GiB, far over the file's size.
        int lengthOffset = data.length - 8;
        data[lengthOffset] = 0;
        data[lengthOffset + 1] = 0;
        data[lengthOffset + 2] = 0;
        data[lengthOffset + 3] = 0x40;
        var breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(1L << 20));
        var limitedFactory = new BlockFactory(breaker, this.blockFactory.bigArrays());
        ParquetFormatReader reader = new ParquetFormatReader(limitedFactory);
        reader.clearFooterCachesForTests();
        expectThrows(IllegalArgumentException.class, () -> reader.metadata(createStorageObject(data)));
        assertEquals(0, breaker.getUsed());
    }

    /** The node setting is what the plugin's factory hands the constructor, so it sets the default cap. */
    public void testNodeSettingSetsTheDefaultFieldCap() throws Exception {
        Settings settings = Settings.builder().put(ExternalSourceSettings.SCHEMA_MAX_FIELDS.getKey(), 2).build();
        FormatReader reader = new ParquetDataSourcePlugin().formatReaders(settings)
            .get(FormatNameResolver.FORMAT_PARQUET)
            .create(settings, blockFactory);
        assertEquals(2, reader.metadata(createStorageObject(wideOptionalLongFile(2))).schema().size());
        expectThrows(ExternalClientException.class, () -> reader.metadata(createStorageObject(wideOptionalLongFile(3))));
    }

    public void testDatasetSchemaMaxFieldsOverridesNodeCap() throws Exception {
        byte[] data = wideOptionalLongFile(4);
        ParquetFormatReader nodeCapped = new ParquetFormatReader(blockFactory).withSchemaMaxFields(2);
        expectThrows(ExternalClientException.class, () -> nodeCapped.metadata(createStorageObject(data)));
        FormatReader raised = nodeCapped.withConfigTrackingConsumedKeys(Map.of("schema_max_fields", 4)).value();
        assertEquals(4, raised.metadata(createStorageObject(data)).schema().size());
    }

    /**
     * A footer is charged for the objects parsing it builds, not only for its raw bytes, so a wide footer trips the
     * breaker before it is deserialised. The limit admits the raw read ({@code F}) and refuses the parse allowance.
     */
    public void testFooterParseExpansionIsChargedBeforeDeserialising() throws Exception {
        byte[] parquetData = wideOptionalLongFile(2000);
        int footerRegion = parquetFooterRegion(parquetData);
        AtomicReference<String> trippedOn = new AtomicReference<>();
        var breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(2L * footerRegion)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                try {
                    super.addEstimateBytesAndMaybeBreak(bytes, label);
                } catch (CircuitBreakingException e) {
                    trippedOn.set(label);
                    throw e;
                }
            }
        };
        var limitedFactory = new BlockFactory(breaker, this.blockFactory.bigArrays());
        ParquetFormatReader reader = new ParquetFormatReader(limitedFactory);
        reader.clearFooterCachesForTests();
        expectThrows(CircuitBreakingException.class, () -> reader.metadata(createStorageObject(parquetData)));
        // The parse allowance tripped, not the read charge that the limit admits.
        assertEquals(ParquetFormatReader.FOOTER_PARSE_BREAKER_LABEL, trippedOn.get());
        assertEquals(0, breaker.getUsed());
    }

    /** The async footer path charges the parse allowance too, the same as the sync one above. */
    public void testAsyncFooterParseExpansionIsChargedBeforeDeserialising() throws Exception {
        byte[] parquetData = wideOptionalLongFile(2000);
        int footerRegion = parquetFooterRegion(parquetData);
        AtomicReference<String> trippedOn = new AtomicReference<>();
        var breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(2L * footerRegion)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                try {
                    super.addEstimateBytesAndMaybeBreak(bytes, label);
                } catch (CircuitBreakingException e) {
                    trippedOn.set(label);
                    throw e;
                }
            }
        };
        ParquetFormatReader reader = new ParquetFormatReader(new BlockFactory(breaker, this.blockFactory.bigArrays()));
        reader.clearFooterCachesForTests();
        ExecutorService probePool = Executors.newFixedThreadPool(2);
        try {
            AtomicInteger asyncReadCount = new AtomicInteger();
            StorageObject asyncObject = createAsyncStorageObject(parquetData, probePool, asyncReadCount, null);
            PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, future);
            expectThrows(CircuitBreakingException.class, () -> future.actionGet(30, TimeUnit.SECONDS));
            assertThat("the footer was fetched by the async path", asyncReadCount.get(), greaterThan(0));
        } finally {
            probePool.shutdownNow();
        }
        // The parse allowance tripped, not the read charge that the limit admits.
        assertEquals(ParquetFormatReader.FOOTER_PARSE_BREAKER_LABEL, trippedOn.get());
        assertEquals(0, breaker.getUsed());
    }

    public void testMetadataAsyncShortReadDoesNotFallBackToStream() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .named("short_read_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("id", 42L);
            g.add("name", "Bob");
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // A deliberately short buffer with a forged trailer: footerLength=20 (LE int32) followed by PAR1.
        byte[] shortBuffer = new byte[40];
        int forgedFooterLength = 20;
        int base = shortBuffer.length - 8;
        shortBuffer[base] = (byte) (forgedFooterLength & 0xFF);
        shortBuffer[base + 1] = (byte) ((forgedFooterLength >> 8) & 0xFF);
        shortBuffer[base + 2] = (byte) ((forgedFooterLength >> 16) & 0xFF);
        shortBuffer[base + 3] = (byte) ((forgedFooterLength >> 24) & 0xFF);
        shortBuffer[base + 4] = 'P';
        shortBuffer[base + 5] = 'A';
        shortBuffer[base + 6] = 'R';
        shortBuffer[base + 7] = '1';

        ExecutorService probePool = Executors.newFixedThreadPool(2);
        AtomicInteger asyncReadCount = new AtomicInteger();
        AtomicInteger streamCount = new AtomicInteger();
        try {
            StorageObject asyncObject = new StorageObject() {
                @Override
                public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

                @Override
                public String version() {
                    return "v1";
                }

                @Override
                public StorageIdentity storageIdentity() {
                    return AbstractTestStorageObject.NOOP;
                }

                @Override
                public InputStream newStream() {
                    streamCount.incrementAndGet();
                    throw new AssertionError("async path must not fall back to newStream");
                }

                @Override
                public InputStream newStream(long position, long length) {
                    streamCount.incrementAndGet();
                    throw new AssertionError("async path must not fall back to newStream");
                }

                @Override
                public void readBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor ignored,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    asyncReadCount.incrementAndGet();
                    probePool.execute(() -> {
                        DirectReadBuffer drb = null;
                        try {
                            drb = factory.allocateWritableWindow((int) length);
                            ByteBuffer buf = drb.buffer();
                            int n = Math.min(shortBuffer.length, buf.remaining());
                            buf.put(shortBuffer, 0, n);
                            buf.position(0).limit(n);
                            DirectReadBuffer delivered = drb;
                            drb = null;
                            listener.onResponse(delivered);
                        } catch (Exception e) {
                            if (drb != null) {
                                drb.close();
                            }
                            listener.onFailure(e);
                        }
                    });
                }

                @Override
                public long length() {
                    return parquetData.length;
                }

                @Override
                public Instant lastModified() {
                    return Instant.ofEpochMilli(0);
                }

                @Override
                public boolean exists() {
                    return true;
                }

                @Override
                public StoragePath path() {
                    return StoragePath.of("memory://short-read-test.parquet");
                }
            };

            PlainActionFuture<SourceMetadata> future = new PlainActionFuture<>();
            reader.metadataAsync(asyncObject, probePool, future);
            Exception ex = expectThrows(Exception.class, () -> future.actionGet(30, TimeUnit.SECONDS));
            assertThat(ExceptionsHelper.stackTrace(ex), containsString("Could not read"));
            assertThat(ExceptionsHelper.stackTrace(ex), containsString("the Parquet file"));
            assertEquals("the tail prefetch must be attempted once", 1, asyncReadCount.get());
            assertEquals("short read must not open a stream", 0, streamCount.get());
        } finally {
            probePool.shutdownNow();
        }
    }

    public void testReadDataFromSimpleParquet() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group1 = factory.newGroup();
            group1.add("id", 1L);
            group1.add("name", "Alice");
            group1.add("score", 95.5);

            Group group2 = factory.newGroup();
            group2.add("id", 2L);
            group2.add("name", "Bob");
            group2.add("score", 87.3);

            Group group3 = factory.newGroup();
            group3.add("id", 3L);
            group3.add("name", "Charlie");
            group3.add("score", 92.1);

            return List.of(group1, group2, group3);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();

            assertEquals(3, page.getPositionCount());
            assertEquals(3, page.getBlockCount());

            // Check first row
            assertEquals(1L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(new BytesRef("Alice"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(0, new BytesRef()));
            assertEquals(95.5, ((DoubleBlock) page.getBlock(2)).getDouble(0), 0.001);

            // Check second row
            assertEquals(2L, ((LongBlock) page.getBlock(0)).getLong(1));
            assertEquals(new BytesRef("Bob"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(1, new BytesRef()));
            assertEquals(87.3, ((DoubleBlock) page.getBlock(2)).getDouble(1), 0.001);

            // Check third row
            assertEquals(3L, ((LongBlock) page.getBlock(0)).getLong(2));
            assertEquals(new BytesRef("Charlie"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(2, new BytesRef()));
            assertEquals(92.1, ((DoubleBlock) page.getBlock(2)).getDouble(2), 0.001);

            assertFalse(iterator.hasNext());
        }
    }

    public void testReadCompressedSnappy() throws Exception {
        assertCompressedReadRoundTrip(CompressionCodecName.SNAPPY);
    }

    public void testReadCompressedGzip() throws Exception {
        assertCompressedReadRoundTrip(CompressionCodecName.GZIP);
    }

    public void testReadCompressedZstd() throws Exception {
        assertCompressedReadRoundTrip(CompressionCodecName.ZSTD);
    }

    public void testReadCompressedLz4Raw() throws Exception {
        assertCompressedReadRoundTrip(CompressionCodecName.LZ4_RAW);
    }

    private void assertCompressedReadRoundTrip(CompressionCodecName codec) throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group1 = factory.newGroup();
            group1.add("id", 1L);
            group1.add("name", "Alice");
            group1.add("score", 95.5);

            Group group2 = factory.newGroup();
            group2.add("id", 2L);
            group2.add("name", "Bob");
            group2.add("score", 87.3);

            return List.of(group1, group2);
        }, codec);

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();

            assertEquals(2, page.getPositionCount());
            assertEquals(1L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(new BytesRef("Alice"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(0, new BytesRef()));
            assertEquals(95.5, ((DoubleBlock) page.getBlock(2)).getDouble(0), 0.001);
            assertEquals(2L, ((LongBlock) page.getBlock(0)).getLong(1));
            assertEquals(new BytesRef("Bob"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(1, new BytesRef()));
            assertEquals(87.3, ((DoubleBlock) page.getBlock(2)).getDouble(1), 0.001);

            assertFalse(iterator.hasNext());
        }
    }

    public void testReadWithColumnProjection() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group1 = factory.newGroup();
            group1.add("id", 1L);
            group1.add("name", "Alice");
            group1.add("score", 95.5);

            Group group2 = factory.newGroup();
            group2.add("id", 2L);
            group2.add("name", "Bob");
            group2.add("score", 87.3);

            return List.of(group1, group2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // Project only name and score columns
        try (CloseableIterator<Page> iterator = reader.read(storageObject, List.of("name", "score"), 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();

            assertEquals(2, page.getPositionCount());
            assertEquals(2, page.getBlockCount()); // Only 2 projected columns

            // Check values - note: order matches projection order
            assertEquals(new BytesRef("Alice"), ((BytesRefBlock) page.getBlock(0)).getBytesRef(0, new BytesRef()));
            assertEquals(95.5, ((DoubleBlock) page.getBlock(1)).getDouble(0), 0.001);

            assertEquals(new BytesRef("Bob"), ((BytesRefBlock) page.getBlock(0)).getBytesRef(1, new BytesRef()));
            assertEquals(87.3, ((DoubleBlock) page.getBlock(1)).getDouble(1), 0.001);
        }
    }

    /**
     * Empty projection (e.g. EXTERNAL parquet | STATS COUNT(*) — or a query that only references
     * {@code _file.*} virtual columns) must not allocate any column reader. The reader emits
     * row-count-only pages directly from the row group metadata, and the request circuit breaker
     * stays at zero because no buffer is ever charged. Regression test for the ~44KB-per-query
     * leak in https://github.com/elastic/elasticsearch/issues/149393.
     */
    public void testReadWithEmptyProjectionEmitsCountOnlyPagesAndDoesNotAllocate() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new java.util.ArrayList<>();
            for (int i = 0; i < 5; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("name", "row" + i);
                g.add("score", (double) i);
                groups.add(g);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        var trackingBreaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        var localFactory = new BlockFactory(trackingBreaker, this.blockFactory.bigArrays());
        ParquetFormatReader reader = new ParquetFormatReader(localFactory);

        long beforeRead = trackingBreaker.getUsed();
        try (CloseableIterator<Page> iterator = reader.read(storageObject, List.of(), 10)) {
            long afterOpen = trackingBreaker.getUsed();
            int totalRows = 0;
            while (iterator.hasNext()) {
                Page page = iterator.next();
                assertEquals("count-only path must emit zero blocks", 0, page.getBlockCount());
                totalRows += page.getPositionCount();
            }
            assertEquals(5, totalRows);
            // A standing window is not expected, because this path is not expected to read the
            // long-lived stream. The count-only path must not grow the breaker further per row
            // group / page. (Iterating pages allocates no column readers, no decode buffers, no
            // value blocks.)
            assertEquals("count-only iteration must not allocate per-page; breaker must not grow", afterOpen, trackingBreaker.getUsed());
        }
        // After close everything allocated during open is released and the breaker returns to its initial level.
        assertEquals("count-only path must release all allocations on close", beforeRead, trackingBreaker.getUsed());
    }

    /**
     * A node-singleton reader stays on its construction factory. {@code withBlockFactory} copies
     * decode onto a per-read factory and keeps the footer caches. The node breaker is one byte, so
     * any page that still hit it would trip; success plus live usage on the per-read breaker, with
     * the footer cache still the node instance, is the proof.
     */
    public void testWithBlockFactoryChargesThePerReadBreakerNotTheFooterCache() throws Exception {
        LimitedBreaker nodeBreaker = new LimitedBreaker("node", ByteSizeValue.ofBytes(1));
        CircuitBreaker[] readBreaker = new CircuitBreaker[1];
        BlockFactory nodeFactory = new BlockFactory(nodeBreaker, BigArrays.NON_RECYCLING_INSTANCE);
        BlockFactory readFactory = trackingBlockFactory(readBreaker);
        ParquetFormatReader nodeReader = new ParquetFormatReader(nodeFactory);
        assertSame("same factory is a no-op so the node singleton is unchanged", nodeReader, nodeReader.withBlockFactory(nodeFactory));
        ParquetFormatReader perRead = nodeReader.withBlockFactory(readFactory);
        assertNotSame("a distinct factory must copy, not mutate the node singleton", nodeReader, perRead);
        assertSame("footer byte cache stays the node instance", nodeReader.footerBytes(), perRead.footerBytes());
        assertSame("I/O watermark stays the node instance", nodeReader.ioWatermark(), perRead.ioWatermark());
        assertSame("heap buffer pool stays the node instance", nodeReader.heapBufferPool(), perRead.heapBufferPool());

        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group = factory.newGroup();
            group.add("id", 1L);
            group.add("name", "Alice");
            return List.of(group);
        });
        try (CloseableIterator<Page> iterator = perRead.read(createStorageObject(parquetData), List.of("id", "name"), 8)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertThat("per-read page allocations must hit the bound factory", readBreaker[0].getUsed(), greaterThan(0L));
            assertEquals("the node singleton must not see those allocations", 0L, nodeBreaker.getUsed());
            page.releaseBlocks();
        }
        assertEquals(0L, readBreaker[0].getUsed());
        assertEquals(0L, nodeBreaker.getUsed());
    }

    private static BlockFactory trackingBlockFactory(CircuitBreaker[] outBreaker) {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(64)).withCircuitBreaking();
        CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        outBreaker[0] = breaker;
        return BlockFactory.builder(bigArrays).breaker(breaker).build();
    }

    public void testCircuitBreaker() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            var groups = new ArrayList<Group>();
            for (int i = 0; i < 1000; i++) {
                Group group = factory.newGroup();
                group.add("id", (long) i);
                group.add("score", i * 1.5);
                groups.add(group);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);

        {
            var limitedFactory = new BlockFactory(new LimitedBreaker("test", ByteSizeValue.ofBytes(100)), this.blockFactory.bigArrays());
            var reader = new ParquetFormatReader(limitedFactory);

            // Read the schema without creating any ESQL block. This is enough to trip the breaker.
            assertThrows(CircuitBreakingException.class, () -> reader.metadata(storageObject));

            // Sanity check
            assertEquals(0, limitedFactory.breaker().getUsed());
        }

        {
            // File length plus 1000 bytes. metadata() stays within the limit. The read below throws
            // CircuitBreakingException. The limit is not sized around the sliding window; confirm which
            // charge trips when this assertion is next changed.
            // The footer parse is charged (FOOTER_PARSE_EXPANSION - 1) times the footer's size, so allow for that as well.
            long footerParseAllowance = (ParquetFormatReader.FOOTER_PARSE_EXPANSION - 1) * (parquetFooterRegion(parquetData) - 8);
            var limitedFactory = new BlockFactory(
                new LimitedBreaker("test", ByteSizeValue.ofBytes(parquetData.length + 1000 + footerParseAllowance)),
                this.blockFactory.bigArrays()
            );
            var reader = new ParquetFormatReader(limitedFactory);

            // Read the schema is now ok
            var metadata = reader.metadata(storageObject);
            assertEquals(0, limitedFactory.breaker().getUsed());

            // Reading a page trips the breaker
            assertThrows(CircuitBreakingException.class, () -> {
                try (var iter = reader.read(storageObject, List.of("id", "score"), 1000)) {
                    iter.next();
                }
            });
            reader.close();
            assertEquals(0, limitedFactory.breaker().getUsed());
        }
    }

    /**
     * The optimized iterator accounts both asynchronous prefetch and its synchronous fallback
     * through breaker-backed storage-read buffers. If an asynchronous prefetch trips, the iterator
     * drains speculative reservations and retries the current row group synchronously; that retry
     * can itself be refused if the row group's chunks do not fit.
     *
     * <p>This test verifies two related properties:
     * <ul>
     *   <li>A breaker too tight to accommodate the file footer trips on file-open and releases
     *       all reserved bytes.</li>
     *   <li>This fixture's small row groups fit within modest headroom beyond the footer and
     *       sliding window, whether read by prefetch or the accounted synchronous fallback, and
     *       all bytes are released on close.</li>
     * </ul>
     */
    public void testCircuitBreakerTripsOnLargerRowGroup() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("test_schema");

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);

        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(8 * 1024L)
                .withPageSize(512)
                .build()
        ) {
            for (int i = 0; i < 200; i++) {
                Group g = groupFactory.newGroup();
                g.add("id", (long) i);
                g.add("payload", "x".repeat(10 + i));
                writer.write(g);
            }
        }
        byte[] parquetData = outputStream.toByteArray();
        assertThat(parquetData.length, greaterThan(2 * 1024));

        StorageObject storageObject = createStorageObject(parquetData);

        // 1. Breaker too small for the footer → trip on open, no leak.
        {
            var tinyBreaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(256));
            var tinyFactory = new BlockFactory(tinyBreaker, this.blockFactory.bigArrays());
            try (var reader = new ParquetFormatReader(tinyFactory)) {
                expectThrows(CircuitBreakingException.class, () -> reader.read(storageObject, List.of("id", "payload"), 1_000_000));
            }
            assertEquals(0, tinyBreaker.getUsed());
        }

        // 2. Extra room is for the footer read and the prefetch buffers, not a reserved window.
        // These small row groups fit whether they arrive through prefetch or the breaker-accounted
        // synchronous fallback. The iteration must produce every row and release every byte.
        {
            var smallBreaker = new LimitedBreaker(
                "test",
                ByteSizeValue.ofBytes(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE + 64 * 1024)
            );
            var smallFactory = new BlockFactory(smallBreaker, this.blockFactory.bigArrays());
            var pageCount = new AtomicInteger();
            int totalRows = 0;
            try (
                var reader = new ParquetFormatReader(smallFactory);
                var iter = reader.read(storageObject, List.of("id", "payload"), 1_000_000)
            ) {
                while (iter.hasNext()) {
                    var page = iter.next();
                    totalRows += page.getPositionCount();
                    page.close();
                    pageCount.incrementAndGet();
                }
            }
            assertThat(pageCount.get(), greaterThan(0));
            assertEquals(200, totalRows);
            assertEquals(0, smallBreaker.getUsed());
        }
    }

    public void testProjectedColumnMissingFromFileReturnsNullBlock() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group1 = factory.newGroup();
            group1.add("id", 1L);
            group1.add("name", "Alice");
            group1.add("score", 95.5);

            Group group2 = factory.newGroup();
            group2.add("id", 2L);
            group2.add("name", "Bob");
            group2.add("score", 87.3);

            return List.of(group1, group2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, List.of("id", "nonexistent", "score"), 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();

            assertEquals(2, page.getPositionCount());
            assertEquals(3, page.getBlockCount());

            assertEquals(1L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertTrue(page.getBlock(1).isNull(0));
            assertEquals(95.5, ((DoubleBlock) page.getBlock(2)).getDouble(0), 0.001);

            assertEquals(2L, ((LongBlock) page.getBlock(0)).getLong(1));
            assertTrue(page.getBlock(1).isNull(1));
            assertEquals(87.3, ((DoubleBlock) page.getBlock(2)).getDouble(1), 0.001);
        }
    }

    public void testReadWithBatching() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("value")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 1; i <= 25; i++) {
                Group group = factory.newGroup();
                group.add("id", (long) i);
                group.add("value", i * 10);
                groups.add(group);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        int batchSize = 10;
        int totalRows = 0;

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, batchSize)) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                totalRows += page.getPositionCount();
            }
        }

        assertEquals(25, totalRows);
    }

    /**
     * A large batch size (what the planner passes for a {@code page_size} pragma of 4096 and up) must shape the
     * emitted pages exactly, even when one batch spans many small Parquet data pages, on both readers.
     */
    public void testLargeBatchSizeSpansParquetDataPages() throws Exception {
        int batchSize = randomFrom(4096, 8192, 16384);
        int totalRows = 2 * batchSize + randomIntBetween(1, batchSize - 1);
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .named("test_schema");
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withPageSize(1024)
                .build()
        ) {
            for (int i = 0; i < totalRows; i++) {
                Group g = groupFactory.newGroup();
                g.add("id", (long) i);
                g.add("tag", "tag-" + (i % 7));
                writer.write(g);
            }
        }
        StorageObject storageObject = createStorageObject(outputStream.toByteArray());

        for (boolean optimized : new boolean[] { true, false }) {
            List<Integer> pageSizes = new ArrayList<>();
            long nextId = 0;
            try (
                CloseableIterator<Page> iterator = new ParquetFormatReader(blockFactory, optimized).read(
                    storageObject,
                    FormatReadContext.of(null, batchSize)
                )
            ) {
                while (iterator.hasNext()) {
                    Page page = iterator.next();
                    try {
                        pageSizes.add(page.getPositionCount());
                        LongBlock ids = page.getBlock(0);
                        for (int p = 0; p < page.getPositionCount(); p++) {
                            assertEquals(nextId++, ids.getLong(ids.getFirstValueIndex(p)));
                        }
                    } finally {
                        page.releaseBlocks();
                    }
                }
            }
            assertThat("optimized=" + optimized, pageSizes, equalTo(List.of(batchSize, batchSize, totalRows - 2 * batchSize)));
        }
    }

    public void testReadBooleanColumn() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BOOLEAN)
            .named("active")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group1 = factory.newGroup();
            group1.add("id", 1L);
            group1.add("active", true);

            Group group2 = factory.newGroup();
            group2.add("id", 2L);
            group2.add("active", false);

            return List.of(group1, group2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();

            assertEquals(2, page.getPositionCount());

            assertTrue(((BooleanBlock) page.getBlock(1)).getBoolean(0));
            assertFalse(((BooleanBlock) page.getBlock(1)).getBoolean(1));
        }
    }

    public void testReadIntegerColumn() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("count").named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group1 = factory.newGroup();
            group1.add("count", 100);

            Group group2 = factory.newGroup();
            group2.add("count", 200);

            Group group3 = factory.newGroup();
            group3.add("count", 300);

            return List.of(group1, group2, group3);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();

            assertEquals(3, page.getPositionCount());

            assertEquals(100, ((IntBlock) page.getBlock(0)).getInt(0));
            assertEquals(200, ((IntBlock) page.getBlock(0)).getInt(1));
            assertEquals(300, ((IntBlock) page.getBlock(0)).getInt(2));
        }
    }

    public void testReadNanosIncludesIteratorConsumption() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("count").named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 500; i++) {
                Group group = factory.newGroup();
                group.add("count", i);
                groups.add(group);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();

        try (
            CloseableIterator<Page> iterator = reader.read(
                storageObject,
                FormatReadContext.builder().batchSize(50).readCounters(counters).build()
            )
        ) {
            int pages = 0;
            while (iterator.hasNext()) {
                try (Page page = iterator.next()) {
                    pages++;
                }
            }
            assertThat(pages, greaterThan(0));
            assertThat(counters.snapshot().rowsEmitted(), greaterThan(0L));
        }
    }

    /**
     * Pins operator isolation: each operator obtains its own
     * {@link ParquetReaderCounters} via {@link ParquetFormatReader#newReadCounters()}, so two operators
     * reading from the same reader instance own independent counter structs. Sibling-parity with
     * {@code CsvFormatReaderStatusSnapshotTests#testSiblingQueryReadersHaveIsolatedCounters}.
     */
    public void testSiblingQueryReadersHaveIsolatedCounters() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("count").named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group1 = factory.newGroup();
            group1.add("count", 100);
            Group group2 = factory.newGroup();
            group2.add("count", 200);
            Group group3 = factory.newGroup();
            group3.add("count", 300);
            return List.of(group1, group2, group3);
        });
        StorageObject storageObject = createStorageObject(parquetData);

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        ParquetReaderCounters firstCounters = (ParquetReaderCounters) reader.newReadCounters();
        ParquetReaderCounters secondCounters = (ParquetReaderCounters) reader.newReadCounters();

        try (
            CloseableIterator<Page> iterator = reader.read(
                storageObject,
                FormatReadContext.builder().batchSize(10).readCounters(firstCounters).build()
            )
        ) {
            while (iterator.hasNext()) {
                iterator.next().releaseBlocks();
            }
        }

        assertTrue("the operator that read must report its own work", firstCounters.snapshot().rowsEmitted() > 0);
        assertEquals("a sibling operator's counters must not see it", 0L, secondCounters.snapshot().rowsEmitted());
    }

    public void testReadFloatColumn() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.FLOAT).named("temperature").named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group1 = factory.newGroup();
            group1.add("temperature", 98.6f);

            Group group2 = factory.newGroup();
            group2.add("temperature", 37.0f);

            return List.of(group1, group2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();

            assertEquals(2, page.getPositionCount());

            // Float is converted to double
            assertEquals(98.6, ((DoubleBlock) page.getBlock(0)).getDouble(0), 0.1);
            assertEquals(37.0, ((DoubleBlock) page.getBlock(0)).getDouble(1), 0.1);
        }
    }

    public void testReadWithRowLimit() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("value")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 1; i <= 100; i++) {
                Group group = factory.newGroup();
                group.add("id", (long) i);
                group.add("value", i * 10);
                groups.add(group);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // Read with a row limit of 10 — Parquet reader respects the budget natively
        try (
            CloseableIterator<Page> iterator = reader.read(storageObject, FormatReadContext.builder().batchSize(50).rowLimit(10).build())
        ) {
            int totalRows = 0;
            while (iterator.hasNext()) {
                Page page = iterator.next();
                totalRows += page.getPositionCount();
            }
            assertEquals(10, totalRows);
        }
    }

    public void testReadWithRowLimitNoLimit() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 1; i <= 25; i++) {
                Group group = factory.newGroup();
                group.add("id", (long) i);
                groups.add(group);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // NO_LIMIT should read all rows
        try (CloseableIterator<Page> iterator = reader.read(storageObject, FormatReadContext.of(null, 10))) {
            int totalRows = 0;
            while (iterator.hasNext()) {
                totalRows += iterator.next().getPositionCount();
            }
            assertEquals(25, totalRows);
        }
    }

    public void testReadWithColumnProjectionAndLimit() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 1; i <= 50; i++) {
                Group group = factory.newGroup();
                group.add("id", (long) i);
                group.add("name", "name_" + i);
                group.add("score", i * 1.5);
                groups.add(group);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // Project only "name" column with limit of 5
        try (CloseableIterator<Page> iterator = reader.read(storageObject, FormatReadContext.of(List.of("name"), 10).withRowLimit(5))) {
            int totalRows = 0;
            int totalBlocks = 0;
            while (iterator.hasNext()) {
                Page page = iterator.next();
                totalRows += page.getPositionCount();
                totalBlocks = page.getBlockCount();
            }
            assertEquals(1, totalBlocks); // Only 1 projected column
            assertEquals(5, totalRows);
        }
    }

    public void testReadOptionalColumnsWithNulls() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("age")
            .optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .optional(PrimitiveType.PrimitiveTypeName.BOOLEAN)
            .named("active")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("id", 1L);
            g1.add("name", "Alice");
            g1.add("age", 30);
            g1.add("score", 95.5);
            g1.add("active", true);

            Group g2 = factory.newGroup();
            g2.add("id", 2L);
            // name, age, score, active are all null

            Group g3 = factory.newGroup();
            g3.add("id", 3L);
            g3.add("name", "Charlie");
            // age is null
            g3.add("score", 88.0);
            g3.add("active", false);

            return List.of(g1, g2, g3);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();

            assertEquals(3, page.getPositionCount());
            assertEquals(5, page.getBlockCount());

            LongBlock idBlock = (LongBlock) page.getBlock(0);
            assertEquals(1L, idBlock.getLong(0));
            assertEquals(2L, idBlock.getLong(1));
            assertEquals(3L, idBlock.getLong(2));

            // name: "Alice", null, "Charlie"
            BytesRefBlock nameBlock = (BytesRefBlock) page.getBlock(1);
            assertEquals(new BytesRef("Alice"), nameBlock.getBytesRef(0, new BytesRef()));
            assertTrue(nameBlock.isNull(1));
            assertEquals(new BytesRef("Charlie"), nameBlock.getBytesRef(2, new BytesRef()));

            // age: 30, null, null
            IntBlock ageBlock = (IntBlock) page.getBlock(2);
            assertFalse(ageBlock.isNull(0));
            assertEquals(30, ageBlock.getInt(ageBlock.getFirstValueIndex(0)));
            assertTrue(ageBlock.isNull(1));
            assertTrue(ageBlock.isNull(2));

            // score: 95.5, null, 88.0
            DoubleBlock scoreBlock = (DoubleBlock) page.getBlock(3);
            assertFalse(scoreBlock.isNull(0));
            assertEquals(95.5, scoreBlock.getDouble(scoreBlock.getFirstValueIndex(0)), 0.001);
            assertTrue(scoreBlock.isNull(1));
            assertFalse(scoreBlock.isNull(2));
            assertEquals(88.0, scoreBlock.getDouble(scoreBlock.getFirstValueIndex(2)), 0.001);

            // active: true, null, false
            BooleanBlock activeBlock = (BooleanBlock) page.getBlock(4);
            assertFalse(activeBlock.isNull(0));
            assertTrue(activeBlock.getBoolean(activeBlock.getFirstValueIndex(0)));
            assertTrue(activeBlock.isNull(1));
            assertFalse(activeBlock.isNull(2));
            assertFalse(activeBlock.getBoolean(activeBlock.getFirstValueIndex(2)));

            assertFalse(iterator.hasNext());
        }
    }

    /**
     * Regression: attribute nullability must reflect Parquet repetition.
     * <ul>
     *   <li>{@code REQUIRED} top-level fields → non-nullable (schema-level non-null guarantee).</li>
     *   <li>{@code OPTIONAL} fields and {@code optionalList()} → nullable (the cell itself can be absent).</li>
     *   <li>Top-level {@code REPEATED} primitives (the legacy un-annotated list form) → nullable.</li>
     *   <li>{@code requiredList()} → non-nullable (the list group must be present, even though its
     *       elements can be null — element-level nullability is not modelled at the attribute level).</li>
     * </ul>
     * A wrong default would let downstream planner rules (e.g. {@code COALESCE} simplification, {@code IS NULL}
     * rewriting, {@code FoldNull}) drop legitimate null rows for {@code OPTIONAL} columns.
     */
    public void testSchemaAttributeNullabilityReflectsRepetition() throws Exception {
        Type requiredList = Types.requiredList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("required_tags");
        Type optionalList = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("optional_tags");

        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("req_id")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("opt_id")
            .repeated(PrimitiveType.PrimitiveTypeName.INT32)
            .named("rep_value")
            .addField(requiredList)
            .addField(optionalList)
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> List.of());
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        List<DatasetField> attributes = reader.metadata(storageObject).schema();
        assertEquals(5, attributes.size());

        assertNullability(attributes, "req_id", false);
        assertNullability(attributes, "opt_id", true);
        assertNullability(attributes, "rep_value", true);
        assertNullability(attributes, "required_tags", false);
        assertNullability(attributes, "optional_tags", true);
    }

    private static void assertNullability(List<DatasetField> attributes, String name, boolean expected) {
        DatasetField attr = attributes.stream()
            .filter(a -> a.name().equals(name))
            .findFirst()
            .orElseThrow(() -> new AssertionError("attribute [" + name + "] not found"));
        assertEquals("attribute [" + name + "]", expected, attr.nullable());
    }

    public void testReadOptionalLongWithNulls() throws Exception {
        MessageType schema = Types.buildMessage().optional(PrimitiveType.PrimitiveTypeName.INT64).named("value").named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("value", 100L);
            Group g2 = factory.newGroup();
            // value is null
            Group g3 = factory.newGroup();
            g3.add("value", 300L);
            return List.of(g1, g2, g3);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();

            assertEquals(3, page.getPositionCount());
            LongBlock block = (LongBlock) page.getBlock(0);
            assertFalse(block.isNull(0));
            assertEquals(100L, block.getLong(block.getFirstValueIndex(0)));
            assertTrue(block.isNull(1));
            assertFalse(block.isNull(2));
            assertEquals(300L, block.getLong(block.getFirstValueIndex(2)));
        }
    }

    // --- DECIMAL tests ---

    public void testReadDecimalInt32Column() throws Exception {
        // DECIMAL(9, 2) backed by INT32: value 12345 represents 123.45
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.decimalType(2, 9))
            .named("price")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("price", 12345); // 123.45
            Group g2 = factory.newGroup();
            g2.add("price", -9900); // -99.00
            Group g3 = factory.newGroup();
            g3.add("price", 0);
            return List.of(g1, g2, g3);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DOUBLE, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(3, page.getPositionCount());
            DoubleBlock block = (DoubleBlock) page.getBlock(0);
            assertEquals(123.45, block.getDouble(0), 0.001);
            assertEquals(-99.00, block.getDouble(1), 0.001);
            assertEquals(0.0, block.getDouble(2), 0.001);
        }
    }

    public void testReadDecimalInt64Column() throws Exception {
        // DECIMAL(18, 4) backed by INT64: value 123456789 represents 12345.6789
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.decimalType(4, 18))
            .named("amount")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("amount", 123456789L); // 12345.6789
            Group g2 = factory.newGroup();
            g2.add("amount", -50000L); // -5.0000
            return List.of(g1, g2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DOUBLE, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(2, page.getPositionCount());
            DoubleBlock block = (DoubleBlock) page.getBlock(0);
            assertEquals(12345.6789, block.getDouble(0), 0.0001);
            assertEquals(-5.0, block.getDouble(1), 0.0001);
        }
    }

    public void testReadDecimalFixedLenColumn() throws Exception {
        // DECIMAL(10, 2) backed by FIXED_LEN_BYTE_ARRAY(8)
        int fixedLen = 8;
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(fixedLen)
            .as(LogicalTypeAnnotation.decimalType(2, 10))
            .named("total")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("total", Binary.fromConstantByteArray(toFixedLenDecimal(1234567, fixedLen))); // 12345.67
            Group g2 = factory.newGroup();
            g2.add("total", Binary.fromConstantByteArray(toFixedLenDecimal(-100, fixedLen))); // -1.00
            return List.of(g1, g2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(2, page.getPositionCount());
            DoubleBlock block = (DoubleBlock) page.getBlock(0);
            assertEquals(12345.67, block.getDouble(0), 0.01);
            assertEquals(-1.00, block.getDouble(1), 0.01);
        }
    }

    public void testReadDecimalBinaryColumn() throws Exception {
        // DECIMAL(10, 2) backed by BINARY
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.decimalType(2, 10))
            .named("value")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("value", Binary.fromConstantByteArray(BigInteger.valueOf(9999).toByteArray())); // 99.99
            return List.of(g1);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            DoubleBlock block = (DoubleBlock) page.getBlock(0);
            assertEquals(99.99, block.getDouble(0), 0.01);
        }
    }

    // --- TIMESTAMP MICROS/NANOS tests ---

    public void testReadTimestampMicrosColumn() throws Exception {
        // TIMESTAMP(MICROS, adjustedToUTC=true) maps to DATE_NANOS and preserves sub-millisecond precision.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test_schema");

        long epochMillis = 946728000000L; // 2000-01-01T12:00:00Z
        // .123456 fractional seconds: the .456 microseconds must survive (were truncated before the fix).
        long epochMicros = epochMillis * 1000 + 456;
        long expectedNanos = epochMicros * 1000;

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("ts", epochMicros);
            return List.of(g1);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DATE_NANOS, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            LongBlock block = (LongBlock) page.getBlock(0);
            assertEquals("timestamp[us] must decode to epoch-nanos with full precision", expectedNanos, block.getLong(0));
        }
    }

    public void testReadTimestampNanosColumn() throws Exception {
        // TIMESTAMP(NANOS, adjustedToUTC=true) maps to DATE_NANOS and passes the epoch-nanos value through unchanged.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ts")
            .named("test_schema");

        long epochMillis = 946728000000L; // 2000-01-01T12:00:00Z
        // .123456789 fractional seconds: all nine digits must survive (were truncated before the fix).
        long epochNanos = epochMillis * 1_000_000 + 456_789;

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("ts", epochNanos);
            return List.of(g1);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DATE_NANOS, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            LongBlock block = (LongBlock) page.getBlock(0);
            assertEquals("timestamp[ns] must decode to epoch-nanos with full precision", epochNanos, block.getLong(0));
        }
    }

    public void testReadTimestampMillisColumn() throws Exception {
        // TIMESTAMP(MILLIS, adjustedToUTC=true) — existing behavior, verifying it still works
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .named("test_schema");

        long epochMillis = 946728000000L;

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("ts", epochMillis);
            return List.of(g1);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals("timestamp[ms] must remain DATETIME", DataType.DATETIME, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            LongBlock block = (LongBlock) page.getBlock(0);
            assertEquals(epochMillis, block.getLong(0));
        }
    }

    /**
     * A single Parquet file mixing timestamp[ms]/[us]/[ns] columns with distinct sub-millisecond fractions:
     * the millis column stays DATETIME (epoch-millis) while the micros/nanos columns resolve to DATE_NANOS and
    * round-trip their full fractional precision (the core of ).
     */
    public void testReadMixedTimestampUnitsPreservesPrecision() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts_ms")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts_us")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ts_ns")
            .named("test_schema");

        long baseMillis = 1_767_225_600_123L; // 2026-01-01T00:00:00.123Z
        long micros = baseMillis * 1_000 + 456;         // ...00.123456
        long nanos = baseMillis * 1_000_000 + 456_789;  // ...00.123456789

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts_ms", baseMillis);
            g.add("ts_us", micros);
            g.add("ts_ns", nanos);
            return List.of(g);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DATETIME, metadata.schema().get(0).dataType());
        assertEquals(DataType.DATE_NANOS, metadata.schema().get(1).dataType());
        assertEquals(DataType.DATE_NANOS, metadata.schema().get(2).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(baseMillis, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(micros * 1_000, ((LongBlock) page.getBlock(1)).getLong(0));
            assertEquals(nanos, ((LongBlock) page.getBlock(2)).getLong(0));
        }
    }

    /**
     * A timestamp[us] value beyond the representable date_nanos range (~year 2262) has no nanosecond
     * representation, so it is returned as null rather than silently wrapping around. A defined in-range
     * value in the same column is unaffected. The warning must use the supplied relay rather than the scan thread's
     * response headers so it survives execution on another node.
     */
    public void testReadTimestampMicrosOutOfRangeReturnsNull() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test_schema");

        long inRangeMicros = 946728000000L * 1_000; // 2000-01-01T12:00:00Z
        // Year ~2600 in micros: in range for micros/millis, but micros*1000 overflows the date_nanos (long-nanos) range.
        long outOfRangeMicros = 20_000_000_000_000_000L;
        assertTrue("precondition: value must overflow nanos scaling", ParquetColumnDecoding.microsOverflowsNanos(outOfRangeMicros));

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("ts", inRangeMicros);
            Group g2 = factory.newGroup();
            g2.add("ts", outOfRangeMicros);
            return List.of(g1, g2);
        });

        String expectedWarning = timestampOutOfRangeWarning("ts");
        for (ParquetFormatReader reader : List.of(
            new ParquetFormatReader(blockFactory),
            new ParquetFormatReader(blockFactory).withBaselinePath()
        )) {
            StorageObject storageObject = createStorageObject(parquetData);
            SourceMetadata metadata = reader.metadata(storageObject);
            assertEquals(DataType.DATE_NANOS, metadata.schema().get(0).dataType());

            List<String> warnings = new ArrayList<>();
            try (
                CloseableIterator<Page> iterator = reader.read(
                    storageObject,
                    FormatReadContext.builder().batchSize(10).informationalWarningSink(warnings::add).build()
                )
            ) {
                assertTrue(iterator.hasNext());
                Page page = iterator.next();
                try {
                    LongBlock block = (LongBlock) page.getBlock(0);
                    assertFalse("in-range value must be present", block.isNull(0));
                    assertEquals(inRangeMicros * 1_000, block.getLong(0));
                    assertTrue("out-of-range value must be null", block.isNull(1));
                } finally {
                    page.releaseBlocks();
                }
            }
            assertThat("the reader must relay its warning", warnings, contains(expectedWarning));
            assertThat("the warning must not leak to the scan thread's response headers", drainWarnings(), empty());
        }
    }

    /**
     * A {@code required} MICROS column whose value overflows nanoseconds marks the position null, but the array was
     * allocated for a dense column. The position is serialized whatever the mask says, so leaving it unassigned puts
     * stale memory on the wire. A long slot never fails deserialization, so the bytes are the only oracle.
     */
    public void testRequiredMicrosOverflowSerializesDeterministically() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test_schema");

        long inRangeMicros = 946728000000L * 1_000;
        long outOfRangeMicros = 20_000_000_000_000_000L;
        assertTrue("precondition: value must overflow nanos scaling", ParquetColumnDecoding.microsOverflowsNanos(outOfRangeMicros));

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("ts", inRangeMicros);
            Group g2 = factory.newGroup();
            g2.add("ts", outOfRangeMicros);
            return List.of(g1, g2);
        });

        byte[] expected = null;
        for (int read = 0; read < 200; read++) {
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withBaselinePath();
            StorageObject storageObject = createStorageObject(parquetData);
            try (
                CloseableIterator<Page> iterator = reader.read(
                    storageObject,
                    FormatReadContext.builder().batchSize(10).informationalWarningSink(w -> {}).build()
                )
            ) {
                assertTrue(iterator.hasNext());
                Page page = iterator.next();
                try {
                    LongBlock block = (LongBlock) page.getBlock(0);
                    assertFalse("in-range value must be present", block.isNull(0));
                    assertTrue("overflowing value must be null", block.isNull(1));
                    byte[] actual = serializedBytes(block);
                    if (expected == null) {
                        expected = actual;
                    } else {
                        assertArrayEquals("serialized form changed on read " + read, expected, actual);
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            drainWarnings();
        }
    }

    /**
     * A {@code required} text column declared {@code datetime} nulls any value that fails to parse, and a declared
     * coercion is independent of definition levels — so the definition level alone would allocate this array
     * uninitialized while the parse-failure branch leaves its position unassigned. This is the one arm whose
     * condition is not the definition-level test, and the serialized bytes are the only oracle for a long slot.
     */
    public void testRequiredDeclaredDatetimeCoercionFailureSerializesDeterministically() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("ts")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group parses = factory.newGroup();
            parses.add("ts", "2000-01-01T12:00:00.000Z");
            Group fails = factory.newGroup();
            fails.add("ts", "not-a-datetime");
            return List.of(parses, fails);
        });

        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        byte[] expected = null;
        for (int read = 0; read < 200; read++) {
            ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory).withBaselinePath()
                .withDeclaredTypeColumns(Set.of("ts"));
            StorageObject storageObject = createStorageObject(parquetData);
            try (
                CloseableIterator<Page> iterator = reader.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.PERMISSIVE)
                )
            ) {
                assertTrue(iterator.hasNext());
                Page page = iterator.next();
                try {
                    LongBlock block = (LongBlock) page.getBlock(0);
                    assertFalse("the parseable value must be present", block.isNull(0));
                    assertTrue("the unparseable value must be null", block.isNull(1));
                    byte[] actual = serializedBytes(block);
                    if (expected == null) {
                        expected = actual;
                    } else {
                        assertArrayEquals("serialized form changed on read " + read, expected, actual);
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            drainWarnings();
        }
    }

    /**
     * The whole-column arms, which {@code withBaselinePath} selects. The batch arms have their own determinism
     * cells, but reverting a whole-column allocation on its own leaves the rest of the suite green, so these are
     * asserted here directly: a masked position must read as the type's zero, not merely agree between reads.
     * Comparing reads alone can only false-pass, because memory that happens to be reproducible agrees with
     * itself — a fresh zeroed region, or an allocation too large for the TLAB fast path that the JVM zeroed
     * anyway, both named in {@link UninitializedArrays}.
     */
    public void testNullableWholeColumnsDefineMaskedPositions() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.BOOLEAN)
            .named("b")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("i")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("l")
            .optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("d")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(32, false))
            .named("u")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.decimalType(4, 18))
            .named("dec")
            .optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(2)
            .as(LogicalTypeAnnotation.float16Type())
            .named("f16")
            .optional(PrimitiveType.PrimitiveTypeName.INT96)
            .named("i96")
            // Nullable, unlike the required column the overflow test uses: there the condition is already
            // false, so only this cell reverts readDateNanosColumn's allocation.
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("dn")
            // MILLIS, so this is the epoch-millis arm of readDatetimeColumn. INT96 and MICROS reach their own
            // readers, and the coercion test is a required column, so nothing else reverts this allocation.
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("dt")
            .named("test_schema");

        int rows = 512;
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int r = 0; r < rows; r++) {
                Group g = factory.newGroup();
                if (r % 5 != 0) {
                    g.add("b", r % 4 == 0);
                    g.add("i", r);
                    g.add("l", (long) r * 31);
                    g.add("d", r * 1.5);
                    g.add("u", Integer.MIN_VALUE + r);
                    g.add("dec", (long) r * 101);
                    g.add("f16", Binary.fromConstantByteArray(toFloat16Bytes(r * 0.5f)));
                    g.add("i96", new NanoTime(2_451_545, 43_200_000_000_000L + r));
                    g.add("dn", 1_700_000_000_000_000L + r);
                    g.add("dt", 1_700_000_000_000L + r);
                }
                groups.add(g);
            }
            return groups;
        });

        byte[][] expected = new byte[10][];
        for (int read = 0; read < 50; read++) {
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withBaselinePath();
            StorageObject storageObject = createStorageObject(parquetData);
            try (
                CloseableIterator<Page> iterator = reader.read(
                    storageObject,
                    FormatReadContext.builder().batchSize(rows).informationalWarningSink(w -> {}).build()
                )
            ) {
                assertTrue(iterator.hasNext());
                Page page = iterator.next();
                try {
                    for (int c = 0; c < 10; c++) {
                        Block block = page.getBlock(c);
                        for (int pos = 0; pos < block.getPositionCount(); pos++) {
                            if (pos % 5 != 0) {
                                continue;
                            }
                            assertTrue("column " + c + " position " + pos + " must be null", block.isNull(pos));
                            // Single-valued, so the position indexes the backing array directly: this reads the
                            // masked element itself rather than going through the mask.
                            assertEquals("column " + c + " position " + pos, pos, block.getFirstValueIndex(pos));
                            String where = "column " + c + " position " + pos;
                            if (block instanceof BooleanBlock bb) {
                                assertFalse(where, bb.getBoolean(pos));
                            } else if (block instanceof IntBlock ib) {
                                assertEquals(where, 0, ib.getInt(pos));
                            } else if (block instanceof LongBlock lb) {
                                assertEquals(where, 0L, lb.getLong(pos));
                            } else if (block instanceof DoubleBlock db) {
                                assertEquals(where, 0.0, db.getDouble(pos), 0.0);
                            } else {
                                throw new AssertionError("unexpected block type for " + where + ": " + block.getClass());
                            }
                        }
                        byte[] actual = serializedBytes(block);
                        if (expected[c] == null) {
                            expected[c] = actual;
                        } else {
                            assertArrayEquals("column " + c + " serialized form changed on read " + read, expected[c], actual);
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            drainWarnings();
        }
    }

    /** Serialized bytes, copied out before close returns the stream's pages to the recycler. */
    private static byte[] serializedBytes(Block block) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            Block.writeTypedBlock(block, out);
            return BytesReference.toBytes(out.bytes());
        }
    }

    // --- TIME logical type tests (PARQUET-6) ---
    // A TIME column is a time of day whose unit the file states, so it reads as a temporal column under the same
    // rule as TIMESTAMP rather than as a raw number: TIME(MILLIS) (INT32) -> DATETIME holding the millisecond of
    // day, TIME(MICROS)/TIME(NANOS) (INT64) -> DATE_NANOS holding the nanosecond of day. Both are rendered as an
    // instant on 1970-01-01, which is what clickhouse local shows for the same file, at the annotation's own
    // precision (DateTime64(3)/(6)/(9)).

    /**
     * {@code TIME(MILLIS)} reads as {@code datetime}: a millisecond of day IS the epoch-millis instant on
     * 1970-01-01, so the raw value passes through unscaled. Two rows, the second carrying a fraction, so the
     * assertion pins the precision the annotation states and not just the whole second.
     */
    public void testTimeMillisReadsAsDatetimeOnTheEpochDay() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("start_time")
            .named("test_schema");
        byte[] data = createParquetFile(schema, f -> {
            Group exact = f.newGroup().append("start_time", 37_230_000);     // 10:20:30
            Group fraction = f.newGroup().append("start_time", 37_230_123);  // 10:20:30.123
            return List.of(exact, fraction);
        });
        // 1970-01-01T10:20:30.000Z and .123Z
        assertInferredTemporalReads(data, "start_time", DataType.DATETIME, 37_230_000L, 37_230_123L);
    }

    /**
     * {@code TIME(MICROS)} reads as {@code date_nanos}, the microsecond of day scaled x1_000 to the nanosecond of
     * day the block holds -- the same unit arithmetic {@code TIMESTAMP(MICROS)} takes to reach the same type. The
     * value is unchanged from before this column became temporal; what changed is that 37_230_123_456_000 is now
     * labelled as the nanoseconds it is, rather than as a bare {@code long} a declared {@code date} would then read
     * as epoch milliseconds. Which wrong instant that produced depended on the route -- the eager readers read the
     * raw microsecond of day and answered in 1971, the deferred route scaled it first and answered in year 3149.
     */
    public void testTimeMicrosReadsAsDateNanosOnTheEpochDay() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("start_time")
            .named("test_schema");
        byte[] data = createParquetFile(schema, f -> {
            Group exact = f.newGroup().append("start_time", 37_230_000_000L);     // 10:20:30
            Group fraction = f.newGroup().append("start_time", 37_230_123_456L);  // 10:20:30.123456
            return List.of(exact, fraction);
        });
        // 1970-01-01T10:20:30.000000Z and .123456Z
        assertInferredTemporalReads(data, "start_time", DataType.DATE_NANOS, 37_230_000_000_000L, 37_230_123_456_000L);
    }

    /**
     * {@code TIME(NANOS)} reads as {@code date_nanos} with no scaling: the file's unit is already the block's.
     * This is the unit that pins the full nine digits.
     */
    public void testTimeNanosReadsAsDateNanosOnTheEpochDay() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("start_time")
            .named("test_schema");
        byte[] data = createParquetFile(schema, f -> {
            Group exact = f.newGroup().append("start_time", 37_230_000_000_000L);     // 10:20:30
            Group fraction = f.newGroup().append("start_time", 37_230_123_456_789L);  // 10:20:30.123456789
            return List.of(exact, fraction);
        });
        // 1970-01-01T10:20:30.000000000Z and .123456789Z
        assertInferredTemporalReads(data, "start_time", DataType.DATE_NANOS, 37_230_000_000_000L, 37_230_123_456_789L);
    }

    /**
     * A declared {@code date} over a {@code TIME(MICROS)} column narrows the nanosecond of day to the millisecond
     * of day, the ordinary {@code date_nanos -> date} narrowing, and lands on the instant both reference engines
     * show. Before this column became temporal the same declaration reinterpreted the stored number as epoch millis
     * and answered with a wrong instant -- 1971 on the eager readers, which read the microsecond of day as it stood,
     * and year 3149 on the deferred route, which scaled it to nanoseconds first -- while the {@code TIME(MILLIS)}
     * column beside it answered correctly. Two units of one annotation disagreeing, and two routes disagreeing
     * within one of them.
     */
    public void testTimeMicrosDeclaredDatetimeNarrowsToTheMillisecondOfDay() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group exact = factory.newGroup();
            exact.add("ts", 37_230_000_000L);
            Group fraction = factory.newGroup();
            fraction.add("ts", 37_230_123_456L);
            return List.of(exact, fraction);
        });
        // The sub-millisecond digits floor away: .123456 -> .123
        assertDeclaredDatetimeReads(parquetData, "ts", 37_230_000L, 37_230_123L);
    }

    /** A nullable {@code TIME(MILLIS)} column: the null row survives the temporal rendering. */
    public void testTimeMillisNullableLogicalType() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("start_time")
            .named("test_schema");
        byte[] data = createParquetFile(schema, f -> {
            Group nullRow = f.newGroup();
            Group valueRow = f.newGroup().append("start_time", 3_600_000); // 01:00:00
            return List.of(nullRow, valueRow);
        });
        assertInferredTemporalReadsWithLeadingNull(data, "start_time", DataType.DATETIME, 3_600_000L);
    }

    /** A nullable {@code TIME(MICROS)} column: the x1_000 scale leaves the null row alone. */
    public void testTimeMicrosNullableLogicalType() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("start_time")
            .named("test_schema");
        byte[] data = createParquetFile(schema, f -> {
            Group nullRow = f.newGroup();
            Group valueRow = f.newGroup().append("start_time", 3_600_000_000L); // 01:00:00
            return List.of(nullRow, valueRow);
        });
        assertInferredTemporalReadsWithLeadingNull(data, "start_time", DataType.DATE_NANOS, 3_600_000_000_000L);
    }

    /** A nullable {@code TIME(NANOS)} column. */
    public void testTimeNanosNullableLogicalType() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("start_time")
            .named("test_schema");
        byte[] data = createParquetFile(schema, f -> {
            Group nullRow = f.newGroup();
            Group valueRow = f.newGroup().append("start_time", 3_600_000_000_000L); // 01:00:00
            return List.of(nullRow, valueRow);
        });
        assertInferredTemporalReadsWithLeadingNull(data, "start_time", DataType.DATE_NANOS, 3_600_000_000_000L);
    }

    /**
     * Asserts the column's INFERRED ESQL type -- no declaration anywhere -- and that both decoders produce
     * {@code expected} for it. The type assertion is the load-bearing half: the values below are unchanged from
     * when this column rendered {@code long}, and it is the type that decides whether they are read as an instant
     * or as a number something downstream reinterprets.
     *
     * <p>The two decoders are selected with {@link ParquetFormatReader#withBaselinePath()}, not with the iterator
     * flag: {@code ParquetColumnIterator} builds a {@link PageColumnReader} for every flat column of a row group it
     * reads without a record filter, so the iterator flag alone runs the vectorized decoder under both iterators and
     * leaves the row-at-a-time arms untouched. {@code withBaselinePath} is what suppresses the page readers.
     */
    private void assertInferredTemporalReads(byte[] data, String column, DataType expectedType, long... expected) throws Exception {
        StorageObject so = createStorageObject(data);
        assertEquals(expectedType, new ParquetFormatReader(blockFactory).metadata(so).schema().get(0).dataType());
        List<DatasetField> inferred = List.of(datasetColumn(column, expectedType, false));
        for (String decoder : List.of("pageReader", "rowAtATime")) {
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
            if (decoder.equals("rowAtATime")) {
                reader = reader.withBaselinePath();
            }
            try (
                CloseableIterator<Page> it = reader.readRange(
                    so,
                    new RangeReadContext(List.of(column), 10, 0, data.length, inferred, ErrorPolicy.STRICT)
                )
            ) {
                Page page = it.next();
                try {
                    LongBlock block = (LongBlock) page.getBlock(0);
                    assertEquals(decoder, expected.length, block.getPositionCount());
                    for (int i = 0; i < expected.length; i++) {
                        assertEquals(decoder + " position " + i, expected[i], block.getLong(i));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
    }

    /** {@link #assertInferredTemporalReads} for a column whose first row is null. */
    private void assertInferredTemporalReadsWithLeadingNull(byte[] data, String column, DataType expectedType, long expected)
        throws Exception {
        StorageObject so = createStorageObject(data);
        assertEquals(expectedType, new ParquetFormatReader(blockFactory).metadata(so).schema().get(0).dataType());
        List<DatasetField> inferred = List.of(datasetColumn(column, expectedType, false));
        for (String decoder : List.of("pageReader", "rowAtATime")) {
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
            if (decoder.equals("rowAtATime")) {
                reader = reader.withBaselinePath();
            }
            try (
                CloseableIterator<Page> it = reader.readRange(
                    so,
                    new RangeReadContext(List.of(column), 10, 0, data.length, inferred, ErrorPolicy.STRICT)
                )
            ) {
                Page page = it.next();
                try {
                    LongBlock block = (LongBlock) page.getBlock(0);
                    assertEquals(decoder, 2, block.getPositionCount());
                    assertTrue(decoder + " first row must be null", block.isNull(0));
                    assertEquals(decoder, expected, block.getLong(1));
                } finally {
                    page.releaseBlocks();
                }
            }
        }
    }

    // --- JSON/BSON logical type tests ---

    public void testJsonLogicalType() throws Exception {
        // BINARY + JSON annotation: UTF-8 encoded JSON string, maps to KEYWORD.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.jsonType())
            .named("payload")
            .named("test_schema");

        byte[] jsonBytes = "{\"x\":1}".getBytes(java.nio.charset.StandardCharsets.UTF_8);

        byte[] data = createParquetFile(schema, f -> List.of(f.newGroup().append("payload", Binary.fromConstantByteArray(jsonBytes))));
        StorageObject so = createStorageObject(data);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(so);
        assertEquals("JSON annotation should map to KEYWORD", DataType.KEYWORD, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(so, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            assertEquals(new BytesRef(jsonBytes), block.getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testBsonLogicalType() throws Exception {
        // BINARY + BSON annotation: opaque binary, not human-readable — maps to UNSUPPORTED.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.bsonType())
            .named("doc")
            .named("test_schema");

        StorageObject so = createStorageObject(
            createParquetFile(schema, f -> List.of(f.newGroup().append("doc", Binary.fromConstantByteArray(new byte[] { 0x05, 0x00 }))))
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(so);
        assertEquals("BSON annotation should map to UNSUPPORTED", DataType.UNSUPPORTED, metadata.schema().get(0).dataType());
    }

    public void testIntervalLogicalType() throws Exception {
        // FIXED_LEN_BYTE_ARRAY(12) + INTERVAL annotation: months+days+ms has no single ESQL equivalent;
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(12)
            .as(LogicalTypeAnnotation.IntervalLogicalTypeAnnotation.getInstance())
            .named("duration")
            .named("test_schema");

        StorageObject so = createStorageObject(
            createParquetFile(schema, f -> List.of(f.newGroup().append("duration", Binary.fromConstantByteArray(new byte[12]))))
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(so);
        assertEquals("INTERVAL annotation should map to UNSUPPORTED", DataType.UNSUPPORTED, metadata.schema().get(0).dataType());
    }

    // --- INT96 timestamp tests ---

    public void testReadInt96TimestampColumn() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT96).named("ts").named("test_schema");

        // 2000-01-01T12:00:00Z → Julian day 2451545, nanos = 12h = 43_200_000_000_000
        int julianDay = 2_451_545;
        long nanosOfDay = 43_200_000_000_000L;
        long expectedMillis = 946728000000L;

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("ts", new NanoTime(julianDay, nanosOfDay));
            return List.of(g1);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DATETIME, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            LongBlock block = (LongBlock) page.getBlock(0);
            assertEquals(expectedMillis, block.getLong(0));
        }
    }

    // --- FLOAT16 tests ---

    public void testReadFloat16Column() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(2)
            .as(LogicalTypeAnnotation.float16Type())
            .named("val")
            .named("test_schema");

        float value1 = 3.14f;
        float value2 = -1.0f;
        float value3 = 0.0f;

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("val", Binary.fromConstantByteArray(toFloat16Bytes(value1)));
            Group g2 = factory.newGroup();
            g2.add("val", Binary.fromConstantByteArray(toFloat16Bytes(value2)));
            Group g3 = factory.newGroup();
            g3.add("val", Binary.fromConstantByteArray(toFloat16Bytes(value3)));
            return List.of(g1, g2, g3);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DOUBLE, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(3, page.getPositionCount());
            DoubleBlock block = (DoubleBlock) page.getBlock(0);
            assertEquals(Float.float16ToFloat(Float.floatToFloat16(value1)), block.getDouble(0), 0.01);
            assertEquals(Float.float16ToFloat(Float.floatToFloat16(value2)), block.getDouble(1), 0.001);
            assertEquals(0.0, block.getDouble(2), 0.001);
        }
    }

    // --- UUID tests ---

    public void testReadUuidColumn() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(16)
            .as(LogicalTypeAnnotation.uuidType())
            .named("id")
            .named("test_schema");

        UUID uuid1 = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
        UUID uuid2 = UUID.fromString("00000000-0000-0000-0000-000000000000");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("id", Binary.fromConstantByteArray(toUuidBytes(uuid1)));
            Group g2 = factory.newGroup();
            g2.add("id", Binary.fromConstantByteArray(toUuidBytes(uuid2)));
            return List.of(g1, g2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.KEYWORD, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(2, page.getPositionCount());
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            assertEquals(uuid1.toString(), block.getBytesRef(0, new BytesRef()).utf8ToString());
            assertEquals(uuid2.toString(), block.getBytesRef(1, new BytesRef()).utf8ToString());
        }
    }

    // --- Raw binary / malformed UTF-8 tests ---

    public void testRawBinaryColumnsMapToKeywordAndAreSanitized() throws Exception {
        // Un-annotated BINARY/FIXED_LEN_BYTE_ARRAY is how legacy writers (Impala, older Spark) store strings,
        // so it maps to KEYWORD rather than UNSUPPORTED to avoid dropping legitimate string columns. Because
        // the bytes may be arbitrary, the reader sanitizes them to well-formed UTF-8 so KEYWORD ops stay total.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .named("raw_binary")
            .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(4)
            .named("raw_fixed")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("raw_binary", Binary.fromConstantByteArray(new byte[] { (byte) 0xFF, (byte) 0xFE, 0x00 }));
            g.add("raw_fixed", Binary.fromConstantByteArray(new byte[] { (byte) 0xF8, (byte) 0xFF, 0x01, 0x02 }));
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject storageObject = createStorageObject(parquetData);
        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(2, metadata.schema().size());
        assertEquals(DataType.KEYWORD, metadata.schema().get(0).dataType());
        assertEquals(DataType.KEYWORD, metadata.schema().get(1).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            BytesRefBlock rawBinary = (BytesRefBlock) page.getBlock(0);
            BytesRefBlock rawFixed = (BytesRefBlock) page.getBlock(1);
            // 0xFF and 0xFE are invalid lead bytes -> one U+FFFD each; 0x00/0x01/0x02 are valid ASCII.
            assertEquals(new BytesRef("\uFFFD\uFFFD\u0000"), rawBinary.getBytesRef(0, new BytesRef()));
            assertEquals(new BytesRef("\uFFFD\uFFFD\u0001\u0002"), rawFixed.getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testStringColumnWithInvalidUtf8IsSanitized() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s")
            .named("test_schema");

        // 0xFF is never a valid UTF-8 lead byte (it is exactly what crashes the TopN Utf8 encoder).
        byte[] invalid = { (byte) 0xFF };
        byte[] valid = "ok".getBytes(StandardCharsets.UTF_8);
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("s", Binary.fromConstantByteArray(invalid));
            Group g2 = factory.newGroup();
            g2.add("s", Binary.fromConstantByteArray(valid));
            return List.of(g1, g2);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject storageObject = createStorageObject(parquetData);
        assertEquals(DataType.KEYWORD, reader.metadata(storageObject).schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            assertEquals(new BytesRef("\uFFFD"), block.getBytesRef(0, new BytesRef()));
            assertEquals(new BytesRef("ok"), block.getBytesRef(1, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testStringListWithInvalidUtf8IsSanitized() throws Exception {
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tags");
        MessageType schema = new MessageType("test_schema", listType);

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("tags");
            list.addGroup("list").append("element", Binary.fromConstantByteArray(new byte[] { (byte) 0xC3, (byte) 0x28 }));
            list.addGroup("list").append("element", Binary.fromConstantByteArray("valid".getBytes(StandardCharsets.UTF_8)));
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject storageObject = createStorageObject(parquetData);
        assertEquals(DataType.KEYWORD, reader.metadata(storageObject).schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            assertEquals(2, block.getValueCount(0));
            int start = block.getFirstValueIndex(0);
            // 0xC3 0x28: 0xC3 is a 2-byte lead but 0x28 is not a continuation -> one U+FFFD then '('.
            assertEquals(new BytesRef("\uFFFD("), block.getBytesRef(start, new BytesRef()));
            assertEquals(new BytesRef("valid"), block.getBytesRef(start + 1, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testUuidListIsFormattedNotSanitized() throws Exception {
        // A UUID-annotated list element is a raw 16-byte payload (usually not valid UTF-8). It must be
        // hex-formatted like the scalar UUID path, never fed through the UTF-8 sanitizer.
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(16)
            .as(LogicalTypeAnnotation.uuidType())
            .named("ids");
        MessageType schema = new MessageType("test_schema", listType);

        UUID uuid1 = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
        UUID uuid2 = UUID.fromString("00000000-0000-0000-0000-000000000000");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("ids");
            list.addGroup("list").append("element", Binary.fromConstantByteArray(toUuidBytes(uuid1)));
            list.addGroup("list").append("element", Binary.fromConstantByteArray(toUuidBytes(uuid2)));
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject storageObject = createStorageObject(parquetData);
        assertEquals(DataType.KEYWORD, reader.metadata(storageObject).schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            assertEquals(2, block.getValueCount(0));
            int start = block.getFirstValueIndex(0);
            assertEquals(uuid1.toString(), block.getBytesRef(start, new BytesRef()).utf8ToString());
            assertEquals(uuid2.toString(), block.getBytesRef(start + 1, new BytesRef()).utf8ToString());
            page.releaseBlocks();
        }
    }

    // --- LIST tests ---

    public void testMalformedListLeadingContinuationFailsStrictReaders() throws Exception {
        for (ParquetFormatReader reader : List.of(
            new ParquetFormatReader(blockFactory),
            new ParquetFormatReader(blockFactory).withBaselinePath()
        )) {
            StorageObject storageObject = createStorageObject(ARROW_GH_45185, "memory:///ARROW-GH-45185.parquet");
            try (CloseableIterator<Page> iterator = reader.read(storageObject, List.of("x"), 2)) {
                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, iterator::next);
                assertThat(e.getMessage(), allOf(containsString("ARROW-GH-45185.parquet"), containsString("column [x]")));
                assertThat(e.getMessage(), containsString("row group [1]"));
                assertThat(e.getMessage(), containsString("repetition level [1]"));
            }
        }
    }

    public void testMalformedListLeadingContinuationRecoversInLenientModes() throws Exception {
        for (ErrorPolicy.Mode mode : List.of(ErrorPolicy.Mode.SKIP_ROW, ErrorPolicy.Mode.NULL_FIELD)) {
            for (ParquetFormatReader reader : List.of(
                new ParquetFormatReader(blockFactory),
                new ParquetFormatReader(blockFactory).withBaselinePath()
            )) {
                List<String> warnings = new ArrayList<>();
                StorageObject storageObject = createStorageObject(ARROW_GH_45185, "memory:///ARROW-GH-45185.parquet");
                List<DatasetField> attributes = reader.metadata(storageObject).schema();
                ErrorPolicy policy = new ErrorPolicy(mode, Long.MAX_VALUE, 0.0, false);
                int expectedRow = 0;
                try (
                    CloseableIterator<Page> iterator = reader.readRange(
                        storageObject,
                        new RangeReadContext(List.of("x"), 2, 0, ARROW_GH_45185.length, attributes, policy, warnings::add)
                    )
                ) {
                    while (iterator.hasNext()) {
                        Page page = iterator.next();
                        IntBlock block = (IntBlock) page.getBlock(0);
                        for (int position = 0; position < page.getPositionCount(); position++) {
                            int first = block.getFirstValueIndex(position);
                            if (expectedRow < 4) {
                                assertEquals(2, block.getValueCount(position));
                                assertEquals(expectedRow * 2 + 1, block.getInt(first));
                                assertEquals(expectedRow * 2 + 2, block.getInt(first + 1));
                            } else {
                                assertEquals(1, block.getValueCount(position));
                                assertEquals(9, block.getInt(first));
                            }
                            expectedRow++;
                        }
                        page.releaseBlocks();
                    }
                }
                assertEquals(5, expectedRow);
                assertThat(warnings, hasItem(containsString("Malformed list data in [")));
                assertThat(warnings, hasItem(allOf(containsString("column [x]"), containsString("[1] list values dropped"))));
            }
        }
    }

    public void testMalformedListRecoveryHonorsMaxErrors() throws Exception {
        ErrorPolicy noErrors = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 0, 0.0, false);
        for (ParquetFormatReader reader : List.of(
            new ParquetFormatReader(blockFactory),
            new ParquetFormatReader(blockFactory).withBaselinePath()
        )) {
            StorageObject storageObject = createStorageObject(ARROW_GH_45185, "memory:///ARROW-GH-45185.parquet");
            List<DatasetField> attributes = reader.metadata(storageObject).schema();
            try (
                CloseableIterator<Page> iterator = reader.readRange(
                    storageObject,
                    new RangeReadContext(List.of("x"), 10, 0, ARROW_GH_45185.length, attributes, noErrors)
                )
            ) {
                ParsingException e = expectThrows(ParsingException.class, iterator::next);
                assertThat(e.getMessage(), allOf(containsString("structural errors"), containsString("over [max_errors] of [0]")));
            }
        }
    }

    public void testMalformedListPartialLimitDoesNotRequireRowGroupExhaustion() throws Exception {
        for (ParquetFormatReader reader : List.of(
            new ParquetFormatReader(blockFactory),
            new ParquetFormatReader(blockFactory).withBaselinePath()
        )) {
            List<String> warnings = new ArrayList<>();
            StorageObject storageObject = createStorageObject(ARROW_GH_45185, "memory:///ARROW-GH-45185.parquet");
            List<DatasetField> attributes = reader.metadata(storageObject).schema();
            FormatReadContext context = FormatReadContext.builder()
                .projectedColumns(List.of("x"))
                .batchSize(2)
                .rowLimit(2)
                .errorPolicy(ErrorPolicy.PERMISSIVE)
                .readSchema(attributes)
                .informationalWarningSink(warnings::add)
                .build();
            try (CloseableIterator<Page> iterator = reader.read(storageObject, context)) {
                Page page = iterator.next();
                IntBlock block = (IntBlock) page.getBlock(0);
                assertEquals(2, page.getPositionCount());
                assertEquals(1, block.getInt(block.getFirstValueIndex(0)));
                assertEquals(2, block.getInt(block.getFirstValueIndex(0) + 1));
                assertEquals(3, block.getInt(block.getFirstValueIndex(1)));
                assertEquals(4, block.getInt(block.getFirstValueIndex(1) + 1));
                page.releaseBlocks();
                assertFalse(iterator.hasNext());
            }
            assertThat(warnings, hasItem(containsString("[1] list values dropped")));
        }
    }

    public void testLegacyNestedListFixtureIsUnsupported() throws Exception {
        byte[] parquetData;
        // Apache parquet-testing, data/old_list_structure.parquet at fa255dfacf58c8bab428b5d0117d188acc8ad03f.
        try (InputStream in = getDataInputStream("old_list_structure.parquet.base64")) {
            parquetData = Base64.getMimeDecoder().decode(in.readAllBytes());
        }
        assertEquals(539, parquetData.length);

        SourceMetadata metadata = new ParquetFormatReader(blockFactory).metadata(createStorageObject(parquetData));
        assertEquals(1, metadata.schema().size());
        assertEquals("a", metadata.schema().get(0).name());
        assertEquals(DataType.UNSUPPORTED, metadata.schema().get(0).dataType());
    }

    public void testListElementCompatibilityRules() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test_schema {
              optional group repeated_primitive (LIST) {
                repeated int32 element;
              }
              optional group multi_field (LIST) {
                repeated group entries {
                  optional int32 x;
                  optional int32 y;
                }
              }
              optional group repeated_child (LIST) {
                repeated group entries {
                  repeated int32 value;
                }
              }
              optional group named_array (LIST) {
                repeated group array {
                  optional int32 value;
                }
              }
              optional group named_tuple (LIST) {
                repeated group named_tuple_tuple {
                  optional int32 value;
                }
              }
              optional group required_element (LIST) {
                repeated group list {
                  required int32 element;
                }
              }
              optional group optional_element (LIST) {
                repeated group list {
                  optional int32 element;
                }
              }
            }
            """);
        byte[] parquetData = createParquetFile(schema, factory -> List.of(factory.newGroup()));

        Map<String, DataType> types = new ParquetFormatReader(blockFactory).metadata(createStorageObject(parquetData))
            .schema()
            .stream()
            .collect(Collectors.toMap(DatasetField::name, DatasetField::dataType));
        assertEquals(DataType.INTEGER, types.get("repeated_primitive"));
        assertEquals(DataType.UNSUPPORTED, types.get("multi_field"));
        assertEquals(DataType.UNSUPPORTED, types.get("repeated_child"));
        assertEquals(DataType.UNSUPPORTED, types.get("named_array"));
        assertEquals(DataType.UNSUPPORTED, types.get("named_tuple"));
        assertEquals(DataType.INTEGER, types.get("required_element"));
        assertEquals(DataType.INTEGER, types.get("optional_element"));
    }

    public void testListOfStructsDescribesItsElement() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              optional int64 id;
              optional group items (LIST) {
                repeated group list {
                  optional group element {
                    optional binary sku (STRING);
                    required int64 qty;
                  }
                }
              }
            }
            """);
        assertEquals(List.of("id", "items"), schema.stream().map(DatasetField::name).toList());
        assertEquals(DatasetField.value("id", DataType.LONG, true), schema.get(0));
        DatasetField items = schema.get(1);
        assertEquals(DataType.UNSUPPORTED, items.dataType());
        assertTrue(items.nullable());
        assertEquals(
            Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true), "qty", DatasetField.value("qty", DataType.LONG, true)),
            items.element().children()
        );
    }

    public void testPrimitiveElementFieldIsTypedAsTheSamePrimitiveAtTopLevel() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              optional int32 i;
              optional int32 u (UINT_32);
              optional int32 d (DATE);
              optional int64 ts (TIMESTAMP(MICROS,true));
              optional binary s (STRING);
              optional double f;
              optional group items (LIST) {
                repeated group list {
                  optional group element {
                    optional int32 i;
                    optional int32 u (UINT_32);
                    optional int32 d (DATE);
                    optional int64 ts (TIMESTAMP(MICROS,true));
                    optional binary s (STRING);
                    optional double f;
                  }
                }
              }
            }
            """);
        Map<String, DatasetField> children = schema.get(schema.size() - 1).element().children();
        assertEquals(Set.of("i", "u", "d", "ts", "s", "f"), children.keySet());
        for (DatasetField top : schema.subList(0, schema.size() - 1)) {
            assertEquals(top.name(), top.dataType(), children.get(top.name()).dataType());
        }
        assertEquals(DataType.LONG, children.get("u").dataType());
        assertEquals(DataType.DATE_NANOS, children.get("ts").dataType());
    }

    public void testLegacyTwoLevelListOfStructsDescribesItsElement() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              optional group items (LIST) {
                repeated group array {
                  optional binary sku (STRING);
                  optional int64 qty;
                }
              }
            }
            """);
        assertEquals(1, schema.size());
        assertEquals("items", schema.get(0).name());
        assertEquals(DataType.UNSUPPORTED, schema.get(0).dataType());
        assertEquals(
            Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true), "qty", DatasetField.value("qty", DataType.LONG, true)),
            schema.get(0).element().children()
        );
    }

    /** A struct inside an element is a child that carries its own fields, down to {@link DatasetField#MAX_DEPTH}. */
    public void testStructInsideElementCarriesItsOwnChildren() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              optional group items (LIST) {
                repeated group list {
                  optional group element {
                    optional binary name (STRING);
                    optional group addr {
                      optional binary city (STRING);
                      required group geo {
                        required double lat;
                      }
                    }
                  }
                }
              }
            }
            """);
        assertEquals(
            Map.of(
                "name",
                DatasetField.value("name", DataType.KEYWORD, true),
                "addr",
                DatasetField.struct(
                    "addr",
                    true,
                    Map.of(
                        "city",
                        DatasetField.value("city", DataType.KEYWORD, true),
                        "geo",
                        DatasetField.struct("geo", true, Map.of("lat", DatasetField.value("lat", DataType.DOUBLE, true)))
                    )
                )
            ),
            schema.get(0).element().children()
        );
    }

    public void testListsMapsAndVariantsInsideAnElement() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              optional group items (LIST) {
                repeated group list {
                  optional group element {
                    optional int64 id;
                    optional group tags (LIST) {
                      repeated group list {
                        optional binary element (STRING);
                      }
                    }
                    optional group parts (LIST) {
                      repeated group list {
                        optional group element {
                          optional int64 n;
                        }
                      }
                    }
                    optional group attrs (MAP) {
                      repeated group key_value {
                        required binary key (STRING);
                        optional int64 value;
                      }
                    }
                    optional group var (VARIANT(1)) {
                      required binary metadata;
                      optional binary value;
                    }
                  }
                }
              }
            }
            """);
        // A list and a map are described wherever they sit. A variant has nothing to describe: it is one field, and the
        // walk does not go into its metadata and value.
        assertEquals(
            Map.of(
                "var",
                DatasetField.value("var", DataType.UNSUPPORTED, true),
                "id",
                DatasetField.value("id", DataType.LONG, true),
                "tags",
                DatasetField.list("tags", true, DatasetField.value("e", DataType.KEYWORD, true)),
                "parts",
                DatasetField.list(
                    "parts",
                    true,
                    DatasetField.struct("element", true, Map.of("n", DatasetField.value("n", DataType.LONG, true)))
                ),
                "attrs",
                DatasetField.map(
                    "attrs",
                    true,
                    DatasetField.value("k", DataType.KEYWORD, true),
                    DatasetField.value("v", DataType.LONG, true)
                )
            ),
            schema.get(0).element().children()
        );
    }

    /** A list of values is the multivalued column it has always been. A list of lists and a map are described in full. */
    public void testListsOfListsAndMapsAreDescribed() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              optional group numbers (LIST) {
                repeated group list {
                  optional int32 element;
                }
              }
              optional group nested (LIST) {
                repeated group list {
                  optional group element (LIST) {
                    repeated group list {
                      optional int32 element;
                    }
                  }
                }
              }
              optional group attrs (MAP) {
                repeated group key_value {
                  required binary key (STRING);
                  optional group value {
                    optional int64 n;
                  }
                }
              }
            }
            """);
        assertEquals(
            List.of(
                DatasetField.value("numbers", DataType.INTEGER, true),
                DatasetField.list("nested", true, DatasetField.list("e", true, DatasetField.value("e", DataType.INTEGER, true))),
                DatasetField.map(
                    "attrs",
                    true,
                    DatasetField.value("k", DataType.KEYWORD, true),
                    DatasetField.struct("v", true, Map.of("n", DatasetField.value("n", DataType.LONG, true)))
                )
            ),
            schema
        );
        // To a query each is still the one unsupported column it was.
        assertEquals(
            List.of(DataType.INTEGER, DataType.UNSUPPORTED, DataType.UNSUPPORTED),
            schema.stream().map(DatasetField::dataType).toList()
        );
    }

    /**
     * Columns and the fields under list columns count alike towards the field cap: a file reads at a cap that holds them
     * all, and one field short it is refused with the message a file of too many columns gets.
     */
    public void testElementFieldsCountTowardsTheFieldCapLikeColumns() throws Exception {
        byte[] oneList = createParquetFile(MessageTypeParser.parseMessageType("""
            message test_schema {
              optional int64 id;
              optional group items (LIST) {
                repeated group list {
                  optional group element {
                    optional binary sku (STRING);
                    optional int64 qty;
                  }
                }
              }
            }
            """), factory -> List.of(factory.newGroup()));
        // Five fields: the two columns, the list's element, and the element's two fields.
        assertEquals(List.of(0, 2), elementFieldCounts(oneList, 5));
        assertWidthRefused(oneList, 4);
        assertWidthRefused(oneList, 1);

        byte[] twoLists = createParquetFile(MessageTypeParser.parseMessageType("""
            message test_schema {
              optional group a (LIST) {
                repeated group list {
                  optional group element {
                    optional int64 x;
                    optional int64 y;
                  }
                }
              }
              optional group b (LIST) {
                repeated group list {
                  optional group element {
                    optional int64 x;
                    optional int64 y;
                  }
                }
              }
              optional int64 id;
            }
            """), factory -> List.of(factory.newGroup()));
        assertEquals(List.of(2, 2, 0), elementFieldCounts(twoLists, 9));
        assertWidthRefused(twoLists, 8);
    }

    /** A map column counts as three fields, itself, its key and its value; an unsupported column counts as one. */
    public void testMapCountsAsThreeFieldsAndUnsupportedAsOne() throws Exception {
        byte[] map = createParquetFile(MessageTypeParser.parseMessageType("""
            message test_schema {
              optional int64 id;
              optional group m (MAP) {
                repeated group key_value {
                  required binary key (STRING);
                  optional int64 value;
                }
              }
            }
            """), factory -> List.of(factory.newGroup()));
        assertEquals(
            List.of(
                DatasetField.value("id", DataType.LONG, true),
                DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, true), DatasetField.value("v", DataType.LONG, true))
            ),
            new ParquetFormatReader(blockFactory).withSchemaMaxFields(4).metadata(createStorageObject(map)).schema()
        );
        assertWidthRefused(map, 3);

        byte[] variant = createParquetFile(MessageTypeParser.parseMessageType("""
            message test_schema {
              optional int64 id;
              optional group var (VARIANT(1)) {
                required binary metadata;
                optional binary value;
              }
            }
            """), factory -> List.of(factory.newGroup()));
        assertEquals(
            List.of(DatasetField.value("id", DataType.LONG, true), DatasetField.value("var", DataType.UNSUPPORTED, true)),
            new ParquetFormatReader(blockFactory).withSchemaMaxFields(2).metadata(createStorageObject(variant)).schema()
        );
        assertWidthRefused(variant, 1);
    }

    private List<Integer> elementFieldCounts(byte[] data, int cap) throws Exception {
        List<DatasetField> schema = new ParquetFormatReader(blockFactory).withSchemaMaxFields(cap)
            .metadata(createStorageObject(data))
            .schema();
        return schema.stream().map(field -> field.kind() == DatasetField.Kind.LIST ? field.element().children().size() : 0).toList();
    }

    /** {@code data} is refused at {@code cap} with the message a file without lists gets. */
    private void assertWidthRefused(byte[] data, int cap) {
        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> new ParquetFormatReader(blockFactory).withSchemaMaxFields(cap).metadata(createStorageObject(data))
        );
        assertEquals(widthRefusal(ParquetFormatReader.schemaWidthMessage(cap)), e.getMessage());
    }

    /**
     * A struct {@code addr} holding {@code city} and a field literally named {@code addr.city} are different fields of one
     * element, and both are described: the struct's field sits under the struct, so the two names never meet.
     */
    public void testStructFieldAndDottedNameInOneElementAreBothDescribed() throws Exception {
        Type element = Types.optionalGroup()
            .addField(Types.optionalGroup().optional(PrimitiveType.PrimitiveTypeName.INT64).named("city").named("addr"))
            .addField(Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("addr.city"))
            .named("element");
        Type items = Types.optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .addField(Types.repeatedGroup().addField(element).named("list"))
            .named("items");
        byte[] data = createParquetFile(new MessageType("test_schema", items), factory -> List.of(factory.newGroup()));
        Map<String, DatasetField> children = Map.of(
            "addr",
            DatasetField.struct("addr", true, Map.of("city", DatasetField.value("city", DataType.LONG, true))),
            "addr.city",
            DatasetField.value("addr.city", DataType.LONG, true)
        );
        // The column, its element and the three fields under that make five: a struct counts, and so does each field below.
        assertEquals(
            List.of(DatasetField.list("items", true, DatasetField.struct("element", true, children))),
            new ParquetFormatReader(blockFactory).withSchemaMaxFields(5).metadata(createStorageObject(data)).schema()
        );
        assertWidthRefused(data, 4);
    }

    /**
     * An element far wider than the cap refuses the file at the cap, not after the element is walked to its end: a
     * breaker that refuses every schema charge is never asked, as it would be once a charge batch of names had been built.
     */
    public void testWideElementRefusesTheFileAtTheCap() throws Exception {
        int fieldCount = 2_000;
        Types.GroupBuilder<GroupType> element = Types.optionalGroup();
        for (int i = 0; i < fieldCount; i++) {
            element.addField(Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("element_field_with_a_long_name_" + i));
        }
        Type items = Types.optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .addField(Types.repeatedGroup().addField(element.named("element")).named("list"))
            .named("items");
        byte[] data = createParquetFile(new MessageType("test_schema", items), factory -> List.of(factory.newGroup()));

        LimitedBreaker refusing = new LimitedBreaker("test", ByteSizeValue.ofMb(64)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (ParquetFormatReader.SchemaBuilder.LABEL.equals(label)) {
                    throw new CircuitBreakingException("refused [" + label + "]", CircuitBreaker.Durability.TRANSIENT);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        ParquetFormatReader small = new ParquetFormatReader(new BlockFactory(refusing, blockFactory.bigArrays())).withSchemaMaxFields(5);
        small.clearFooterCachesForTests();
        ExternalClientException e = expectThrows(ExternalClientException.class, () -> small.metadata(createStorageObject(data)));
        assertEquals(widthRefusal(ParquetFormatReader.schemaWidthMessage(5)), e.getMessage());
        assertEquals(0, refusing.getUsed());

        // One more field than the cap is still a refusal, and what was charged on the way is released.
        assertWidthRefused(data, fieldCount + 1);
        assertEquals(fieldCount, elementFieldCounts(data, fieldCount + 2).get(0).intValue());
    }

    /**
     * An element field keeps its own name, so that is what it is charged for: a long list name is
     * charged once, for the column, not again with every field of the element.
     */
    public void testElementFieldsAreChargedTheirOwnNameNotTheListPath() throws Exception {
        int fieldCount = 999;
        String listName = "items_" + "x".repeat(120);
        Types.GroupBuilder<GroupType> element = Types.optionalGroup();
        for (int i = 0; i < fieldCount; i++) {
            element.addField(Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("f" + i));
        }
        Type items = Types.optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .addField(Types.repeatedGroup().addField(element.named("element")).named("list"))
            .named(listName);
        byte[] data = createParquetFile(new MessageType("test_schema", items), factory -> List.of(factory.newGroup()));

        AtomicLong schemaBytes = new AtomicLong();
        LimitedBreaker tracking = new LimitedBreaker("test", ByteSizeValue.ofMb(64)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                super.addEstimateBytesAndMaybeBreak(bytes, label);
                if (ParquetFormatReader.SchemaBuilder.LABEL.equals(label)) {
                    schemaBytes.addAndGet(bytes);
                }
            }
        };
        ParquetFormatReader reader = new ParquetFormatReader(new BlockFactory(tracking, blockFactory.bigArrays())).withSchemaMaxFields(
            fieldCount + 2
        );
        reader.clearFooterCachesForTests();
        List<DatasetField> schema = reader.metadata(createStorageObject(data)).schema();
        assertEquals(fieldCount, schema.get(0).element().children().size());
        long ownNames = fieldCount * HeapEstimates.columnBytes("f998".length()) + HeapEstimates.columnBytes(listName.length())
            + HeapEstimates.columnBytes("element".length());
        long withListPath = fieldCount * HeapEstimates.columnBytes(listName.length() + 1 + "f0".length());
        assertTrue("the two ways of charging must differ by more than a charge batch", withListPath - ownNames > 2 * 64 * 1024);
        assertTrue("charged [" + schemaBytes.get() + "], own names come to [" + ownNames + "]", schemaBytes.get() <= ownNames);
    }

    /** A file with more columns than the cap is refused with a message naming the cap and the settings that raise it. */
    public void testWidthRefusalMessage() throws Exception {
        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> new ParquetFormatReader(blockFactory).withSchemaMaxFields(5).metadata(createStorageObject(wideOptionalLongFile(6)))
        );
        assertEquals(
            widthRefusal(
                "Parquet schema has more than [5] fields; raise [esql.external.schema_max_fields] or the dataset's [schema_max_fields]"
                    + " to read a wider schema"
            ),
            e.getMessage()
        );
    }

    /** A list's element fields and the columns around it share one cap: at five fields the file reads, at four it is refused. */
    public void testDescribedListAndColumnsShareTheCap() throws Exception {
        byte[] data = createParquetFile(MessageTypeParser.parseMessageType("""
            message test_schema {
              optional group items (LIST) {
                repeated group list {
                  optional group element {
                    optional int64 x;
                    optional int64 y;
                  }
                }
              }
              optional int64 id;
            }
            """), factory -> List.of(factory.newGroup()));
        assertEquals(
            List.of(
                DatasetField.list(
                    "items",
                    true,
                    DatasetField.struct(
                        "element",
                        true,
                        Map.of("x", DatasetField.value("x", DataType.LONG, true), "y", DatasetField.value("y", DataType.LONG, true))
                    )
                ),
                DatasetField.value("id", DataType.LONG, true)
            ),
            new ParquetFormatReader(blockFactory).withSchemaMaxFields(5).metadata(createStorageObject(data)).schema()
        );
        assertWidthRefused(data, 4);
    }

    /** The message of a width refusal with {@code detail}, as {@link ExternalClientException#schemaTooWide} frames it. */
    private static String widthRefusal(String detail) {
        return ExternalClientException.schemaTooWide(detail).getMessage();
    }

    /** A required list of required structs is a non-nullable column, but its element fields are nullable like any other. */
    public void testRequiredListOfRequiredStructsDescribesItsElement() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              required group items (LIST) {
                repeated group list {
                  required group element {
                    required int64 qty;
                    optional binary sku (STRING);
                  }
                }
              }
            }
            """);
        assertEquals(
            List.of(
                DatasetField.list(
                    "items",
                    false,
                    DatasetField.struct(
                        "element",
                        true,
                        Map.of(
                            "qty",
                            DatasetField.value("qty", DataType.LONG, true),
                            "sku",
                            DatasetField.value("sku", DataType.KEYWORD, true)
                        )
                    )
                )
            ),
            schema
        );
    }

    /**
     * When the repeated group's only field is itself repeated, Parquet's backward-compatibility rules make the repeated
     * group the element. Its repeated field is then a list of structs inside the element, as any repeated struct there is.
     */
    public void testThreeLevelListWithRepeatedElementGroup() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              optional group items (LIST) {
                repeated group list {
                  repeated group element {
                    optional int64 n;
                  }
                }
              }
            }
            """);
        assertEquals(
            List.of(
                DatasetField.list(
                    "items",
                    true,
                    DatasetField.struct(
                        "element",
                        true,
                        Map.of(
                            "element",
                            DatasetField.list(
                                "element",
                                true,
                                DatasetField.struct("element", true, Map.of("n", DatasetField.value("n", DataType.LONG, true)))
                            )
                        )
                    )
                )
            ),
            schema
        );
    }

    /**
     * Every conversion of a footer counts element fields alike. At a cap the columns fit and the columns with their
     * element fields do not, schema inference refuses the file, and split typing leaves it untyped as it does any file
     * inference would refuse.
     */
    public void testElementFieldsCountTowardsTheCapInEveryConversion() throws Exception {
        MessageType messageType = MessageTypeParser.parseMessageType("""
            message test_schema {
              optional int64 id;
              optional group items (LIST) {
                repeated group list {
                  optional group element {
                    optional binary sku (STRING);
                    optional int64 qty;
                  }
                }
              }
            }
            """);
        byte[] data = createParquetFile(messageType, factory -> {
            Group g = factory.newGroup();
            g.add("id", 7L);
            return List.of(g);
        });
        assertWidthRefused(data, 4);

        ParquetFormatReader splits = new ParquetFormatReader(blockFactory).withSchemaMaxFields(4);
        splits.clearFooterCachesForTests();
        List<RangeAwareFormatReader.SplitRange> ranges = splits.discoverSplitRanges(createStorageObject(data));
        assertFalse(ranges.isEmpty());
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            assertNull(range.fileColumnTypes());
        }

        ParquetFormatReader wide = new ParquetFormatReader(blockFactory).withSchemaMaxFields(5);
        wide.clearFooterCachesForTests();
        for (RangeAwareFormatReader.SplitRange range : wide.discoverSplitRanges(createStorageObject(data))) {
            assertEquals(Map.of("id", DataType.LONG, "items", DataType.UNSUPPORTED), range.fileColumnTypes());
        }
    }

    public void testOneFieldLegacyListsDescribeTheirStructElement() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              optional group items (LIST) {
                repeated group array {
                  optional int64 n;
                }
              }
              optional group parts (LIST) {
                repeated group parts_tuple {
                  optional binary sku (STRING);
                }
              }
            }
            """);
        assertEquals(
            List.of(
                DatasetField.list(
                    "items",
                    true,
                    DatasetField.struct("element", true, Map.of("n", DatasetField.value("n", DataType.LONG, true)))
                ),
                DatasetField.list(
                    "parts",
                    true,
                    DatasetField.struct("element", true, Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true)))
                )
            ),
            schema
        );
    }

    public void testListOfStructsInsideStructDescribesItsElement() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              optional group s {
                optional int64 id;
                optional group items (LIST) {
                  repeated group list {
                    optional group element {
                      optional binary sku (STRING);
                    }
                  }
                }
              }
            }
            """);
        assertEquals(
            List.of(
                DatasetField.value("s.id", DataType.LONG, true),
                DatasetField.list(
                    "s.items",
                    true,
                    DatasetField.struct("element", true, Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true)))
                )
            ),
            schema
        );
    }

    /**
     * Fields below a list count depth on from their column, the element one level below it and its fields one below
     * that, against the same {@link DatasetField#MAX_DEPTH} as top-level fields: a list two
     * levels above the cap types a value at the cap and types nothing below it.
     */
    public void testElementFieldsStopAtTheStructDepthCap() throws Exception {
        Type element = Types.optionalGroup()
            .addField(Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("p"))
            .addField(Types.optionalGroup().addField(Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("q")).named("g"))
            .named("element");
        Type field = Types.optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .addField(Types.repeatedGroup().addField(element).named("list"))
            .named("items");
        int listDepth = DatasetField.MAX_DEPTH - 2;
        for (int i = 0; i < listDepth - 1; i++) {
            field = Types.optionalGroup().addField(field).named("s" + i);
        }
        byte[] data = createParquetFile(new MessageType("deep_schema", field), factory -> List.of());
        List<DatasetField> schema = new ParquetFormatReader(blockFactory).metadata(createStorageObject(data)).schema();
        assertEquals(1, schema.size());
        assertEquals(listDepth, schema.get(0).name().split("\\.").length);
        assertEquals(
            Map.of(
                "p",
                DatasetField.value("p", DataType.LONG, true),
                "g",
                DatasetField.struct("g", true, Map.of("q", DatasetField.value("q", DataType.UNSUPPORTED, true)))
            ),
            schema.get(0).element().children()
        );
    }

    /**
     * A list below a repeated group is one list per entry of that group, so a row holds several: it describes no element,
     * while the same list below a plain struct does.
     */
    public void testListOfStructsBelowARepeatedGroupDescribesNoElement() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              repeated group tp {
                optional group items (LIST) {
                  repeated group list {
                    optional group element {
                      optional int64 n;
                    }
                  }
                }
              }
              optional group s {
                repeated group r {
                  optional group t {
                    optional group items (LIST) {
                      repeated group list {
                        optional group element {
                          optional int64 n;
                        }
                      }
                    }
                  }
                }
              }
              optional group st {
                optional group items (LIST) {
                  repeated group list {
                    optional group element {
                      optional int64 n;
                    }
                  }
                }
              }
            }
            """);
        assertEquals(
            List.of(
                DatasetField.value("tp.items", DataType.UNSUPPORTED, true),
                DatasetField.value("s.r.t.items", DataType.UNSUPPORTED, true),
                DatasetField.list(
                    "st.items",
                    true,
                    DatasetField.struct("element", true, Map.of("n", DatasetField.value("n", DataType.LONG, true)))
                )
            ),
            schema
        );
    }

    /**
     * Inside an element a repeated field is a list written without the list annotation: a repeated struct is a list of
     * structs, and a repeated value is a list of values.
     */
    public void testRepeatedFieldInsideElementIsAList() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              repeated int32 tv;
              repeated group tp {
                optional double x;
              }
              optional group items (LIST) {
                repeated group list {
                  optional group element {
                    optional int64 id;
                    repeated int32 v;
                    repeated group pts {
                      optional double x;
                      optional double y;
                    }
                  }
                }
              }
            }
            """);
        assertEquals(
            List.of(
                DatasetField.value("tv", DataType.INTEGER, true),
                DatasetField.value("tp.x", DataType.DOUBLE, true),
                DatasetField.list(
                    "items",
                    true,
                    DatasetField.struct(
                        "element",
                        true,
                        Map.of(
                            "id",
                            DatasetField.value("id", DataType.LONG, true),
                            "v",
                            DatasetField.list("v", true, DatasetField.value("e", DataType.INTEGER, true)),
                            "pts",
                            DatasetField.list(
                                "pts",
                                true,
                                DatasetField.struct(
                                    "element",
                                    true,
                                    Map.of(
                                        "x",
                                        DatasetField.value("x", DataType.DOUBLE, true),
                                        "y",
                                        DatasetField.value("y", DataType.DOUBLE, true)
                                    )
                                )
                            )
                        )
                    )
                )
            ),
            schema
        );
    }

    private static DatasetField longValue(String name) {
        return DatasetField.value(name, DataType.LONG, true);
    }

    /**
     * What a query is handed for a file is what it was handed before: one column for each list and map, of type
     * unsupported, whatever is described below it.
     */
    public void testColumnsHandedToAQueryAreThoseOfAFileWithNothingDescribed() throws Exception {
        List<DatasetField> schema = schemaOfAFileWithoutRows("""
            message test_schema {
              optional group answers (LIST) {
                repeated group list {
                  optional group element {
                    optional int64 ttl;
                  }
                }
              }
              optional group grid (LIST) {
                repeated group list {
                  optional group element (LIST) {
                    repeated group list {
                      optional int64 element;
                    }
                  }
                }
              }
              optional group attrs (MAP) {
                repeated group key_value {
                  required binary key (STRING);
                  optional int64 value;
                }
              }
              required int64 id;
            }
            """);
        assertEquals(
            List.of(DatasetField.Kind.LIST, DatasetField.Kind.LIST, DatasetField.Kind.MAP, DatasetField.Kind.VALUE),
            schema.stream().map(DatasetField::kind).toList()
        );
        List<Attribute> attributes = Analyzer.datasetFieldsAsAttributes(Source.EMPTY, schema);
        assertEquals(List.of("answers", "grid", "attrs", "id"), attributes.stream().map(Attribute::name).toList());
        assertEquals(
            List.of(DataType.UNSUPPORTED, DataType.UNSUPPORTED, DataType.UNSUPPORTED, DataType.LONG),
            attributes.stream().map(Attribute::dataType).toList()
        );
        assertEquals(
            List.of(Nullability.TRUE, Nullability.TRUE, Nullability.TRUE, Nullability.FALSE),
            attributes.stream().map(Attribute::nullable).toList()
        );
    }

    /** Each way Parquet writes a list of structs is the same list: its element is the struct. */
    public void testEveryWayAListOfStructsIsWritten() throws Exception {
        DatasetField expected = DatasetField.list(
            "l",
            true,
            DatasetField.struct("e", true, Map.of("a", longValue("a"), "b", longValue("b")))
        );
        for (String list : List.of(
            "optional group l (LIST) { repeated group list { optional group element { optional int64 a; optional int64 b; } } }",
            "optional group l (LIST) { repeated group list { required group element { optional int64 a; optional int64 b; } } }",
            // The older two-level forms, where the repeated group is itself the element.
            "optional group l (LIST) { repeated group element { optional int64 a; optional int64 b; } }",
            "optional group l (LIST) { repeated group array { optional int64 a; optional int64 b; } }",
            "optional group l (LIST) { repeated group l_tuple { optional int64 a; optional int64 b; } }"
        )) {
            assertEquals(list, List.of(expected), schemaOf("message test_schema { " + list + " }"));
        }
        // A list not written as one: two fields under it, or a child that does not repeat. Nothing is said of it.
        for (String list : List.of(
            "optional group l (LIST) { repeated group list { optional int64 a; } optional int64 extra; }",
            "optional group l (LIST) { optional group list { optional int64 a; } }"
        )) {
            assertEquals(
                list,
                List.of(DatasetField.value("l", DataType.UNSUPPORTED, true)),
                schemaOf("message test_schema { " + list + " }")
            );
        }
    }

    /** A map has its key and its value, taken in that order whatever they are named, and the value may be anything. */
    public void testEveryWayAMapIsWritten() throws Exception {
        DatasetField key = DatasetField.value("k", DataType.KEYWORD, true);
        for (String entry : List.of(
            "repeated group key_value { required binary key (STRING); optional int64 value; }",
            "repeated group map (MAP_KEY_VALUE) { required binary key (STRING); optional int64 value; }",
            "repeated group key_value { required binary first (STRING); optional int64 second; }"
        )) {
            assertEquals(
                entry,
                List.of(DatasetField.map("m", true, key, longValue("v"))),
                schemaOf("message test_schema { optional group m (MAP) { " + entry + " } }")
            );
        }
        assertEquals(List.of(DatasetField.map("m", true, key, DatasetField.list("v", true, longValue("e")))), schemaOf("""
            message test_schema {
              optional group m (MAP) {
                repeated group key_value {
                  required binary key (STRING);
                  optional group value (LIST) { repeated group list { optional int64 element; } }
                }
              }
            }
            """));
        // Not exactly one key and one value: no value, a third field, a repeated value, two entries, or an entry that does not repeat.
        for (String entry : List.of(
            "repeated group key_value { required binary key (STRING); }",
            "repeated group key_value { required binary key (STRING); repeated int64 value; }",
            "repeated group key_value { required binary key (STRING); optional int64 value; } optional int64 extra;",
            "repeated group key_value { required binary key (STRING); optional int64 value; optional int64 extra; }",
            "optional group key_value { required binary key (STRING); optional int64 value; }"
        )) {
            assertEquals(
                entry,
                List.of(DatasetField.value("m", DataType.UNSUPPORTED, true)),
                schemaOf("message test_schema { optional group m (MAP) { " + entry + " } }")
            );
        }
    }

    /**
     * A group that only carries the older key-and-value annotation is the struct it has always been: at the top of a
     * file its fields are columns, as before.
     */
    public void testGroupAnnotatedOnlyAsKeyAndValueIsAStruct() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              optional group mm (MAP_KEY_VALUE) {
                repeated group map {
                  required binary key (STRING);
                  optional int64 value;
                }
              }
            }
            """);
        assertEquals(List.of("mm.map.key", "mm.map.value"), schema.stream().map(DatasetField::name).toList());
    }

    /**
     * Fields are held by name, so a struct with two fields of one name cannot say which is which: nothing is said of it,
     * and the field beside it is still described.
     */
    public void testStructWithTwoFieldsOfOneNameIsNotDescribed() throws Exception {
        List<DatasetField> schema = schemaOfAFileWithoutRows("""
            message test_schema {
              optional group l (LIST) {
                repeated group list {
                  optional group element {
                    optional group twice {
                      optional int64 x;
                      optional int64 x;
                    }
                    optional int64 once;
                  }
                }
              }
            }
            """);
        assertEquals(
            Map.of("twice", DatasetField.value("twice", DataType.UNSUPPORTED, true), "once", longValue("once")),
            schema.get(0).element().children()
        );
    }

    /** A field of a struct may be named as a list's element is; it is an ordinary field. */
    public void testStructFieldNamedAsAListsElementIsAnOrdinaryField() throws Exception {
        String elementName = DatasetField.list("l", true, longValue("x")).element().name();
        List<DatasetField> schema = schemaOf(
            "message test_schema { optional group l (LIST) { repeated group list { optional group element { optional int64 "
                + elementName
                + "; optional int64 x; } } } }"
        );
        DatasetField struct = schema.get(0).element();
        assertEquals(DatasetField.Kind.STRUCT, struct.kind());
        assertEquals(Map.of(elementName, longValue(elementName), "x", longValue("x")), struct.children());
    }

    /**
     * A row holds several of anything that sits below a repeated struct, and that struct is flattened into the column's
     * name, so nothing in the schema would say so: a list or a map there is a column nothing is said of.
     */
    public void testListOrMapBelowARepeatedStructIsNotDescribed() throws Exception {
        List<DatasetField> schema = schemaOf("""
            message test_schema {
              repeated group r {
                optional group l (LIST) { repeated group list { optional group element { optional int64 a; } } }
                optional group m (MAP) { repeated group key_value { required binary key (STRING); optional int64 value; } }
                optional int64 v;
              }
            }
            """);
        assertEquals(
            List.of(
                DatasetField.value("r.l", DataType.UNSUPPORTED, true),
                DatasetField.value("r.m", DataType.UNSUPPORTED, true),
                longValue("r.v")
            ),
            schema
        );
    }

    /** A repeated field at the depth limit is a list whose element is past it, as an annotated list there is. */
    public void testRepeatedFieldAtAndPastTheDepthLimit() throws Exception {
        for (int leafDepth : new int[] { DatasetField.MAX_DEPTH, DatasetField.MAX_DEPTH + 1 }) {
            // The list column at depth 1, its element at 2, its fields at 3: structs from there down to the repeated field.
            Type field = Types.repeated(PrimitiveType.PrimitiveTypeName.INT64).named("leaf");
            for (int i = 0; i < leafDepth - 3; i++) {
                field = Types.optionalGroup().addField(field).named("s" + i);
            }
            Type column = Types.optionalGroup()
                .as(LogicalTypeAnnotation.listType())
                .addField(Types.repeatedGroup().addField(Types.optionalGroup().addField(field).named("element")).named("list"))
                .named("l");
            byte[] data = createParquetFile(new MessageType("deep_schema", column), factory -> List.of());
            DatasetField leaf = new ParquetFormatReader(blockFactory).metadata(createStorageObject(data)).schema().get(0);
            for (int depth = 1; depth < leafDepth; depth++) {
                leaf = leaf.children().values().iterator().next();
            }
            assertEquals("leaf", leaf.name());
            if (leafDepth == DatasetField.MAX_DEPTH) {
                assertEquals(DatasetField.list("leaf", true, DatasetField.value("leaf", DataType.UNSUPPORTED, true)), leaf);
            } else {
                assertEquals(DatasetField.value("leaf", DataType.UNSUPPORTED, true), leaf);
            }
        }
    }

    /** A column is described down to the depth limit: a value at the limit has its type, and one level further has none. */
    public void testFieldsAreDescribedDownToTheDepthLimit() throws Exception {
        for (int below : new int[] { DatasetField.MAX_DEPTH, DatasetField.MAX_DEPTH + 1 }) {
            // A list column at depth 1, its element at 2, its fields at 3: structs from there down to a value at [below].
            Type field = Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("leaf");
            for (int i = 0; i < below - 3; i++) {
                field = Types.optionalGroup().addField(field).named("s" + i);
            }
            Type column = Types.optionalGroup()
                .as(LogicalTypeAnnotation.listType())
                .addField(Types.repeatedGroup().addField(Types.optionalGroup().addField(field).named("element")).named("list"))
                .named("l");
            byte[] data = createParquetFile(new MessageType("deep_schema", column), factory -> List.of());
            DatasetField described = new ParquetFormatReader(blockFactory).metadata(createStorageObject(data)).schema().get(0);
            int depth = 1;
            DatasetField deepest = described;
            while (deepest.children().isEmpty() == false) {
                deepest = deepest.children().values().iterator().next();
                depth++;
            }
            assertEquals(below, depth);
            assertEquals("leaf", deepest.name());
            assertEquals(below == DatasetField.MAX_DEPTH ? DataType.LONG : DataType.UNSUPPORTED, deepest.dataType());
        }
    }

    private List<DatasetField> schemaOfAFileWithoutRows(String messageType) throws IOException {
        byte[] data = createParquetFile(MessageTypeParser.parseMessageType(messageType), factory -> List.of());
        return new ParquetFormatReader(blockFactory).metadata(createStorageObject(data)).schema();
    }

    private List<DatasetField> schemaOf(String messageType) throws IOException {
        byte[] data = createParquetFile(MessageTypeParser.parseMessageType(messageType), factory -> List.of(factory.newGroup()));
        return new ParquetFormatReader(blockFactory).metadata(createStorageObject(data)).schema();
    }

    public void testReadListOfIntegersColumn() throws Exception {
        Type listType = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("numbers");
        MessageType schema = new MessageType("test_schema", listType);

        byte[] parquetData = createParquetFile(schema, factory -> {
            // Row 0: [1, 2, 3]
            Group g1 = factory.newGroup();
            Group list1 = g1.addGroup("numbers");
            list1.addGroup("list").append("element", 1);
            list1.addGroup("list").append("element", 2);
            list1.addGroup("list").append("element", 3);

            // Row 1: [10]
            Group g2 = factory.newGroup();
            Group list2 = g2.addGroup("numbers");
            list2.addGroup("list").append("element", 10);

            return List.of(g1, g2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.INTEGER, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(2, page.getPositionCount());

            IntBlock block = (IntBlock) page.getBlock(0);
            // Row 0: [1, 2, 3]
            assertEquals(3, block.getValueCount(0));
            int start0 = block.getFirstValueIndex(0);
            assertEquals(1, block.getInt(start0));
            assertEquals(2, block.getInt(start0 + 1));
            assertEquals(3, block.getInt(start0 + 2));

            // Row 1: [10]
            assertEquals(1, block.getValueCount(1));
            assertEquals(10, block.getInt(block.getFirstValueIndex(1)));
        }
    }

    public void testReadListOfStringsColumn() throws Exception {
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tags");
        MessageType schema = new MessageType("test_schema", listType);

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            Group list1 = g1.addGroup("tags");
            list1.addGroup("list").append("element", "red");
            list1.addGroup("list").append("element", "blue");

            Group g2 = factory.newGroup();
            Group list2 = g2.addGroup("tags");
            list2.addGroup("list").append("element", "green");

            return List.of(g1, g2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.KEYWORD, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(2, page.getPositionCount());

            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            // Row 0: ["red", "blue"]
            assertEquals(2, block.getValueCount(0));
            int start0 = block.getFirstValueIndex(0);
            assertEquals(new BytesRef("red"), block.getBytesRef(start0, new BytesRef()));
            assertEquals(new BytesRef("blue"), block.getBytesRef(start0 + 1, new BytesRef()));

            // Row 1: ["green"]
            assertEquals(1, block.getValueCount(1));
            assertEquals(new BytesRef("green"), block.getBytesRef(block.getFirstValueIndex(1), new BytesRef()));
        }
    }

    public void testReadListWithNullList() throws Exception {
        Type listType = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT64).named("values");
        MessageType schema = new MessageType("test_schema", listType);

        byte[] parquetData = createParquetFile(schema, factory -> {
            // Row 0: [100, 200]
            Group g1 = factory.newGroup();
            Group list1 = g1.addGroup("values");
            list1.addGroup("list").append("element", 100L);
            list1.addGroup("list").append("element", 200L);

            // Row 1: null (no addGroup call)
            Group g2 = factory.newGroup();

            // Row 2: [300]
            Group g3 = factory.newGroup();
            Group list3 = g3.addGroup("values");
            list3.addGroup("list").append("element", 300L);

            return List.of(g1, g2, g3);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(3, page.getPositionCount());

            LongBlock block = (LongBlock) page.getBlock(0);
            // Row 0: [100, 200]
            assertFalse(block.isNull(0));
            assertEquals(2, block.getValueCount(0));
            int start0 = block.getFirstValueIndex(0);
            assertEquals(100L, block.getLong(start0));
            assertEquals(200L, block.getLong(start0 + 1));

            // Row 1: null
            assertTrue(block.isNull(1));

            // Row 2: [300]
            assertFalse(block.isNull(2));
            assertEquals(1, block.getValueCount(2));
            assertEquals(300L, block.getLong(block.getFirstValueIndex(2)));
        }
    }

    public void testReadListOfUnsignedLongColumn() throws Exception {
        assertReadListOfUnsignedLongColumn(new ParquetFormatReader(blockFactory, false)); // baseline reader
    }

    public void testReadListOfUnsignedLongColumnOptimizedReader() throws Exception {
        assertReadListOfUnsignedLongColumn(new ParquetFormatReader(blockFactory, true)); // optimized reader
    }

    /**
     * A LIST of unsigned_long (Parquet INT64 with {@code intType(64, false)}) must sign-flip-encode each element
     * ({@code value ^ 2^63}), just like the scalar path, so the always-decoding output edge produces the true unsigned
     * value. Before the encode was added, list columns fell into the unsupported branch and read back as all-null.
     * Both reader paths route list columns through the same shared decoder, so both are exercised here.
     */
    private void assertReadListOfUnsignedLongColumn(ParquetFormatReader reader) throws Exception {
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.intType(64, false)) // unsigned, bit-width 64
            .named("values");
        MessageType schema = new MessageType("test_schema", listType);

        long maxUnsigned = 0xFFFFFFFFFFFFFFFFL; // 2^64-1
        // 2^63 + 100: as an unsigned value this is > Long.MAX_VALUE, so it encodes (^ 2^63) to a non-negative long --
        // the opposite side of the sign boundary from 0 and 100, which encode to negative longs.
        long aboveSignedMaxUnsigned = 0x8000000000000064L;
        byte[] parquetData = createParquetFile(schema, factory -> {
            // Row 0: [0, 2^63+100, 2^64-1] -- spans both sides of the encoding's sign boundary
            Group g1 = factory.newGroup();
            Group list1 = g1.addGroup("values");
            list1.addGroup("list").append("element", 0L);
            list1.addGroup("list").append("element", aboveSignedMaxUnsigned);
            list1.addGroup("list").append("element", maxUnsigned);

            // Row 1: null list (no addGroup call)
            Group g2 = factory.newGroup();

            // Row 2: [100, null element, 200]
            Group g3 = factory.newGroup();
            Group list3 = g3.addGroup("values");
            list3.addGroup("list").append("element", 100L);
            list3.addGroup("list"); // element absent -> null within the list
            list3.addGroup("list").append("element", 200L);

            // Row 3: [] (empty, non-null list)
            Group g4 = factory.newGroup();
            g4.addGroup("values");

            return List.of(g1, g2, g3, g4);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.UNSIGNED_LONG, metadata.schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(4, page.getPositionCount());

            LongBlock block = (LongBlock) page.getBlock(0);
            // Row 0: [0, 2^63+100, 2^64-1] sign-flip-encoded
            assertFalse(block.isNull(0));
            assertEquals(3, block.getValueCount(0));
            int start0 = block.getFirstValueIndex(0);
            assertEquals(0L ^ Long.MIN_VALUE, block.getLong(start0));
            assertEquals(aboveSignedMaxUnsigned ^ Long.MIN_VALUE, block.getLong(start0 + 1));
            assertEquals(maxUnsigned ^ Long.MIN_VALUE, block.getLong(start0 + 2));

            // Row 1: null list
            assertTrue(block.isNull(1));

            // Row 2: [100, 200] encoded; the null element is dropped (multivalue blocks do not hold null slots within a list)
            assertFalse(block.isNull(2));
            assertEquals(2, block.getValueCount(2));
            int start2 = block.getFirstValueIndex(2);
            assertEquals(100L ^ Long.MIN_VALUE, block.getLong(start2));
            assertEquals(200L ^ Long.MIN_VALUE, block.getLong(start2 + 1));

            // Row 3: [] empty list -> read back as null (the shared list decoder maps an empty list to a null position;
            // ESQL multivalue blocks have no distinct empty-list representation). This is pre-existing list behavior,
            // independent of the unsigned encoding, asserted here to document it for the unsigned_long path.
            assertTrue(block.isNull(3));
        }
        // Row 2's dropped element is announced. Asserted here rather than left to the class's warning-stashing
        // @After so the notice is visible behaviour of this arm, not an invisible side effect.
        assertThat(drainWarnings(), contains(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, droppedElementsNotice("values")));
    }

    public void testReadListOfDateNanosColumn() throws Exception {
        assertReadListOfDateNanosColumn(new ParquetFormatReader(blockFactory, false)); // baseline reader
    }

    public void testReadListOfDateNanosColumnOptimizedReader() throws Exception {
        assertReadListOfDateNanosColumn(new ParquetFormatReader(blockFactory, true)); // optimized reader
    }

    /**
     * A LIST of timestamp[us] resolves to a DATE_NANOS multivalue column: each element is scaled to epoch-nanos with
     * full precision, null lists stay null, null elements within a list are dropped, and values outside the nanos
     * range are dropped with a relayed warning. Both reader paths route list columns through the same shared decoder.
     */
    private void assertReadListOfDateNanosColumn(ParquetFormatReader reader) throws Exception {
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("values");
        MessageType schema = new MessageType("test_schema", listType);

        long micros1 = 946728000000L * 1_000 + 111; // sub-millisecond fraction .000111 ms
        long micros2 = 946728000000L * 1_000 + 222;
        long micros3 = 946728000000L * 1_000 + 333;
        long outOfRangeMicros = 20_000_000_000_000_000L;
        byte[] parquetData = createParquetFile(schema, factory -> {
            // Row 0: [micros1, out-of-range, micros2]
            Group g1 = factory.newGroup();
            Group list1 = g1.addGroup("values");
            list1.addGroup("list").append("element", micros1);
            list1.addGroup("list").append("element", outOfRangeMicros);
            list1.addGroup("list").append("element", micros2);

            // Row 1: null list
            Group g2 = factory.newGroup();

            // Row 2: [micros3, null element]
            Group g3 = factory.newGroup();
            Group list3 = g3.addGroup("values");
            list3.addGroup("list").append("element", micros3);
            list3.addGroup("list"); // element absent -> null within the list

            return List.of(g1, g2, g3);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DATE_NANOS, metadata.schema().get(0).dataType());

        List<String> warnings = new ArrayList<>();
        try (
            CloseableIterator<Page> iterator = reader.read(
                storageObject,
                FormatReadContext.builder().batchSize(10).informationalWarningSink(warnings::add).build()
            )
        ) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            try {
                assertEquals(3, page.getPositionCount());

                LongBlock block = (LongBlock) page.getBlock(0);
                // Row 0: the in-range values are scaled to nanos; the out-of-range value is dropped.
                assertFalse(block.isNull(0));
                assertEquals(2, block.getValueCount(0));
                int start0 = block.getFirstValueIndex(0);
                assertEquals(micros1 * 1_000, block.getLong(start0));
                assertEquals(micros2 * 1_000, block.getLong(start0 + 1));

                // Row 1: null list
                assertTrue(block.isNull(1));

                // Row 2: [micros3]; the null element is dropped
                assertFalse(block.isNull(2));
                assertEquals(1, block.getValueCount(2));
                assertEquals(micros3 * 1_000, block.getLong(block.getFirstValueIndex(2)));
            } finally {
                page.releaseBlocks();
            }
        }
        assertThat(warnings, hasItem(timestampOutOfRangeWarning("values.list.element")));
        assertThat(warnings, hasItem(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY));
        assertThat(warnings, hasItem(droppedElementsNotice("values")));
        assertThat("both notices must use the supplied relay", drainWarnings(), empty());
    }

    // --- LIST-under-STRUCT tests ---
    //
    // A list leaf reached through a struct (struct<list<...>>, the shape of e.g. SQuAD's `answers`)
    // used to bind to no column descriptor and silently read as all-null: the flattener names the
    // leaf at its parent dotted path (answers.text) while the descriptor's raw path carries the
    // synthetic LIST wrapper (answers.text.list.element). These tests assert the leaves now
    // round-trip their multivalues on both the optimized and baseline read paths.

    /** Builds a {@code struct<list<string> text, list<int> answer_start>} schema with a top-level id. */
    private static MessageType squadAnswersSchema() {
        return new MessageType(
            "test_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.optionalGroup()
                .addField(
                    Types.optionalList()
                        .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
                        .as(LogicalTypeAnnotation.stringType())
                        .named("text")
                )
                .addField(Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("answer_start"))
                .named("answers")
        );
    }

    public void testReadStructOfListRoundTripsBothPaths() throws Exception {
        MessageType schema = squadAnswersSchema();
        byte[] parquetData = createParquetFile(schema, factory -> {
            // Row 0: single-element lists (the canonical SQuAD row shape)
            Group g0 = factory.newGroup();
            g0.add("id", 1L);
            Group ans0 = g0.addGroup("answers");
            ans0.addGroup("text").addGroup("list").append("element", "Saint Bernadette Soubirous");
            ans0.addGroup("answer_start").addGroup("list").append("element", 515);

            // Row 1: multi-element lists
            Group g1 = factory.newGroup();
            g1.add("id", 2L);
            Group ans1 = g1.addGroup("answers");
            Group text1 = ans1.addGroup("text");
            text1.addGroup("list").append("element", "alpha");
            text1.addGroup("list").append("element", "beta");
            Group starts1 = ans1.addGroup("answer_start");
            starts1.addGroup("list").append("element", 10);
            starts1.addGroup("list").append("element", 20);

            // Row 2: struct present but lists absent -> null leaves
            Group g2 = factory.newGroup();
            g2.add("id", 3L);
            g2.addGroup("answers");

            return List.of(g0, g1, g2);
        });

        // Default reader wraps memory storage in a ParquetStorageObjectAdapter and drives the
        // optimized iterator; withBaselinePath() forces the row-at-a-time baseline iterator.
        for (ParquetFormatReader reader : List.of(
            new ParquetFormatReader(blockFactory),
            new ParquetFormatReader(blockFactory).withBaselinePath()
        )) {
            StorageObject storageObject = createStorageObject(parquetData);
            try (CloseableIterator<Page> iterator = reader.read(storageObject, List.of("id", "answers.text", "answers.answer_start"), 10)) {
                assertTrue(iterator.hasNext());
                Page page = iterator.next();
                assertEquals(3, page.getPositionCount());

                BytesRefBlock text = (BytesRefBlock) page.getBlock(1);
                IntBlock starts = (IntBlock) page.getBlock(2);

                // Row 0
                assertEquals(1, text.getValueCount(0));
                assertEquals(new BytesRef("Saint Bernadette Soubirous"), text.getBytesRef(text.getFirstValueIndex(0), new BytesRef()));
                assertEquals(1, starts.getValueCount(0));
                assertEquals(515, starts.getInt(starts.getFirstValueIndex(0)));

                // Row 1 (multivalue)
                assertEquals(2, text.getValueCount(1));
                int t1 = text.getFirstValueIndex(1);
                assertEquals(new BytesRef("alpha"), text.getBytesRef(t1, new BytesRef()));
                assertEquals(new BytesRef("beta"), text.getBytesRef(t1 + 1, new BytesRef()));
                assertEquals(2, starts.getValueCount(1));
                int s1 = starts.getFirstValueIndex(1);
                assertEquals(10, starts.getInt(s1));
                assertEquals(20, starts.getInt(s1 + 1));

                // Row 2 (absent lists -> null, not spurious data)
                assertTrue(text.isNull(2));
                assertTrue(starts.isNull(2));

                page.releaseBlocks();
            }
        }
    }

    /** COUNT-style guard: the non-null count of the struct-nested leaf must equal the populated rows. */
    public void testStructOfListCountMatchesNonNull() throws Exception {
        MessageType schema = squadAnswersSchema();
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g0 = factory.newGroup();
            g0.add("id", 1L);
            g0.addGroup("answers").addGroup("text").addGroup("list").append("element", "x");

            // Row 1: entirely absent struct -> null leaf
            Group g1 = factory.newGroup();
            g1.add("id", 2L);

            return List.of(g0, g1);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        try (CloseableIterator<Page> iterator = reader.read(storageObject, List.of("answers.text"), 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            BytesRefBlock text = (BytesRefBlock) page.getBlock(0);
            int nonNull = 0;
            for (int i = 0; i < page.getPositionCount(); i++) {
                if (text.isNull(i) == false) {
                    nonNull++;
                }
            }
            assertEquals("struct-nested list leaf must not read as all-null", 1, nonNull);
            page.releaseBlocks();
        }
    }

    public void testLogicalLeafNameStopsAtEnclosingList() {
        MessageType schema = new MessageType(
            "test_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            // top-level list<int> (control)
            Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("vals"),
            // struct<primitive> (control)
            Types.optionalGroup().optional(PrimitiveType.PrimitiveTypeName.INT32).named("age").named("person"),
            // struct<list<string>> (the fixed case)
            Types.optionalGroup()
                .addField(
                    Types.optionalList()
                        .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
                        .as(LogicalTypeAnnotation.stringType())
                        .named("text")
                )
                .named("answers")
        );
        Set<String> logicalNames = new HashSet<>();
        for (var desc : schema.getColumns()) {
            logicalNames.add(ParquetFormatReader.logicalLeafName(schema, desc.getPath()));
        }
        assertTrue(logicalNames.contains("id"));
        assertTrue(logicalNames.contains("vals"));
        assertTrue(logicalNames.contains("person.age"));
        assertTrue("struct-nested list must resolve to its parent dotted name", logicalNames.contains("answers.text"));
        // The synthetic LIST wrapper must never leak into a logical leaf name.
        for (String name : logicalNames) {
            assertFalse(name, name.contains(".list.") || name.endsWith(".element"));
        }
    }

    public void testResolveColumnInfoBindsStructNestedList() {
        MessageType schema = squadAnswersSchema();
        ColumnInfo info = ParquetFormatReader.resolveColumnInfo(schema, "answers.text");
        assertNotNull("struct-nested list leaf must resolve to a ColumnInfo", info);
        assertEquals(DataType.KEYWORD, info.esqlType());
        assertTrue("list leaf must carry a repetition level", info.maxRepLevel() > 0);
    }

    public void testBuildColumnInfosBindsStructNestedList() {
        MessageType schema = squadAnswersSchema();
        List<DatasetField> attributes = List.of(
            datasetColumn("answers.text", DataType.KEYWORD, true),
            datasetColumn("answers.answer_start", DataType.INTEGER, true)
        );
        ColumnInfo[] infos = ParquetFormatReader.buildColumnInfos(schema, attributes);
        assertNotNull("answers.text must bind to a descriptor", infos[0]);
        assertTrue(infos[0].maxRepLevel() > 0);
        assertNotNull("answers.answer_start must bind to a descriptor", infos[1]);
        assertTrue(infos[1].maxRepLevel() > 0);
    }

    /**
     * Directly verifies the raw Parquet leaf statistics of a struct-nested list column to justify
     * the two different aggregate-pushdown decisions:
     * <ul>
     *   <li><b>COUNT is a correctness issue.</b> The leaf's {@code numNulls} counts per-row null
     *       lists, and {@code rowCount} counts rows — neither is the number of values. So the
     *       stats formula {@code rowCount - numNulls} does not equal the true multivalue count, and
     *       COUNT must fall back to the read path.</li>
     *   <li><b>MIN/MAX are a missed optimization, not a correctness issue.</b> The leaf's min/max
     *       are computed over every element in the column, which is exactly ES|QL
     *       {@code MIN}/{@code MAX} over a multivalue field, so they can safely be pushed down.</li>
     * </ul>
     */
    public void testListLeafStatisticsSemantics() throws Exception {
        MessageType schema = squadAnswersSchema();
        byte[] parquetData = createParquetFile(schema, factory -> {
            // answer_start elements across rows: [515], [10,20], (null list) -> 3 values total
            Group g0 = factory.newGroup();
            g0.add("id", 1L);
            g0.addGroup("answers").addGroup("answer_start").addGroup("list").append("element", 515);

            Group g1 = factory.newGroup();
            g1.add("id", 2L);
            Group starts1 = g1.addGroup("answers").addGroup("answer_start");
            starts1.addGroup("list").append("element", 10);
            starts1.addGroup("list").append("element", 20);

            Group g2 = factory.newGroup();
            g2.add("id", 3L);
            g2.addGroup("answers");

            return List.of(g0, g1, g2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        // Open with a config-free ParquetReadOptions (as the reader does) to avoid pulling in the
        // Hadoop XML Configuration stack, which is not on the unit-test classpath.
        org.apache.parquet.ParquetReadOptions options = org.apache.parquet.ParquetReadOptions.builder(new PlainParquetConfiguration())
            .build();
        try (
            org.apache.parquet.hadoop.ParquetFileReader reader = org.apache.parquet.hadoop.ParquetFileReader.open(
                new ParquetStorageObjectAdapter(storageObject, footerByteCache, blockFactory.breaker()),
                options
            )
        ) {
            org.apache.parquet.hadoop.metadata.BlockMetaData rowGroup = reader.getRowGroups().get(0);
            org.apache.parquet.hadoop.metadata.ColumnChunkMetaData leaf = null;
            for (org.apache.parquet.hadoop.metadata.ColumnChunkMetaData col : rowGroup.getColumns()) {
                if (col.getPath().toDotString().startsWith("answers.answer_start")) {
                    leaf = col;
                }
            }
            assertNotNull("answer_start leaf chunk must exist", leaf);
            org.apache.parquet.column.statistics.Statistics<?> stats = leaf.getStatistics();

            // MIN/MAX span all elements (10..515) -> equal to ES|QL MIN/MAX over the multivalue.
            assertEquals(10L, ((Number) stats.genericGetMin()).longValue());
            assertEquals(515L, ((Number) stats.genericGetMax()).longValue());

            // COUNT correctness: 3 values were written, but rowCount - numNulls does not equal 3,
            // so a stats-based count would be wrong and must fall back to reading.
            long trueValueCount = 3;
            long statsBasedCount = rowGroup.getRowCount() - stats.getNumNulls();
            assertNotEquals("rowCount - numNulls must not accidentally equal the multivalue count", trueValueCount, statsBasedCount);
        }
    }

    // --- UUID formatting unit test ---

    public void testFormatUuid() {
        UUID uuid = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
        byte[] bytes = toUuidBytes(uuid);
        String formatted = ParquetColumnDecoding.formatUuid(bytes);
        assertEquals("550e8400-e29b-41d4-a716-446655440000", formatted);
    }

    public void testMetadataReturnsCorrectSourceType() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group = factory.newGroup();
            group.add("id", 1L);
            return List.of(group);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals("parquet", metadata.sourceType());
    }

    public void testStatisticsSurviveEmbedding() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("age")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("score")
            .named("stats_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Group g = factory.newGroup();
                g.add("age", 20 + (i % 60));
                g.add("score", (long) (i * 10));
                groups.add(g);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertTrue("statistics() should be present", metadata.statistics().isPresent());

        var stats = metadata.statistics().get();
        assertTrue("Row count should be present", stats.rowCount().isPresent());
        assertEquals(100L, stats.rowCount().getAsLong());
        assertEquals("default write is one row group", 1L, stats.readableUnitCount().orElse(-1));

        var enriched = org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer.embedStatistics(
            metadata.sourceMetadata(),
            stats
        );

        assertEquals(100L, enriched.get("_stats.row_count"));
        assertEquals(0L, enriched.get("_stats.columns.age.null_count"));
        assertEquals(100L, enriched.get("_stats.columns.age.value_count"));
        assertEquals(20, enriched.get("_stats.columns.age.min"));
        assertEquals(79, enriched.get("_stats.columns.age.max"));
        assertEquals(0L, enriched.get("_stats.columns.score.null_count"));
        assertEquals(100L, enriched.get("_stats.columns.score.value_count"));
        assertNotNull("Score min should be present", enriched.get("_stats.columns.score.min"));
        assertNotNull("Score max should be present", enriched.get("_stats.columns.score.max"));
    }

    public void testStatisticsForStringColumnsAreJdkTypes() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("city")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("pop")
            .named("string_stats_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (String name : List.of("alpha", "bravo", "charlie", "delta")) {
                Group g = factory.newGroup();
                g.add("city", name);
                g.add("pop", 1000);
                groups.add(g);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(storageObject);

        var stats = metadata.statistics().orElseThrow();
        var enriched = org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer.embedStatistics(
            metadata.sourceMetadata(),
            stats
        );

        Object minCity = enriched.get("_stats.columns.city.min");
        Object maxCity = enriched.get("_stats.columns.city.max");
        assertNotNull("city min should be present", minCity);
        assertNotNull("city max should be present", maxCity);
        assertThat("min must be a JDK String, not Parquet Binary", minCity, instanceOf(String.class));
        assertThat("max must be a JDK String, not Parquet Binary", maxCity, instanceOf(String.class));
        assertEquals("alpha", minCity);
        assertEquals("delta", maxCity);

        // Also verify per-split stats if we can force multi-row-group
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            for (Map.Entry<String, Object> entry : range.statistics().entrySet()) {
                assertFalse("Split stat value must not be a Parquet Binary: " + entry.getKey(), entry.getValue() instanceof Binary);
            }
        }
    }

    public void testDiscoverSplitRangesMultipleRowGroups() throws Exception {
        byte[] parquetData = createWideMultiRowGroupFile(500);

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Expected multiple ranges for multi-row-group file, got " + ranges.size(), ranges.size() > 1);

        for (RangeAwareFormatReader.SplitRange range : ranges) {
            assertTrue("Range offset must be non-negative", range.offset() >= 0);
            assertTrue("Range length must be positive", range.length() > 0);
            assertNotNull("Per-row-group statistics should be present", range.statistics());
            assertTrue("Statistics should contain row count", range.statistics().containsKey("_stats.row_count"));
        }
    }

    public void testDiscoverSplitRangesSingleRowGroup() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group group = factory.newGroup();
            group.add("id", 1L);
            return List.of(group);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertEquals("Single row group file should return one range with stats", 1, ranges.size());
        RangeAwareFormatReader.SplitRange range = ranges.getFirst();
        assertTrue("Range offset must be non-negative", range.offset() >= 0);
        assertTrue("Range length must be positive", range.length() > 0);
        assertNotNull("Statistics should be present", range.statistics());
        assertEquals("Row count should be 1", 1L, range.statistics().get("_stats.row_count"));
    }

    public void testDiscoverSplitRangesEmptyFile() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> List.of());

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Empty file (no row groups) should return empty ranges", ranges.isEmpty());
    }

    public void testDiscoverSplitRangesSingleRowGroupStatsContainColumnInfo() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("age")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("age", 20 + (i % 50));
                rows.add(g);
            }
            return rows;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertEquals(1, ranges.size());
        Map<String, Object> stats = ranges.getFirst().statistics();
        assertEquals(100L, stats.get("_stats.row_count"));
        assertNotNull("Column null count should be present", stats.get("_stats.columns.id.null_count"));
        assertEquals(0L, stats.get("_stats.columns.id.null_count"));
        assertEquals("required scalar value_count equals rowCount", 100L, stats.get("_stats.columns.id.value_count"));
        assertNotNull("Column min should be present", stats.get("_stats.columns.id.min"));
        assertEquals(0L, stats.get("_stats.columns.id.min"));
        assertNotNull("Column max should be present", stats.get("_stats.columns.id.max"));
        assertEquals(99L, stats.get("_stats.columns.id.max"));
        assertEquals(0L, stats.get("_stats.columns.age.null_count"));
        assertEquals(100L, stats.get("_stats.columns.age.value_count"));
        assertEquals(20, stats.get("_stats.columns.age.min"));
        assertEquals(69, stats.get("_stats.columns.age.max"));

        SourceMetadata metadata = reader.metadata(storageObject);
        var colStats = metadata.statistics().get().columnStatistics().orElseThrow();
        assertEquals(OptionalLong.of(100L), colStats.get("id").valueCount());
        assertEquals(OptionalLong.of(100L), colStats.get("age").valueCount());
    }

    public void testInvalidParquetOpenGarbageIncludesUriInMessage() throws Exception {
        byte[] garbage = new byte[64];
        Arrays.fill(garbage, (byte) 0x5a);
        StorageObject storageObject = createStorageObject(garbage, "s3://bucket/path/file.parquet");
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        IllegalArgumentException ex = expectThrows(IllegalArgumentException.class, () -> reader.metadata(storageObject));
        assertThat(
            ex.getMessage(),
            startsWith("Could not read the Parquet file: file.parquet is not a Parquet file. Expected magic number at tail, but found [")
        );
        assertThat(ex.getMessage(), not(containsString("Could not read the Parquet file: Could not read")));
    }

    public void testInvalidParquetOpenEmptyFile() throws Exception {
        StorageObject storageObject = createStorageObject(new byte[0], "memory://empty.parquet");
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        IllegalArgumentException ex = expectThrows(IllegalArgumentException.class, () -> reader.metadata(storageObject));
        assertEquals("Could not read the Parquet file:  is not a Parquet file (length is too low: 0)", ex.getMessage());
    }

    public void testInvalidParquetOpenTruncated() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        byte[] full = createParquetFile(schema, factory -> {
            Group group = factory.newGroup();
            group.add("id", 1L);
            return List.of(group);
        });
        byte[] truncated = Arrays.copyOf(full, Math.max(1, full.length / 8));
        StorageObject storageObject = createStorageObject(truncated, "https://host/obj.parquet");
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        IllegalArgumentException ex = expectThrows(IllegalArgumentException.class, () -> reader.metadata(storageObject));
        // The object name (filename) is interpolated by parquet-mr into the error; the full storage
        // path is intentionally absent — only the object name is ever shown.
        assertThat(ex.getMessage(), startsWith("Could not read the Parquet file: "));
        assertThat(ex.getMessage(), containsString("obj.parquet"));
        assertThat(ex.getMessage(), not(containsString("https://host")));
        assertThat(ex.getMessage(), not(containsString("Could not read the Parquet file: Could not read")));
    }

    public void testCorruptDataPageIsClient400() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                groups.add(g);
            }
            return groups;
        });

        // Overwrite every byte in the data area (between PAR1 header and footer) so that column
        // data is completely garbled, triggering a decoding error on read(). The footer at the
        // end of the file stays intact so metadata() still succeeds.
        int footerLenOffset = parquetData.length - 8;
        int footerLen = ((parquetData[footerLenOffset] & 0xFF)) | ((parquetData[footerLenOffset + 1] & 0xFF) << 8)
            | ((parquetData[footerLenOffset + 2] & 0xFF) << 16) | ((parquetData[footerLenOffset + 3] & 0xFF) << 24);
        int footerStart = parquetData.length - 8 - footerLen;
        Arrays.fill(parquetData, 4, footerStart, (byte) 0xFF);

        StorageObject storageObject = createStorageObject(parquetData, "https://host/corrupt.parquet");
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        // metadata() should still succeed (footer is intact)
        SourceMetadata metadata = reader.metadata(storageObject);
        assertNotNull(metadata);
        // read() should fail as a client-class 400 (I/O / malformed page), not a server 500
        Exception ex = expectThrows(Exception.class, () -> {
            try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 100)) {
                while (iterator.hasNext()) {
                    iterator.next().releaseBlocks();
                }
            }
        });
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(ExternalFailures.classify(ex)));
        assertThat(ex.getMessage(), containsString("id"));
    }

    public void testValidateFooterIntegrityRejectsNullsInRequiredColumn() {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");

        org.apache.parquet.column.statistics.LongStatistics stats = new org.apache.parquet.column.statistics.LongStatistics();
        stats.setMinMax(1L, 100L);
        stats.setNumNulls(5);
        PrimitiveType type = Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id");
        org.apache.parquet.hadoop.metadata.ColumnChunkMetaData ccm = org.apache.parquet.hadoop.metadata.ColumnChunkMetaData.get(
            org.apache.parquet.hadoop.metadata.ColumnPath.get("id"),
            type,
            org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED,
            null,
            java.util.EnumSet.of(org.apache.parquet.column.Encoding.PLAIN),
            stats,
            0L,
            0L,
            100L,
            0L,
            0L
        );
        org.apache.parquet.hadoop.metadata.BlockMetaData block = new org.apache.parquet.hadoop.metadata.BlockMetaData();
        block.setRowCount(100);
        block.addColumn(ccm);

        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> ParquetFormatReader.validateFooterIntegrity(schema, List.of(block))
        );
        assertThat(ex.getMessage(), containsString("column [id] is declared required but row group reports 5 null(s)"));
    }

    public void testValidateFooterIntegrityPassesForOptionalColumnWithNulls() {
        MessageType schema = Types.buildMessage().optional(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");

        org.apache.parquet.column.statistics.LongStatistics stats = new org.apache.parquet.column.statistics.LongStatistics();
        stats.setMinMax(1L, 100L);
        stats.setNumNulls(5);
        PrimitiveType type = Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("id");
        org.apache.parquet.hadoop.metadata.ColumnChunkMetaData ccm = org.apache.parquet.hadoop.metadata.ColumnChunkMetaData.get(
            org.apache.parquet.hadoop.metadata.ColumnPath.get("id"),
            type,
            org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED,
            null,
            java.util.EnumSet.of(org.apache.parquet.column.Encoding.PLAIN),
            stats,
            0L,
            0L,
            100L,
            0L,
            0L
        );
        org.apache.parquet.hadoop.metadata.BlockMetaData block = new org.apache.parquet.hadoop.metadata.BlockMetaData();
        block.setRowCount(100);
        block.addColumn(ccm);

        ParquetFormatReader.validateFooterIntegrity(schema, List.of(block));
    }

    public void testValidateFooterIntegrityPassesForRequiredColumnWithZeroNulls() {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");

        org.apache.parquet.column.statistics.LongStatistics stats = new org.apache.parquet.column.statistics.LongStatistics();
        stats.setMinMax(1L, 100L);
        stats.setNumNulls(0);
        PrimitiveType type = Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id");
        org.apache.parquet.hadoop.metadata.ColumnChunkMetaData ccm = org.apache.parquet.hadoop.metadata.ColumnChunkMetaData.get(
            org.apache.parquet.hadoop.metadata.ColumnPath.get("id"),
            type,
            org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED,
            null,
            java.util.EnumSet.of(org.apache.parquet.column.Encoding.PLAIN),
            stats,
            0L,
            0L,
            100L,
            0L,
            0L
        );
        org.apache.parquet.hadoop.metadata.BlockMetaData block = new org.apache.parquet.hadoop.metadata.BlockMetaData();
        block.setRowCount(100);
        block.addColumn(ccm);

        ParquetFormatReader.validateFooterIntegrity(schema, List.of(block));
    }

    public void testValidateFooterIntegrityRejectsUnsupportedCodec() {
        MessageType schema = Types.buildMessage().optional(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        CompressionCodecName codec = randomBoolean() ? CompressionCodecName.BROTLI : CompressionCodecName.LZO;
        org.apache.parquet.column.statistics.LongStatistics stats = new org.apache.parquet.column.statistics.LongStatistics();
        stats.setMinMax(1L, 100L);
        stats.setNumNulls(0);
        PrimitiveType type = Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("id");
        org.apache.parquet.hadoop.metadata.ColumnChunkMetaData ccm = org.apache.parquet.hadoop.metadata.ColumnChunkMetaData.get(
            org.apache.parquet.hadoop.metadata.ColumnPath.get("id"),
            type,
            codec,
            null,
            java.util.EnumSet.of(org.apache.parquet.column.Encoding.PLAIN),
            stats,
            0L,
            0L,
            100L,
            0L,
            0L
        );
        org.apache.parquet.hadoop.metadata.BlockMetaData block = new org.apache.parquet.hadoop.metadata.BlockMetaData();
        block.setRowCount(100);
        block.addColumn(ccm);

        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> ParquetFormatReader.validateFooterIntegrity(schema, List.of(block))
        );
        assertThat(ex.getMessage(), containsString("column [id]"));
        assertThat(ex.getMessage(), containsString(codec.name()));
        assertThat(ex.getMessage(), containsString("LZ4_RAW"));
        assertThat(ex.getMessage(), containsString("Could not read the Parquet file"));
        RuntimeException classified = ExternalFailures.classify(ex);
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(classified));
        assertThat(classified.getMessage(), containsString(codec.name()));
    }

    public void testValidateFooterIntegrityAcceptsEverySupportedCodec() {
        MessageType schema = Types.buildMessage().optional(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        for (CompressionCodecName codec : PlainCompressionCodecFactory.supportedDecompressionCodecs()) {
            org.apache.parquet.column.statistics.LongStatistics stats = new org.apache.parquet.column.statistics.LongStatistics();
            stats.setMinMax(1L, 100L);
            stats.setNumNulls(0);
            PrimitiveType type = Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("id");
            org.apache.parquet.hadoop.metadata.ColumnChunkMetaData ccm = org.apache.parquet.hadoop.metadata.ColumnChunkMetaData.get(
                org.apache.parquet.hadoop.metadata.ColumnPath.get("id"),
                type,
                codec,
                null,
                java.util.EnumSet.of(org.apache.parquet.column.Encoding.PLAIN),
                stats,
                0L,
                0L,
                100L,
                0L,
                0L
            );
            org.apache.parquet.hadoop.metadata.BlockMetaData block = new org.apache.parquet.hadoop.metadata.BlockMetaData();
            block.setRowCount(100);
            block.addColumn(ccm);
            ParquetFormatReader.validateFooterIntegrity(schema, List.of(block));
        }
    }

    public void testValidParquetZeroRowsMetadata() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> List.of());
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals("id", metadata.schema().get(0).name());
    }

    /**
     * Planner type LONG (widened across globbed files) with INT32 in this file must still decode:
     * widening matches {@link org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter#commonType}.
     */
    public void testPlannerLongCompatibleWithInt32InFileReadRange() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("x").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("x", 42);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false));
        try (
            CloseableIterator<Page> iterator = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("x"), 100, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(1, page.getPositionCount());
            assertEquals(42L, ((LongBlock) page.getBlock(0)).getLong(0));
        }
    }

    /**
     * A signed INT32 value of -1 in Parquet must be sign-extended to -1L when the planner schema
     * declares the column as LONG. Zero-extension would produce 4294967295L — incorrect.
     */
    public void testSignedInt32WideningToLong() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("x").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("x", -1);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<DatasetField> plannerSchema = List.of(datasetColumn("x", DataType.LONG, false));
        try (
            CloseableIterator<Page> iterator = reader.read(
                storageObject,
                FormatReadContext.builder().projectedColumns(List.of("x")).batchSize(10).readSchema(plannerSchema).build()
            )
        ) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(1, page.getPositionCount());
            assertEquals(-1L, ((LongBlock) page.getBlock(0)).getLong(0));
        }
    }

    /**
     * Parquet string-annotated BINARY maps to KEYWORD; planner KEYWORD is still readable (both ESQL strings).
     */
    public void testPlannerKeywordCompatibleWithTextParquetColumnReadRange() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("x", "hello");
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader r = new ParquetFormatReader(blockFactory);
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.KEYWORD, false));
        try (
            CloseableIterator<Page> it = r.readRange(
                storageObject,
                new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            assertEquals(1, page.getPositionCount());
            assertFalse(page.getBlock(0).isNull(0));
            assertEquals(new BytesRef("hello"), ((BytesRefBlock) page.getBlock(0)).getBytesRef(0, new BytesRef()));
        }
    }

    public void testInt32DeclaredKeywordCoercesToString() throws Exception {
        // A number ingests into a keyword field by stringifying the token — same here: the declared type wins and the
        // int32 value reads as its string form, not as a null (pre-coercion this pair was a schema-mismatch null).
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("x").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("x", 42);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "s3://b/mismatch1.parquet");
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.KEYWORD, false));
        ParquetFormatReader reader = declaredReader("x");
        try (
            CloseableIterator<Page> iterator = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("x"), 100, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(1, page.getPositionCount());
            assertEquals(new BytesRef("42"), ((BytesRefBlock) page.getBlock(0)).getBytesRef(0, new BytesRef()));
        }
    }

    public void testDefaultErrorPolicyIsStrict() {
        // Guard the columnar default: it must be STRICT (fail_fast) — the base FormatReader default, identical to the
        // text readers (CSV/NDJSON) and ORC. A per-value coercion failure fails the read unless a query opts into
        // error_mode: null_field. This pins the cross-format consistency and fails if a permissive default is ever
        // re-introduced for this reader.
        assertEquals(ErrorPolicy.STRICT, new ParquetFormatReader(blockFactory).defaultErrorPolicy());
    }

    public void testDropsRowsUnderPushedFilter() {
        // The capability PushFiltersToSource keys the skip_row row-drop guard on. A pushed ParquetPushedExpressions
        // turns on late materialization; under skip_row the columns that can report a failed row are decoded in
        // phase 1 and the failed rows leave the survivor mask, so the pushdown is safe
        // (testSkipRowDropsUnderPushedFilter and TwoPhaseReaderTests#testSkipRowPushedFilterDropsFailedRows).
        assertTrue(new ParquetFormatReader(blockFactory).dropsRowsUnderPushedFilter());
    }

    public void testStringToLongDoubleBooleanIpCoerces() throws Exception {
        // Parquet BINARY(string) columns coerce into any declared scalar exactly like the text readers parse them and
        // like the ORC reader does (OrcFormatReaderTests.testStringToLongDoubleBooleanIpCoerces) — the mapper-ingest
        // set string->long/double/boolean/ip via the shared castBlock at decode. Happy path for all four targets.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s_long")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s_double")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s_bool")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s_ip")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("s_long", "42");
            g.add("s_double", "2.5");
            g.add("s_bool", "true");
            g.add("s_ip", "10.20.30.40");
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> plannerTypes = List.of(
            datasetColumn("s_long", DataType.LONG, false),
            datasetColumn("s_double", DataType.DOUBLE, false),
            datasetColumn("s_bool", DataType.BOOLEAN, false),
            datasetColumn("s_ip", DataType.IP, false)
        );
        ParquetFormatReader r = declaredReader("s_long", "s_double", "s_bool", "s_ip");
        try (
            CloseableIterator<Page> it = r.readRange(
                storageObject,
                new RangeReadContext(
                    List.of("s_long", "s_double", "s_bool", "s_ip"),
                    10,
                    0,
                    parquetData.length,
                    plannerTypes,
                    ErrorPolicy.STRICT
                )
            )
        ) {
            Page page = it.next();
            assertEquals(1, page.getPositionCount());
            assertEquals(42L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(2.5, ((DoubleBlock) page.getBlock(1)).getDouble(0), 0.0);
            assertTrue(((BooleanBlock) page.getBlock(2)).getBoolean(0));
            assertEquals(StringUtils.parseIP("10.20.30.40"), ((BytesRefBlock) page.getBlock(3)).getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testStringDeclaredLongUnparseableWarnsAndNulls() throws Exception {
        // Per-cell leniency under an explicit null_field (PERMISSIVE) error policy: an unparseable token nulls
        // THAT cell and records a response Warning header; the parseable cell still decodes. Not a silent wrong
        // value. (The default policy is STRICT — see testDefaultErrorPolicyIsStrict — so leniency is opt-in.)
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group ok = factory.newGroup();
            ok.add("x", "41");
            Group bad = factory.newGroup();
            bad.add("x", "hello");
            return List.of(ok, bad);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false));
        ParquetFormatReader r = declaredReader("x");
        try (
            CloseableIterator<Page> it = r.readRange(
                storageObject,
                new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals(41L, longs.getLong(longs.getFirstValueIndex(0)));
            assertTrue("the unparseable cell reads as null", longs.isNull(1));
        }
        List<String> warnings = drainWarnings();
        assertEquals("Expected summary + 1 detail, got: " + warnings, 2, warnings.size());
        assertTrue("Summary should mention coercion, got: " + warnings.get(0), warnings.get(0).contains("cannot be read as"));
        assertTrue("Detail should name the column, got: " + warnings.get(1), warnings.get(1).contains("[x]"));
        assertTrue("Detail should name the declared type, got: " + warnings.get(1), warnings.get(1).contains("[long]"));
    }

    /**
     * A physical {@code DOUBLE} column declared {@code long}/{@code integer}: only already-whole values
     * succeed. A non-whole double is refused under STRICT and nulls under a lenient policy — never rounded
     * like {@code ::long}/{@code ::integer}. An out-of-{@code int}-range whole value under a lenient policy
     * nulls the cell and warns rather than wrapping to a garbage int.
     */
    public void testDoubleFileDeclaredLongAndIntegerRequiresExactWholeNumber() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.DOUBLE).named("x").named("test_schema");
        byte[] wholeData = createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.add("x", 2.0d);
            Group b = factory.newGroup();
            b.add("x", 1000.0d);
            return List.of(a, b);
        });
        List<DatasetField> asLong = List.of(datasetColumn("x", DataType.LONG, false));
        try (
            CloseableIterator<Page> it = declaredReader("x").readRange(
                createStorageObject(wholeData),
                new RangeReadContext(List.of("x"), 10, 0, wholeData.length, asLong, ErrorPolicy.STRICT)
            )
        ) {
            LongBlock l = (LongBlock) it.next().getBlock(0);
            assertEquals(2L, l.getLong(0));
            assertEquals(1000L, l.getLong(1));
        }

        byte[] fractionData = createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.add("x", 2.5d);
            return List.of(a);
        });
        expectThrows(Exception.class, () -> {
            try (
                CloseableIterator<Page> it = declaredReader("x").readRange(
                    createStorageObject(fractionData),
                    new RangeReadContext(List.of("x"), 10, 0, fractionData.length, asLong, ErrorPolicy.STRICT)
                )
            ) {
                it.next().releaseBlocks();
            }
        });
        try (
            CloseableIterator<Page> it = declaredReader("x").readRange(
                createStorageObject(fractionData),
                new RangeReadContext(List.of("x"), 10, 0, fractionData.length, asLong, ErrorPolicy.PERMISSIVE)
            )
        ) {
            LongBlock l = (LongBlock) it.next().getBlock(0);
            assertTrue("non-whole double declared long nulls the cell", l.isNull(0));
        }
        assertFalse("the non-whole coercion warns", drainWarnings().isEmpty());

        // Out-of-int-range whole double under a lenient policy: null + warn, never a wrapped int.
        byte[] bigData = createParquetFile(
            Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.DOUBLE).named("x").named("test_schema"),
            factory -> {
                Group g = factory.newGroup();
                g.add("x", 3.0e9d); // > Integer.MAX_VALUE
                return List.of(g);
            }
        );
        List<DatasetField> asInt = List.of(datasetColumn("x", DataType.INTEGER, false));
        try (
            CloseableIterator<Page> it = declaredReader("x").readRange(
                createStorageObject(bigData),
                new RangeReadContext(List.of("x"), 10, 0, bigData.length, asInt, ErrorPolicy.PERMISSIVE)
            )
        ) {
            IntBlock i = (IntBlock) it.next().getBlock(0);
            assertTrue("out-of-int-range double declared integer nulls the cell", i.isNull(0));
        }
        assertFalse("the out-of-range coercion warns", drainWarnings().isEmpty());
    }

    /**
     * A physical string column declared {@code integer} — the string&rarr;integer columnar arm (only
     * long/double/boolean/ip were driven before).
     */
    public void testStringDeclaredIntegerCoerces() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.add("x", "42");
            Group b = factory.newGroup();
            b.add("x", "-7");
            return List.of(a, b);
        });
        List<DatasetField> asInt = List.of(datasetColumn("x", DataType.INTEGER, false));
        try (
            CloseableIterator<Page> it = declaredReader("x").readRange(
                createStorageObject(parquetData),
                new RangeReadContext(List.of("x"), 10, 0, parquetData.length, asInt, ErrorPolicy.STRICT)
            )
        ) {
            IntBlock i = (IntBlock) it.next().getBlock(0);
            assertEquals(42, i.getInt(0));
            assertEquals(-7, i.getInt(1));
        }
    }

    /**
     * A physical unsigned-64 column declared {@code keyword}/{@code double} renders the true unsigned magnitude,
     * including a value above {@code 2^63} (stored as a negative Java long). Drives the columnar
     * {@code unsigned_long}&rarr;target coercion on the one physical source that produces BigInteger magnitudes.
     */
    public void testUint64FileDeclaredKeywordAndDouble() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.intType(64, false))
            .named("u")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("u", -1L); // raw bits of 2^64 - 1, the unsigned maximum
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> asKeyword = List.of(datasetColumn("u", DataType.KEYWORD, false));
        try (
            CloseableIterator<Page> it = declaredReader("u").readRange(
                storageObject,
                new RangeReadContext(List.of("u"), 10, 0, parquetData.length, asKeyword, ErrorPolicy.STRICT)
            )
        ) {
            BytesRefBlock k = (BytesRefBlock) it.next().getBlock(0);
            assertEquals("18446744073709551615", k.getBytesRef(0, new BytesRef()).utf8ToString());
        }
        List<DatasetField> asDouble = List.of(datasetColumn("u", DataType.DOUBLE, false));
        try (
            CloseableIterator<Page> it = declaredReader("u").readRange(
                storageObject,
                new RangeReadContext(List.of("u"), 10, 0, parquetData.length, asDouble, ErrorPolicy.STRICT)
            )
        ) {
            DoubleBlock d = (DoubleBlock) it.next().getBlock(0);
            assertEquals(new BigInteger("18446744073709551615").doubleValue(), d.getDouble(0), 0.0);
        }
    }

    /**
     * A physical {@code TIMESTAMP(MILLIS)} column declared {@code keyword} renders the ISO string; declared
     * {@code long} reads the raw epoch millis. Drives the temporal&rarr;keyword and temporal&rarr;long columnar arms per-file.
     */
    public void testTimestampMillisFileDeclaredKeywordAndLong() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .named("test_schema");
        long millis = 1704067200000L; // 2024-01-01T00:00:00Z
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", millis);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> asKeyword = List.of(datasetColumn("ts", DataType.KEYWORD, false));
        try (
            CloseableIterator<Page> it = declaredReader("ts").readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asKeyword, ErrorPolicy.STRICT)
            )
        ) {
            BytesRefBlock k = (BytesRefBlock) it.next().getBlock(0);
            assertEquals("2024-01-01T00:00:00.000Z", k.getBytesRef(0, new BytesRef()).utf8ToString());
        }
        List<DatasetField> asLong = List.of(datasetColumn("ts", DataType.LONG, false));
        try (
            CloseableIterator<Page> it = declaredReader("ts").readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asLong, ErrorPolicy.STRICT)
            )
        ) {
            LongBlock l = (LongBlock) it.next().getBlock(0);
            assertEquals(millis, l.getLong(0));
        }
    }

    /**
     * A physical int64 column declared {@code datetime} defuses off the fused epoch-millis reinterpret when it carries
     * a declared {@code format}: with {@code epoch_second} the value 1704067200 reads as epoch SECONDS
     * (1704067200000 millis, routed through {@code castBlock}); with NO format the same value takes the fused reinterpret
     * as epoch MILLIS (1704067200). This pins the reader-side routing driven by
     * {@code fusedInDecode(LONG, DATETIME, hasDeclaredFormat)}.
     */
    public void testLongFileDeclaredDatetimeHonorsEpochSecondFormat() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("ts").named("test_schema");
        long token = 1704067200L; // 2024-01-01T00:00:00Z, in seconds
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", token);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));

        ParquetFormatReader withFormat = (ParquetFormatReader) declaredReader("ts").withDeclaredDateFormats(Map.of("ts", "epoch_second"));
        try (
            CloseableIterator<Page> it = withFormat.readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.STRICT)
            )
        ) {
            LongBlock l = (LongBlock) it.next().getBlock(0);
            assertEquals("epoch_second format must parse the int64 as seconds", 1704067200000L, l.getLong(0));
        }
        try (
            CloseableIterator<Page> it = declaredReader("ts").readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.STRICT)
            )
        ) {
            LongBlock l = (LongBlock) it.next().getBlock(0);
            assertEquals("no format must take the fused epoch-millis reinterpret", token, l.getLong(0));
        }
    }

    /**
     * A declared {@code datetime} over a physical INT32 column that is NOT a {@code DATE} is an epoch-millis
     * reinterpret, not a day count. {@code uint32} ({@code INT32} + {@code intType(32, false)}) renders as ESQL
     * {@code LONG}, so declaring {@code date} selects the fused {@code LONG -> DATETIME} arm, whose documented
     * semantic is "the number IS epoch millis" -- the same answer a bare {@code INT64} gives eagerly and the same
     * answer {@code castBlock} gives on the deferred route. Keying the day-scaling on the physical type instead of
     * on the {@code DATE} annotation multiplied this by 86_400_000.
     */
    public void testUnsignedInt32DeclaredDatetimeReadsEpochMillis() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(32, false))
            .named("ts")
            .named("test_schema");
        // The second value is above Integer.MAX_VALUE, so the case pins the unsigned widening as well as the
        // absent day-scaling: reading it with a signed getInteger() lands it before the epoch.
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group low = factory.newGroup();
            low.add("ts", 1000);
            Group high = factory.newGroup();
            high.add("ts", (int) 4_000_000_000L);
            return List.of(low, high);
        });
        assertDeclaredDatetimeReads(parquetData, "ts", 1000L, 4_000_000_000L);
    }

    /**
     * A declared {@code date} over a {@code TIME(MILLIS)} column reads the millisecond of day, not a day count.
     * The column renders {@code datetime} on its own, so the declaration is an identity rather than a coercion --
     * but it is the shape whose value the day-scaling arm used to multiply by 86_400_000, and it reaches the arm
     * through the declared route, so it stays pinned here as well as through the inferred one.
     */
    public void testTimeMillisDeclaredDatetimeReadsEpochMillis() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", 37_230_000); // 10:20:30.000
            return List.of(g);
        });
        assertDeclaredDatetimeReads(parquetData, "ts", 37_230_000L);
    }

    /**
     * An INT32 {@code DATE} column keeps the day-count scaling: this is the one INT32 shape whose values ARE days,
     * and it reaches the same arm by inferring {@code DATETIME} outright. Pinned alongside the two cases above so a
     * fix that keys on the annotation cannot be written by deleting the scaling.
     */
    public void testDateAnnotatedInt32ReadsDaysAsMillis() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.dateType())
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", 19_723); // 2024-01-01
            return List.of(g);
        });
        assertDeclaredDatetimeReads(parquetData, "ts", 19_723L * 86_400_000L);
    }

    /**
     * A FIXED_LEN_BYTE_ARRAY column declared {@code date} parses its text, exactly as a BINARY one does. An
     * un-annotated fixed-width byte array renders as ESQL {@code KEYWORD} just as un-annotated BINARY does (the
     * {@code STRING} annotation is not legal on the fixed-width type, so this is how a fixed-width text column
     * arrives), so both select the same fused {@code KEYWORD -> DATETIME} arm; keying the string parse on
     * {@code BINARY} alone sent this one to the 64-bit integer reader.
     */
    public void testFixedLenByteArrayDeclaredDatetimeParsesText() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(20)
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", Binary.fromString("2024-01-01T00:00:00Z"));
            return List.of(g);
        });
        assertDeclaredDatetimeReads(parquetData, "ts", 1_704_067_200_000L);
    }

    /**
     * A LIST column decodes its elements through the same classification as a flat one. {@code LIST<uint32>} declared
     * {@code date} is an epoch-millis reinterpret of each widened element, not a day count and not a sign-extension.
     */
    public void testDeclaredDatetimeOverListOfUnsignedInt32ReadsEpochMillis() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList()
                .optionalElement(PrimitiveType.PrimitiveTypeName.INT32)
                .as(LogicalTypeAnnotation.intType(32, false))
                .named("ts")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("ts");
            list.addGroup("list").append("element", 1000);
            list.addGroup("list").append("element", (int) 4_000_000_000L);
            return List.of(g);
        });
        assertListDatetimeReads(parquetData, "ts", true, 1000L, 4_000_000_000L);
    }

    /**
     * The control for the LIST arms, and a defect of its own: a {@code LIST<DATE>} column needs no declaration at all
     * -- its elements render {@code datetime} from the file -- so its day counts must be scaled to millis exactly as a
     * flat {@code DATE} column's are. Before this change the list arm had no decode for them at all and threw
     * {@code UnsupportedOperationException}, which is what reverting the decode makes this test do again.
     */
    public void testDatetimeOverListOfDateDaysScalesToMillis() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).as(LogicalTypeAnnotation.dateType()).named("ts")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("ts");
            list.addGroup("list").append("element", 19_723); // 2024-01-01
            list.addGroup("list").append("element", 0);
            return List.of(g);
        });
        assertListDatetimeReads(parquetData, "ts", false, 19_723L * 86_400_000L, 0L);
    }

    /** {@code LIST<FIXED_LEN_BYTE_ARRAY>} declared {@code date} parses each element's text, as the BINARY list does. */
    public void testDeclaredDatetimeOverListOfFixedLenByteArrayParsesText() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(20).named("ts")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("ts");
            list.addGroup("list").append("element", Binary.fromString("2024-01-01T00:00:00Z"));
            list.addGroup("list").append("element", Binary.fromString("2000-10-10T20:55:36Z"));
            return List.of(g);
        });
        assertListDatetimeReads(parquetData, "ts", true, 1_704_067_200_000L, 971_211_336_000L);
    }

    /** {@code LIST<INT96>} renders {@code datetime} from the file, so its elements decode like a flat INT96 column's. */
    public void testDatetimeOverListOfInt96ReadsEpochMillis() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT96).named("ts")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("ts");
            list.addGroup("list").append("element", new NanoTime(2_451_545, 43_200_000_000_000L)); // 2000-01-01T12:00:00Z
            return List.of(g);
        });
        assertListDatetimeReads(parquetData, "ts", false, 946_728_000_000L);
    }

    /**
     * Reads a one-row LIST {@code column} as {@code datetime} and asserts the row's elements are
     * {@code expectedMillis}. {@code declared} selects whether the column's {@code datetime} type comes from a
     * declaration or from the file itself, which decides whether a coercion runs at all.
     *
     * <p>As in {@link #assertListTemporalReads}, a LIST has one element decoder, not two: {@link PageColumnReader} is
     * built only for columns with {@code maxRepLevel() == 0}, so every list decodes through
     * {@code ParquetColumnDecoding}'s list arms under either iterator. The loop pins that the two iterators agree on
     * framing and nulls.
     */
    private void assertListDatetimeReads(byte[] parquetData, String column, boolean declared, long... expectedMillis) throws Exception {
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> asDatetime = List.of(datasetColumn(column, DataType.DATETIME, false));
        for (boolean optimized : List.of(true, false)) {
            ParquetFormatReader base = new ParquetFormatReader(blockFactory, optimized);
            ParquetFormatReader r = declared ? (ParquetFormatReader) base.withDeclaredTypeColumns(Set.of(column)) : base;
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of(column), 10, 0, parquetData.length, asDatetime, ErrorPolicy.STRICT)
                )
            ) {
                LongBlock l = (LongBlock) it.next().getBlock(0);
                String where = "optimized=" + optimized;
                assertEquals(where, 1, l.getPositionCount());
                assertEquals(where + " element count", expectedMillis.length, l.getValueCount(0));
                int first = l.getFirstValueIndex(0);
                for (int i = 0; i < expectedMillis.length; i++) {
                    assertEquals(where + " element " + i, expectedMillis[i], l.getLong(first + i));
                }
            }
        }
    }

    /**
     * Reads {@code column} as a declared {@code datetime} through every decode route a query can take -- the
     * vectorized {@link PageColumnReader} (production), the row-at-a-time arms of {@code ParquetColumnIterator}, and
     * the deferred late-materialization extractor -- and asserts all three produce {@code expectedMillis}. The routes
     * are separate implementations of the same coercion, so a per-route answer is a wrong answer that depends on the
     * query's plan shape.
     *
     * <p>The row-at-a-time decoder is selected with {@link ParquetFormatReader#withBaselinePath()}. The iterator
     * flag does not reach it: {@code ParquetColumnIterator} builds a {@link PageColumnReader} per flat column
     * whenever it reads a row group without a record filter, so both iterators run the vectorized decoder on a flat
     * column and only {@code withBaselinePath} suppresses the page readers.
     */
    private void assertDeclaredDatetimeReads(byte[] parquetData, String column, long... expectedMillis) throws Exception {
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> asDatetime = List.of(datasetColumn(column, DataType.DATETIME, false));
        for (String decoder : List.of("pageReader", "rowAtATime")) {
            ParquetFormatReader base = new ParquetFormatReader(blockFactory);
            ParquetFormatReader r = (ParquetFormatReader) (decoder.equals("rowAtATime") ? base.withBaselinePath() : base)
                .withDeclaredTypeColumns(Set.of(column));
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of(column), 10, 0, parquetData.length, asDatetime, ErrorPolicy.STRICT)
                )
            ) {
                LongBlock l = (LongBlock) it.next().getBlock(0);
                assertEquals(decoder, expectedMillis.length, l.getPositionCount());
                for (int i = 0; i < expectedMillis.length; i++) {
                    assertEquals(decoder + " position " + i, expectedMillis[i], l.getLong(i));
                }
            }
        }
        assertDeferredDatetimeReads(parquetData, storageObject, column, expectedMillis);
    }

    /** The deferred late-materialization route of {@link #assertDeclaredDatetimeReads}. */
    private void assertDeferredDatetimeReads(byte[] parquetData, StorageObject storageObject, String column, long... expectedMillis)
        throws Exception {
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory).withDeclaredTypeColumns(Set.of(column));
        long[] positions = new long[expectedMillis.length];
        for (int i = 0; i < positions.length; i++) {
            positions[i] = i;
        }
        try (ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footerOf(storageObject), ErrorPolicy.STRICT)) {
            Block[] blocks = extractor.extract(new String[] { column }, new DataType[] { DataType.DATETIME }, positions, blockFactory);
            try {
                LongBlock l = (LongBlock) blocks[0];
                assertEquals("deferred", expectedMillis.length, l.getPositionCount());
                for (int i = 0; i < expectedMillis.length; i++) {
                    assertEquals("deferred position " + i, expectedMillis[i], l.getLong(i));
                }
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    /** The file's footer, for the extractor routes that take one directly. */
    private ParquetMetadata footerOf(StorageObject storageObject) throws IOException {
        try (
            ParquetFileReader fr = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(storageObject, footerByteCache, blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            return fr.getFooter();
        }
    }

    /** A physical DOUBLE column read as declared {@code double} preserves non-finite IEEE values (NaN/Infinity). */
    public void testDoubleFileNonFiniteValuesPassThroughDeclared() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.DOUBLE).named("d").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.add("d", Double.NaN);
            Group b = factory.newGroup();
            b.add("d", Double.POSITIVE_INFINITY);
            Group c = factory.newGroup();
            c.add("d", Double.NEGATIVE_INFINITY);
            return List.of(a, b, c);
        });
        List<DatasetField> asDouble = List.of(datasetColumn("d", DataType.DOUBLE, false));
        try (
            CloseableIterator<Page> it = declaredReader("d").readRange(
                createStorageObject(parquetData),
                new RangeReadContext(List.of("d"), 10, 0, parquetData.length, asDouble, ErrorPolicy.STRICT)
            )
        ) {
            DoubleBlock d = (DoubleBlock) it.next().getBlock(0);
            assertTrue(Double.isNaN(d.getDouble(0)));
            assertEquals(Double.POSITIVE_INFINITY, d.getDouble(1), 0.0);
            assertEquals(Double.NEGATIVE_INFINITY, d.getDouble(2), 0.0);
        }
    }

    public void testStringDeclaredLongUnparseableFailFastFailsRead() throws Exception {
        // error_mode: fail_fast makes a coercion failure abort the read — the same outcome the
        // text readers produce for the same declared coercion on the same bad token.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group ok = factory.newGroup();
            ok.add("x", "41");
            Group bad = factory.newGroup();
            bad.add("x", "hello");
            return List.of(ok, bad);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false));
        ParquetFormatReader r = declaredReader("x");
        try (
            CloseableIterator<Page> it = r.readRange(
                storageObject,
                new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            expectThrows(InvalidArgumentException.class, () -> {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            });
        }
        assertTrue("fail_fast must not emit coercion warnings", drainWarnings().isEmpty());
    }

    public void testSkipRowDropsBadRow() throws Exception {
        // error_mode: skip_row on a columnar Parquet batch must DROP the entire row when a declared-type
        // coercion fails — not null-fill the bad cell. Three rows: good/bad/good → 2 survivor rows.
        // Exercises both the baseline (row-at-a-time) reader and the optimised PageColumnReader path.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group ok1 = factory.newGroup();
            ok1.add("x", "41");
            Group bad = factory.newGroup();
            bad.add("x", "hello");
            Group ok2 = factory.newGroup();
            ok2.add("x", "43");
            return List.of(ok1, bad, ok2);
        });
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false));
        for (ParquetFormatReader r : List.of(declaredReader("x"), declaredReader("x").withBaselinePath())) {
            try (
                CloseableIterator<Page> it = r.readRange(
                    createStorageObject(parquetData),
                    new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.LENIENT)
                )
            ) {
                Page page = it.next();
                assertEquals("bad row must be dropped under skip_row", 2, page.getPositionCount());
                LongBlock longs = (LongBlock) page.getBlock(0);
                assertEquals(41L, longs.getLong(longs.getFirstValueIndex(0)));
                assertEquals(43L, longs.getLong(longs.getFirstValueIndex(1)));
                page.releaseBlocks();
            }
            // The response headers must describe a row drop, not a null-fill: the summary and the per-cell detail
            // have to agree with each other AND with what the page actually shows, or the user reads "returning
            // null" next to a row that is gone. Both readers word it identically, as does ORC
            // (OrcFormatReaderTests.testSkipRowDropsBadRow).
            List<String> warnings = drainWarnings();
            assertThat(warnings, hasItem(containsString("skipping their rows")));
            assertThat(warnings, hasItem(allOf(containsString("column [x]"), containsString("cannot read ["))));
            assertThat("no null-fill wording under skip_row", warnings, everyItem(not(containsString("returning null"))));
        }
    }

    public void testSkipRowMultiColumnSingleBadRowDropsAllColumns() throws Exception {
        // A coercion failure in one column drops the entire row from ALL column blocks, not just the
        // failing column. Three rows across two columns: the middle row fails on "x" — both "x" and
        // "tag" for that row must be absent from the output.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group r0 = factory.newGroup();
            r0.add("x", "1");
            r0.add("tag", "a");
            Group r1 = factory.newGroup();
            r1.add("x", "bad");
            r1.add("tag", "b");
            Group r2 = factory.newGroup();
            r2.add("x", "3");
            r2.add("tag", "c");
            return List.of(r0, r1, r2);
        });
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false), datasetColumn("tag", DataType.KEYWORD, false));
        for (ParquetFormatReader r : List.of(declaredReader("x"), declaredReader("x").withBaselinePath())) {
            try (
                CloseableIterator<Page> it = r.readRange(
                    createStorageObject(parquetData),
                    new RangeReadContext(List.of("x", "tag"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.LENIENT)
                )
            ) {
                Page page = it.next();
                assertEquals("bad row drops all columns", 2, page.getPositionCount());
                LongBlock xs = (LongBlock) page.getBlock(0);
                assertEquals(1L, xs.getLong(xs.getFirstValueIndex(0)));
                assertEquals(3L, xs.getLong(xs.getFirstValueIndex(1)));
                BytesRefBlock tags = (BytesRefBlock) page.getBlock(1);
                assertEquals("a", tags.getBytesRef(tags.getFirstValueIndex(0), new BytesRef()).utf8ToString());
                assertEquals("c", tags.getBytesRef(tags.getFirstValueIndex(1), new BytesRef()).utf8ToString());
                page.releaseBlocks();
            }
            drainWarnings();
        }
    }

    public void testSkipRowAllRowsInBatchDroppedEmitsEmptyPage() throws Exception {
        // Every row of the batch fails coercion, so the compaction leaves nothing. Both readers must still emit a
        // well-formed page — zero positions, one block per projected attribute, all agreeing on the count (Page's
        // constructor asserts that) — rather than a ragged page or a null block. Under LENIENT (max_error_ratio
        // 1.0) an all-bad batch is exactly at the limit, not over it, so this must not throw either.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group bad1 = factory.newGroup();
            bad1.add("x", "nope");
            Group bad2 = factory.newGroup();
            bad2.add("x", "also-nope");
            return List.of(bad1, bad2);
        });
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false));
        for (ParquetFormatReader r : List.of(declaredReader("x"), declaredReader("x").withBaselinePath())) {
            try (
                CloseableIterator<Page> it = r.readRange(
                    createStorageObject(parquetData),
                    new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.LENIENT)
                )
            ) {
                Page page = it.next();
                assertEquals("all rows dropped leaves an empty page", 0, page.getPositionCount());
                assertEquals(1, page.getBlockCount());
                assertEquals(0, page.getBlock(0).getPositionCount());
                page.releaseBlocks();
            }
            drainWarnings();
        }
    }

    /**
     * With a {@link ParquetPushedExpressions} filter in hand the iterator switches to late materialization. Under
     * {@code skip_row} a coercion failure in the projection-only {@code x} must still drop its row, rather than null
     * the cell and keep it ({@code null_field} behaviour): three rows in, two out.
     * <p>
     * A {@code LIKE} is used because it pushes as {@code Pushability.YES} with no Parquet {@code FilterPredicate}
     * translation, so the row group cannot be proved to trivially pass and the standard path is not taken. It matches
     * every row here, so the count is entirely about the row-drop.
     */
    public void testSkipRowDropsUnderPushedFilter() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group r0 = factory.newGroup();
            r0.add("x", "41");
            r0.add("tag", "keep0");
            Group r1 = factory.newGroup();
            r1.add("x", "bad");
            r1.add("tag", "keep1");
            Group r2 = factory.newGroup();
            r2.add("x", "43");
            r2.add("tag", "keep2");
            return List.of(r0, r1, r2);
        });
        Expression like = new WildcardLike(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "tag", DataType.KEYWORD),
            new WildcardPattern("keep*")
        );
        ParquetFormatReader reader = declaredReader("x").withPushedFilter(new ParquetPushedExpressions(List.of(like)));
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false), datasetColumn("tag", DataType.KEYWORD, false));
        int total = 0;
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(parquetData),
                new RangeReadContext(List.of("x", "tag"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.LENIENT)
            )
        ) {
            while (it.hasNext()) {
                Page p = it.next();
                total += p.getPositionCount();
                p.releaseBlocks();
            }
        }
        assertEquals("the bad row is dropped, not kept with a null cell", 2, total);
        drainWarnings();
    }

    /**
     * Late materialization casts a declared-type projection after the pushed filter, so under
     * {@code fail_fast} an unparseable value on a row the filter rejects never fails the read.
     */
    public void testFailFastIgnoresUnparseableValueOnFilteredOutRow() throws Exception {
        byte[] parquetData = declaredLongWithKeepFile(List.of("41", "bad", "43"), List.of(1L, 0L, 1L));
        LongBlockValues read = readKeepEqualsOne(parquetData, ErrorPolicy.STRICT);
        assertEquals(List.of(41L, 43L), read.values);
        assertTrue("no coercion failure, so no warning", drainWarnings().isEmpty());
    }

    /**
     * Under {@code null_field} only surviving rows are cast: an unparseable survivor nulls its cell
     * and warns once, an unparseable row the filter rejects is never converted and does not warn.
     */
    public void testNullFieldWarnsOnlyForUnparseableSurvivors() throws Exception {
        byte[] parquetData = declaredLongWithKeepFile(List.of("41", "bad", "nope", "43"), List.of(1L, 0L, 1L, 1L));
        LongBlockValues read = readKeepEqualsOne(parquetData, ErrorPolicy.PERMISSIVE);
        assertEquals(Arrays.asList(41L, null, 43L), read.values);
        List<String> warnings = drainWarnings();
        assertEquals("Expected summary + 1 detail (the surviving bad value only), got: " + warnings, 2, warnings.size());
        assertTrue("detail names the surviving bad value: " + warnings, warnings.get(1).contains("nope"));
        assertFalse("filtered-out value never converted: " + warnings, warnings.get(1).contains("bad"));
    }

    /**
     * A low-cardinality (dictionary-encoded) string column read in one batch with enough survivors
     * ({@code OrdinalBytesRefBlock#isDense}) for the filtered block to stay ordinal. The rejected unparseable
     * value is still in the dictionary; only a cast that ran before the filter would hit it.
     */
    public void testCastSurvivorsOfDenseDictionaryIgnoresRejectedDictionaryEntry() throws Exception {
        List<String> xs = new ArrayList<>();
        List<Long> keeps = new ArrayList<>();
        List<Long> expected = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            xs.add(i % 2 == 0 ? "7" : "8");
            keeps.add(1L);
            expected.add(i % 2 == 0 ? 7L : 8L);
        }
        xs.add(6, "bad");
        keeps.add(6, 0L);
        LongBlockValues read = readKeepEqualsOne(declaredLongWithKeepFile(xs, keeps), ErrorPolicy.STRICT, 100);
        assertEquals(expected, read.values);
        assertTrue(drainWarnings().isEmpty());
    }

    /**
     * LIST columns decode and cast only surviving rows via {@code readListColumnSurvivors}: under
     * {@code fail_fast} an unparseable element on a row the filter rejects is skipped without failing.
     */
    public void testFailFastSkipsUnparseableListElementOnFilteredOutRow() throws Exception {
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("vals");
        MessageType schema = new MessageType("test_schema", listType, Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("keep"));
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.addGroup("vals").addGroup("list").append("element", "2000-10-10T20:55:36Z");
            g1.add("keep", 1L);
            Group g2 = factory.newGroup();
            g2.addGroup("vals").addGroup("list").append("element", "not-a-date");
            g2.add("keep", 0L);
            return List.of(g1, g2);
        });
        ReferenceAttribute keep = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        Expression keepEqualsOne = new Equals(Source.EMPTY, keep, new Literal(Source.EMPTY, 1L, DataType.LONG), null);
        ParquetFormatReader reader = declaredReader("vals").withPushedFilter(new ParquetPushedExpressions(List.of(keepEqualsOne)));
        List<DatasetField> plannerTypes = List.of(
            datasetColumn("vals", DataType.DATETIME, false),
            datasetColumn("keep", DataType.LONG, false)
        );
        List<Long> survived = new ArrayList<>();
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(parquetData),
                new RangeReadContext(List.of("vals", "keep"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    LongBlock vals = page.getBlock(0);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        assertEquals(1, vals.getValueCount(i));
                        survived.add(vals.getLong(vals.getFirstValueIndex(i)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(List.of(Instant.parse("2000-10-10T20:55:36Z").toEpochMilli()), survived);
        assertTrue(drainWarnings().isEmpty());
    }

    private record LongBlockValues(List<Long> values) {}

    /** One row group of {@code x} (a string declared {@code long}) and {@code keep}. */
    private byte[] declaredLongWithKeepFile(List<String> xs, List<Long> keeps) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .named("test_schema");
        return createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(xs.size());
            for (int i = 0; i < xs.size(); i++) {
                Group g = factory.newGroup();
                g.add("x", xs.get(i));
                g.add("keep", keeps.get(i));
                groups.add(g);
            }
            return groups;
        });
    }

    /** Reads {@code x} as {@code long} under {@code keep == 1} pushed down, returning {@code x} in row order. */
    private LongBlockValues readKeepEqualsOne(byte[] parquetData, ErrorPolicy policy) throws IOException {
        return readKeepEqualsOne(parquetData, policy, 10);
    }

    private LongBlockValues readKeepEqualsOne(byte[] parquetData, ErrorPolicy policy, int batchSize) throws IOException {
        ReferenceAttribute keep = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        Expression keepEqualsOne = new Equals(Source.EMPTY, keep, new Literal(Source.EMPTY, 1L, DataType.LONG), null);
        ParquetFormatReader reader = declaredReader("x").withPushedFilter(new ParquetPushedExpressions(List.of(keepEqualsOne)));
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false), datasetColumn("keep", DataType.LONG, false));
        List<Long> values = new ArrayList<>();
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(parquetData),
                new RangeReadContext(List.of("x", "keep"), batchSize, 0, parquetData.length, plannerTypes, policy)
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    LongBlock xs = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        values.add(xs.isNull(p) ? null : xs.getLong(xs.getFirstValueIndex(p)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return new LongBlockValues(values);
    }

    /**
     * Staged late-mat: when a cast predicate ({@code x >= 40}) precedes a non-cast
     * predicate ({@code keep == 1}), Stage 0 evaluates {@code keep == 1} first and rejects the
     * bad row before Stage 1 casts {@code x}, so {@code fail_fast} succeeds with zero warnings.
     */
    public void testStagedFailFastIgnoresUnparseableCastPredicateOnRejectedRow() throws Exception {
        byte[] parquetData = declaredLongWithKeepFile(List.of("41", "bad", "43"), List.of(1L, 0L, 1L));
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );
        ParquetFormatReader reader = declaredReader("x").withPushedFilter(pushed);
        List<Attribute> plannerTypes = List.of(xAttr, keepAttr);
        List<Long> values = readLongColumnValues(reader, parquetData, List.of("x", "keep"), 10, plannerTypes, ErrorPolicy.STRICT);
        assertEquals(List.of(41L, 43L), values);
        assertTrue("no coercion failure, so no warning", drainWarnings().isEmpty());
    }

    /**
     * Staged late-mat: under {@code null_field} only surviving rows of Stage 0 are cast
     * for a Stage-1 cast predicate; rejected {@code "bad"} produces no warning while surviving
     * {@code "nope"} warns once and is filtered out by {@code x >= 40}.
     */
    public void testStagedNullFieldWarnsOnlyForSurvivingCastPredicateRows() throws Exception {
        byte[] parquetData = declaredLongWithKeepFile(List.of("41", "bad", "nope", "43"), List.of(1L, 0L, 1L, 1L));
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );
        ParquetFormatReader reader = declaredReader("x").withPushedFilter(pushed);
        List<Attribute> plannerTypes = List.of(xAttr, keepAttr);
        List<Long> values = readLongColumnValues(reader, parquetData, List.of("x", "keep"), 10, plannerTypes, ErrorPolicy.PERMISSIVE);
        assertEquals(List.of(41L, 43L), values);
        List<String> warnings = drainWarnings();
        assertEquals("Expected summary + 1 detail (surviving bad value only), got: " + warnings, 2, warnings.size());
        assertTrue("detail names the surviving bad value: " + warnings, warnings.get(1).contains("nope"));
        assertFalse("filtered-out value never converted: " + warnings, warnings.get(1).contains("bad"));
    }

    /**
     * Staged late-mat (single-phase): single row group and single page spanning two
     * batches, where batch 0 has {@code keep = 1} and batch 1 is all {@code keep = 0} with
     * {@code x = "bad"}. Stats min/max {@code [0, 1]} cannot prune, so Stage 0 must skip casting
     * batch 1 entirely under {@code fail_fast}.
     */
    public void testStagedStage0AllRejectedBatchSkipsCastDefeatingStatsPruning() throws Exception {
        byte[] parquetData = declaredLongWithKeepFile(
            List.of("41", "42", "43", "44", "bad", "bad", "bad", "bad"),
            List.of(1L, 1L, 1L, 1L, 0L, 0L, 0L, 0L)
        );
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );
        ParquetFormatReader reader = declaredReader("x").withPushedFilter(pushed);
        List<Attribute> plannerTypes = List.of(xAttr, keepAttr);
        List<Long> values = readLongColumnValues(reader, parquetData, List.of("x", "keep"), 4, plannerTypes, ErrorPolicy.STRICT);
        assertEquals(List.of(41L, 42L, 43L, 44L), values);
        assertTrue(drainWarnings().isEmpty());
    }

    /**
     * Staged late-mat: two cast predicate columns ({@code x} declared {@code long},
     * {@code y} declared {@code double}) narrow sequentially in separate cast stages so {@code x}
     * rejects row 1 before {@code y} is cast.
     */
    public void testStagedMultipleCastPredicatesNarrowSequentially() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("y")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g0 = factory.newGroup();
            g0.add("x", "50");
            g0.add("y", "2.0");
            Group g1 = factory.newGroup();
            g1.add("x", "10");
            g1.add("y", "not_a_double");
            return List.of(g0, g1);
        });
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute yAttr = new ReferenceAttribute(Source.EMPTY, "y", DataType.DOUBLE);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new GreaterThanOrEqual(Source.EMPTY, yAttr, new Literal(Source.EMPTY, 1.5, DataType.DOUBLE), null)
            )
        );
        ParquetFormatReader reader = declaredReader("x", "y").withPushedFilter(pushed);
        List<Attribute> plannerTypes = List.of(xAttr, yAttr);
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(parquetData),
                new RangeReadContext(
                    List.of("x", "y"),
                    10,
                    0,
                    parquetData.length,
                    ExternalSchema.fieldsOf(plannerTypes),
                    ErrorPolicy.STRICT
                )
            )
        ) {
            Page p = it.next();
            try {
                assertEquals(1, p.getPositionCount());
                assertEquals(50L, ((LongBlock) p.getBlock(0)).getLong(0));
                assertEquals(2.0, ((DoubleBlock) p.getBlock(1)).getDouble(0), 0.0);
            } finally {
                p.releaseBlocks();
            }
            assertFalse(it.hasNext());
        }
        assertTrue(drainWarnings().isEmpty());
    }

    /**
     * Staged late-mat: {@code NOT} and {@code IS NULL} over a cast predicate column run
     * after Stage 0 rejects rows and evaluate on cast values.
     */
    public void testStagedNotAndIsNullOnCastPredicateColumn() throws Exception {
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        List<Attribute> plannerTypes = List.of(xAttr, keepAttr);
        Expression keepEq1 = new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null);
        Expression notEq41 = new Not(Source.EMPTY, new Equals(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 41L, DataType.LONG), null));

        // 1. keep == 1 AND NOT (x == 41): rejected bad row succeeds under fail_fast
        byte[] okData = declaredLongWithKeepFile(List.of("42", "bad"), List.of(1L, 0L));
        ParquetPushedExpressions notPushed = new ParquetPushedExpressions(List.of(notEq41, keepEq1));
        assertEquals(
            List.of(42L),
            readLongColumnValues(
                declaredReader("x").withPushedFilter(notPushed),
                okData,
                List.of("x", "keep"),
                10,
                plannerTypes,
                ErrorPolicy.STRICT
            )
        );
        assertTrue(drainWarnings().isEmpty());

        // 2. Surviving bad row still throws fail_fast
        byte[] badSurvivorData = declaredLongWithKeepFile(List.of("42", "bad"), List.of(1L, 1L));
        expectThrows(
            InvalidArgumentException.class,
            () -> readLongColumnValues(
                declaredReader("x").withPushedFilter(notPushed),
                badSurvivorData,
                List.of("x", "keep"),
                10,
                plannerTypes,
                ErrorPolicy.STRICT
            )
        );

        // 3. Under PERMISSIVE, surviving "nope" warns once and NOT(null) drops it; rejected "bad" does not warn
        byte[] mixedData = declaredLongWithKeepFile(List.of("42", "bad", "nope"), List.of(1L, 0L, 1L));
        assertEquals(
            List.of(42L),
            readLongColumnValues(
                declaredReader("x").withPushedFilter(notPushed),
                mixedData,
                List.of("x", "keep"),
                10,
                plannerTypes,
                ErrorPolicy.PERMISSIVE
            )
        );
        List<String> notWarnings = drainWarnings();
        assertEquals("Expected summary + 1 detail: " + notWarnings, 2, notWarnings.size());
        assertTrue(notWarnings.get(1).contains("nope"));
        assertFalse(notWarnings.get(1).contains("bad"));

        // 4. keep == 1 AND x IS NULL under PERMISSIVE: surviving "nope" casts to null and returns 1 row with 1 warning
        ParquetPushedExpressions isNullPushed = new ParquetPushedExpressions(List.of(new IsNull(Source.EMPTY, xAttr), keepEq1));
        assertEquals(
            Arrays.asList((Long) null),
            readLongColumnValues(
                declaredReader("x").withPushedFilter(isNullPushed),
                mixedData,
                List.of("x", "keep"),
                10,
                plannerTypes,
                ErrorPolicy.PERMISSIVE
            )
        );
        List<String> isNullWarnings = drainWarnings();
        assertEquals("Expected summary + 1 detail: " + isNullWarnings, 2, isNullWarnings.size());
        assertTrue(isNullWarnings.get(1).contains("nope"));
        assertFalse(isNullWarnings.get(1).contains("bad"));
    }

    /**
     * Staged late-mat (single-phase): fused {@code STRING_PARSE} ({@code BINARY UTF8}
     * declared {@code datetime}) uses {@code readSurvivors -> readBatchSparse} in Stage 1 so
     * {@code fail_fast} ignores unparseable values on Stage-0 rejected rows.
     */
    public void testStagedFusedStringParseDatetimeSkipsRejectedRowInSinglePhase() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("ts")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g0 = factory.newGroup();
            g0.add("ts", "2026-01-01T00:00:00Z");
            g0.add("keep", 1L);
            Group g1 = factory.newGroup();
            g1.add("ts", "not-a-date");
            g1.add("keep", 0L);
            return List.of(g0, g1);
        });
        ReferenceAttribute tsAttr = new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATETIME);
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        long thresholdMillis = Instant.parse("2025-01-01T00:00:00Z").toEpochMilli();
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, tsAttr, new Literal(Source.EMPTY, thresholdMillis, DataType.DATETIME), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );
        ParquetFormatReader reader = declaredReader("ts").withPushedFilter(pushed);
        List<Attribute> plannerTypes = List.of(tsAttr, keepAttr);
        List<Long> values = readLongColumnValues(reader, parquetData, List.of("ts", "keep"), 10, plannerTypes, ErrorPolicy.STRICT);
        assertEquals(List.of(Instant.parse("2026-01-01T00:00:00Z").toEpochMilli()), values);
        assertTrue(drainWarnings().isEmpty());
    }

    /**
     * Staged late-mat: soundness &amp; LIST guards — a surviving bad value still throws
     * {@code fail_fast}, a {@code LIST} cast column stays eager in Stage 0, and {@code skip_row}
     * disables staging cleanly.
     */
    public void testStagedSoundnessListEagerAndSkipRowGateGuards() throws Exception {
        // 1. Surviving bad scalar value still throws fail_fast
        byte[] badScalar = declaredLongWithKeepFile(List.of("41", "bad"), List.of(1L, 1L));
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ParquetPushedExpressions scalarPushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );
        expectThrows(
            InvalidArgumentException.class,
            () -> readLongColumnValues(
                declaredReader("x").withPushedFilter(scalarPushed),
                badScalar,
                List.of("x", "keep"),
                10,
                List.of(xAttr, keepAttr),
                ErrorPolicy.STRICT
            )
        );

        // 2. LIST<string> declared LONG stays eager in Stage 0 even when Stage-0 non-cast rejects rows
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("vals");
        MessageType listSchema = new MessageType(
            "test_schema",
            listType,
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("keep")
        );
        byte[] listData = createParquetFile(listSchema, factory -> {
            Group g1 = factory.newGroup();
            g1.addGroup("vals").addGroup("list").append("element", "41");
            g1.add("keep", 1L);
            Group g2 = factory.newGroup();
            g2.addGroup("vals").addGroup("list").append("element", "bad");
            g2.add("keep", 0L);
            return List.of(g1, g2);
        });
        ReferenceAttribute valsAttr = new ReferenceAttribute(Source.EMPTY, "vals", DataType.LONG);
        ParquetPushedExpressions listPushed = new ParquetPushedExpressions(
            List.of(
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null),
                new MvContains(Source.EMPTY, valsAttr, new Literal(Source.EMPTY, 41L, DataType.LONG))
            )
        );
        try (
            CloseableIterator<Page> it = declaredReader("vals").withPushedFilter(listPushed)
                .readRange(
                    createStorageObject(listData),
                    new RangeReadContext(
                        List.of("vals", "keep"),
                        10,
                        0,
                        listData.length,
                        ExternalSchema.fieldsOf(List.of(valsAttr, keepAttr)),
                        ErrorPolicy.STRICT
                    )
                )
        ) {
            expectThrows(InvalidArgumentException.class, () -> {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            });
        }

        // 3. skip_row (rowDropHelper != null) disables staging: eager decode warns on bad row even with keep=0
        byte[] skipData = declaredLongWithKeepFile(List.of("41", "bad"), List.of(1L, 0L));
        List<Long> skipValues = readLongColumnValues(
            declaredReader("x").withPushedFilter(scalarPushed),
            skipData,
            List.of("x", "keep"),
            10,
            List.of(xAttr, keepAttr),
            ErrorPolicy.LENIENT
        );
        assertEquals(List.of(41L), skipValues);
        List<String> skipWarnings = drainWarnings();
        assertEquals("skip_row must stay eager and report the rejected bad row: " + skipWarnings, 2, skipWarnings.size());
        assertTrue("detail must mention rejected bad value: " + skipWarnings, skipWarnings.get(1).contains("bad"));
    }

    /**
     * Staged late-mat (P2): a cast {@code LIST} column referenced only inside a later mixed
     * {@code OR} conjunct ({@code keep == 1 AND (x >= 40 OR MV_CONTAINS(vals, 41))}) must still
     * be decoded eagerly in Stage 0 so an all-rejected batch cannot skip its {@code fail_fast}
     * cast error and a partial batch evaluates accurately across batch boundaries.
     */
    public void testStagedMixedOrCastListRemainsEagerAcrossBatchBoundaries() throws IOException {
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("vals");
        MessageType schema = new MessageType(
            "test_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("keep"),
            Types.required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("x"),
            listType
        );
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute valsAttr = new ReferenceAttribute(Source.EMPTY, "vals", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null),
                new Or(
                    Source.EMPTY,
                    new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                    new MvContains(Source.EMPTY, valsAttr, new Literal(Source.EMPTY, 41L, DataType.LONG))
                )
            )
        );
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(
            Set.of("x", "vals")
        ).withPushedFilter(pushed);
        List<Attribute> readSchema = List.of(xAttr, keepAttr, valsAttr);
        List<String> projected = List.of("x", "keep", "vals");

        // 1. All-rejected batch 0 (rows 0..3: keep=0, row 2 has vals=["bad"]) + valid batch 1 on same page
        byte[] allRejectedBatchData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                Group g = factory.newGroup();
                g.add("keep", i < 4 ? 0L : 1L);
                g.add("x", i < 4 ? "10" : "41");
                g.addGroup("vals").addGroup("list").append("element", i == 2 ? "bad" : "99");
                groups.add(g);
            }
            return groups;
        });
        expectThrows(
            InvalidArgumentException.class,
            () -> readLongColumnValues(reader, allRejectedBatchData, projected, 4, readSchema, ErrorPolicy.STRICT)
        );

        // 2. Partial batch (batchSize=8) with bad LIST element on keep=0 row must also fail STRICT
        byte[] partialBadData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            long[] keeps = { 1L, 0L, 1L, 1L };
            String[] xs = { "41", "10", "10", "10" };
            String[] vs = { "99", "bad", "41", "99" };
            for (int i = 0; i < 4; i++) {
                Group g = factory.newGroup();
                g.add("keep", keeps[i]);
                g.add("x", xs[i]);
                g.addGroup("vals").addGroup("list").append("element", vs[i]);
                groups.add(g);
            }
            return groups;
        });
        expectThrows(
            InvalidArgumentException.class,
            () -> readLongColumnValues(reader, partialBadData, projected, 8, readSchema, ErrorPolicy.STRICT)
        );

        // 3. Valid LIST elements: partial batch evaluates mixed Stage-0 LIST + Stage-1 scalar x accurately
        byte[] validData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            long[] keeps = { 1L, 0L, 1L, 1L };
            String[] xs = { "41", "41", "10", "10" };
            String[] vs = { "99", "41", "41", "99" };
            for (int i = 0; i < 4; i++) {
                Group g = factory.newGroup();
                g.add("keep", keeps[i]);
                g.add("x", xs[i]);
                g.addGroup("vals").addGroup("list").append("element", vs[i]);
                groups.add(g);
            }
            return groups;
        });
        assertEquals(List.of(41L, 10L), readLongColumnValues(reader, validData, projected, 4, readSchema, ErrorPolicy.STRICT));
    }

    /**
     * Staged late-mat: {@code DataType.IP} cast stages are always ordered after non-IP cast
     * stages, even when the IP conjunct appears earlier in {@code ParquetPushedExpressions}.
     */
    public void testStagedIpCastStageRunsLastAfterOtherCastPredicates() throws IOException {
        MessageType schema = new MessageType(
            "test_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("keep"),
            Types.required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("x"),
            Types.required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("ip")
        );
        byte[] data = createParquetFile(schema, factory -> {
            Group g0 = factory.newGroup();
            g0.add("keep", 1L);
            g0.add("x", "41");
            g0.add("ip", "10.0.0.1");

            Group g1 = factory.newGroup();
            g1.add("keep", 1L);
            g1.add("x", "10");
            g1.add("ip", "not_an_ip");

            Group g2 = factory.newGroup();
            g2.add("keep", 0L);
            g2.add("x", "bad_long");
            g2.add("ip", "bad_ip");
            return List.of(g0, g1, g2);
        });
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute ipAttr = new ReferenceAttribute(Source.EMPTY, "ip", DataType.IP);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new IsNotNull(Source.EMPTY, ipAttr),
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(
            Set.of("x", "ip")
        ).withPushedFilter(pushed);
        List<Long> values = readLongColumnValues(
            reader,
            data,
            List.of("x", "keep", "ip"),
            10,
            List.of(xAttr, keepAttr, ipAttr),
            ErrorPolicy.STRICT
        );
        assertEquals(List.of(41L), values);
    }

    private List<Long> readLongColumnValues(
        ParquetFormatReader reader,
        byte[] parquetData,
        List<String> projection,
        int batchSize,
        List<Attribute> plannerTypes,
        ErrorPolicy policy
    ) throws IOException {
        List<Long> values = new ArrayList<>();
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(parquetData),
                new RangeReadContext(projection, batchSize, 0, parquetData.length, ExternalSchema.fieldsOf(plannerTypes), policy)
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    LongBlock xs = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        values.add(xs.isNull(p) ? null : xs.getLong(xs.getFirstValueIndex(p)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return values;
    }

    public void testSkipRowBudgetExceededThrows() throws Exception {
        // error_mode: skip_row with max_errors=1 must throw a ParsingException (HTTP 400) after the
        // second bad row is detected, which exceeds the budget of 1 error.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group ok = factory.newGroup();
            ok.add("x", "1");
            Group bad1 = factory.newGroup();
            bad1.add("x", "bad");
            Group bad2 = factory.newGroup();
            bad2.add("x", "also-bad");
            Group ok2 = factory.newGroup();
            ok2.add("x", "4");
            return List.of(ok, bad1, bad2, ok2);
        });
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false));
        ErrorPolicy budget = new ErrorPolicy(1L, false);
        for (ParquetFormatReader r : List.of(declaredReader("x"), declaredReader("x").withBaselinePath())) {
            try (
                CloseableIterator<Page> it = r.readRange(
                    createStorageObject(parquetData),
                    new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, budget)
                )
            ) {
                ParsingException e = expectThrows(ParsingException.class, () -> {
                    while (it.hasNext()) {
                        it.next().releaseBlocks();
                    }
                });
                // The thrown message is the one the client actually sees, so it must name the counts and the file.
                assertThat(e.getMessage(), containsString("dropped rows"));
                assertThat(e.getMessage(), containsString("over [max_errors] of [1]"));
            }
            // The trip is not also added as a warning: driver warnings reach the client only when the query succeeds.
            // The per-cell details prove the list non-empty, so the negative assertion cannot pass vacuously.
            List<String> warnings = drainWarnings();
            assertThat(warnings, hasItem(allOf(containsString("column [x]"), containsString("cannot read ["))));
            assertThat(warnings, everyItem(not(containsString("max_errors"))));
        }
    }

    /**
     * A pushed {@code LIMIT} must return N <em>surviving</em> rows, not N source rows minus whatever {@code skip_row}
     * dropped along the way. The unfiltered-LIMIT optimisation lets source row counts stand in for survivor counts —
     * it prefix-clips the row group to {@code [0, remainingBudget)} via the OffsetIndex and stops opening later
     * groups once their source rows cover the budget. Row-dropping breaks that substitution exactly the way a pushed
     * filter does, which is why {@code ParquetFormatReader#unfilteredLimit} already refuses the late-materialisation
     * and record-filter cases.
     * <p>
     * Fixture: {@code bad, good, good} with {@code LIMIT 2}. Clipped to the first two source rows, the bad one drops
     * and the third row is never read — one row out instead of two. The rows are ordered bad-first so the clip
     * window is the thing that decides the answer.
     */
    public void testSkipRowUnderRowLimitStillReturnsLimitRows() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group bad = factory.newGroup();
            bad.add("x", "nope");
            Group ok1 = factory.newGroup();
            ok1.add("x", "42");
            Group ok2 = factory.newGroup();
            ok2.add("x", "43");
            return List.of(bad, ok1, ok2);
        });
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false));
        for (ParquetFormatReader r : List.of(declaredReader("x"), declaredReader("x").withBaselinePath())) {
            List<Long> got = new ArrayList<>();
            try (
                CloseableIterator<Page> it = r.readRange(
                    createStorageObject(parquetData),
                    new RangeReadContext(
                        List.of("x"),
                        10,
                        0,
                        parquetData.length,
                        plannerTypes,
                        ErrorPolicy.LENIENT,
                        null,
                        /* rowLimit = */ 2
                    )
                )
            ) {
                while (it.hasNext()) {
                    Page p = it.next();
                    LongBlock longs = (LongBlock) p.getBlock(0);
                    for (int i = 0; i < p.getPositionCount(); i++) {
                        got.add(longs.getLong(longs.getFirstValueIndex(i)));
                    }
                    p.releaseBlocks();
                }
            }
            assertEquals("LIMIT 2 must yield 2 surviving rows, not 2 source rows minus the dropped one", List.of(42L, 43L), got);
            drainWarnings();
        }
    }

    public void testSkipRowListColumnDropsRow() throws Exception {
        // error_mode: skip_row on a LIST column must DROP the entire row when any element fails declared-type
        // coercion — not null-fill the cell. Three rows: good/bad/good → 2 survivor rows. Previously the optimized
        // path missed the failedPositionSink and null-filled instead of dropping.
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x");
        MessageType schema = new MessageType("test_schema", listType);
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group ok1 = factory.newGroup();
            Group list1 = ok1.addGroup("x");
            list1.addGroup("list").append("element", Binary.fromString("41"));
            list1.addGroup("list").append("element", Binary.fromString("43"));
            Group bad = factory.newGroup();
            Group listBad = bad.addGroup("x");
            listBad.addGroup("list").append("element", Binary.fromString("hello"));
            Group ok2 = factory.newGroup();
            Group list2 = ok2.addGroup("x");
            list2.addGroup("list").append("element", Binary.fromString("45"));
            return List.of(ok1, bad, ok2);
        });
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.LONG, false));
        for (ParquetFormatReader r : List.of(declaredReader("x"), declaredReader("x").withBaselinePath())) {
            try (
                CloseableIterator<Page> it = r.readRange(
                    createStorageObject(parquetData),
                    new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.LENIENT)
                )
            ) {
                Page page = it.next();
                assertEquals("bad row must be dropped under skip_row", 2, page.getPositionCount());
                LongBlock longs = (LongBlock) page.getBlock(0);
                // Row 0: list with values [41, 43]
                assertEquals(2, longs.getValueCount(0));
                int start0 = longs.getFirstValueIndex(0);
                assertEquals(41L, longs.getLong(start0));
                assertEquals(43L, longs.getLong(start0 + 1));
                // Row 1: list with value [45]
                assertEquals(1, longs.getValueCount(1));
                assertEquals(45L, longs.getLong(longs.getFirstValueIndex(1)));
                page.releaseBlocks();
            }
            drainWarnings();
        }
    }

    public void testInt64DeclaredDoubleCoerces() throws Exception {
        // "The user declared it double; they told us what they want" — long->double coerces like bulk ingest.
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("x").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.add("x", 1L);
            Group b = factory.newGroup();
            b.add("x", -42L);
            return List.of(a, b);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader r = new ParquetFormatReader(blockFactory);
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.DOUBLE, false));
        try (
            CloseableIterator<Page> it = r.readRange(
                storageObject,
                new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            DoubleBlock doubles = (DoubleBlock) page.getBlock(0);
            assertEquals(1.0, doubles.getDouble(0), 0.0);
            assertEquals(-42.0, doubles.getDouble(1), 0.0);
        }
    }

    public void testInt64DeclaredIntegerOverflowWarnsAndNulls() throws Exception {
        // Narrowing with a range check: the in-range value narrows, the out-of-range one nulls its cell + warns.
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("x").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.add("x", 7L);
            Group b = factory.newGroup();
            b.add("x", Long.MAX_VALUE);
            return List.of(a, b);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.INTEGER, false));
        ParquetFormatReader r = declaredReader("x");
        try (
            CloseableIterator<Page> it = r.readRange(
                storageObject,
                new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            IntBlock ints = (IntBlock) page.getBlock(0);
            assertEquals(7, ints.getInt(ints.getFirstValueIndex(0)));
            assertTrue("out-of-range narrows to null, never truncates silently", ints.isNull(1));
        }
        List<String> warnings = drainWarnings();
        assertEquals("Expected summary + 1 detail, got: " + warnings, 2, warnings.size());
        assertTrue(
            "Detail should mention the range failure, got: " + warnings.get(1),
            warnings.get(1).contains("out of range for an integer")
        );
    }

    public void testInt64InferredIntegerNullFillsWholeColumn() throws Exception {
        // The INFERRED counterpart to testInt64DeclaredIntegerOverflowWarnsAndNulls: the SAME int64-file / INTEGER-target
        // pair, but the INTEGER came from inference (plain reader — no declared signal), so it must NOT narrow. The whole
        // column null-fills + warns, matching main's first_file_wins behavior (qa spec parquetFfwAllRows). Because
        // DeclaredTypeCoercions.supports(LONG, INTEGER) is true, this pins the declared-vs-inferred gate split: dropping
        // the declaredTypeColumns guard in validatePlannerTypesAgainstFile would downcast here instead of null-filling.
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("x").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.add("x", 7L);
            Group b = factory.newGroup();
            b.add("x", 42L);
            return List.of(a, b);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader r = new ParquetFormatReader(blockFactory); // PLAIN reader: no declaredTypeColumns => inferred
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.INTEGER, false));
        try (
            CloseableIterator<Page> it = r.readRange(
                storageObject,
                new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            assertTrue("inferred int64->integer must null-fill the whole column, never downcast", page.getBlock(0).isNull(0));
            assertTrue(page.getBlock(0).isNull(1));
        }
        List<String> warnings = drainWarnings();
        assertFalse("inferred incompatibility must emit a response Warning", warnings.isEmpty());
        assertTrue(
            "warning must name the incompatibility, got: " + warnings,
            warnings.toString().contains("column [x]: [long] in the file, [integer] in the query")
        );
    }

    /**
     * A DECLARED column whose type in the file cannot be read as declared (int32 for a declared boolean: the boolean
     * mapper takes no numbers) is a read failure of the whole column in that file, so {@code error_mode} decides:
     * {@code fail_fast} fails naming column, file, both types and {@code [error_mode]}; {@code null_field} nulls the
     * column with the summary + detail warnings; {@code skip_row} drops every row of the file, charged to the budget.
     * Both the optimized and the baseline row-at-a-time iterator.
     */
    public void testDeclaredUncoercibleColumnFollowsErrorMode() throws Exception {
        assertDeclaredUncoercibleColumnFollowsErrorMode(declaredReader("flag"));
        assertDeclaredUncoercibleColumnFollowsErrorMode(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, false).withDeclaredTypeColumns(Set.of("flag"))
        );
    }

    private void assertDeclaredUncoercibleColumnFollowsErrorMode(ParquetFormatReader r) throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("flag")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("id")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.add("flag", 1);
            a.add("id", 1);
            Group b = factory.newGroup();
            b.add("flag", 0);
            b.add("id", 2);
            return List.of(a, b);
        });
        List<DatasetField> plannerTypes = List.of(
            datasetColumn("flag", DataType.BOOLEAN, false),
            datasetColumn("id", DataType.INTEGER, false)
        );
        String location = StoragePath.of("s3://bucket/drift.parquet").objectName();

        Exception e = expectThrows(Exception.class, () -> {
            try (
                CloseableIterator<Page> it = r.readRange(
                    createStorageObject(parquetData, "s3://bucket/drift.parquet"),
                    new RangeReadContext(List.of("flag", "id"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(
            e.getMessage(),
            containsString(
                "column [flag] in ["
                    + location
                    + "] is [integer] in the file and cannot be read as its declared type "
                    + "[boolean]; set [error_mode] to [null_field]"
            )
        );

        try (
            CloseableIterator<Page> it = r.readRange(
                createStorageObject(parquetData, "s3://bucket/drift.parquet"),
                new RangeReadContext(List.of("flag", "id"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            assertTrue(page.getBlock(0).isNull(0));
            assertTrue(page.getBlock(0).isNull(1));
            assertEquals(2, ((IntBlock) page.getBlock(1)).getInt(1));
            page.releaseBlocks();
        }
        assertEquals(
            List.of(
                DeclaredTypeCoercions.uncoercibleColumnsNullSummary(location),
                "column [flag]: [integer] in the file, [boolean] in the query"
            ),
            drainWarnings()
        );

        ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 10, 0.0, false);
        try (
            CloseableIterator<Page> it = r.readRange(
                createStorageObject(parquetData, "s3://bucket/drift.parquet"),
                new RangeReadContext(List.of("flag", "id"), 10, 0, parquetData.length, plannerTypes, skipRow)
            )
        ) {
            int rows = 0;
            while (it.hasNext()) {
                Page page = it.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
            assertEquals("every row of the file is dropped", 0, rows);
        }
        assertEquals(
            List.of(
                DeclaredTypeCoercions.uncoercibleColumnsDropSummary(location),
                "column [flag]: [integer] in the file, [boolean] in the query"
            ),
            drainWarnings()
        );

        // The dropped rows count against the budget: two rows over max_errors 1 fails, naming why.
        ErrorPolicy tight = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 1, 0.0, false);
        Exception budget = expectThrows(Exception.class, () -> {
            try (
                CloseableIterator<Page> it = r.readRange(
                    createStorageObject(parquetData, "s3://bucket/drift.parquet"),
                    new RangeReadContext(List.of("flag", "id"), 10, 0, parquetData.length, plannerTypes, tight)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(budget.getMessage(), containsString("column [flag]: [integer] in the file, [boolean] in the query"));
        drainWarnings();
    }

    /**
     * The {@code skip_row} whole-file drop of a declared uncoercible column charges the budget with the rows of the
     * row groups a split covers, not the whole file's: a split over the first row group stays within a
     * {@code max_errors} equal to that group's rows, and exceeds one row fewer.
     */
    public void testDeclaredUncoercibleColumnSkipRowChargesOnlyTheRangeRows() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("flag")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("id")
            .named("test_schema");
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(1024L)
                .withPageSize(256)
                .build()
        ) {
            for (int i = 0; i < 600; i++) {
                writer.write(groupFactory.newGroup().append("flag", i % 2).append("id", i));
            }
        }
        byte[] parquetData = outputStream.toByteArray();
        BlockMetaData firstGroup;
        try (
            ParquetFileReader pfr = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(createStorageObject(parquetData), footerByteCache, blockFactory.breaker()),
                ParquetReadOptions.builder(new PlainParquetConfiguration()).build()
            )
        ) {
            assertThat("the fixture must span several row groups", pfr.getRowGroups().size(), greaterThan(1));
            firstGroup = pfr.getRowGroups().get(0);
        }
        long firstGroupRows = firstGroup.getRowCount();
        long rangeEnd = firstGroup.getStartingPos() + firstGroup.getCompressedSize();
        List<DatasetField> plannerTypes = List.of(
            datasetColumn("flag", DataType.BOOLEAN, false),
            datasetColumn("id", DataType.INTEGER, false)
        );
        ParquetFormatReader r = declaredReader("flag");

        ErrorPolicy withinBudget = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, firstGroupRows, 0.0, false);
        try (
            CloseableIterator<Page> it = r.readRange(
                createStorageObject(parquetData, "s3://bucket/drift.parquet"),
                new RangeReadContext(List.of("flag", "id"), 1000, 0, rangeEnd, plannerTypes, withinBudget)
            )
        ) {
            assertFalse("every row of the split is dropped", it.hasNext());
        }
        drainWarnings();

        ErrorPolicy overBudget = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, firstGroupRows - 1, 0.0, false);
        Exception e = expectThrows(Exception.class, () -> {
            try (
                CloseableIterator<Page> it = r.readRange(
                    createStorageObject(parquetData, "s3://bucket/drift.parquet"),
                    new RangeReadContext(List.of("flag", "id"), 1000, 0, rangeEnd, plannerTypes, overBudget)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(e.getMessage(), containsString("[" + firstGroupRows + "]"));
        drainWarnings();
    }

    /**
     * Fixture of {@code count} rows in a single {@code ts} keyword column, every value a DISTINCT
     * unparseable date token (namespaced by {@code offset} so tokens never repeat across fixtures).
     * Declared as {@code datetime}, each value fails the fused string-&gt;datetime coercion and, under a
     * non-strict policy, nulls its cell and emits a distinct per-value {@code Warning} detail.
     */
    private byte[] badDatetimeTokenFixture(int offset, int count) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("ts")
            .named("test_schema");
        return createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                Group g = factory.newGroup();
                g.add("ts", "not-a-date-" + (offset + i));
                groups.add(g);
            }
            return groups;
        });
    }

    public void testDeclaredCoercionWarningsRouteToSuppliedSink() throws Exception {
        // A declared datetime over unparseable keyword tokens nulls each bad cell under a non-strict
        // policy and records a per-value coercion Warning. When the caller supplies an
        // informationalWarningSink, every such warning must be relayed to that sink, not emitted to
        // this thread's HeaderWarning response context: an async read runs the decode loop on a
        // background thread whose ThreadContext is never merged into the client response, so a warning
        // emitted there is silently lost. Cover both columnar decode paths: the optimized
        // PageColumnReader and the baseline row-at-a-time reader.
        int distinctBad = SkipWarnings.MAX_ADDED_WARNINGS + 5;
        byte[] data = badDatetimeTokenFixture(0, distinctBad);
        List<DatasetField> plannerTypes = List.of(datasetColumn("ts", DataType.DATETIME, false));
        for (ParquetFormatReader reader : List.of(declaredReader("ts"), declaredReader("ts").withBaselinePath())) {
            List<String> sink = new ArrayList<>();
            StorageObject storageObject = createStorageObject(data);
            try (
                CloseableIterator<Page> it = reader.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ts"), 10_000, 0, data.length, plannerTypes, ErrorPolicy.PERMISSIVE, sink::add)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
            long coercionDetails = sink.stream().filter(w -> w.contains("cannot read [")).count();
            assertThat("per-value coercion warnings must reach the supplied sink", coercionDetails, greaterThan(0L));
            assertThat(
                "each reader instance caps its per-value coercion details at MAX_ADDED_WARNINGS",
                coercionDetails,
                lessThanOrEqualTo((long) SkipWarnings.MAX_ADDED_WARNINGS)
            );
            List<String> leaked = drainWarnings();
            assertTrue(
                "no coercion warning may leak to this thread's HeaderWarning context when a sink is supplied, got: " + leaked,
                leaked.stream().noneMatch(w -> w.contains("cannot read ["))
            );
        }
    }

    /** Fixture for the fused string->datetime tests: good ISO, bad token, good ISO. */
    private byte[] stringDatetimeFixture() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("ts")
            .named("test_schema");
        return createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.add("ts", "2000-10-10T20:55:36Z");
            Group b = factory.newGroup();
            b.add("ts", "not-a-date");
            Group c = factory.newGroup();
            c.add("ts", "2000-10-10T20:55:38Z");
            return List.of(a, b, c);
        });
    }

    public void testStringDeclaredDatetimeBadTokenWarnsAndNullsBothDecodePaths() throws Exception {
        // The FUSED string->datetime arm follows the same per-cell leniency as castBlock under the
        // default policy: the bad token nulls its cell + warns, the read succeeds, the good cells
        // decode. Covers BOTH decode paths — the optimized PageColumnReader
        // (bytesBlockToDatetimeMillis) and the baseline row-at-a-time readDatetimeColumn — which
        // previously hard-failed the read while the deferred extractor warned+nulled the same cell.
        byte[] parquetData = stringDatetimeFixture();
        List<DatasetField> plannerTypes = List.of(datasetColumn("ts", DataType.DATETIME, false));
        for (ParquetFormatReader r : List.of(declaredReader("ts"), declaredReader("ts").withBaselinePath())) {
            StorageObject storageObject = createStorageObject(parquetData);
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.PERMISSIVE)
                )
            ) {
                Page page = it.next();
                assertEquals(3, page.getPositionCount());
                LongBlock longs = (LongBlock) page.getBlock(0);
                assertEquals(971211336000L, longs.getLong(longs.getFirstValueIndex(0)));
                assertTrue("the bad date token reads as null", longs.isNull(1));
                assertEquals(971211338000L, longs.getLong(longs.getFirstValueIndex(2)));
            }
            List<String> warnings = drainWarnings();
            assertEquals("Expected summary + 1 detail, got: " + warnings, 2, warnings.size());
            assertTrue("Detail should name the column, got: " + warnings.get(1), warnings.get(1).contains("[ts]"));
            assertTrue("Detail should name the declared type, got: " + warnings.get(1), warnings.get(1).contains("[datetime]"));
        }
    }

    public void testStringDeclaredDatetimeBadTokenFailFastFailsBothDecodePaths() throws Exception {
        // error_mode: fail_fast on the FUSED string->datetime arm aborts the read — identical to
        // castBlock's strict contract and to the text readers' parse failure under fail_fast.
        byte[] parquetData = stringDatetimeFixture();
        List<DatasetField> plannerTypes = List.of(datasetColumn("ts", DataType.DATETIME, false));
        for (ParquetFormatReader r : List.of(declaredReader("ts"), declaredReader("ts").withBaselinePath())) {
            StorageObject storageObject = createStorageObject(parquetData);
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
                )
            ) {
                expectThrows(InvalidArgumentException.class, () -> {
                    while (it.hasNext()) {
                        it.next().releaseBlocks();
                    }
                });
            }
        }
        assertTrue("fail_fast must not emit coercion warnings", drainWarnings().isEmpty());
    }

    /**
     * A LIST&lt;int64&gt; declared {@code datetime} with a declared {@code format} honors it per ELEMENT.
     * {@code ParquetColumnDecoding.readListColumn} is its own routing site — it consults
     * {@code fusedInDecode(fileElementType, declared, info.dateFormatter() != null)} independently of the scalar
     * sites — so the element type must defuse off the fused epoch-millis reinterpret onto castBlock exactly as a
     * scalar column does. Without this the list arm would silently read epoch SECONDS as epoch MILLIS.
     */
    public void testListLongDeclaredDatetimeHonorsEpochSecondFormat() throws Exception {
        long token = 1704067200L; // 2024-01-01T00:00:00Z in seconds
        Type listType = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT64).named("vals");
        MessageType schema = new MessageType("test_schema", listType);
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("vals");
            list.addGroup("list").append("element", token);
            list.addGroup("list").append("element", token + 1);
            return List.of(g);
        });
        List<DatasetField> plannerTypes = List.of(datasetColumn("vals", DataType.DATETIME, false));
        StorageObject storageObject = createStorageObject(parquetData);

        ParquetFormatReader withFormat = (ParquetFormatReader) declaredReader("vals").withDeclaredDateFormats(
            Map.of("vals", "epoch_second")
        );
        try (
            CloseableIterator<Page> it = withFormat.readRange(
                storageObject,
                new RangeReadContext(List.of("vals"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            LongBlock longs = (LongBlock) page.getBlock(0);
            int first = longs.getFirstValueIndex(0);
            assertEquals("epoch_second must scale every list ELEMENT", 1704067200000L, longs.getLong(first));
            assertEquals("epoch_second must scale every list ELEMENT", 1704067201000L, longs.getLong(first + 1));
            page.releaseBlocks();
        }

        // no format: the fused epoch-millis reinterpret, unchanged
        try (
            CloseableIterator<Page> it = declaredReader("vals").readRange(
                createStorageObject(parquetData),
                new RangeReadContext(List.of("vals"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals("no format stays the fused reinterpret", token, longs.getLong(longs.getFirstValueIndex(0)));
            page.releaseBlocks();
        }
    }

    public void testListStringDeclaredDatetimeBadTokenRemovesElement() throws Exception {
        // LIST<string> declared datetime on the fused list arm: under null_field a bad element is
        // removed from its position and the readable one kept, with the multi-value summary; the clean
        // row still decodes; under fail_fast the read fails.
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("vals");
        MessageType schema = new MessageType("test_schema", listType);
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            Group list1 = g1.addGroup("vals");
            list1.addGroup("list").append("element", "2000-10-10T20:55:36Z");
            Group g2 = factory.newGroup();
            Group list2 = g2.addGroup("vals");
            list2.addGroup("list").append("element", "not-a-date");
            list2.addGroup("list").append("element", "2000-10-10T20:55:38Z");
            return List.of(g1, g2);
        });
        List<DatasetField> plannerTypes = List.of(datasetColumn("vals", DataType.DATETIME, false));
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader r = declaredReader("vals");
        try (
            CloseableIterator<Page> it = r.readRange(
                storageObject,
                new RangeReadContext(List.of("vals"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals(971211336000L, longs.getLong(longs.getFirstValueIndex(0)));
            assertEquals("only the bad element is removed", 1, longs.getValueCount(1));
            assertEquals(971211338000L, longs.getLong(longs.getFirstValueIndex(1)));
        }
        List<String> warnings = drainWarnings();
        assertEquals("Expected summary + 1 detail, got: " + warnings, 2, warnings.size());
        assertThat(warnings.get(0), endsWith(SkipWarnings.REMOVED_FROM_MULTI_VALUE_OUTCOME));
        try (
            CloseableIterator<Page> it = r.readRange(
                createStorageObject(parquetData),
                new RangeReadContext(List.of("vals"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            expectThrows(InvalidArgumentException.class, () -> {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            });
        }
        assertTrue("fail_fast must not emit coercion warnings", drainWarnings().isEmpty());
    }

    public void testListDatetimeNullElementSkippedNotEpochZero() throws Exception {
        // A [value, null] timestamp list reads as the single-element [value] — null elements are
        // skipped, never emitted as epoch 0. The ORC suite pins the identical expectation
        // (OrcFormatReaderTests#testListDatetimeNullElementSkippedNotEpochZero) so the two
        // columnar readers agree on the shape.
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("events");
        MessageType schema = new MessageType("test_schema", listType);
        long ts = 971211336000L;
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            Group list1 = g1.addGroup("events");
            list1.addGroup("list").append("element", ts);
            list1.addGroup("list"); // null element
            return List.of(g1);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader r = new ParquetFormatReader(blockFactory);
        try (CloseableIterator<Page> it = r.read(storageObject, null, 10)) {
            Page page = it.next();
            assertEquals(1, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals("null element is dropped, not decoded as epoch 0", 1, longs.getValueCount(0));
            assertEquals(ts, longs.getLong(longs.getFirstValueIndex(0)));
        }
        // Dropping the element is forced by the Block representation, but doing it silently is not: the read
        // announces that it returned fewer values than the file holds.
        assertThat(drainWarnings(), contains(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, droppedElementsNotice("events")));
    }

    // --- Dropped-null-element notices ---

    /** The per-column detail line for a LIST read that dropped null elements. */
    private static String droppedElementsNotice(String column) {
        return ParquetColumnDecoding.nullListElementsMessage(column);
    }

    private static String timestampOutOfRangeWarning(String column) {
        return "column [" + column + "]: timestamps outside the [date_nanos] range (1677-09-21 to 2262-04-11); returning null";
    }

    /**
     * The file from the issue report: {@code int64_list} holds {@code [1, 2, 3]}, {@code [NULL, 1]}, {@code [4]} —
     * six elements, five of them non-null. It is a mirror of {@code list_columns.parquet} in apache/parquet-testing.
     */
    private byte[] nullBearingIntListFixture() throws IOException {
        Type listType = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT64).named("int64_list");
        return createParquetFile(new MessageType("test_schema", listType), factory -> {
            Group g1 = factory.newGroup();
            Group list1 = g1.addGroup("int64_list");
            list1.addGroup("list").append("element", 1L);
            list1.addGroup("list").append("element", 2L);
            list1.addGroup("list").append("element", 3L);
            Group g2 = factory.newGroup();
            Group list2 = g2.addGroup("int64_list");
            list2.addGroup("list"); // leading null element
            list2.addGroup("list").append("element", 1L);
            Group g3 = factory.newGroup();
            g3.addGroup("int64_list").addGroup("list").append("element", 4L);
            return List.of(g1, g2, g3);
        });
    }

    /** Total values across every position of a block — what {@code SUM(MV_COUNT(col))} counts. */
    private static int totalValueCount(Block block) {
        int total = 0;
        for (int pos = 0; pos < block.getPositionCount(); pos++) {
            total += block.getValueCount(pos);
        }
        return total;
    }

    public void testListNullElementsAnnounceTheDroppedValues() throws Exception {
        // The engine cannot preserve a null list element (an ES|QL multivalue has no representation for one), so
        // the file's six elements necessarily read as five. What it must not do is stay quiet about it: a user
        // cross-checking against DuckDB or ClickHouse would otherwise see a different count with no signal from us.
        // Cover both decode paths — the optimized iterator and the baseline row-at-a-time reader.
        byte[] parquetData = nullBearingIntListFixture();
        for (ParquetFormatReader reader : List.of(
            new ParquetFormatReader(blockFactory),
            new ParquetFormatReader(blockFactory).withBaselinePath()
        )) {
            try (CloseableIterator<Page> it = reader.read(createStorageObject(parquetData), null, 10)) {
                Page page = it.next();
                assertEquals(3, page.getPositionCount());
                LongBlock values = (LongBlock) page.getBlock(0);
                assertEquals("the file's six elements read as five", 5, totalValueCount(values));
                assertEquals("[NULL, 1] comes back as the single-element [1]", 1, values.getValueCount(1));
                assertEquals(1L, values.getLong(values.getFirstValueIndex(1)));
                page.releaseBlocks();
            }
            List<String> warnings = drainWarnings();
            assertThat(
                "the lossy read must announce itself",
                warnings,
                contains(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, droppedElementsNotice("int64_list"))
            );
            // The notice names the column the query used, not the physical leaf path int64_list.list.element.
            assertThat(warnings.get(1), not(containsString("list.element")));
        }
    }

    public void testListNullElementNoticeIsNotPolicyGated() throws Exception {
        // The trap this guards: the per-value coercion sink threaded into the same readListColumn call is
        // deliberately dead under fail_fast, because coercion warn+null only happens under a lenient policy. This
        // drop happens under EVERY policy, so a notice riding that sink would leave the DEFAULT error_mode silent.
        // fail_fast also warns rather than fails here on purpose: the loss is a representation limit, not malformed
        // input, so failing would make every null-bearing LIST column unreadable by default.
        byte[] parquetData = nullBearingIntListFixture();
        for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.PERMISSIVE)) {
            try (
                CloseableIterator<Page> it = new ParquetFormatReader(blockFactory).read(
                    createStorageObject(parquetData),
                    FormatReadContext.of(null, 10).withErrorPolicy(policy)
                )
            ) {
                Page page = it.next();
                assertEquals("the read succeeds under " + policy.mode(), 3, page.getPositionCount());
                assertEquals(5, totalValueCount(page.getBlock(0)));
                page.releaseBlocks();
            }
            assertThat(
                "policy [" + policy.mode() + "] must still see the notice",
                drainWarnings(),
                contains(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, droppedElementsNotice("int64_list"))
            );
        }
    }

    public void testListNullElementNoticeRoutesToSuppliedSink() throws Exception {
        // Under the async external source the decode loop runs on a background reader thread whose ThreadContext is
        // never merged into the client response, so a notice emitted there via HeaderWarning is silently lost —
        // exactly the silence being fixed. When the caller supplies a sink, every notice must go through it.
        byte[] parquetData = nullBearingIntListFixture();
        List<String> sink = new ArrayList<>();
        try (
            CloseableIterator<Page> it = new ParquetFormatReader(blockFactory).read(
                createStorageObject(parquetData),
                FormatReadContext.builder().batchSize(10).informationalWarningSink(sink::add).build()
            )
        ) {
            while (it.hasNext()) {
                it.next().releaseBlocks();
            }
        }
        assertThat(sink, contains(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, droppedElementsNotice("int64_list")));
        assertThat("nothing may leak to this thread's response headers when a sink is supplied", drainWarnings(), empty());
    }

    public void testListNullElementNoticeEmittedOncePerColumnAcrossBatches() throws Exception {
        // The drop is rediscovered on every batch, but the notice is constant per column, so it must be emitted
        // once. A plain SkipWarnings#add would instead count each repeat against MAX_ADDED_WARNINGS and eventually
        // emit "further warnings suppressed" — telling the client warnings were dropped when none were.
        Type listType = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("vals");
        int rows = SkipWarnings.MAX_ADDED_WARNINGS * 3;
        byte[] parquetData = createParquetFile(new MessageType("test_schema", listType), factory -> {
            List<Group> groups = new ArrayList<>();
            for (int r = 0; r < rows; r++) {
                Group g = factory.newGroup();
                Group list = g.addGroup("vals");
                list.addGroup("list").append("element", r);
                list.addGroup("list"); // one dropped null element in every single row
                groups.add(g);
            }
            return groups;
        });
        // batchSize 1 maximises the number of readListColumn calls, and therefore of rediscoveries.
        try (CloseableIterator<Page> it = new ParquetFormatReader(blockFactory).read(createStorageObject(parquetData), null, 1)) {
            int seen = 0;
            while (it.hasNext()) {
                Page page = it.next();
                seen += page.getPositionCount();
                page.releaseBlocks();
            }
            assertEquals(rows, seen);
        }
        assertThat(
            "one notice per column per read, however many batches rediscover the drop",
            drainWarnings(),
            contains(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, droppedElementsNotice("vals"))
        );
    }

    /**
     * Every list shape whose below-{@code maxDefLevel} definition level is NOT a dropped element. A reader that
     * keyed the notice on "definition level below maxDefLevel" alone, or on {@code maxDefLevel - 1} without
     * checking the leaf's repetition, would cry loss over each of these:
     * <ul>
     *   <li>optional element, every element present: null lists and empty lists lose nothing;</li>
     *   <li>required element: no null element is representable, so {@code maxDefLevel - 1} IS the empty-list
     *       level;</li>
     *   <li>bare top-level {@code repeated} primitive (the legacy un-annotated list, still accepted by
     *       {@code ParquetFormatReader#isTopLevelListLeaf}): {@code maxDefLevel} is 1, so
     *       {@code maxDefLevel - 1} is "zero occurrences" and every empty row would warn.</li>
     * </ul>
     */
    public void testLosslessListShapesDoNotWarn() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("optional_element"),
            Types.optionalList().requiredElement(PrimitiveType.PrimitiveTypeName.INT32).named("required_element"),
            Types.repeated(PrimitiveType.PrimitiveTypeName.INT32).named("bare_repeated")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            // Row 0: populated lists. Row 1: empty lists. Row 2: absent (null) lists.
            Group populated = factory.newGroup();
            populated.addGroup("optional_element").addGroup("list").append("element", 1);
            populated.addGroup("required_element").addGroup("list").append("element", 2);
            populated.append("bare_repeated", 3);
            Group emptyLists = factory.newGroup();
            emptyLists.addGroup("optional_element");
            emptyLists.addGroup("required_element");
            Group absent = factory.newGroup();
            return List.of(populated, emptyLists, absent);
        });
        try (CloseableIterator<Page> it = new ParquetFormatReader(blockFactory).read(createStorageObject(parquetData), null, 10)) {
            Page page = it.next();
            assertEquals(3, page.getPositionCount());
            for (int b = 0; b < page.getBlockCount(); b++) {
                assertEquals("only row 0 holds a value in block " + b, 1, totalValueCount(page.getBlock(b)));
            }
            page.releaseBlocks();
        }
        assertThat("a read that lost nothing must not claim it did", drainWarnings(), empty());
    }

    public void testListDateNanosNullElementAnnouncesTheDrop() throws Exception {
        // The date_nanos list loop is its own row walk (it scales each element and drops MICROS overflows), so it
        // needs the null-element tally wired separately from the generic readListRow.
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("events");
        long nanos = 971211336000L * 1_000_000L;
        byte[] parquetData = createParquetFile(new MessageType("test_schema", listType), factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("events");
            list.addGroup("list").append("element", nanos);
            list.addGroup("list"); // null element
            return List.of(g);
        });
        try (CloseableIterator<Page> it = new ParquetFormatReader(blockFactory).read(createStorageObject(parquetData), null, 10)) {
            Page page = it.next();
            LongBlock values = (LongBlock) page.getBlock(0);
            assertEquals(1, values.getValueCount(0));
            assertEquals(nanos, values.getLong(values.getFirstValueIndex(0)));
            page.releaseBlocks();
        }
        assertThat(drainWarnings(), contains(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, droppedElementsNotice("events")));
    }

    public void testListNullElementNoticeSurvivesCoerceAfterDecode() throws Exception {
        // A declared element type beyond the fused pairs makes readListColumn recurse: it decodes at the file's own
        // element type and then coerces the block. Only the inner frame walks the row loops, so the notice has to
        // travel down with the recursion and be emitted exactly once — not twice (a tally in the outer frame too)
        // and not never (the sink not forwarded). LIST<int64> declared `integer` narrows through castBlock, which is
        // a supports() pair that fusedInDecode rejects, so it takes that branch.
        Type listType = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT64).named("vals");
        byte[] parquetData = createParquetFile(new MessageType("test_schema", listType), factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("vals");
            list.addGroup("list").append("element", 7L);
            list.addGroup("list"); // null element
            return List.of(g);
        });
        List<DatasetField> plannerTypes = List.of(datasetColumn("vals", DataType.INTEGER, false));
        try (
            CloseableIterator<Page> it = declaredReader("vals").readRange(
                createStorageObject(parquetData),
                new RangeReadContext(List.of("vals"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Page page = it.next();
            IntBlock values = (IntBlock) page.getBlock(0);
            assertEquals(1, values.getValueCount(0));
            assertEquals(7, values.getInt(values.getFirstValueIndex(0)));
            page.releaseBlocks();
        }
        assertThat(drainWarnings(), contains(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, droppedElementsNotice("vals")));
    }

    public void testListStringDeclaredDatetimeNullElementAnnouncesTheDrop() throws Exception {
        // The string->datetime list arm gathers each row into a scratch before appending (so a mid-row parse
        // failure can null the whole position), which makes it a third row walk needing the tally.
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("vals");
        byte[] parquetData = createParquetFile(new MessageType("test_schema", listType), factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("vals");
            list.addGroup("list").append("element", "2000-10-10T20:55:36Z");
            list.addGroup("list"); // null element
            return List.of(g);
        });
        List<DatasetField> plannerTypes = List.of(datasetColumn("vals", DataType.DATETIME, false));
        try (
            CloseableIterator<Page> it = declaredReader("vals").readRange(
                createStorageObject(parquetData),
                new RangeReadContext(List.of("vals"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Page page = it.next();
            LongBlock values = (LongBlock) page.getBlock(0);
            assertEquals(1, values.getValueCount(0));
            assertEquals(971211336000L, values.getLong(values.getFirstValueIndex(0)));
            page.releaseBlocks();
        }
        assertThat(drainWarnings(), contains(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, droppedElementsNotice("vals")));
    }

    /**
     * One physical Parquet shape that renders a given ESQL type, with the value each fused target must produce from it.
     *
     * @param expected keyed by the declared target type; a fused target with no entry fails the guard rather than
     *                 being skipped silently
     */
    private record FusedShape(String label, MessageType schema, BiConsumer<Group, String> writer, Map<DataType, Object> expected) {}

    /**
     * The physical shapes that render {@code from}, for the fused-pair guard below. A {@code from} type is reachable
     * through more than one Parquet primitive and annotation, which is the axis a single representative shape per type
     * cannot see.
     * <p>
     * This list is hand-written, and nothing derives it from {@code ParquetFormatReader.convertParquetTypeToEsql}: a
     * NEW {@code from} type with no entry here fails on the {@code default} arm below, but a new physical SHAPE for a
     * type already listed goes unnoticed. The one shape knowingly left out is {@code FIXED_LEN_BYTE_ARRAY(16)}
     * annotated {@code UUID}, which also renders KEYWORD. Both decoders now render it as the same hex text -- that is
     * what {@code ParquetColumnDecoding.declaredTextOf} is for -- and no hex UUID parses as a datetime, so the column
     * is refused. This guard asserts a non-null first value, so a shape that is refused by contract cannot be
     * expressed in it; {@code testDeclaredDatetimeOverListOfUuidIsRefusedLikeTheScalar} pins the refusal instead.
     */
    private static List<FusedShape> fusedShapesFor(DataType from) {
        String isoText = "2000-10-10T20:55:36Z"; // 20 chars, so the fixed-width shape below holds it exactly
        long isoMillis = 971211336000L;
        return switch (from) {
            case INTEGER -> List.of(
                new FusedShape(
                    "INT32",
                    Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("x").named("test_schema"),
                    (g, col) -> g.add(col, 41),
                    Map.of(DataType.LONG, 41L)
                ),
                // An INT32 annotation that is not uint32, DATE, TIME or DECIMAL also renders INTEGER (DECIMAL renders DOUBLE)
                new FusedShape(
                    "INT32 INT_16",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.INT32)
                        .as(LogicalTypeAnnotation.intType(16, true))
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, 41),
                    Map.of(DataType.LONG, 41L)
                )
            );
            // Every physical shape that renders DATE_NANOS. A TIME unit's value is a time of day, so its expected
            // millis are one too. The out-of-range TIMESTAMP(MICROS) shape is the one the two-step route nulled.
            case DATE_NANOS -> List.of(
                new FusedShape(
                    "INT64 TIMESTAMP(MICROS)",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.INT64)
                        .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, isoMillis * 1_000L),
                    Map.of(DataType.DATETIME, isoMillis)
                ),
                new FusedShape(
                    "INT64 TIMESTAMP(MICROS) below the nanosecond floor",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.INT64)
                        .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, -14_831_769_600_000_000L), // 1500-01-01T00:00:00Z
                    Map.of(DataType.DATETIME, -14_831_769_600_000L)
                ),
                new FusedShape(
                    "INT64 TIMESTAMP(NANOS)",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.INT64)
                        .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, isoMillis * 1_000_000L),
                    Map.of(DataType.DATETIME, isoMillis)
                ),
                new FusedShape(
                    "INT64 TIME(MICROS)",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.INT64)
                        .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, 45_296_000_000L),
                    Map.of(DataType.DATETIME, 45_296_000L)
                ),
                new FusedShape(
                    "INT64 TIME(NANOS)",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.INT64)
                        .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, 45_296_000_000_000L),
                    Map.of(DataType.DATETIME, 45_296_000L)
                )
            );
            case LONG -> List.of(
                new FusedShape(
                    "INT64",
                    Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("x").named("test_schema"),
                    (g, col) -> g.add(col, isoMillis),
                    Map.of(DataType.DATETIME, isoMillis)
                ),
                // uint32 renders LONG because an unsigned 32-bit value can exceed Integer.MAX_VALUE
                new FusedShape(
                    "INT32 UINT_32",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.INT32)
                        .as(LogicalTypeAnnotation.intType(32, false))
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, 1000),
                    Map.of(DataType.DATETIME, 1000L)
                ),
                // No TIME shape belongs here: all three units render a temporal type, so a declared date over one
                // is DATETIME->DATETIME or the DATE_NANOS narrowing, never the fused long->datetime pair. The three
                // testTime*ReadsAs* cases above pin that rendering.
                // A signed 64-bit annotation is the identity on the value, and the shape whose normalizing loop the
                // optimized engine used to skip
                new FusedShape(
                    "INT64 INT_64",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.INT64)
                        .as(LogicalTypeAnnotation.intType(64, true))
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, isoMillis),
                    Map.of(DataType.DATETIME, isoMillis)
                )
            );
            case KEYWORD -> List.of(
                new FusedShape(
                    "BINARY STRING",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.BINARY)
                        .as(LogicalTypeAnnotation.stringType())
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, isoText),
                    Map.of(DataType.DATETIME, isoMillis, DataType.KEYWORD, new BytesRef(isoText), DataType.TEXT, new BytesRef(isoText))
                ),
                new FusedShape(
                    "BINARY ENUM",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.BINARY)
                        .as(LogicalTypeAnnotation.enumType())
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, isoText),
                    Map.of(DataType.DATETIME, isoMillis, DataType.KEYWORD, new BytesRef(isoText), DataType.TEXT, new BytesRef(isoText))
                ),
                new FusedShape(
                    "BINARY JSON",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.BINARY)
                        .as(LogicalTypeAnnotation.jsonType())
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, isoText),
                    Map.of(DataType.DATETIME, isoMillis, DataType.KEYWORD, new BytesRef(isoText), DataType.TEXT, new BytesRef(isoText))
                ),
                // Legacy writers store text as un-annotated BINARY, which renders KEYWORD just the same
                new FusedShape(
                    "BINARY",
                    Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.BINARY).named("x").named("test_schema"),
                    (g, col) -> g.add(col, isoText),
                    Map.of(DataType.DATETIME, isoMillis, DataType.KEYWORD, new BytesRef(isoText), DataType.TEXT, new BytesRef(isoText))
                ),
                // STRING cannot annotate the fixed-width type, so fixed-width text arrives un-annotated
                new FusedShape(
                    "FIXED_LEN_BYTE_ARRAY",
                    Types.buildMessage()
                        .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                        .length(isoText.length())
                        .named("x")
                        .named("test_schema"),
                    (g, col) -> g.add(col, Binary.fromString(isoText)),
                    Map.of(DataType.DATETIME, isoMillis, DataType.KEYWORD, new BytesRef(isoText), DataType.TEXT, new BytesRef(isoText))
                )
            );
            default -> throw new AssertionError(
                "fused source type "
                    + from.typeName()
                    + " has no physical-shape mapping; wire it into the parquet decode loops and this guard"
            );
        };
    }

    /**
     * Guard: for every {@code fusedInDecode} pair and physical shape, the three routes that can produce a column
     * must produce the same value. There are three -- the vectorized reader, the row-at-a-time reader, and the
     * deferred extractor a plan uses when it materializes a column only for the rows a TopN kept. All three honour
     * {@code fusedInDecode}: the first two consult it directly, the extractor by retyping its column view. A pair
     * one route decodes in one step and another in two answers by plan shape rather than by data.
     * <p>
     * It varies the physical shape only: one required row, a declared column, no format, a strict policy. The
     * formatter, the policy and the declared-vs-inferred gate are pinned by the tests at the end of this
     * class instead.
     * <p>
     * It asserts agreement rather than a particular value, so it stays true of whatever the pairs become; the
     * values themselves are the sibling guard's job.
     */
    public void testEveryFusedInDecodePairAgreesAcrossReadRoutes() throws Exception {
        for (DataType from : DataType.values()) {
            for (DataType to : DataType.values()) {
                if (from == to || DeclaredTypeCoercions.fusedInDecode(from, to) == false || from == DataType.TEXT) {
                    continue;
                }
                for (FusedShape shape : fusedShapesFor(from)) {
                    String pair = from.typeName() + "->" + to.typeName() + " as " + shape.label();
                    byte[] parquetData = createParquetFile(shape.schema(), factory -> {
                        Group g = factory.newGroup();
                        shape.writer().accept(g, "x");
                        return List.of(g);
                    });
                    // A distinct location per shape: footerOf goes through a class-level FooterByteCache, so a
                    // shared one makes a later shape decode against an earlier shape's footer.
                    StorageObject storageObject = createStorageObject(
                        parquetData,
                        "memory://" + shape.label().replace(' ', '_') + ".parquet"
                    );
                    List<Object> perRoute = cellsOnEveryRoute(storageObject, parquetData.length, to, ErrorPolicy.STRICT, pair);
                    assertEquals(
                        "fused pair "
                            + pair
                            + ": the eager vectorized, row-at-a-time and deferred routes must agree; "
                            + "a pair whose one-step decode differs from its two-step equivalent answers by plan shape",
                        List.of(perRoute.get(0), perRoute.get(0), perRoute.get(0)),
                        perRoute
                    );
                }
            }
        }
    }

    /**
     * Reads column {@code x} of {@code storageObject} as {@code to} on each of the three routes that can produce a
     * column -- the vectorized reader, the row-at-a-time reader, and the deferred extractor a plan uses when it
     * materializes a column only for the rows a TopN kept -- and returns one cell per route, in that order.
     *
     * <p>The column is DECLARED on every route, which is what makes a {@link DeclaredTypeCoercions#supports} pair
     * admissible rather than null-filled. The axis that reaches the row-at-a-time copy is
     * {@link ParquetFormatReader#withBaselinePath()} and not the iterator flag: every shape these guards write is
     * flat, and {@code ParquetColumnIterator} builds a {@link PageColumnReader} for every flat column of a row group
     * it reads without a record filter, so the flag alone would run the vectorized dispatch twice and leave the
     * row-at-a-time dispatch unentered.
     *
     * <p>Both route guards call this, so a change to how one of them reads cannot quietly stop applying to the other.
     */
    private List<Object> cellsOnEveryRoute(StorageObject storageObject, int length, DataType to, ErrorPolicy policy, String pair)
        throws Exception {
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", to, false));
        List<Object> perRoute = new ArrayList<>();
        for (String decoder : List.of("pageReader", "rowAtATime")) {
            ParquetFormatReader engine = decoder.equals("rowAtATime")
                ? new ParquetFormatReader(blockFactory).withBaselinePath()
                : new ParquetFormatReader(blockFactory);
            ParquetFormatReader r = (ParquetFormatReader) engine.withDeclaredTypeColumns(Set.of("x"));
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of("x"), 10, 0, length, plannerTypes, policy)
                )
            ) {
                perRoute.add(cellOf(it.next().getBlock(0), to, pair + " (" + decoder + ")"));
            }
        }
        ParquetFormatReader deferred = (ParquetFormatReader) new ParquetFormatReader(blockFactory).withDeclaredTypeColumns(Set.of("x"));
        try (ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, deferred, footerOf(storageObject), policy)) {
            Block[] blocks = extractor.extract(new String[] { "x" }, new DataType[] { to }, new long[] { 0L }, blockFactory);
            try {
                perRoute.add(cellOf(blocks[0], to, pair + " (deferred)"));
            } finally {
                Releasables.close(blocks);
            }
        }
        return perRoute;
    }

    /**
     * Guard: the DEFUSED counterpart of {@link #testEveryFusedInDecodePairAgreesAcrossReadRoutes}. For every pair
     * {@link DeclaredTypeCoercions#supports} admits that {@link DeclaredTypeCoercions#fusedInDecode} does NOT, the
     * three routes must still agree. Such a pair reaches its target by decoding at the file's own type and casting
     * the block, and each route carries its own copy of the decision to do that rather than decode natively:
     * {@code PageColumnReader#readBatch} for the vectorized reader, {@code ParquetColumnDecoding#readListColumn} for
     * the list decode, and the retyped column view {@code ParquetColumnExtractor#extract} builds for the deferred
     * one. A pair one route casts and another decodes natively answers by PLAN SHAPE rather than by data, silently.
     *
     * <p>This is the divergence class the fused guard cannot see: that one varies the pair only inside the fused
     * set, so it is blind to a defused pair handled on one route and not another.
     *
     * <p><b>It is a standing guard, not evidence for any one change.</b> A green here means the routes agree on the
     * defused pairs it reaches; it says nothing about whether any particular commit is correct.
     *
     * <p>What it does NOT reach, measured rather than supposed:
     * <ul>
     *   <li>One required row, one row group, position {@code {0}} -- so {@code readBatchSparse} takes its
     *       {@code survivorCount == sourceRows} early return and the multi-run path, {@code BlockChunks.concat} over
     *       cast chunks, multi-bucket stitching and replayed positions are never entered.</li>
     *   <li>Of its cells, the ones whose only sample value cannot convert are null on all three routes and so cannot
     *       tell a correct route from one that null-fills; every {@code keyword} target below {@code date} is such a
     *       cell, the sample being an ISO date string. Count them with
     *       {@code cellsOnEveryRoute(...).get(0) == null} if the proportion matters.</li>
     *   <li>{@link ErrorPolicy#PERMISSIVE} only, so it says nothing about a strict read -- see
     *       {@link #testDeferredDefusedPairFailsTheReadUnderAStrictPolicy}.</li>
     *   <li>Flat shapes only, {@code fusedShapesFor} writing no list: the LIST decode loop's own copy of the
     *       decision is pinned by {@link #testDeferredDefusedListPairAgreesWithTheEagerRoutes} instead.</li>
     *   <li>Agreement, not values. A mutation that breaks all three routes identically passes.</li>
     * </ul>
     *
     * <p>The {@code from} types are named here rather than taken from {@code DataType.values()} because
     * {@link #fusedShapesFor} throws for a source it has no shape for; the four named are the ones it knows, and
     * {@code DOUBLE}, {@code BOOLEAN}, {@code DATETIME} and {@code UNSIGNED_LONG} are rendered by Parquet and not
     * covered. The pair count is asserted non-zero so the enumeration cannot go vacuous if the two predicates move
     * together.
     */
    public void testEveryDefusedSupportedPairAgreesAcrossReadRoutes() throws Exception {
        List<DataType> shapedSources = List.of(DataType.INTEGER, DataType.LONG, DataType.DATE_NANOS, DataType.KEYWORD);
        int pairsChecked = 0;
        for (DataType from : shapedSources) {
            for (DataType to : DataType.values()) {
                if (from == to || DeclaredTypeCoercions.supports(from, to) == false || DeclaredTypeCoercions.fusedInDecode(from, to)) {
                    continue;
                }
                for (FusedShape shape : fusedShapesFor(from)) {
                    String pair = from.typeName() + "->" + to.typeName() + " as " + shape.label();
                    byte[] parquetData = createParquetFile(shape.schema(), factory -> {
                        Group g = factory.newGroup();
                        shape.writer().accept(g, "x");
                        return List.of(g);
                    });
                    // A distinct location per shape: footerOf goes through a class-level FooterByteCache, so a
                    // shared one makes a later shape decode against an earlier shape's footer.
                    StorageObject storageObject = createStorageObject(
                        parquetData,
                        "memory://defused_" + shape.label().replace(' ', '_') + ".parquet"
                    );
                    List<Object> perRoute = cellsOnEveryRoute(storageObject, parquetData.length, to, ErrorPolicy.PERMISSIVE, pair);
                    String message = "defused pair "
                        + pair
                        + ": the eager vectorized, row-at-a-time and deferred routes must agree; a pair one route "
                        + "casts and another decodes natively answers by plan shape";
                    // Pairwise rather than through List.of, which rejects the nulls a genuinely uncoercible value
                    // produces under PERMISSIVE.
                    assertEquals(message + " (rowAtATime vs pageReader)", perRoute.get(0), perRoute.get(1));
                    assertEquals(message + " (deferred vs pageReader)", perRoute.get(0), perRoute.get(2));
                    pairsChecked++;
                }
            }
        }
        assertThat(
            "no defused supported pair was exercised, so this guard asserted nothing; supports and fusedInDecode "
                + "have converged or the shaped-source list reaches neither",
            pairsChecked,
            greaterThan(0)
        );
    }

    /**
     * The LIST decode loop carries its own copy of the fuse-or-cast decision, and the deferred route reaches it
     * through a retyped view exactly as the flat one does. A declared {@code LIST<int64>} read as {@code integer} is
     * defused -- {@code supports(LONG, INTEGER)} holds, {@code fusedInDecode} rejects it -- so
     * {@code readListColumn} must recurse at the file's element type and cast, on the deferred route as on the eager
     * ones, element by element.
     *
     * <p>Skipping the retype for a repeated column leaves every flat case in this class passing, so that half of
     * it is pinned by the list tests alone -- three others here red on the same mutation. What this one adds is the
     * assertion on the decoded elements rather than on agreement between the routes, so a mutation that breaks all
     * three routes alike still fails it.
     */
    public void testDeferredDefusedListPairAgreesWithTheEagerRoutes() throws Exception {
        Type listType = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT64).named("v");
        MessageType schema = new MessageType("test_schema", listType);
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            Group l1 = g1.addGroup("v");
            l1.addGroup("list").append("element", 7L);
            l1.addGroup("list").append("element", -9L);
            Group g2 = factory.newGroup();
            Group l2 = g2.addGroup("v");
            l2.addGroup("list").append("element", 11L);
            return List.of(g1, g2);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://defused_list_int64.parquet");
        List<DatasetField> asInteger = List.of(datasetColumn("v", DataType.INTEGER, false));

        List<List<Integer>> perRoute = new ArrayList<>();
        for (String decoder : List.of("pageReader", "rowAtATime")) {
            ParquetFormatReader engine = decoder.equals("rowAtATime")
                ? new ParquetFormatReader(blockFactory).withBaselinePath()
                : new ParquetFormatReader(blockFactory);
            ParquetFormatReader r = (ParquetFormatReader) engine.withDeclaredTypeColumns(Set.of("v"));
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of("v"), 10, 0, parquetData.length, asInteger, ErrorPolicy.PERMISSIVE)
                )
            ) {
                perRoute.add(intElementsOf(it.next().getBlock(0), decoder));
            }
        }
        ParquetFormatReader deferred = (ParquetFormatReader) new ParquetFormatReader(blockFactory).withDeclaredTypeColumns(Set.of("v"));
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, deferred, footerOf(storageObject), ErrorPolicy.PERMISSIVE)
        ) {
            Block[] blocks = extractor.extract(
                new String[] { "v" },
                new DataType[] { DataType.INTEGER },
                new long[] { 0L, 1L },
                blockFactory
            );
            try {
                perRoute.add(intElementsOf(blocks[0], "deferred"));
            } finally {
                Releasables.close(blocks);
            }
        }
        List<Integer> expected = List.of(7, -9, 11);
        for (int i = 0; i < perRoute.size(); i++) {
            assertEquals("route " + i + " must narrow every element of the declared list: " + perRoute, expected, perRoute.get(i));
        }
    }

    /** Every element of an {@code IntBlock}, flattened across positions, for comparing one route against another. */
    private static List<Integer> intElementsOf(Block block, String where) {
        assertTrue(where + ": expected an IntBlock, got " + block.getClass().getSimpleName(), block instanceof IntBlock);
        IntBlock ints = (IntBlock) block;
        List<Integer> out = new ArrayList<>();
        for (int p = 0; p < ints.getPositionCount(); p++) {
            int first = ints.getFirstValueIndex(p);
            for (int v = 0; v < ints.getValueCount(p); v++) {
                out.add(ints.getInt(first + v));
            }
        }
        return out;
    }

    /**
     * A defused pair on the deferred route follows the error policy, and under a STRICT policy a value the target
     * cannot hold FAILS the read rather than nulling the cell. The sink the decode loop is handed decides this:
     * {@code castBlockWarnings()} is null under strict so {@code castBlock} propagates, where the always-live
     * {@code coercionWarnings()} would null and continue -- a difference invisible to any permissive test, which is
     * why the route-agreement guards cannot see it.
     *
     * <p>{@code 2_147_483_648} is one past {@code Integer.MAX_VALUE}, so the narrowing fails on that value alone.
     */
    public void testDeferredDefusedPairFailsTheReadUnderAStrictPolicy() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("v", 2_147_483_648L);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://defused_strict_int64.parquet");
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(
                storageObject,
                declaredReader("v"),
                footerOf(storageObject),
                ErrorPolicy.STRICT
            )
        ) {
            InvalidArgumentException e = expectThrows(
                InvalidArgumentException.class,
                () -> Releasables.close(
                    extractor.extract(new String[] { "v" }, new DataType[] { DataType.INTEGER }, new long[] { 0L }, blockFactory)
                )
            );
            assertThat(e.getMessage(), containsString("column [v]"));
            assertThat(e.getMessage(), containsString("cannot read [long] as [integer]"));
            assertThat(e.getMessage(), containsString("out of range for an integer"));
        }
    }

    /**
     * The deferred route's multi-run, multi-bucket path, with a two-step conversion on it. This is the code whose
     * behaviour the retype moved: the cast used to run once on the stitched column and now runs inside each
     * contiguous run, with the pieces joined by {@code BlockChunks.concat}.
     *
     * <p>Every other deferred test here asks for one row, two adjacent rows, or one row three times, which takes
     * {@code readBatchSparse}'s {@code survivorCount == sourceRows} return or its contiguous fast path and a single
     * bucket. This one spans row groups with gaps between the survivors, so the general run loop and the
     * cross-bucket stitch both run, and two of the requested values do not fit {@code integer} -- so one run's cast
     * yields a null and {@code concat} has to join a nulled chunk to populated ones. One position is requested
     * twice, which exercises the gather replay.
     */
    public void testDeferredDefusedPairAcrossRunsAndRowGroups() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("v")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("pad")
            .named("test_schema");

        int rows = 2000;
        long tooBig = 2_147_483_648L;
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        String padding = "x".repeat(200);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(4 * 1024L)
                .withPageSize(512)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = groupFactory.newGroup();
                g.add("v", i == 700 || i == 1500 ? tooBig : (long) i);
                g.add("pad", padding);
                writer.write(g);
            }
        }
        byte[] parquetData = outputStream.toByteArray();
        StorageObject storageObject = createStorageObject(parquetData, "memory://defused_multirun.parquet");

        // More than one row group, or the cross-bucket half of this test is vacuous.
        ParquetMetadata footer = footerOf(storageObject);
        assertThat("need several row groups for the multi-bucket path", footer.getBlocks().size(), greaterThan(1));

        ParquetFormatReader reader = declaredReader("v");
        // Gaps between survivors, spanning row groups, with 701 asked for twice.
        long[] positions = new long[] { 5L, 700L, 701L, 701L, 1500L, 1990L };
        try (ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footer, ErrorPolicy.PERMISSIVE)) {
            Block[] blocks = extractor.extract(new String[] { "v" }, new DataType[] { DataType.INTEGER }, positions, blockFactory);
            try {
                IntBlock out = (IntBlock) blocks[0];
                assertEquals("one output position per requested position", positions.length, out.getPositionCount());
                List<Object> actual = new ArrayList<>();
                for (int p = 0; p < out.getPositionCount(); p++) {
                    actual.add(out.isNull(p) ? null : out.getInt(out.getFirstValueIndex(p)));
                }
                // 700 and 1500 hold 2^31, which `integer` cannot take, so those cells null under PERMISSIVE.
                assertEquals(Arrays.asList(5, null, 701, 701, null, 1990), actual);
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    /** The single cell of a one-row block, as a comparable value, or {@code null} when the position is null. */
    private static Object cellOf(Block block, DataType type, String where) {
        assertEquals(where, 1, block.getPositionCount());
        if (block.isNull(0)) {
            return null;
        }
        return switch (type) {
            case LONG, DATETIME, DATE_NANOS, UNSIGNED_LONG -> ((LongBlock) block).getLong(0);
            case INTEGER -> ((IntBlock) block).getInt(0);
            case DOUBLE -> ((DoubleBlock) block).getDouble(0);
            case BOOLEAN -> ((BooleanBlock) block).getBoolean(0);
            case KEYWORD, TEXT -> ((BytesRefBlock) block).getBytesRef(0, new BytesRef()).utf8ToString();
            default -> throw new AssertionError(where + ": no cell arm for " + type.typeName());
        };
    }

    /**
     * Guard: every {@code DeclaredTypeCoercions.fusedInDecode} pair must decode NATIVELY in this reader -- a fused pair
     * is never routed through {@code castBlock}, so a pair wired into only one reader's decode loops would silent-null
     * (or garbage-decode) in the other. It must do so for every PHYSICAL shape that renders the pair's {@code from}
     * type: the predicate is keyed on ESQL types while the decode arms see Parquet primitives, and nothing else forces
     * the two keyings to agree. Both decoders are exercised, since each carries its own copy of the dispatch, and the
     * axis that reaches the second one is {@link ParquetFormatReader#withBaselinePath()} rather than the iterator
     * flag: every shape here is flat, and {@code ParquetColumnIterator} builds a {@link PageColumnReader} for every
     * flat column of a row group it reads without a record filter, so the flag alone would run the vectorized
     * dispatch twice and leave the row-at-a-time copy -- the one this guard exists to protect -- unentered.
     *
     * <p>Enumerates the fused pairs mechanically, from {@code DataType.values()} crossed with itself, so a NEW fused
     * pair fails loudly until its author wires the native arm (in BOTH readers -- the ORC suite carries the twin of
     * this guard) and gives it a shape in {@link #fusedShapesFor}. The shapes themselves are enumerated by hand, with
     * the consequences stated there.
     */
    public void testEveryFusedInDecodePairDecodesNatively() throws Exception {
        for (DataType from : DataType.values()) {
            for (DataType to : DataType.values()) {
                if (from == to || DeclaredTypeCoercions.fusedInDecode(from, to) == false) {
                    continue;
                }
                if (from == DataType.TEXT) {
                    continue; // no parquet physical type maps to TEXT; the pair is unreachable from a file
                }
                for (FusedShape shape : fusedShapesFor(from)) {
                    String pair = from.typeName() + "->" + to.typeName() + " as " + shape.label();
                    Object expected = shape.expected().get(to);
                    assertNotNull("fused pair " + pair + " has no expected value in this guard", expected);
                    byte[] parquetData = createParquetFile(shape.schema(), factory -> {
                        Group g = factory.newGroup();
                        shape.writer().accept(g, "x");
                        return List.of(g);
                    });
                    List<DatasetField> plannerTypes = List.of(datasetColumn("x", to, false));
                    // Per-shape location, for the footer-cache reason given on the agreement guard above.
                    StorageObject storageObject = createStorageObject(
                        parquetData,
                        "memory://" + shape.label().replace(' ', '_') + ".parquet"
                    );
                    for (String decoder : List.of("pageReader", "rowAtATime")) {
                        ParquetFormatReader engine = decoder.equals("rowAtATime")
                            ? new ParquetFormatReader(blockFactory).withBaselinePath()
                            : new ParquetFormatReader(blockFactory);
                        ParquetFormatReader r = (ParquetFormatReader) engine.withDeclaredTypeColumns(Set.of("x"));
                        try (
                            CloseableIterator<Page> it = r.readRange(
                                storageObject,
                                new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
                            )
                        ) {
                            Page page = it.next();
                            String where = pair + " (" + decoder + ")";
                            assertEquals(where, 1, page.getPositionCount());
                            assertFalse("fused pair " + where + " must decode natively, not silent-null", page.getBlock(0).isNull(0));
                            switch (to) {
                                case LONG, DATETIME -> assertEquals(where, expected, ((LongBlock) page.getBlock(0)).getLong(0));
                                case KEYWORD, TEXT -> assertEquals(
                                    where,
                                    expected,
                                    ((BytesRefBlock) page.getBlock(0)).getBytesRef(0, new BytesRef())
                                );
                                default -> throw new AssertionError("fused pair " + where + " has no expected-value arm in this guard");
                            }
                        }
                    }
                }
            }
        }
        assertTrue("native fused decodes must not warn", drainWarnings().isEmpty());
    }

    public void testSchemaMismatchBooleanVsDoubleReturnsNullsOnReadRange() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.BOOLEAN).named("x").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("x", true);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader r = new ParquetFormatReader(blockFactory);
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.DOUBLE, false));
        try (
            CloseableIterator<Page> it = r.readRange(
                storageObject,
                new RangeReadContext(List.of("x"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            assertTrue(page.getBlock(0).isNull(0));
        }
    }

    /**
     * Schema-vs-planner mismatch is a "skip and resume" path: the column is silently null-replaced.
     * Confirm that, on top of the {@code logger.warn} we keep, the reader emits a response Warning
     * header so clients see the same information they get for other recoverable ES|QL warnings.
     */
    public void testSchemaMismatchEmitsResponseWarningHeader() throws Exception {
        // A pair even ingest cannot coerce (a number has no ip form) keeps the whole-column null + Warning fallback.
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("x").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("x", 42);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "s3://bucket/warn.parquet");
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.IP, false));
        try (
            CloseableIterator<Page> iterator = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("x"), 100, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertTrue(page.getBlock(0).isNull(0));
        }

        List<String> warnings = drainWarnings();
        // 1 summary + 1 detail
        assertEquals("Expected summary + 1 detail, got: " + warnings, 2, warnings.size());
        assertTrue("Summary should mention the file path, got: " + warnings.get(0), warnings.get(0).contains("warn.parquet"));
        assertEquals("column [x]: [integer] in the file, [ip] in the query", warnings.get(1));
    }

    private List<String> drainWarnings() {
        List<String> raw = threadContext.getResponseHeaders().getOrDefault("Warning", List.of());
        List<String> messages = raw.stream().map(s -> HeaderWarning.extractWarningValueFromWarningHeader(s, false)).toList();
        threadContext.stashContext();
        return messages;
    }

    /**
     * Same schema-mismatch scenario as {@link #testSchemaMismatchEmitsResponseWarningHeader}, but
     * through {@link ParquetFormatReader#read(StorageObject, FormatReadContext)} with a
     * {@link FormatReadContext#informationalWarningSink()} supplied: the mismatch warning must route through the
     * sink instead of {@link HeaderWarning}, since {@code read} can be invoked from a background
     * reader thread whose thread-local response headers never reach the client (see
     * {@code SkipWarnings}).
     */
    public void testSchemaMismatchRoutesThroughWarningSinkWhenSupplied() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("x").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("x", 42);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "s3://bucket/warn.parquet");
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<DatasetField> plannerTypes = List.of(datasetColumn("x", DataType.KEYWORD, false));
        List<String> sunk = new ArrayList<>();

        try (
            CloseableIterator<Page> iterator = reader.read(
                storageObject,
                FormatReadContext.builder().batchSize(100).readSchema(plannerTypes).informationalWarningSink(sunk::add).build()
            )
        ) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertTrue(page.getBlock(0).isNull(0));
        }

        // 1 summary + 1 detail
        assertEquals("Expected summary + 1 detail, got: " + sunk, 2, sunk.size());
        assertTrue("Summary should mention the file path, got: " + sunk.get(0), sunk.get(0).contains("warn.parquet"));
        assertTrue("Detail should mention column [x], got: " + sunk.get(1), sunk.get(1).contains("column [x]"));
        assertTrue("no message should reach the thread-local response headers", drainWarnings().isEmpty());
    }

    public void testReadRangeSelectsCorrectRowGroups() throws Exception {
        byte[] parquetData = createWideMultiRowGroupFile(500);

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Need at least 2 ranges for this test, got " + ranges.size(), ranges.size() >= 2);

        int totalRowsFromRanges = 0;
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            long rangeStart = range.offset();
            long rangeEnd = rangeStart + range.length();
            try (
                CloseableIterator<Page> iterator = reader.readRange(
                    storageObject,
                    new RangeReadContext(null, 1000, rangeStart, rangeEnd, List.of(), ErrorPolicy.STRICT)
                )
            ) {
                while (iterator.hasNext()) {
                    Page page = iterator.next();
                    totalRowsFromRanges += page.getPositionCount();
                }
            }
        }

        int totalRowsDirect = 0;
        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 1000)) {
            while (iterator.hasNext()) {
                totalRowsDirect += iterator.next().getPositionCount();
            }
        }
        assertEquals("Reading all ranges should produce the same total as a full read", totalRowsDirect, totalRowsFromRanges);
    }

    /**
     * Regression test for a row over-read bug: row groups must map to exactly one split.
     * Previously {@code SplitRange.length} was built from
     * {@code BlockMetaData.getTotalByteSize()} (uncompressed size), causing ranges to overlap
     * in byte space. Parquet's {@code withRange(rangeStart, rangeEnd)} filter then selected
     * each row group from multiple adjacent splits, producing duplicate rows on read.
     * <p>
     * Constructs a multi-row-group Snappy-compressed Parquet file (where uncompressed is
     * meaningfully larger than compressed), verifies the split set is non-overlapping in
     * byte space, and verifies that reading every split exactly once sums to the true row
     * count with no duplication and no drops.
     */
    public void testReadRangeCoverageIsExactlyOneRowCountTotal() throws Exception {
        int numRows = 5_000;
        byte[] parquetData = createCompressibleMultiRowGroupFile(numRows, CompressionCodecName.SNAPPY);

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Need at least 3 ranges for this regression test, got " + ranges.size(), ranges.size() >= 3);

        // Byte ranges must be sorted and non-overlapping (end_i <= start_{i+1}).
        long lastEnd = Long.MIN_VALUE;
        for (RangeAwareFormatReader.SplitRange r : ranges) {
            assertTrue("Range length must be positive", r.length() > 0);
            assertTrue(
                "Ranges must be sorted and non-overlapping: offset=" + r.offset() + ", previous end=" + lastEnd,
                r.offset() >= lastEnd
            );
            lastEnd = r.offset() + r.length();
        }

        // Sum rows emitted across all splits and compare to the true row count.
        int totalRowsFromRanges = 0;
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            long rangeStart = range.offset();
            long rangeEnd = rangeStart + range.length();
            try (
                CloseableIterator<Page> iterator = reader.readRange(
                    storageObject,
                    new RangeReadContext(null, 1000, rangeStart, rangeEnd, List.of(), ErrorPolicy.STRICT)
                )
            ) {
                while (iterator.hasNext()) {
                    totalRowsFromRanges += iterator.next().getPositionCount();
                }
            }
        }

        assertEquals("Sum of rows across splits must equal the row count written", numRows, totalRowsFromRanges);
    }

    /**
     * Verifies that cross-split footer caching via {@link RangeReadContext#fileContext()} produces
     * correct results. Simulates the {@code AsyncExternalSourceOperatorFactory} pattern: the first
     * split parses the footer and caches it; subsequent splits reuse the cached footer. Row counts
     * and values must match a non-cached full read.
     */
    public void testCrossSlitFooterCachingProducesCorrectResults() throws Exception {
        int numRows = 5_000;
        byte[] parquetData = createCompressibleMultiRowGroupFile(numRows, CompressionCodecName.SNAPPY);
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Need multiple ranges to exercise caching", ranges.size() >= 2);

        Object cachedFileContext = null;
        int cachedTotalRows = 0;
        Set<Long> cachedIds = new HashSet<>();

        for (RangeAwareFormatReader.SplitRange range : ranges) {
            RangeReadContext ctx = new RangeReadContext(
                null,
                1000,
                range.offset(),
                range.offset() + range.length(),
                List.of(),
                ErrorPolicy.STRICT
            );
            if (cachedFileContext != null) {
                ctx.setFileContext(cachedFileContext);
            }
            try (CloseableIterator<Page> iterator = reader.readRange(storageObject, ctx)) {
                while (iterator.hasNext()) {
                    Page page = iterator.next();
                    LongBlock ids = (LongBlock) page.getBlock(0);
                    for (int row = 0; row < page.getPositionCount(); row++) {
                        cachedIds.add(ids.getLong(row));
                    }
                    cachedTotalRows += page.getPositionCount();
                }
            }
            assertNotNull("fileContext should be set after readRange", ctx.fileContext());
            cachedFileContext = ctx.fileContext();
        }

        assertEquals("Footer-cached row count must match written rows", numRows, cachedTotalRows);
        assertEquals("Footer-cached ids must cover all rows (no duplicates, no drops)", numRows, cachedIds.size());
    }

    /**
     * Regression test for #147691: concurrent {@code readRange} calls on a single shared
     * {@link ParquetFormatReader} must not corrupt the codec factory it caches internally.
     * <p>
     * In production {@code AsyncExternalSourceOperatorFactory} hands a single {@code ParquetFormatReader}
     * to multiple driver threads, each reading a distinct row-group split. Every split decodes
     * column chunks via the reader's shared {@link PlainCompressionCodecFactory}, so
     * {@link PlainCompressionCodecFactory#getDecompressor} runs concurrently for the same codec.
     * An earlier implementation backed the lookup with an unsynchronized {@code HashMap}, which
     * raced under load (typically as {@code ConcurrentModificationException} from
     * {@code computeIfAbsent}, but the symptom is non-deterministic).
     * <p>
     * We additionally collect the {@code id} value of every emitted row into a shared set, so a
     * silently-corrupted decode (e.g. plausible-looking but wrong INT64s after a torn snappy
     * block) is caught as a duplicate or missing id rather than only via the row count.
     */
    public void testConcurrentReadRangeAcrossRowGroupsDoesNotCorruptCodecFactory() throws Exception {
        int numRows = 10_000;
        // 8 KB row-group target with highly-compressible payload reliably produces several
        // row groups; the assertion below pins the invariant in case writer defaults change.
        byte[] parquetData = createCompressibleMultiRowGroupFile(numRows, CompressionCodecName.SNAPPY);
        StorageObject storageObject = createStorageObject(parquetData);

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertThat("Test needs multiple row groups to exercise concurrency", ranges.size(), greaterThan(2));

        AtomicInteger totalRows = new AtomicInteger();
        Set<Long> observedIds = new HashSet<>();

        startInParallel(ranges.size(), i -> {
            RangeAwareFormatReader.SplitRange range = ranges.get(i);
            long rangeStart = range.offset();
            long rangeEnd = rangeStart + range.length();
            List<Long> idsForSplit = new ArrayList<>();
            try (
                CloseableIterator<Page> iterator = reader.readRange(
                    storageObject,
                    new RangeReadContext(null, 500, rangeStart, rangeEnd, List.of(), ErrorPolicy.STRICT)
                )
            ) {
                while (iterator.hasNext()) {
                    Page page = iterator.next();
                    LongBlock ids = (LongBlock) page.getBlock(0);
                    for (int row = 0; row < page.getPositionCount(); row++) {
                        idsForSplit.add(ids.getLong(row));
                    }
                    totalRows.addAndGet(page.getPositionCount());
                    page.releaseBlocks();
                }
            } catch (IOException e) {
                throw new AssertionError("readRange failed for split [" + rangeStart + "," + rangeEnd + ")", e);
            }
            // Single bulk synchronization per split rather than per-row contention.
            synchronized (observedIds) {
                for (Long id : idsForSplit) {
                    assertTrue("duplicate id [" + id + "] across splits", observedIds.add(id));
                }
            }
        });

        assertEquals("All splits combined must yield every row exactly once", numRows, totalRows.get());
        assertEquals("Observed ids must cover the full row range", numRows, observedIds.size());
    }

    /**
     * End-to-end test: reads a multi-row-group Parquet file with a filter via {@code read()},
     * then reads via per-range {@code readRange()} with the same filter. Asserts the union of
     * range reads produces identical rows to the full read.
     */
    public void testReadRangeWithFilterProducesCorrectResults() throws Exception {
        byte[] parquetData = createWideMultiRowGroupFile(500);
        StorageObject storageObject = createStorageObject(parquetData);
        FilterPredicate filter = FilterApi.gt(FilterApi.longColumn("id"), -1L);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withPushedFilter(FilterCompat.get(filter));

        List<String> fullRows = collectIdPayloadRows(reader.read(storageObject, null, 500));

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Need at least 2 ranges for this test, got " + ranges.size(), ranges.size() >= 2);
        List<String> rangeRows = collectRangeRows(reader, storageObject, ranges);

        assertEquals(fullRows.size(), rangeRows.size());
        Comparator<String> byId = Comparator.comparingLong(s -> Long.parseLong(s.split("\\|", 2)[0]));
        fullRows.sort(byId);
        rangeRows.sort(byId);
        assertEquals(fullRows, rangeRows);
    }

    public void testReadRangeBaselineNoFilter() throws Exception {
        byte[] parquetData = createWideMultiRowGroupFile(500);
        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, false);

        List<String> fullRows = collectIdPayloadRows(reader.read(storageObject, null, 500));

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Need at least 2 ranges for this test, got " + ranges.size(), ranges.size() >= 2);
        List<String> rangeRows = collectRangeRows(reader, storageObject, ranges);

        assertEquals(fullRows.size(), rangeRows.size());
        Comparator<String> byId = Comparator.comparingLong(s -> Long.parseLong(s.split("\\|", 2)[0]));
        fullRows.sort(byId);
        rangeRows.sort(byId);
        assertEquals(fullRows, rangeRows);
    }

    public void testReadRangeBaselineWithFilterProducesCorrectResults() throws Exception {
        byte[] parquetData = createWideMultiRowGroupFile(500);
        StorageObject storageObject = createStorageObject(parquetData);
        FilterPredicate filter = FilterApi.gt(FilterApi.longColumn("id"), -1L);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, false).withPushedFilter(FilterCompat.get(filter));

        List<String> fullRows = collectIdPayloadRows(reader.read(storageObject, null, 500));

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Need at least 2 ranges for this test, got " + ranges.size(), ranges.size() >= 2);
        List<String> rangeRows = collectRangeRows(reader, storageObject, ranges);

        assertEquals(fullRows.size(), rangeRows.size());
        Comparator<String> byId = Comparator.comparingLong(s -> Long.parseLong(s.split("\\|", 2)[0]));
        fullRows.sort(byId);
        rangeRows.sort(byId);
        assertEquals(fullRows, rangeRows);
    }

    private static List<String> collectIdPayloadRows(CloseableIterator<Page> iterator) throws IOException {
        List<String> rows = new ArrayList<>();
        try (iterator) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                LongBlock ids = (LongBlock) page.getBlock(0);
                BytesRefBlock payloads = (BytesRefBlock) page.getBlock(1);
                BytesRef scratch = new BytesRef();
                for (int row = 0; row < page.getPositionCount(); row++) {
                    rows.add(ids.getLong(row) + "|" + payloads.getBytesRef(row, scratch).utf8ToString());
                }
            }
        }
        return rows;
    }

    private static List<String> collectRangeRows(
        ParquetFormatReader reader,
        StorageObject storageObject,
        List<RangeAwareFormatReader.SplitRange> ranges
    ) throws IOException {
        List<String> rows = new ArrayList<>();
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            long rangeStart = range.offset();
            long rangeEnd = rangeStart + range.length();
            rows.addAll(
                collectIdPayloadRows(
                    reader.readRange(storageObject, new RangeReadContext(null, 500, rangeStart, rangeEnd, List.of(), ErrorPolicy.STRICT))
                )
            );
        }
        return rows;
    }

    // --- Test helpers ---

    /**
     * Creates a multi-row-group Parquet file whose uncompressed row-group sizes are meaningfully
     * larger than the on-disk compressed sizes. The payload is a highly repetitive string, so
     * codecs such as Snappy compress it dramatically. Used to exercise the split-range length
     * contract (compressed bytes) vs uncompressed byte reporting in Parquet metadata.
     */
    private byte[] createCompressibleMultiRowGroupFile(int numRows, CompressionCodecName codec) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("test_schema");

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);

        // Highly compressible: 512 bytes of a single character.
        String payload = "a".repeat(512);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(codec)
                .withRowGroupSize(8 * 1024L)
                .withPageSize(512)
                .build()
        ) {
            for (int i = 0; i < numRows; i++) {
                Group g = groupFactory.newGroup();
                g.add("id", (long) i);
                g.add("payload", payload);
                writer.write(g);
            }
        }
        return outputStream.toByteArray();
    }

    private static byte[] toFloat16Bytes(float value) {
        short float16 = Float.floatToFloat16(value);
        byte[] bytes = new byte[2];
        bytes[0] = (byte) (float16 & 0xFF);
        bytes[1] = (byte) ((float16 >> 8) & 0xFF);
        return bytes;
    }

    private static byte[] toUuidBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    private static byte[] toFixedLenDecimal(long unscaledValue, int fixedLen) {
        byte[] unscaledBytes = BigInteger.valueOf(unscaledValue).toByteArray();
        byte[] padded = new byte[fixedLen];
        byte fill = unscaledValue < 0 ? (byte) 0xFF : (byte) 0x00;
        Arrays.fill(padded, fill);
        System.arraycopy(unscaledBytes, 0, padded, fixedLen - unscaledBytes.length, unscaledBytes.length);
        return padded;
    }

    @FunctionalInterface
    private interface GroupCreator {
        List<Group> create(SimpleGroupFactory factory);
    }

    /**
     * Creates a Parquet file with wide rows (INT64 id + 200-char BINARY payload) and a small
     * row group size to guarantee multiple row groups in the output.
     */
    private byte[] createWideMultiRowGroupFile(int numRows) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("test_schema");

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);

        String padding = "x".repeat(200);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(4 * 1024L)
                .withPageSize(512)
                .build()
        ) {
            for (int i = 0; i < numRows; i++) {
                Group g = groupFactory.newGroup();
                g.add("id", (long) i);
                g.add("payload", "row-" + i + "-" + padding);
                writer.write(g);
            }
        }
        return outputStream.toByteArray();
    }

    private byte[] createParquetFile(MessageType schema, GroupCreator groupCreator) throws IOException {
        return createParquetFile(schema, groupCreator, CompressionCodecName.UNCOMPRESSED);
    }

    private byte[] createParquetFile(MessageType schema, GroupCreator groupCreator, CompressionCodecName codec) throws IOException {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

        OutputFile outputFile = createOutputFile(outputStream);

        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        List<Group> groups = groupCreator.create(groupFactory);

        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(codec)
                .build()
        ) {
            for (Group group : groups) {
                writer.write(group);
            }
        }

        return outputStream.toByteArray();
    }

    /**
     * Writes {@code schema} with the given writer version and no dictionary. Under {@code PARQUET_2_0} parquet-java
     * stores a FIXED_LEN_BYTE_ARRAY column as DELTA_BYTE_ARRAY without checking a value's width, which is how a test
     * puts a value of the wrong width in a file.
     */
    private byte[] createParquetFileWithoutDictionary(
        MessageType schema,
        ParquetProperties.WriterVersion version,
        GroupCreator groupCreator
    ) throws IOException {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        List<Group> groups = groupCreator.create(new SimpleGroupFactory(schema));
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withWriterVersion(version)
                .withDictionaryEncoding(false)
                .build()
        ) {
            for (Group group : groups) {
                writer.write(group);
            }
        }
        return outputStream.toByteArray();
    }

    private static OutputFile createOutputFile(ByteArrayOutputStream outputStream) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return new PositionOutputStream() {
                    private long position = 0;

                    @Override
                    public long getPos() {
                        return position;
                    }

                    @Override
                    public void write(int b) throws IOException {
                        outputStream.write(b);
                        position++;
                    }

                    @Override
                    public void write(byte[] b, int off, int len) throws IOException {
                        outputStream.write(b, off, len);
                        position += len;
                    }

                    @Override
                    public void close() throws IOException {
                        outputStream.close();
                    }
                };
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return create(blockSizeHint);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }

            @Override
            public String getPath() {
                return "memory://test.parquet";
            }
        };
    }

    /** Trailer {@code F+8} from the last eight bytes of a Parquet file. */
    private static int parquetFooterRegion(byte[] parquet) {
        int footerLength = ByteBuffer.wrap(parquet, parquet.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        return footerLength + 8;
    }

    /** Trailing {@code PAR1} plus little-endian footer length; rest zeros. */
    private static byte[] syntheticParquetTail(int fileLen, int footerLength) {
        byte[] data = new byte[fileLen];
        ByteBuffer.wrap(data, fileLen - 8, 4).order(ByteOrder.LITTLE_ENDIAN).putInt(footerLength);
        data[fileLen - 4] = 'P';
        data[fileLen - 3] = 'A';
        data[fileLen - 2] = 'R';
        data[fileLen - 1] = '1';
        return data;
    }

    /**
     * Allocates through {@code factory} (so a {@link LimitedBreaker} can trip) and fills a suffix of
     * {@code data}. The delivered buffer has {@code remaining()} equal to the bytes copied, matching
     * the {@link StorageObject#readBytesAsync} contract.
     */
    private static DirectReadBuffer allocateFilledWindow(byte[] data, long position, long length, DirectBufferFactory factory)
        throws IOException {
        int pos = (int) position;
        int len = (int) Math.min(length, Math.max(0, (long) data.length - pos));
        DirectReadBuffer drb = factory.allocateWritableWindow((int) length);
        try {
            ByteBuffer buf = drb.buffer();
            if (len > 0) {
                buf.put(data, pos, len);
            }
            buf.position(0).limit(len);
            DirectReadBuffer delivered = drb;
            drb = null;
            return delivered;
        } finally {
            if (drb != null) {
                drb.close();
            }
        }
    }

    /**
     * Distinct {@link StorageObject} per caller: same path and bytes so footer keys collide, but
     * {@code readBytesAsync} is held on {@code release} so sequential attaches coalesce into one GET.
     * When {@code failFirst} is true the first GET fails after the latch, later GETs succeed.
     */
    private static StorageObject gatedAsyncStorageObject(
        byte[] data,
        String locationUri,
        ExecutorService pool,
        AtomicInteger asyncReadCount,
        CountDownLatch release,
        @Nullable AtomicBoolean failFirst
    ) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                throw new AssertionError("coalesced footer load must not fall back to newStream");
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new AssertionError("coalesced footer load must not fall back to newStream");
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor ignored,
                ActionListener<DirectReadBuffer> listener
            ) {
                int get = asyncReadCount.incrementAndGet();
                pool.execute(() -> {
                    try {
                        if (release.await(30, TimeUnit.SECONDS) == false) {
                            listener.onFailure(new IllegalStateException("timed out waiting to release footer GET"));
                            return;
                        }
                        if (get == 1 && failFirst != null && failFirst.compareAndSet(true, false)) {
                            listener.onFailure(new IOException("injected leader GET failure"));
                            return;
                        }
                        listener.onResponse(allocateFilledWindow(data, position, length, factory));
                    } catch (Exception e) {
                        listener.onFailure(e);
                    }
                });
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.ofEpochMilli(0);
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of(locationUri);
            }
        };
    }

    private static void assertSplitRangesEqual(
        List<RangeAwareFormatReader.SplitRange> expected,
        List<RangeAwareFormatReader.SplitRange> actual
    ) {
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            assertEquals(expected.get(i).offset(), actual.get(i).offset());
            assertEquals(expected.get(i).length(), actual.get(i).length());
        }
    }

    private static StorageObject createAsyncStorageObject(
        byte[] data,
        ExecutorService pool,
        AtomicInteger asyncReadCount,
        List<long[]> reads
    ) {
        return createAsyncStorageObject(data, pool, asyncReadCount, reads, null);
    }

    /**
     * Builds a {@link StorageObject} that completes {@code readBytesAsync} on {@code pool} (never on
     * the executor the caller passes in), so tests can assert the executor thread is released across
     * the "network" read. {@code asyncReadCount} records the number of async dispatches; when
     * {@code reads} is non-null each {@code readBytesAsync} appends a {@code [position, length]} pair
     * so tests can inspect the exact ranges requested. When {@code streamCount} is non-null, stream
     * opens are counted so tests can prove the byte pipe never falls back to {@code newStream}.
     */
    private static StorageObject createAsyncStorageObject(
        byte[] data,
        ExecutorService pool,
        AtomicInteger asyncReadCount,
        List<long[]> reads,
        AtomicInteger streamCount
    ) {
        return createAsyncStorageObject(data, pool, asyncReadCount, reads, streamCount, "v1");
    }

    /** As {@link #createAsyncStorageObject(byte[], ExecutorService, AtomicInteger, List, AtomicInteger)}, with the given version. */
    private static StorageObject createAsyncStorageObject(
        byte[] data,
        ExecutorService pool,
        AtomicInteger asyncReadCount,
        List<long[]> reads,
        AtomicInteger streamCount,
        String version
    ) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return version;
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                if (streamCount != null) {
                    streamCount.incrementAndGet();
                }
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                if (streamCount != null) {
                    streamCount.incrementAndGet();
                }
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor ignored,
                ActionListener<DirectReadBuffer> listener
            ) {
                asyncReadCount.incrementAndGet();
                if (reads != null) {
                    reads.add(new long[] { position, length });
                }
                pool.execute(() -> {
                    try {
                        listener.onResponse(allocateFilledWindow(data, position, length, factory));
                    } catch (Exception e) {
                        listener.onFailure(e);
                    }
                });
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.ofEpochMilli(0);
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public boolean supportsNativeAsync() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://async-test.parquet");
            }
        };
    }

    /**
     * Like {@link #createAsyncStorageObject} but tracks {@link DirectReadBuffer} lifecycle so leak
     * tests can assert release: {@code allocated} counts buffers handed out and {@code openBuffers} is
     * incremented on allocation and decremented on {@link DirectReadBuffer#close()}. When
     * {@code failReadIndex >= 0} that (0-based) read completes with a failure and allocates no buffer.
     */
    private static StorageObject createBufferTrackingAsyncStorageObject(
        byte[] data,
        ExecutorService pool,
        AtomicInteger openBuffers,
        AtomicInteger allocated,
        int failReadIndex
    ) {
        AtomicInteger readIndex = new AtomicInteger();
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor ignored,
                ActionListener<DirectReadBuffer> listener
            ) {
                int idx = readIndex.getAndIncrement();
                pool.execute(() -> {
                    if (idx == failReadIndex) {
                        listener.onFailure(new IOException("injected read failure at index " + idx));
                        return;
                    }
                    try {
                        DirectReadBuffer inner = allocateFilledWindow(data, position, length, factory);
                        allocated.incrementAndGet();
                        openBuffers.incrementAndGet();
                        listener.onResponse(new DirectReadBuffer(inner.buffer(), () -> {
                            try {
                                inner.close();
                            } finally {
                                openBuffers.decrementAndGet();
                            }
                        }));
                    } catch (Exception e) {
                        listener.onFailure(e);
                    }
                });
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.ofEpochMilli(0);
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public boolean supportsNativeAsync() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://async-leak-test.parquet");
            }
        };
    }

    private StorageObject createStorageObject(byte[] data) {
        return createStorageObject(data, "memory://test.parquet");
    }

    private StorageObject createStorageObject(byte[] data, String locationUri) {
        return createStorageObject(data, locationUri, "v1");
    }

    /**
     * An in-memory object of a given version. Footers are cached under the version, so a test that rewrites an object
     * in place gives the new bytes a different version, as a store with an ETag or generation would.
     */
    private StorageObject createStorageObject(byte[] data, String locationUri, String version) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return version;
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() throws IOException {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public long length() throws IOException {
                return data.length;
            }

            @Override
            public Instant lastModified() throws IOException {
                return Instant.now();
            }

            @Override
            public boolean exists() throws IOException {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of(locationUri);
            }
        };
    }

    /**
     * Regression test for the {@code PageColumnReader} buffer-aliasing bug. Models the producer/
     * consumer boundary deterministically in a single thread by maintaining a queue lookahead
     * larger than the {@link DecodeBuffers} slot count, so every {@link Page} the consumer reads
     * has been alive across several subsequent decodes by the producer - the same shape
     * {@code AsyncExternalSourceBuffer} produces in production. See the {@code Block construction
     * helpers} block in {@link PageColumnReader} for the bug mechanism.
     *
     * <p>All four affected primitive types are covered: longs and doubles (two-slot rotation in
     * {@code DecodeBuffers}), ints and booleans (single slot - aliasing hits at queue depth 2).
     * Without the fix each batch's decode mutates earlier emitted Blocks (typical failure:
     * {@code expected:<0> but was:<160>}); with the fix every value equals its write-time row
     * index.
     */
    public void testEmittedPagesAreNotMutatedAcrossProducerConsumerBoundary() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("v_long")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("v_int")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("v_double")
            .required(PrimitiveType.PrimitiveTypeName.BOOLEAN)
            .named("v_bool")
            .named("retention_test_pc");

        int batchSize = 37;
        int totalRows = batchSize * 20;
        // Lookahead must exceed the DecodeBuffers slot count (2 for long/double, 1 for
        // int/boolean) so the producer is guaranteed to reuse a buffer the consumer still
        // references. 6 mirrors the typical AsyncExternalSourceBuffer queue depth.
        int lookahead = 6;

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                g.add("v_long", (long) i);
                g.add("v_int", i);
                g.add("v_double", (double) i);
                // (i % 7) < 3 has period 7, which does not divide batchSize=32, so the
                // boolean pattern differs between consecutive batches and aliasing actually
                // shows up as a visible mutation.
                g.add("v_bool", (i % 7) < 3);
                groups.add(g);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        Deque<Page> queue = new ArrayDeque<>();
        int rowOffset = 0;
        int maxObservedDepth = 0;
        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, batchSize)) {
            while (true) {
                // Producer: keep the queue full up to `lookahead`, mirroring the async buffer
                // refilling ahead of the consumer.
                while (queue.size() < lookahead && iterator.hasNext()) {
                    queue.addLast(iterator.next());
                }
                if (queue.isEmpty()) break;
                maxObservedDepth = Math.max(maxObservedDepth, queue.size());
                // Consumer: pull the oldest queued page and verify its values. By construction
                // the producer has already decoded `lookahead - 1` more pages into the same
                // PageColumnReader since this page was emitted.
                Page page = queue.removeFirst();
                try {
                    int rows = page.getPositionCount();
                    LongBlock lb = (LongBlock) page.getBlock(0);
                    IntBlock ib = (IntBlock) page.getBlock(1);
                    DoubleBlock db = (DoubleBlock) page.getBlock(2);
                    BooleanBlock bb = (BooleanBlock) page.getBlock(3);
                    for (int r = 0; r < rows; r++) {
                        long expected = rowOffset + r;
                        assertEquals(
                            "long value mutated after queue lookahead (page-rel row=" + r + ", abs=" + expected + ")",
                            expected,
                            lb.getLong(r)
                        );
                        assertEquals(
                            "int value mutated after queue lookahead (page-rel row=" + r + ", abs=" + expected + ")",
                            (int) expected,
                            ib.getInt(r)
                        );
                        assertEquals(
                            "double value mutated after queue lookahead (page-rel row=" + r + ", abs=" + expected + ")",
                            (double) expected,
                            db.getDouble(r),
                            0.0
                        );
                        assertEquals(
                            "boolean value mutated after queue lookahead (page-rel row=" + r + ", abs=" + expected + ")",
                            (expected % 7) < 3,
                            bb.getBoolean(r)
                        );
                    }
                    rowOffset += rows;
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(totalRows, rowOffset);
        assertTrue(
            "expected the queue to grow past the DecodeBuffers slot count to actually exercise the bug, got max depth " + maxObservedDepth,
            maxObservedDepth >= 3
        );
    }

    /**
     * Regression test for the zero-copy {@link BytesRef} optimisation in {@link PlainValueDecoder}
     * and the dictionary cache in {@link DictionaryValueDecoder}. Models the producer/consumer
     * boundary the same way as
     * {@link #testEmittedPagesAreNotMutatedAcrossProducerConsumerBoundary()}: a queue lookahead
     * ensures the consumer reads pages that were emitted several decode batches ago.
     *
     * <p>Two string columns are tested: {@code v_unique} has unique values per row (triggers PLAIN
     * encoding once parquet-mr's dictionary threshold is exceeded), and {@code v_dict} has low
     * cardinality (stays dictionary-encoded). Both exercise the code paths that now return
     * {@link BytesRef} objects sharing backing arrays with the page buffer or the dictionary cache.
     */
    public void testStringColumnsNotCorruptedAcrossProducerConsumerBoundary() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("v_unique")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("v_dict")
            .named("retention_test_string");

        int batchSize = 32;
        int totalRows = batchSize * 20;
        int lookahead = 6;
        String[] dictValues = { "alpha", "bravo", "charlie", "delta", "echo" };

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                g.add("v_unique", "row-" + i);
                g.add("v_dict", dictValues[i % dictValues.length]);
                groups.add(g);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        Deque<Page> queue = new ArrayDeque<>();
        int rowOffset = 0;
        int maxObservedDepth = 0;
        BytesRef scratch = new BytesRef();
        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, batchSize)) {
            while (true) {
                while (queue.size() < lookahead && iterator.hasNext()) {
                    queue.addLast(iterator.next());
                }
                if (queue.isEmpty()) break;
                maxObservedDepth = Math.max(maxObservedDepth, queue.size());
                Page page = queue.removeFirst();
                try {
                    int rows = page.getPositionCount();
                    BytesRefBlock uniqueBlock = (BytesRefBlock) page.getBlock(0);
                    BytesRefBlock dictBlock = (BytesRefBlock) page.getBlock(1);
                    for (int r = 0; r < rows; r++) {
                        int absRow = rowOffset + r;
                        assertEquals(
                            "unique string corrupted after queue lookahead (row=" + absRow + ")",
                            new BytesRef("row-" + absRow),
                            uniqueBlock.getBytesRef(r, scratch)
                        );
                        assertEquals(
                            "dict string corrupted after queue lookahead (row=" + absRow + ")",
                            new BytesRef(dictValues[absRow % dictValues.length]),
                            dictBlock.getBytesRef(r, scratch)
                        );
                    }
                    rowOffset += rows;
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(totalRows, rowOffset);
        assertTrue(
            "expected the queue to grow past 3 to exercise the zero-copy BytesRef paths, got max depth " + maxObservedDepth,
            maxObservedDepth >= 3
        );
    }

    public void testWithConfigDefaults() {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        assertSame(reader, reader.withConfig(null));
        assertSame(reader, reader.withConfig(Map.of()));
    }

    // --- Nested STRUCT subfield projection tests ---

    public void testNestedStructFlattening() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalGroup()
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("action")
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("outcome")
                .named("event")
        );

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group ev = g.addGroup("event");
            ev.append("action", "login");
            ev.append("outcome", "success");
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        List<DatasetField> attrs = metadata.schema();
        assertEquals(2, attrs.size());
        assertEquals("event.action", attrs.get(0).name());
        assertEquals(DataType.KEYWORD, attrs.get(0).dataType());
        assertEquals("event.outcome", attrs.get(1).name());
        assertEquals(DataType.KEYWORD, attrs.get(1).dataType());
    }

    public void testNestedStructDeepFlattening() throws Exception {
        // three-level nesting a.b.c.x
        MessageType schema = new MessageType(
            "deep",
            Types.optionalGroup()
                .addField(
                    Types.optionalGroup()
                        .addField(Types.optionalGroup().optional(PrimitiveType.PrimitiveTypeName.INT32).named("x").named("c"))
                        .named("b")
                )
                .named("a")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.addGroup("a").addGroup("b").addGroup("c").append("x", 42);
            return List.of(g);
        });
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        assertEquals(1, metadata.schema().size());
        assertEquals("a.b.c.x", metadata.schema().get(0).name());
        assertEquals(DataType.INTEGER, metadata.schema().get(0).dataType());
    }

    public void testNestedStructProjectionSingleSubfield() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.optionalGroup()
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("action")
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("outcome")
                .named("event")
        );

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("id", 1L);
            Group ev = g.addGroup("event");
            ev.append("action", "login");
            ev.append("outcome", "success");
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(parquetData);
        try (CloseableIterator<Page> iterator = reader.read(so, List.of("event.action"), 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(1, page.getBlockCount());
            assertEquals(1, page.getPositionCount());
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            assertEquals(new BytesRef("login"), block.getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testNestedStructProjectionTwoSubfieldsSameParent() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalGroup()
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("action")
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("outcome")
                .named("event")
        );

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group ev = g.addGroup("event");
            ev.append("action", "login");
            ev.append("outcome", "success");
            return List.of(g);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(parquetData);
        try (CloseableIterator<Page> iterator = reader.read(so, List.of("event.action", "event.outcome"), 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(2, page.getBlockCount());
            assertEquals(new BytesRef("login"), ((BytesRefBlock) page.getBlock(0)).getBytesRef(0, new BytesRef()));
            assertEquals(new BytesRef("success"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testNestedStructProjectionMixedTopLevelAndNested() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.optionalGroup()
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("action")
                .named("event")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("id", 7L);
            g.addGroup("event").append("action", "logout");
            return List.of(g);
        });
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(parquetData);
        try (CloseableIterator<Page> iterator = reader.read(so, List.of("id", "event.action"), 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(2, page.getBlockCount());
            assertEquals(7L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(new BytesRef("logout"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testLiteralDottedNamePrecedence() throws Exception {
        // Top-level primitive literally named "event.action"; projecting "event.action" must
        // resolve to this field, not to a nested path.
        MessageType schema = new MessageType(
            "test_schema",
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("event.action")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.append("event.action", "literal");
            return List.of(g);
        });
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(parquetData);
        SourceMetadata metadata = reader.metadata(so);
        assertEquals(1, metadata.schema().size());
        assertEquals("event.action", metadata.schema().get(0).name());
        try (CloseableIterator<Page> iterator = reader.read(so, List.of("event.action"), 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(new BytesRef("literal"), ((BytesRefBlock) page.getBlock(0)).getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testLiteralDottedNameFilterKeepsMatchingRows() throws Exception {
        // Flat leaf named source.ip. WHERE source.ip == "188.166.20.77" (quotes not required;
        // `source.ip` parses to the same name) must keep the two matching rows. Splitting the
        // name into source → ip makes RowGroupFilter drop every group and return zero rows.
        MessageType schema = new MessageType(
            "test_schema",
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("source.ip"),
            Types.optional(PrimitiveType.PrimitiveTypeName.INT32).named("destination.port")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.append("source.ip", "188.166.20.77");
            a.append("destination.port", 443);
            Group b = factory.newGroup();
            b.append("source.ip", "1.2.3.4");
            b.append("destination.port", 443);
            Group c = factory.newGroup();
            c.append("source.ip", "188.166.20.77");
            c.append("destination.port", 22);
            return List.of(a, b, c);
        });

        ParquetFormatReader baseline = new ParquetFormatReader(blockFactory);
        assertEquals(3, countRows(baseline, parquetData, List.of("source.ip")));

        Equals ipEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "source.ip", DataType.KEYWORD),
            new org.elasticsearch.xpack.esql.core.expression.Literal(Source.EMPTY, new BytesRef("188.166.20.77"), DataType.KEYWORD),
            null
        );
        int ipMatches = countRows(
            new ParquetFormatReader(blockFactory).withPushedFilter(new ParquetPushedExpressions(List.of(ipEq))),
            parquetData,
            List.of("source.ip")
        );
        assertEquals("flat dotted equality must not drop matching row groups", 2, ipMatches);

        Equals portEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "destination.port", DataType.INTEGER),
            new org.elasticsearch.xpack.esql.core.expression.Literal(Source.EMPTY, 443, DataType.INTEGER),
            null
        );
        int portMatches = countRows(
            new ParquetFormatReader(blockFactory).withPushedFilter(new ParquetPushedExpressions(List.of(portEq))),
            parquetData,
            List.of("destination.port")
        );
        assertEquals("flat dotted integer equality must not drop matching row groups", 2, portMatches);
    }

    public void testNestedDottedNameFilterStillMatches() throws Exception {
        // Nested source { ip } is also queried as source.ip, still without extra quotes.
        // Pushdown must keep the multi-segment path source → ip.
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalGroup()
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("ip")
                .named("source")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group a = factory.newGroup();
            a.addGroup("source").append("ip", "188.166.20.77");
            Group b = factory.newGroup();
            b.addGroup("source").append("ip", "1.2.3.4");
            Group c = factory.newGroup();
            c.addGroup("source").append("ip", "188.166.20.77");
            return List.of(a, b, c);
        });
        Equals ipEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "source.ip", DataType.KEYWORD),
            new org.elasticsearch.xpack.esql.core.expression.Literal(Source.EMPTY, new BytesRef("188.166.20.77"), DataType.KEYWORD),
            null
        );
        int matches = countRows(
            new ParquetFormatReader(blockFactory).withPushedFilter(new ParquetPushedExpressions(List.of(ipEq))),
            parquetData,
            List.of("source.ip")
        );
        assertEquals(2, matches);
    }

    public void testNestedStructDepthCap() throws Exception {
        // Synthesize a struct that exceeds DatasetField.MAX_DEPTH; assert the over-cap group
        // surfaces as a single UNSUPPORTED attribute (no infinite loop).
        int over = DatasetField.MAX_DEPTH + 4;
        Type field = Types.optional(PrimitiveType.PrimitiveTypeName.INT32).named("leaf");
        for (int i = 0; i < over; i++) {
            field = Types.optionalGroup().addField(field).named("g" + i);
        }
        MessageType schema = new MessageType("deep_schema", field);

        // No data needed; we only inspect metadata. Write an empty row group via no rows.
        byte[] parquetData = createParquetFile(schema, factory -> List.of());
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        // Once recursion crosses the cap, the over-cap group is emitted as one UNSUPPORTED
        // attribute and recursion stops; deeper leaves never surface. So we expect exactly one
        // attribute, UNSUPPORTED, whose dotted name has cap+1 segments (the cap-exceeding group
        // itself; everything below it is collapsed).
        assertEquals(1, metadata.schema().size());
        DatasetField attr = metadata.schema().get(0);
        assertEquals(DataType.UNSUPPORTED, attr.dataType());
        assertEquals(
            "expected name with cap+1 segments (the first over-cap level)",
            DatasetField.MAX_DEPTH + 1,
            attr.name().split("\\.").length
        );
    }

    public void testNestedStructFilterPushdownPrunesRowGroups() throws Exception {
        // Two row groups with disjoint event.id ranges. Pushing event.id > 999 must prune the
        // first row group entirely; the surviving row count must reflect only the second.
        MessageType schema = new MessageType(
            "test_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.optionalGroup().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("event")
        );

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        // Small row-group size so each batch of writes lands in its own row group, large
        // enough to fit ~50 rows. Disable column index (small files default off) — row group
        // statistics are sufficient for this assertion.
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(1024L)
                .withPageSize(256)
                .build()
        ) {
            for (long i = 1; i <= 50; i++) {
                Group g = groupFactory.newGroup();
                g.add("id", i);
                g.addGroup("event").append("id", i);
                writer.write(g);
            }
            for (long i = 1000; i <= 1050; i++) {
                Group g = groupFactory.newGroup();
                g.add("id", i);
                g.addGroup("event").append("id", i);
                writer.write(g);
            }
        }
        byte[] parquetData = outputStream.toByteArray();

        // Sanity: without pushdown, all rows are read.
        ParquetFormatReader baseline = new ParquetFormatReader(blockFactory);
        int totalRows = countRows(baseline, parquetData, List.of("event.id"));
        assertEquals(101, totalRows);

        // Push event.id > 999. The first row group's max is 50 → stats prune it entirely;
        // only the second row group (51 rows) survives.
        org.elasticsearch.xpack.esql.core.expression.Expression filter =
            new org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan(
                org.elasticsearch.xpack.esql.core.tree.Source.EMPTY,
                new ReferenceAttribute(org.elasticsearch.xpack.esql.core.tree.Source.EMPTY, "event.id", DataType.LONG),
                new org.elasticsearch.xpack.esql.core.expression.Literal(
                    org.elasticsearch.xpack.esql.core.tree.Source.EMPTY,
                    999L,
                    DataType.LONG
                ),
                null
            );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));
        ParquetFormatReader filtered = new ParquetFormatReader(blockFactory).withPushedFilter(pushed);
        int survived = countRows(filtered, parquetData, List.of("event.id"));
        // Strict less-than is the contract: the first row group's 50 rows must be pruned. The
        // exact count is at most 51 (the second row group), since parquet-mr may not perform
        // per-row strict cleanup at the reader level without a record filter.
        assertTrue("expected pruning to drop the first row group (50 rows). survived=" + survived, survived <= 51 && survived < totalRows);
    }

    private int countRows(ParquetFormatReader reader, byte[] parquetData, List<String> projection) throws IOException {
        int total = 0;
        try (CloseableIterator<Page> iter = reader.read(createStorageObject(parquetData), projection, 1024)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                total += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        return total;
    }

    public void testNestedColumnStatistics() throws Exception {
        // Two row groups with distinct min/max for event.id, plus a flat top-level "id" to assert
        // the publication walk does not drop top-level stats when adding nested ones.
        MessageType schema = new MessageType(
            "test_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.optionalGroup()
                .optional(PrimitiveType.PrimitiveTypeName.INT64)
                .named("id")
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("action")
                .named("event")
        );

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        // Small row-group size so each batch of writes lands in its own row group.
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(1024L)
                .withPageSize(256)
                .build()
        ) {
            // Group 1: event.id in [1, 50], event.action = "login"
            for (long i = 1; i <= 50; i++) {
                Group g = groupFactory.newGroup();
                g.add("id", i);
                g.addGroup("event").append("id", i).append("action", "login");
                writer.write(g);
            }
            // Flush by writing more rows that exceed the small row-group budget; group 2
            // has a disjoint event.id range [1000, 1050] and event.action = "logout".
            for (long i = 1000; i <= 1050; i++) {
                Group g = groupFactory.newGroup();
                g.add("id", i);
                g.addGroup("event").append("id", i).append("action", "logout");
                writer.write(g);
            }
        }
        byte[] parquetData = outputStream.toByteArray();

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));

        assertTrue("expected source statistics", metadata.statistics().isPresent());
        var optColStats = metadata.statistics().get().columnStatistics();
        assertTrue("expected per-column statistics", optColStats.isPresent());
        Map<String, ? extends org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics.ColumnStatistics> colStats = optColStats.get();

        // Nested leaves are present with the dotted name.
        assertTrue("event.id stats must be published", colStats.containsKey("event.id"));
        assertTrue("event.action stats must be published", colStats.containsKey("event.action"));
        // Top-level stats remain (no regression).
        assertTrue("top-level id stats still present", colStats.containsKey("id"));

        // event.id: 1 .. 1050 across the two row groups.
        var eventIdStats = colStats.get("event.id");
        assertEquals(Optional.of(1L), eventIdStats.minValue());
        assertEquals(Optional.of(1050L), eventIdStats.maxValue());
        assertEquals(OptionalLong.of(0L), eventIdStats.nullCount());
        assertEquals("50 + 51 rows, no nulls", OptionalLong.of(101L), eventIdStats.valueCount());

        // event.action: KEYWORD → min/max are BytesRef-backed; we only assert presence to avoid
        // coupling to parquet-mr's internal Binary representation.
        var eventActionStats = colStats.get("event.action");
        assertTrue("event.action min must be present", eventActionStats.minValue().isPresent());
        assertTrue("event.action max must be present", eventActionStats.maxValue().isPresent());

        // Top-level id stats: 1 .. 1050.
        var topIdStats = colStats.get("id");
        assertEquals(Optional.of(1L), topIdStats.minValue());
        assertEquals(Optional.of(1050L), topIdStats.maxValue());
    }

    /**
     * Regression for the {@code COUNT(<col>)} correctness bug on external Parquet sources: when a
     * column's {@code null_count} footer statistic is absent (a conformant writer may omit it, e.g.
     * an Arrow null-typed / all-null column, reproduced here by disabling statistics for a single
     * column), the reader must report the null count as <b>unknown</b> — {@link OptionalLong#empty()}
     * in {@link org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics.ColumnStatistics#nullCount()}
     * and no {@code null_count} key in the per-split stats — rather than a known zero. A known zero
     * would let the aggregate pushdown answer {@code COUNT(col) = rowCount - 0 = rowCount} instead of
     * the true non-null count, silently returning the row count for an all-null column.
     * <p>
     * The file carries three columns over 200 rows: {@code n} (no nulls, stats on), {@code rare}
     * (196 of 200 null, stats on) and {@code always_null} (all null, stats <b>off</b>). Only
     * {@code always_null} must surface as unknown; {@code n}/{@code rare} keep exact null counts,
     * and {@code always_null} keeps its {@code size_bytes} so it still reads as a present column.
     */
    public void testMissingNullCountStatisticReportedAsUnknown() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("n")
            .optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("rare")
            .optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("always_null")
            .named("test_schema");

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                // Disable statistics only for always_null so its footer carries no null_count, while
                // n and rare keep theirs — exactly the mixed situation the bug fires on.
                .withStatisticsEnabled("always_null", false)
                .build()
        ) {
            for (int i = 0; i < 200; i++) {
                Group g = groupFactory.newGroup();
                g.add("n", (long) i);
                if (i < 4) {
                    g.add("rare", (double) i);
                }
                // always_null: never assigned → all 200 rows null.
                writer.write(g);
            }
        }
        byte[] parquetData = outputStream.toByteArray();

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(parquetData);

        // --- extractStatistics path (metadata) ---
        SourceMetadata metadata = reader.metadata(so);
        assertTrue("expected source statistics", metadata.statistics().isPresent());
        assertEquals(OptionalLong.of(200L), metadata.statistics().get().rowCount());
        var colStats = metadata.statistics().get().columnStatistics().orElseThrow();

        assertEquals("no-null column keeps a known zero null count", OptionalLong.of(0L), colStats.get("n").nullCount());
        assertEquals("optional scalar with no nulls: value_count == rowCount", OptionalLong.of(200L), colStats.get("n").valueCount());
        assertEquals("partially-null column keeps its exact null count", OptionalLong.of(196L), colStats.get("rare").nullCount());
        assertEquals(
            "scalar with known nulls: value_count == rowCount - nullCount",
            OptionalLong.of(4L),
            colStats.get("rare").valueCount()
        );

        var alwaysNullStats = colStats.get("always_null");
        assertNotNull("always_null must still be published (it is a present column)", alwaysNullStats);
        assertEquals(
            "missing null_count statistic must be reported as unknown, not zero",
            OptionalLong.empty(),
            alwaysNullStats.nullCount()
        );
        assertEquals("footer omitted num_nulls must not invent value_count", OptionalLong.empty(), alwaysNullStats.valueCount());
        assertTrue("always_null has no non-null values, so no min", alwaysNullStats.minValue().isEmpty());
        assertTrue("always_null has no non-null values, so no max", alwaysNullStats.maxValue().isEmpty());
        assertTrue("always_null column is present, so its size is known", alwaysNullStats.sizeInBytes().isPresent());

        // --- buildRowGroupStats path (discoverSplitRanges) ---
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(so);
        assertFalse("expected at least one split range", ranges.isEmpty());
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            Map<String, Object> stats = range.statistics();
            assertFalse(
                "always_null must not carry a null_count key when the footer omits the statistic",
                stats.containsKey("_stats.columns.always_null.null_count")
            );
            assertTrue(
                "always_null is a present column, so its size_bytes key must be written",
                stats.containsKey("_stats.columns.always_null.size_bytes")
            );
            assertEquals("rare keeps its exact null count in split stats", 196L, stats.get("_stats.columns.rare.null_count"));
            assertEquals("n keeps a known zero null count in split stats", 0L, stats.get("_stats.columns.n.null_count"));
            assertEquals("n value_count equals rowCount", 200L, stats.get("_stats.columns.n.value_count"));
            assertEquals("rare value_count is rowCount - nullCount", 4L, stats.get("_stats.columns.rare.value_count"));
            assertFalse(
                "always_null must not carry a value_count key when the footer omits the statistic",
                stats.containsKey("_stats.columns.always_null.value_count")
            );
        }
    }

    /**
     * Harvested {@code value_count == rowCount} is what {@code SplitFilterClassifier.matchableColumn}
     * needs for a covering range / {@code mv_in_range} to MATCH. Unknown {@code value_count} stays
     * AMBIGUOUS even when min/max cover the predicate — today's Parquet footer until value_count is
     * published.
     */
    public void testHarvestedValueCountMakesCoveringRangeMatch() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("n")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("n", (long) i);
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(parquetData);
        SourceMetadata metadata = reader.metadata(so);
        var colStats = metadata.statistics().get().columnStatistics().orElseThrow();
        assertEquals(OptionalLong.of(10L), colStats.get("id").valueCount());
        assertEquals(OptionalLong.of(10L), colStats.get("n").valueCount());

        ReferenceAttribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression covering = new And(
            Source.EMPTY,
            new GreaterThanOrEqual(Source.EMPTY, id, new Literal(Source.EMPTY, -1L, DataType.LONG), null),
            new LessThanOrEqual(Source.EMPTY, id, new Literal(Source.EMPTY, 1000L, DataType.LONG), null)
        );
        Expression mvInRange = new MvInRange(
            Source.EMPTY,
            id,
            new Literal(Source.EMPTY, -1L, DataType.LONG),
            new Literal(Source.EMPTY, 1000L, DataType.LONG)
        );

        Map<String, Object> fileHarvest = SourceStatisticsSerializer.embedStatistics(Map.of(), metadata.statistics().get());
        SplitStats fileStats = SplitStats.of(fileHarvest);
        assertEquals(MATCH, classifyExpression(covering, fileStats, true));
        assertEquals(MATCH, classifyExpression(mvInRange, fileStats, true));

        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(so);
        assertFalse(ranges.isEmpty());
        Map<String, Object> harvested = new HashMap<>(ranges.getFirst().statistics());
        SplitStats withValueCount = SplitStats.of(harvested);
        assertEquals(MATCH, classifyExpression(covering, withValueCount, true));
        assertEquals(MATCH, classifyExpression(mvInRange, withValueCount, true));

        harvested.remove(SourceStatisticsSerializer.columnValueCountKey("id"));
        SplitStats withoutValueCount = SplitStats.of(harvested);
        assertEquals("unknown value_count stays AMBIGUOUS", AMBIGUOUS, classifyExpression(covering, withoutValueCount, true));
        assertEquals(AMBIGUOUS, classifyExpression(mvInRange, withoutValueCount, true));
    }

    /**
     * Companion to {@link #testMissingNullCountStatisticReportedAsUnknown} that pins the
     * <b>cross-row-group</b> accumulation in {@code extractStatistics}: the null count must degrade to
     * unknown as soon as <b>any</b> covering row group omits the {@code null_count} statistic, even when
     * other row groups record it. This is the only case that exercises the
     * {@code nullCount != null && unknownNullCounts.contains(name) == false} conjunction &mdash; an
     * all-unknown column trips the {@code != null} guard on its own.
     * <p>
     * A single Parquet writer emits statistics uniformly for a column across all its row groups, so the
     * mixed situation is stitched from two independently written single-row-group files with
     * {@link ParquetFileWriter#appendFile(org.apache.parquet.io.InputFile)}: row group 0 records
     * {@code x}'s null count, row group 1 (statistics disabled for {@code x}) does not. Control column
     * {@code y} keeps statistics in both row groups and must surface the summed null count, proving the
     * accumulation still adds across row groups when every group reports.
     */
    public void testMissingNullCountAcrossRowGroupsReportedAsUnknown() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("x")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("y")
            .named("test_schema");

        // Row group 0: statistics on for both columns -> x and y both record null_count.
        Path rgWithStats = writeSingleRowGroup(schema, Set.of(), 2, 1);
        // Row group 1: statistics disabled for x only -> x carries no null_count, y still does.
        Path rgWithoutXStats = writeSingleRowGroup(schema, Set.of("x"), 3, 2);

        Path merged = createTempFile();
        try (
            ParquetFileWriter writer = new ParquetFileWriter(
                new LocalOutputFile(merged),
                schema,
                ParquetFileWriter.Mode.OVERWRITE,
                ParquetWriter.DEFAULT_BLOCK_SIZE,
                ParquetWriter.MAX_PADDING_SIZE_DEFAULT
            )
        ) {
            writer.start();
            for (Path source : List.of(rgWithStats, rgWithoutXStats)) {
                // Zero-copy row group transfer preserves each source's footer verbatim, including whether
                // it recorded null_count. Read footers via PlainParquetConfiguration so no Hadoop runtime
                // classes are required — mirrors the reader's own Hadoop-free open path.
                LocalInputFile inputFile = new LocalInputFile(source);
                ParquetReadOptions options = ParquetReadOptions.builder(new PlainParquetConfiguration()).build();
                try (ParquetFileReader fileReader = new ParquetFileReader(inputFile, options)) {
                    List<BlockMetaData> blocks = fileReader.getFooter().getBlocks();
                    try (SeekableInputStream stream = inputFile.newStream()) {
                        writer.appendRowGroups(stream, blocks, false);
                    }
                }
            }
            writer.end(Map.of());
        }
        byte[] parquetData = Files.readAllBytes(merged);

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(parquetData);

        // --- extractStatistics path (metadata): the sticky-across-row-groups accumulation ---
        SourceMetadata metadata = reader.metadata(so);
        assertTrue("expected source statistics", metadata.statistics().isPresent());
        assertEquals("two 5-row row groups", OptionalLong.of(10L), metadata.statistics().get().rowCount());
        assertEquals(2L, metadata.statistics().get().readableUnitCount().orElse(-1));
        var colStats = metadata.statistics().get().columnStatistics().orElseThrow();

        assertEquals(
            "null_count recorded in one row group but omitted in another must degrade to unknown",
            OptionalLong.empty(),
            colStats.get("x").nullCount()
        );
        assertEquals(
            "column with null_count in every row group keeps the summed count",
            OptionalLong.of(3L),
            colStats.get("y").nullCount()
        );

        // --- buildRowGroupStats path (per split): only the row group that records the stat carries the key ---
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(so);
        assertEquals("one split per row group", 2, ranges.size());
        long xNullCountKeys = ranges.stream().filter(r -> r.statistics().containsKey("_stats.columns.x.null_count")).count();
        assertEquals("exactly one row group records x's null_count", 1L, xNullCountKeys);
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            assertTrue("y records null_count in every row group", range.statistics().containsKey("_stats.columns.y.null_count"));
        }
    }

    /**
     * Merges the single-row-group source files into one Parquet file with one row group per source.
     * Uses zero-copy row-group transfer so each source's footer statistics (including which columns
     * recorded {@code null_count} / bounds) are preserved verbatim in the merged file.
     */
    private byte[] mergeRowGroups(MessageType schema, Path... sources) throws IOException {
        Path merged = createTempFile();
        try (
            ParquetFileWriter writer = new ParquetFileWriter(
                new LocalOutputFile(merged),
                schema,
                ParquetFileWriter.Mode.OVERWRITE,
                ParquetWriter.DEFAULT_BLOCK_SIZE,
                ParquetWriter.MAX_PADDING_SIZE_DEFAULT
            )
        ) {
            writer.start();
            for (Path source : sources) {
                LocalInputFile inputFile = new LocalInputFile(source);
                ParquetReadOptions options = ParquetReadOptions.builder(new PlainParquetConfiguration()).build();
                try (ParquetFileReader fileReader = new ParquetFileReader(inputFile, options)) {
                    List<BlockMetaData> blocks = fileReader.getFooter().getBlocks();
                    try (SeekableInputStream stream = inputFile.newStream()) {
                        writer.appendRowGroups(stream, blocks, false);
                    }
                }
            }
            writer.end(Map.of());
        }
        return Files.readAllBytes(merged);
    }

    /**
    * Regression for : when a row group holds values but records no min/max bound,
     * {@code extractStatistics} must mark the column's bounds as unknown so {@code MIN}/{@code MAX}
     * fall back to a scan rather than returning an answer sourced only from the other row groups.
     * <p>
     * This case covers a row group whose {@code Statistics} is absent ({@code null} or
     * {@code isEmpty()}): a writer such as parquet-java 1.18.1 drops the whole {@code Statistics}
     * object (including the null count) when any column value exceeds the statistics size threshold.
     * Because the null count is unknown we cannot confirm that all rows are null, so the bounds must
     * be withheld even though the other row group carries valid bounds.
     * <p>
     * Control column {@code id} carries statistics in every row group and must still have its bounds
     * served, proving the poison is column-scoped rather than file-wide.
     */
    public void testRowGroupWithMissingStatisticsPoisonsBounds() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s")
            .named("test_schema");

        // Row group 1: both columns have normal statistics — id and s both get bounds.
        Path rg1 = writeSingleRowGroupStrings(schema, Set.of(), false);
        // Row group 2: statistics disabled for s so its Statistics.isEmpty() is true, while
        // id keeps its statistics. This is the parquet-java shape for a chunk that drops stats
        // due to an oversized value: isEmpty() == true, null count unknown.
        Path rg2 = writeSingleRowGroupStrings(schema, Set.of("s"), false);

        // Verify the fixture shape before asserting the statistics output.
        try (
            ParquetFileReader pfr = ParquetFileReader.open(
                new LocalInputFile(rg2),
                ParquetReadOptions.builder(new PlainParquetConfiguration()).build()
            )
        ) {
            Statistics<?> sStats = pfr.getFooter().getBlocks().get(0).getColumns().get(1).getStatistics();
            assertTrue("second row group's s Statistics must be empty (stats disabled)", sStats == null || sStats.isEmpty());
        }

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(mergeRowGroups(schema, rg1, rg2));

        SourceMetadata metadata = reader.metadata(so);
        var colStats = metadata.statistics().get().columnStatistics().orElseThrow();

        assertTrue("s min must be withheld when one row group has no statistics", colStats.get("s").minValue().isEmpty());
        assertTrue("s max must be withheld when one row group has no statistics", colStats.get("s").maxValue().isEmpty());

        // Null count is also unknown because the second row group does not record it for s.
        assertEquals("s null count is unknown when one row group omits it", OptionalLong.empty(), colStats.get("s").nullCount());

        // Control: id carries statistics in both row groups and must still serve its bounds.
        assertTrue("id min must still be served (id statistics are complete)", colStats.get("id").minValue().isPresent());
        assertTrue("id max must still be served (id statistics are complete)", colStats.get("id").maxValue().isPresent());
    }

    /**
     * Companion to {@link #testRowGroupWithMissingStatisticsPoisonsBounds} for the safe direction:
     * when a row group records {@code null_count == row_count} for a non-repeated leaf but omits the
     * bounds ({@code hasNonNullValue() == false}), every row in that row group is known to be null
     * and therefore contributes no candidate value. The bounds recorded by the other row groups
     * remain valid and must still be served rather than being poisoned.
     */
    public void testRowGroupWithAllNullValuesDoesNotPoisonBounds() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s")
            .named("test_schema");

        // Row group 1: non-null values → hasNonNullValue() == true, min/max recorded.
        Path rg1 = writeSingleRowGroupStrings(schema, Set.of(), false);
        // Row group 2: all-null for s → hasNonNullValue() == false, null_count == row_count.
        Path rg2 = writeSingleRowGroupStrings(schema, Set.of(), true);

        // Verify the all-null fixture shape.
        try (
            ParquetFileReader pfr = ParquetFileReader.open(
                new LocalInputFile(rg2),
                ParquetReadOptions.builder(new PlainParquetConfiguration()).build()
            )
        ) {
            Statistics<?> sStats = pfr.getFooter().getBlocks().get(0).getColumns().get(0).getStatistics();
            assertFalse("second row group must have no non-null value (all null)", sStats.hasNonNullValue());
            assertTrue("second row group must record the null count", sStats.isNumNullsSet());
            assertEquals("null_count must equal the row group's row count", 5L, sStats.getNumNulls());
        }

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(mergeRowGroups(schema, rg1, rg2));

        SourceMetadata metadata = reader.metadata(so);
        var colStats = metadata.statistics().get().columnStatistics().orElseThrow();

        assertTrue("s min must still be served (all-null row group contributes no candidates)", colStats.get("s").minValue().isPresent());
        assertTrue("s max must still be served (all-null row group contributes no candidates)", colStats.get("s").maxValue().isPresent());
        assertEquals("min is the first row group's minimum", Optional.of("aaa"), colStats.get("s").minValue());
        assertEquals("max is the first row group's maximum", Optional.of("eee"), colStats.get("s").maxValue());
    }

    /**
     * When a row group records a {@code null_count} below the row group's row count but omits the
     * bounds ({@code hasNonNullValue() == false}, {@code isEmpty() == false}), the row group may
     * hold non-null values whose extrema are not captured by the other row groups. The file-level
     * bounds must be withheld.
     * <p>
     * pyarrow writes this shape when any value exceeds the statistics size threshold: it keeps the
     * null count and drops only the bounds. parquet-java instead drops the whole {@code Statistics}
     * object ({@code isEmpty()} — see {@link #testRowGroupWithMissingStatisticsPoisonsBounds}).
     * Both shapes reach the same code path in {@code extractStatistics} and must poison the bounds.
     * <p>
     * The null count remains valid even when the bounds are withheld, so {@code COUNT} is
     * unaffected — the test asserts {@code nullCount()} is known and correct.
     */
    public void testRowGroupWithKnownNullCountButNoBoundsPoisonsBounds() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s")
            .named("test_schema");

        // Row group 1: full statistics (null_count=0, min="aaa", max="eee").
        Path rg1 = writeSingleRowGroupStrings(schema, Set.of(), false);
        // Row group 2: write with full statistics first, then strip only the min/max from the
        // footer so the chunk has null_count=0 (known, all non-null) but no bounds. This is the
        // pyarrow shape: isNumNullsSet()==true, hasNonNullValue()==false, isEmpty()==false.
        Path rg2 = writeSingleRowGroupStrings(schema, Set.of(), false);
        byte[] rg2Bytes = Files.readAllBytes(rg2);

        // Verify rg2 initially has full statistics before stripping.
        try (
            ParquetFileReader pfr = ParquetFileReader.open(
                new LocalInputFile(rg2),
                ParquetReadOptions.builder(new PlainParquetConfiguration()).build()
            )
        ) {
            Statistics<?> sStats = pfr.getFooter().getBlocks().get(0).getColumns().get(0).getStatistics();
            assertTrue("rg2 must initially carry bounds for s", sStats != null && sStats.hasNonNullValue());
            assertTrue("rg2 must have null_count set", sStats.isNumNullsSet());
        }

        // Strip min/max from rg2's "s" statistics, keeping null_count — the pyarrow shape.
        Path rg2Stripped = createTempFile();
        Files.write(rg2Stripped, stripBoundsFromColumn(rg2Bytes, 0, "s"));

        // Verify the stripped fixture has the expected pyarrow shape.
        try (
            ParquetFileReader pfr = ParquetFileReader.open(
                new LocalInputFile(rg2Stripped),
                ParquetReadOptions.builder(new PlainParquetConfiguration()).build()
            )
        ) {
            Statistics<?> sStats = pfr.getFooter().getBlocks().get(0).getColumns().get(0).getStatistics();
            assertFalse("after stripping, s must have no bounds", sStats.hasNonNullValue());
            assertTrue("after stripping, s must retain null_count", sStats.isNumNullsSet());
            assertFalse("after stripping, s must not be isEmpty()", sStats.isEmpty());
            assertEquals("null_count must be 0 (all non-null)", 0L, sStats.getNumNulls());
        }

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(mergeRowGroups(schema, rg1, rg2Stripped));

        SourceMetadata metadata = reader.metadata(so);
        var colStats = metadata.statistics().get().columnStatistics().orElseThrow();

        assertTrue(
            "s min must be withheld (pyarrow shape: hasNonNullValue==false, isEmpty==false)",
            colStats.get("s").minValue().isEmpty()
        );
        assertTrue(
            "s max must be withheld (pyarrow shape: hasNonNullValue==false, isEmpty==false)",
            colStats.get("s").maxValue().isEmpty()
        );

        // The null count is still valid: both row groups recorded null_count=0 for s.
        assertEquals("s null count is still served despite poisoned bounds", OptionalLong.of(0L), colStats.get("s").nullCount());
    }

    /**
     * A writer may flag a string bound inexact ({@code is_min_value_exact} / {@code is_max_value_exact} false).
     * That bound still skips row groups, but it is not a MIN or MAX answer. Only the flagged side is withheld;
     * an unset flag and an explicit true stay servable, and the null count is kept.
     */
    public void testInexactStringBoundsAreNotServed() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s")
            .named("test_schema");

        byte[] untouched = Files.readAllBytes(writeSingleRowGroupStrings(schema, Set.of(), false));
        ParquetFormatReader plainReader = new ParquetFormatReader(blockFactory);
        SourceMetadata plain = plainReader.metadata(createStorageObject(untouched));
        var plainS = plain.statistics().get().columnStatistics().orElseThrow().get("s");
        assertEquals("an unset exactness flag still publishes the minimum", "aaa", plainS.minValue().orElseThrow());
        assertEquals("an unset exactness flag still publishes the maximum", "eee", plainS.maxValue().orElseThrow());

        byte[] merged = mergeRowGroups(
            schema,
            writeSingleRowGroupStrings(schema, Set.of(), false),
            writeSingleRowGroupStrings(schema, Set.of(), false)
        );
        // Row group 0: min flagged inexact, max left unset. Row group 1: min explicitly exact, max flagged inexact.
        byte[] flagged = rewriteColumnStats(merged, 0, "s", stats -> stats.setIs_min_value_exact(false));
        flagged = rewriteColumnStats(flagged, 1, "s", stats -> {
            stats.setIs_min_value_exact(true);
            stats.setIs_max_value_exact(false);
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(flagged);
        assertInexactFileStats(reader.metadata(so));
        assertInexactRowGroups(reader.discoverSplitRanges(so));

        reader.clearFooterCachesForTests();
        PlainActionFuture<List<RangeAwareFormatReader.SplitRange>> asyncRanges = new PlainActionFuture<>();
        reader.discoverSplitRangesAsync(so, Runnable::run, asyncRanges);
        assertInexactRowGroups(asyncRanges.actionGet(30, TimeUnit.SECONDS));
        // The async parse seeded the holder. A later metadata() must still withhold, not refill from the cache.
        assertInexactFileStats(reader.metadata(so));
    }

    private static void assertInexactFileStats(SourceMetadata metadata) {
        var cols = metadata.statistics().get().columnStatistics().orElseThrow();
        var s = cols.get("s");
        assertTrue("file min is inexact in one row group, so it is not a MIN answer", s.minValue().isEmpty());
        assertTrue("file max is inexact in one row group, so it is not a MAX answer", s.maxValue().isEmpty());
        assertEquals("null count is independent of the exactness flags", OptionalLong.of(0L), s.nullCount());
        assertEquals("id was not flagged", 0L, cols.get("id").minValue().orElseThrow());
        assertEquals(4L, cols.get("id").maxValue().orElseThrow());

        // No file-level marker: alignHarvestWithFold would copy one onto every row group.
        Map<String, Object> embedded = SourceStatisticsSerializer.embedStatistics(Map.of(), metadata.statistics().get());
        assertNull(embedded.get(SourceStatisticsSerializer.columnMinKey("s")));
        assertNull(embedded.get(SourceStatisticsSerializer.columnMaxKey("s")));
        assertNull(embedded.get(SourceStatisticsSerializer.columnMinUnservableKey("s")));
        assertNull(embedded.get(SourceStatisticsSerializer.columnMaxUnservableKey("s")));
        assertEquals(0L, embedded.get(SourceStatisticsSerializer.columnNullCountKey("s")));
        assertEquals(0L, embedded.get(SourceStatisticsSerializer.columnMinKey("id")));
    }

    private static void assertInexactRowGroups(List<RangeAwareFormatReader.SplitRange> ranges) {
        assertEquals("small row groups stay one split each", 2, ranges.size());
        Map<String, Object> rg0 = ranges.get(0).statistics();
        Map<String, Object> rg1 = ranges.get(1).statistics();
        assertEquals(Boolean.TRUE, rg0.get(SourceStatisticsSerializer.columnMinUnservableKey("s")));
        assertNull("the flagged minimum is not published", rg0.get(SourceStatisticsSerializer.columnMinKey("s")));
        assertEquals("an unset max flag stays servable", "eee", rg0.get(SourceStatisticsSerializer.columnMaxKey("s")));
        assertNull(rg0.get(SourceStatisticsSerializer.columnMaxUnservableKey("s")));
        assertEquals(0L, rg0.get(SourceStatisticsSerializer.columnNullCountKey("s")));

        assertEquals("an explicit true stays servable", "aaa", rg1.get(SourceStatisticsSerializer.columnMinKey("s")));
        assertNull(rg1.get(SourceStatisticsSerializer.columnMinUnservableKey("s")));
        assertEquals(Boolean.TRUE, rg1.get(SourceStatisticsSerializer.columnMaxUnservableKey("s")));
        assertNull(rg1.get(SourceStatisticsSerializer.columnMaxKey("s")));
        assertEquals(0L, rg1.get(SourceStatisticsSerializer.columnNullCountKey("s")));

        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(List.of(rg0, rg1));
        assertEquals(Boolean.TRUE, merged.get(SourceStatisticsSerializer.columnMinUnservableKey("s")));
        assertEquals(Boolean.TRUE, merged.get(SourceStatisticsSerializer.columnMaxUnservableKey("s")));
        assertNull(merged.get(SourceStatisticsSerializer.columnMinKey("s")));
        assertNull(merged.get(SourceStatisticsSerializer.columnMaxKey("s")));
        assertEquals(0L, merged.get(SourceStatisticsSerializer.columnNullCountKey("s")));
    }

    /**
     * Rewrites the Parquet footer of {@code parquetBytes} so that column {@code columnName} in
     * row group {@code rowGroupIndex} has its min/max statistics stripped while its
     * {@code null_count} is preserved. The result has {@code hasNonNullValue() == false},
     * {@code isNumNullsSet() == true}, and {@code isEmpty() == false} for that column chunk —
     * the shape pyarrow produces when a value exceeds the statistics size threshold.
     */
    private static byte[] stripBoundsFromColumn(byte[] parquetBytes, int rowGroupIndex, String columnName) throws IOException {
        return rewriteColumnStats(parquetBytes, rowGroupIndex, columnName, stats -> {
            stats.unsetMin();
            stats.unsetMax();
            stats.unsetMin_value();
            stats.unsetMax_value();
        });
    }

    /**
     * Rewrites the Parquet footer of {@code parquetBytes}, handing the Thrift statistics of column {@code columnName}
     * in row group {@code rowGroupIndex} to {@code patch}. Fails if that column chunk records no statistics.
     */
    private static byte[] rewriteColumnStats(
        byte[] parquetBytes,
        int rowGroupIndex,
        String columnName,
        Consumer<org.apache.parquet.format.Statistics> patch
    ) throws IOException {
        int len = parquetBytes.length;
        int footerLen = ByteBuffer.wrap(parquetBytes, len - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        int footerStart = len - 8 - footerLen;

        org.apache.parquet.format.FileMetaData thriftMeta;
        try (var in = new ByteArrayInputStream(parquetBytes, footerStart, footerLen)) {
            thriftMeta = Util.readFileMetaData(in);
        }

        boolean patched = false;
        for (ColumnChunk cc : thriftMeta.getRow_groups().get(rowGroupIndex).getColumns()) {
            if (cc.getMeta_data() != null && String.join(".", cc.getMeta_data().getPath_in_schema()).equals(columnName)) {
                org.apache.parquet.format.Statistics stats = cc.getMeta_data().getStatistics();
                if (stats != null) {
                    patch.accept(stats);
                    patched = true;
                }
            }
        }
        assertTrue("no statistics for column [" + columnName + "] in row group [" + rowGroupIndex + "]", patched);

        ByteArrayOutputStream newFooterBuf = new ByteArrayOutputStream();
        Util.writeFileMetaData(thriftMeta, newFooterBuf);
        byte[] newFooter = newFooterBuf.toByteArray();

        ByteArrayOutputStream result = new ByteArrayOutputStream(footerStart + newFooter.length + 8);
        result.write(parquetBytes, 0, footerStart);
        result.write(newFooter);
        result.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(newFooter.length).array());
        result.write(parquetBytes, len - 4, 4);
        return result.toByteArray();
    }

    /**
     * Writes a single-row-group Parquet file (5 rows) for the bound-poisoning tests. The schema
     * must contain an optional {@code BINARY(UTF8)} column named {@code s} and optionally a
     * required {@code INT64} column named {@code id}. When {@code allNullForS} is {@code true},
     * every row is left null for {@code s} (producing {@code hasNonNullValue() == false} with
     * {@code null_count == 5}); otherwise {@code s} gets the values {@code "aaa"} through
     * {@code "eee"}. When {@code statsDisabledColumns} names {@code s}, its statistics are
     * disabled so {@code Statistics.isEmpty() == true} in the footer.
     */
    private Path writeSingleRowGroupStrings(MessageType schema, Set<String> statsDisabledColumns, boolean allNullForS) throws IOException {
        Path path = createTempFile();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(new LocalOutputFile(path))
            .withConf(new PlainParquetConfiguration())
            .withCodecFactory(new PlainCompressionCodecFactory())
            .withType(schema)
            .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED);
        for (String col : statsDisabledColumns) {
            builder = builder.withStatisticsEnabled(col, false);
        }
        boolean hasId = schema.containsField("id");
        try (ParquetWriter<Group> writer = builder.build()) {
            for (int i = 0; i < 5; i++) {
                Group g = groupFactory.newGroup();
                if (hasId) {
                    g.add("id", (long) i);
                }
                if (allNullForS == false) {
                    // Values "aaa" through "eee" — distinct single-char repetitions so min="aaa", max="eee".
                    g.add("s", Binary.fromString(String.valueOf((char) ('a' + i)).repeat(3)));
                }
                writer.write(g);
            }
        }
        return path;
    }

    /**
     * Writes a single-row-group Parquet file (5 rows) with two optional {@code INT64} columns {@code x}
     * and {@code y} to a temp file, disabling footer statistics for the columns named in
     * {@code statsDisabledColumns}. The first {@code xNulls}/{@code yNulls} rows are left null for the
     * respective column. Returned as a {@link Path} so the caller can stitch several such files into a
     * multi-row-group file via {@link ParquetFileWriter#appendFile(org.apache.parquet.io.InputFile)}.
     */
    private Path writeSingleRowGroup(MessageType schema, Set<String> statsDisabledColumns, int xNulls, int yNulls) throws IOException {
        Path path = createTempFile();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(new LocalOutputFile(path))
            .withConf(new PlainParquetConfiguration())
            .withCodecFactory(new PlainCompressionCodecFactory())
            .withType(schema)
            .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED);
        for (String col : statsDisabledColumns) {
            builder = builder.withStatisticsEnabled(col, false);
        }
        try (ParquetWriter<Group> writer = builder.build()) {
            for (int i = 0; i < 5; i++) {
                Group g = groupFactory.newGroup();
                if (i >= xNulls) {
                    g.add("x", (long) i);
                }
                if (i >= yNulls) {
                    g.add("y", (long) i);
                }
                writer.write(g);
            }
        }
        return path;
    }

    public void testNestedStructEndToEndWithThreeWayNullPropagation() throws Exception {
        // OPTIONAL event { OPTIONAL action, OPTIONAL outcome }; rows cover:
        // (a) parent null
        // (b) parent non-null, action null
        // (c) both non-null
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalGroup()
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("action")
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("outcome")
                .named("event")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup(); // (a) parent null — no addGroup call
            Group g2 = factory.newGroup(); // (b) parent non-null, action null
            g2.addGroup("event").append("outcome", "success");
            Group g3 = factory.newGroup(); // (c) both non-null
            Group ev3 = g3.addGroup("event");
            ev3.append("action", "logout");
            ev3.append("outcome", "failure");
            return List.of(g1, g2, g3);
        });
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        StorageObject so = createStorageObject(parquetData);
        try (CloseableIterator<Page> iterator = reader.read(so, List.of("event.action"), 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(3, page.getPositionCount());
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            assertTrue("row 0 (parent null) -> child null", block.isNull(0));
            assertTrue("row 1 (parent non-null, child null) -> child null", block.isNull(1));
            assertFalse("row 2 (both non-null) -> non-null", block.isNull(2));
            assertEquals(new BytesRef("logout"), block.getBytesRef(block.getFirstValueIndex(2), new BytesRef()));
            page.releaseBlocks();
        }
    }

    // UINT_32: value 3,000,000,000 overflows signed int to -1,294,967,296
    public void testLargeUint32() throws Exception {
        var schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(32, false)) // unsigned
            .named("object_id")
            .named("test_schema");
        int unsignedBits = 0xFFFFFFFF; // negative in signed int
        byte[] data = createParquetFile(schema, f -> List.of(f.newGroup().append("object_id", unsignedBits)));
        StorageObject storageObject = createStorageObject(data);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        var meta = reader.metadata(storageObject);
        assertEquals("UINT_32 should map to LONG to hold unsigned 32-bit range", DataType.LONG, meta.schema().get(0).dataType());
        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(0xFFFFFFFFL, ((LongBlock) page.getBlock(0)).getLong(0));
            assertFalse(iterator.hasNext());
        }
    }

    // UINT_8: value 200 should be read as such
    public void testLargeUint8() throws Exception {
        var schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(8, false)) // unsigned
            .named("object_id")
            .named("test_schema");
        int unsignedBits = 200;
        byte[] data = createParquetFile(schema, f -> List.of(f.newGroup().append("object_id", unsignedBits)));
        StorageObject storageObject = createStorageObject(data);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        var meta = reader.metadata(storageObject);
        assertEquals("UINT_8 should map to INT to hold unsigned 8-bit range", DataType.INTEGER, meta.schema().get(0).dataType());
        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertEquals(200, ((IntBlock) page.getBlock(0)).getInt(0));
            assertFalse(iterator.hasNext());
        }
    }

    // WHERE pushdown over a uint32 column (physical INT32, widened to
    // ESQL LONG) used to build a Parquet longColumn FilterPredicate, which parquet-mr rejects
    // against the file's INT32 schema — every comparator 500d. This exercises the full read
    // path end to end: the reader must not throw, and must return exactly the matching rows.
    // A sibling uint16 column (stays ESQL INTEGER, never widened) is the issue's suggested
    // "already works" control.
    public void testUint32FilterPushdownDoesNotThrowAndReturnsMatchingRows() throws Exception {
        var schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(32, false)) // unsigned
            .named("u32")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(16, false)) // unsigned control
            .named("u16")
            .named("test_schema");

        // Values straddle Integer.MAX_VALUE, matching the issue's 3,000,000,000-style overflow.
        long[] u32Values = { 50_000L, 100_000L, 200_000L, 3_000_000_000L, 4_000_000_000L };
        int[] u16Values = { 10, 50, 150, 200, 300 };
        byte[] data = createParquetFile(schema, f -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < u32Values.length; i++) {
                Group g = f.newGroup();
                g.append("u32", (int) u32Values[i]);
                g.append("u16", u16Values[i]);
                groups.add(g);
            }
            return groups;
        });
        StorageObject storageObject = createStorageObject(data);

        // The issue's exact reproducer: WHERE u32 > 100000.
        org.elasticsearch.xpack.esql.core.expression.Expression u32Filter =
            new org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan(
                Source.EMPTY,
                new ReferenceAttribute(Source.EMPTY, "u32", DataType.LONG),
                new org.elasticsearch.xpack.esql.core.expression.Literal(Source.EMPTY, 100_000L, DataType.LONG),
                null
            );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withPushedFilter(
            new ParquetPushedExpressions(List.of(u32Filter))
        );

        List<Long> survivors = new ArrayList<>();
        try (CloseableIterator<Page> iterator = reader.read(storageObject, List.of("u32"), 10)) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                LongBlock block = (LongBlock) page.getBlock(0);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    survivors.add(block.getLong(i));
                }
                page.releaseBlocks();
            }
        }
        assertEquals(List.of(200_000L, 3_000_000_000L, 4_000_000_000L), survivors);
    }

    // Companion IN/AND coverage, per the issue's "every operator fails" list.
    public void testUint32InAndCombinedAndFilterPushdown() throws Exception {
        var schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(32, false))
            .named("u32")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(16, false))
            .named("u16")
            .named("test_schema");

        long[] u32Values = { 50_000L, 100_000L, 200_000L, 3_000_000_000L, 4_000_000_000L };
        int[] u16Values = { 10, 50, 150, 200, 300 };
        byte[] data = createParquetFile(schema, f -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < u32Values.length; i++) {
                Group g = f.newGroup();
                g.append("u32", (int) u32Values[i]);
                g.append("u16", u16Values[i]);
                groups.add(g);
            }
            return groups;
        });

        // IN (100000, 4000000000)
        org.elasticsearch.xpack.esql.core.expression.Expression inFilter =
            new org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In(
                Source.EMPTY,
                new ReferenceAttribute(Source.EMPTY, "u32", DataType.LONG),
                List.of(
                    new org.elasticsearch.xpack.esql.core.expression.Literal(Source.EMPTY, 100_000L, DataType.LONG),
                    new org.elasticsearch.xpack.esql.core.expression.Literal(Source.EMPTY, 4_000_000_000L, DataType.LONG)
                )
            );
        ParquetFormatReader inReader = new ParquetFormatReader(blockFactory).withPushedFilter(
            new ParquetPushedExpressions(List.of(inFilter))
        );
        List<Long> inSurvivors = new ArrayList<>();
        try (CloseableIterator<Page> iterator = inReader.read(createStorageObject(data), List.of("u32"), 10)) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                LongBlock block = (LongBlock) page.getBlock(0);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    inSurvivors.add(block.getLong(i));
                }
                page.releaseBlocks();
            }
        }
        assertEquals(List.of(100_000L, 4_000_000_000L), inSurvivors);

        // u32 > 100000 AND u16 > 100 (combined predicate across a widened and a non-widened column)
        org.elasticsearch.xpack.esql.core.expression.Expression u32Gt =
            new org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan(
                Source.EMPTY,
                new ReferenceAttribute(Source.EMPTY, "u32", DataType.LONG),
                new org.elasticsearch.xpack.esql.core.expression.Literal(Source.EMPTY, 100_000L, DataType.LONG),
                null
            );
        org.elasticsearch.xpack.esql.core.expression.Expression u16Gt =
            new org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan(
                Source.EMPTY,
                new ReferenceAttribute(Source.EMPTY, "u16", DataType.INTEGER),
                new org.elasticsearch.xpack.esql.core.expression.Literal(Source.EMPTY, 100, DataType.INTEGER),
                null
            );
        org.elasticsearch.xpack.esql.core.expression.Expression combined =
            new org.elasticsearch.xpack.esql.expression.predicate.logical.And(Source.EMPTY, u32Gt, u16Gt);
        ParquetFormatReader andReader = new ParquetFormatReader(blockFactory).withPushedFilter(
            new ParquetPushedExpressions(List.of(combined))
        );
        List<Long> andSurvivors = new ArrayList<>();
        try (CloseableIterator<Page> iterator = andReader.read(createStorageObject(data), List.of("u32"), 10)) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                LongBlock block = (LongBlock) page.getBlock(0);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    andSurvivors.add(block.getLong(i));
                }
                page.releaseBlocks();
            }
        }
        // u16 > 100 keeps rows [150, 200, 300] -> u32 values [200000, 3000000000, 4000000000];
        // u32 > 100000 further restricts to the same three (100000 itself is excluded by u16=50 anyway).
        assertEquals(List.of(200_000L, 3_000_000_000L, 4_000_000_000L), andSurvivors);
    }

    // follow-up: aggregate (MIN/MAX) pushdown reads a uint32 column's row-group
    // statistics straight off the Parquet footer, which stores the raw INT32 bit pattern. Without
    // widening, a value above Integer.MAX_VALUE (e.g. 4_000_000_000) sign-extends into a negative
    // long, breaking both the SourceStatistics SPI contract (values must match ESQL's in-memory
    // LONG representation) and any downstream consumer (aggregate pushdown, split-skip
    // classification). Exercises both statistics paths: extractStatistics (metadata) and
    // buildRowGroupStats (discoverSplitRanges).
    public void testUint32StatisticsWidenToUnsignedLong() throws Exception {
        var schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(32, false)) // unsigned
            .named("u32")
            .named("test_schema");

        long[] u32Values = { 50_000L, 100_000L, 200_000L, 3_000_000_000L, 4_000_000_000L };
        byte[] data = createParquetFile(schema, f -> {
            List<Group> groups = new ArrayList<>();
            for (long value : u32Values) {
                groups.add(f.newGroup().append("u32", (int) value));
            }
            return groups;
        });
        StorageObject storageObject = createStorageObject(data);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // --- extractStatistics path (metadata) ---
        SourceMetadata metadata = reader.metadata(storageObject);
        var colStats = metadata.statistics().orElseThrow().columnStatistics().orElseThrow().get("u32");
        assertEquals("min must widen to the true unsigned magnitude, not sign-extend", Optional.of(50_000L), colStats.minValue());
        assertEquals("max must widen to the true unsigned magnitude, not sign-extend", Optional.of(4_000_000_000L), colStats.maxValue());

        // --- buildRowGroupStats path (discoverSplitRanges) ---
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertFalse("expected at least one split range", ranges.isEmpty());
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            Map<String, Object> stats = range.statistics();
            assertEquals(50_000L, stats.get("_stats.columns.u32.min"));
            assertEquals(4_000_000_000L, stats.get("_stats.columns.u32.max"));
        }
    }

    // Fast-follow to the uint32 case above: a uint64 column's row-group statistics are also raw
    // physical INT64 values, but unlike uint32 the fix isn't a widen — ESQL's UNSIGNED_LONG is
    // already a 64-bit type, so it stores values sign-flip-encoded (value ^ 2^63) inside a signed
    // LongBlock (see testUnsignedLong64SignFlipEncoding). Row-group stats must go through that same
    // encoding, or a MIN/MAX pushdown answer (and split-skip classification) would compare the raw
    // on-disk bit pattern against an encoded query literal, comparing values from two different
    // domains. Covers both sides of the encoding boundary (0 -> Long.MIN_VALUE, 2^64-1 ->
    // Long.MAX_VALUE) and exercises both statistics paths: extractStatistics (metadata) and
    // buildRowGroupStats (discoverSplitRanges).
    public void testUint64StatisticsSignFlipEncode() throws Exception {
        var schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.intType(64, false)) // unsigned
            .named("u64")
            .named("test_schema");

        // Raw physical INT64 bit patterns as parquet-mr would store them: 2^64-1 round-trips through
        // a Java long as -1L (0xFFFFFFFFFFFFFFFF), the unsigned maximum.
        long[] u64Values = { 0L, 100_000L, Long.MAX_VALUE, -1L };
        byte[] data = createParquetFile(schema, f -> {
            List<Group> groups = new ArrayList<>();
            for (long value : u64Values) {
                groups.add(f.newGroup().append("u64", value));
            }
            return groups;
        });
        StorageObject storageObject = createStorageObject(data);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        long expectedMin = 0L ^ Long.MIN_VALUE;
        long expectedMax = -1L ^ Long.MIN_VALUE;

        // --- extractStatistics path (metadata) ---
        SourceMetadata metadata = reader.metadata(storageObject);
        var colStats = metadata.statistics().orElseThrow().columnStatistics().orElseThrow().get("u64");
        assertEquals("min must be sign-flip encoded, not the raw physical bit pattern", Optional.of(expectedMin), colStats.minValue());
        assertEquals("max must be sign-flip encoded, not the raw physical bit pattern", Optional.of(expectedMax), colStats.maxValue());

        // --- buildRowGroupStats path (discoverSplitRanges) ---
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertFalse("expected at least one split range", ranges.isEmpty());
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            Map<String, Object> stats = range.statistics();
            assertEquals(expectedMin, stats.get("_stats.columns.u64.min"));
            assertEquals(expectedMax, stats.get("_stats.columns.u64.max"));
        }
    }

    public void testLargeUnsignedLong() throws Exception {
        var schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.intType(64, false)) // unsigned
            .named("object_id")
            .named("test_schema");
        long unsignedBits = 0xFFFFFFFFFFFFFFFFL; // negative in signed long
        byte[] data = createParquetFile(schema, f -> List.of(f.newGroup().append("object_id", unsignedBits)));
        StorageObject storageObject = createStorageObject(data);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        var meta = reader.metadata(storageObject);
        assertEquals("UINT_64 should map to UNSIGNED_LONG", DataType.UNSIGNED_LONG, meta.schema().get(0).dataType());
        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            // ESQL stores unsigned_long sign-flip-encoded (value ^ 2^63); the output edge decodes it back to the true value.
            assertEquals(unsignedBits ^ Long.MIN_VALUE, ((LongBlock) page.getBlock(0)).getLong(0));
            assertFalse(iterator.hasNext());
        }
    }

    public void testUnsignedLong64SignFlipEncoding() throws Exception {
        assertUnsignedLong64SignFlipEncoding(new ParquetFormatReader(blockFactory, false)); // baseline reader
    }

    public void testUnsignedLong64SignFlipEncodingOptimizedReader() throws Exception {
        assertUnsignedLong64SignFlipEncoding(new ParquetFormatReader(blockFactory, true)); // optimized reader
    }

    /**
     * A 64-bit unsigned column maps to UNSIGNED_LONG, which ESQL stores in a signed LongBlock in sign-flip-encoded form
     * ({@code value ^ 2^63}) so signed-long ordering matches unsigned ordering. The producer (this reader) must emit the
     * encoded form because the output edge unconditionally decodes UNSIGNED_LONG blocks. This asserts the encode is applied
     * across representative values, including {@code 0} and {@code 2^64-1}, on both reader paths.
     */
    private void assertUnsignedLong64SignFlipEncoding(ParquetFormatReader reader) throws Exception {
        var schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.intType(64, false)) // unsigned, bit-width 64
            .named("u64")
            .named("test_schema");
        // The encoding (v ^ 2^63) maps unsigned values in [0, 2^63-1] to negative longs and [2^63, 2^64-1] to non-negative
        // longs. Cover both sides of that boundary: 0, small positive, 2^63-1 (largest value encoding to a negative long),
        // 2^63 (smallest value encoding to a non-negative long), and 2^64-1.
        long[] unsignedValues = { 0L, 100L, 0x7FFFFFFFFFFFFFFFL, 0x8000000000000000L, 0xFFFFFFFFFFFFFFFFL };
        byte[] data = createParquetFile(schema, f -> {
            List<Group> g = new ArrayList<>();
            for (long bits : unsignedValues) {
                g.add(f.newGroup().append("u64", bits));
            }
            return g;
        });
        var so = createStorageObject(data);
        assertEquals(DataType.UNSIGNED_LONG, reader.metadata(so).schema().get(0).dataType());
        try (CloseableIterator<Page> it = reader.read(so, null, 10)) {
            LongBlock block = (LongBlock) it.next().getBlock(0);
            for (int i = 0; i < unsignedValues.length; i++) {
                // contract: a uint64 column is stored sign-flip-encoded (v ^ 2^63 == asLongUnsigned(v))
                assertEquals(unsignedValues[i] ^ Long.MIN_VALUE, block.getLong(i));
            }
        }
    }

    public void testUnsignedLong64ConstantColumnEncoding() throws Exception {
        assertUnsignedLong64ConstantColumnEncoding(new ParquetFormatReader(blockFactory, false), false); // baseline reader
    }

    public void testUnsignedLong64ConstantColumnEncodingOptimizedReader() throws Exception {
        // The optimized reader collapses an all-equal column into a constant block; assert both the encoding and the collapse,
        // which proves the encode is applied before constant detection rather than after.
        assertUnsignedLong64ConstantColumnEncoding(new ParquetFormatReader(blockFactory, true), true);
    }

    /**
     * A constant unsigned_long column must still be sign-flip-encoded. The encode is applied before constant detection,
     * so a collapsed constant block holds the encoded value rather than the raw bits.
     *
     * @param expectConstantCollapse when {@code true} the block is additionally asserted to be a constant vector; only the
     *                               optimized reader performs this collapse, so the baseline reader passes {@code false}.
     */
    private void assertUnsignedLong64ConstantColumnEncoding(ParquetFormatReader reader, boolean expectConstantCollapse) throws Exception {
        var schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.intType(64, false)) // unsigned
            .named("u64")
            .named("test_schema");
        long unsignedBits = 0xFFFFFFFFFFFFFFFFL; // 2^64-1, constant across all rows
        byte[] data = createParquetFile(schema, f -> {
            List<Group> g = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                g.add(f.newGroup().append("u64", unsignedBits));
            }
            return g;
        });
        var so = createStorageObject(data);
        try (CloseableIterator<Page> it = reader.read(so, null, 100)) {
            LongBlock block = (LongBlock) it.next().getBlock(0);
            assertEquals(16, block.getPositionCount());
            for (int i = 0; i < block.getPositionCount(); i++) {
                assertEquals(unsignedBits ^ Long.MIN_VALUE, block.getLong(i));
            }
            if (expectConstantCollapse) {
                assertTrue("optimized reader should collapse an all-equal column into a constant vector", block.asVector().isConstant());
            }
        }
    }

    private static MessageType threeColumnSchema() {
        return Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("a")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("b")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("c")
            .named("schema");
    }

    /**
     * Full scan: no filter (filteringRequired == false) and no threshold must emit zero index
     * paths. Regression guard — an earlier version keyed gating off {@code recordFilter == null},
     * but the production record filter is {@code FilterCompat.NOOP} (never null) for an unfiltered
     * read, which silently disabled the gating and fetched every page index.
     */
    public void testComputeIndexColumnPathsFullScanEmitsNothing() {
        ParquetFormatReader.IndexColumnPaths paths = ParquetFormatReader.computeIndexColumnPaths(
            false,
            Set.of(),
            false,
            null,
            null,
            threeColumnSchema(),
            FormatReader.NO_LIMIT
        );
        assertNotNull("full scan must gate (non-null sets), not fall back to unrestricted", paths.columnIndexPaths());
        assertNotNull(paths.offsetIndexPaths());
        assertTrue("full scan must not fetch any column index", paths.columnIndexPaths().isEmpty());
        assertTrue("full scan must not fetch any offset index", paths.offsetIndexPaths().isEmpty());
    }

    /**
     * Filtered read: predicate columns get both indexes; projected columns get the offset index
     * (to skip non-surviving pages); non-predicate columns get no column index.
     */
    public void testComputeIndexColumnPathsFilteredQuery() {
        ParquetFormatReader.IndexColumnPaths paths = ParquetFormatReader.computeIndexColumnPaths(
            true,
            Set.of("a"),
            true,
            Set.of("a"),
            null,
            threeColumnSchema(),
            FormatReader.NO_LIMIT
        );
        assertEquals("only the predicate column needs a column index", Set.of("a"), paths.columnIndexPaths());
        assertEquals(
            "every projected column (plus the predicate column) needs an offset index",
            Set.of("a", "b", "c"),
            paths.offsetIndexPaths()
        );
    }

    /**
     * A predicate column that is not projected must still carry both indexes so
     * {@code ColumnIndexRowRangesComputer} can evaluate the predicate against it.
     */
    public void testComputeIndexColumnPathsNonProjectedPredicateColumn() {
        MessageType projected = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("b").named("schema");
        ParquetFormatReader.IndexColumnPaths paths = ParquetFormatReader.computeIndexColumnPaths(
            true,
            Set.of("a"),
            true,
            Set.of("a"),
            null,
            projected,
            FormatReader.NO_LIMIT
        );
        assertEquals(Set.of("a"), paths.columnIndexPaths());
        assertEquals(
            "predicate column a (not projected) and projected column b both need offset index",
            Set.of("a", "b"),
            paths.offsetIndexPaths()
        );
    }

    /**
     * Threshold-only top-N (no filter): only the sort column needs both indexes; projected columns
     * are not added because, without a filter, reads are sequential and need no offset index.
     */
    public void testComputeIndexColumnPathsThresholdOnly() {
        ParquetFormatReader.IndexColumnPaths paths = ParquetFormatReader.computeIndexColumnPaths(
            false,
            Set.of(),
            false,
            null,
            "a",
            threeColumnSchema(),
            FormatReader.NO_LIMIT
        );
        assertEquals(Set.of("a"), paths.columnIndexPaths());
        assertEquals(Set.of("a"), paths.offsetIndexPaths());
    }

    /**
     * Legacy FilterPredicateCompat path: a filter is active but its predicate columns cannot be
     * enumerated, so gating is unsafe and both sets must be null (unrestricted preload).
     */
    public void testComputeIndexColumnPathsLegacyFilterIsUnrestricted() {
        ParquetFormatReader.IndexColumnPaths paths = ParquetFormatReader.computeIndexColumnPaths(
            true,
            null,
            true,
            null,
            null,
            threeColumnSchema(),
            FormatReader.NO_LIMIT
        );
        assertNull("legacy filter path must not gate", paths.columnIndexPaths());
        assertNull("legacy filter path must not gate", paths.offsetIndexPaths());
    }

    /**
     * Pushdown that yields no Parquet {@code FilterPredicate} (e.g. a pure {@code WildcardLike}):
     * predicate columns are enumerable but {@code pageRangeFilterActive} is false, so no page-level
     * {@code RowRanges} are ever computed. The predicate-column page indexes must not be fetched -
     * they would be fetched and discarded.
     */
    public void testComputeIndexColumnPathsPushdownWithoutFilterPredicate() {
        ParquetFormatReader.IndexColumnPaths paths = ParquetFormatReader.computeIndexColumnPaths(
            false,
            Set.of(),
            false,
            Set.of("a"),
            null,
            threeColumnSchema(),
            FormatReader.NO_LIMIT
        );
        assertNotNull("must gate (non-null sets), not fall back to unrestricted", paths.columnIndexPaths());
        assertNotNull(paths.offsetIndexPaths());
        assertTrue("no FilterPredicate -> predicate column index must not be fetched", paths.columnIndexPaths().isEmpty());
        assertTrue("no FilterPredicate -> no offset index must be fetched", paths.offsetIndexPaths().isEmpty());
    }

    /**
     * Unnarrowable filter (e.g. standalone IP UDP): ColumnIndex is skipped, predicate OffsetIndex is
     * skipped, projection-only OffsetIndex is preserved for late-materialization clipping, and any
     * dynamic TopN threshold column keeps both indexes.
     */
    public void testComputeIndexColumnPathsUnnarrowableUdpAndLateMat() {
        ParquetFormatReader.IndexColumnPaths standalone = ParquetFormatReader.computeIndexColumnPaths(
            true,
            Set.of(),
            true,
            Set.of("a"),
            null,
            threeColumnSchema(),
            FormatReader.NO_LIMIT
        );
        assertTrue(standalone.columnIndexPaths().isEmpty());
        assertEquals(Set.of("b", "c"), standalone.offsetIndexPaths());

        ParquetFormatReader.IndexColumnPaths withThreshold = ParquetFormatReader.computeIndexColumnPaths(
            true,
            Set.of(),
            true,
            Set.of("a"),
            "b",
            threeColumnSchema(),
            FormatReader.NO_LIMIT
        );
        assertEquals(Set.of("b"), withThreshold.columnIndexPaths());
        assertEquals(Set.of("b", "c"), withThreshold.offsetIndexPaths());

        ParquetFormatReader.IndexColumnPaths withSibling = ParquetFormatReader.computeIndexColumnPaths(
            true,
            Set.of("b"),
            true,
            Set.of("a", "b"),
            null,
            threeColumnSchema(),
            FormatReader.NO_LIMIT
        );
        assertEquals(Set.of("b"), withSibling.columnIndexPaths());
        assertEquals(Set.of("a", "b", "c"), withSibling.offsetIndexPaths());
    }

    // --- Temporal stats decode regression ---

    /**
     * Verifies that Parquet footer statistics for temporal columns (date32, timestamp[us],
     * timestamp[ms]) are published as epoch-millis, matching the scan-path decode. Before the
     * fix, date32 stats were raw days and timestamp[us] stats were raw microseconds.
     */
    public void testTemporalStatsDecodeToEpochMillis() throws Exception {
        long millis2000 = Instant.parse("2000-01-01T00:00:00Z").toEpochMilli(); // 946684800000
        long millis2020 = Instant.parse("2020-01-01T00:00:00Z").toEpochMilli(); // 1577836800000

        int days2000 = (int) (millis2000 / ParquetColumnDecoding.MILLIS_PER_DAY);
        int days2020 = (int) (millis2020 / ParquetColumnDecoding.MILLIS_PER_DAY);
        long micros2000 = millis2000 * 1_000;
        long micros2020 = millis2020 * 1_000;
        // timestamp[us] resolves to DATE_NANOS, so its published stats are epoch-nanos (matching the scan).
        long nanos2000 = millis2000 * 1_000_000;
        long nanos2020 = millis2020 * 1_000_000;

        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.dateType())
            .named("d32")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("tus")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("tms")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("d32", days2000);
            g1.add("tus", micros2000);
            g1.add("tms", millis2000);
            Group g2 = factory.newGroup();
            g2.add("d32", days2020);
            g2.add("tus", micros2020);
            g2.add("tms", millis2020);
            return List.of(g1, g2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // --- extractStatistics path (metadata) ---
        SourceMetadata metadata = reader.metadata(storageObject);
        assertTrue("expected source statistics", metadata.statistics().isPresent());
        var colStats = metadata.statistics().get().columnStatistics().get();

        var d32Stats = colStats.get("d32");
        assertEquals("date32 min must be epoch-millis", Optional.of(millis2000), d32Stats.minValue());
        assertEquals("date32 max must be epoch-millis", Optional.of(millis2020), d32Stats.maxValue());

        var tusStats = colStats.get("tus");
        assertEquals("timestamp[us] min must be epoch-nanos (DATE_NANOS)", Optional.of(nanos2000), tusStats.minValue());
        assertEquals("timestamp[us] max must be epoch-nanos (DATE_NANOS)", Optional.of(nanos2020), tusStats.maxValue());

        var tmsStats = colStats.get("tms");
        assertEquals("timestamp[ms] min must be epoch-millis (no double-divide)", Optional.of(millis2000), tmsStats.minValue());
        assertEquals("timestamp[ms] max must be epoch-millis (no double-divide)", Optional.of(millis2020), tmsStats.maxValue());

        // --- buildRowGroupStats path (discoverSplitRanges) ---
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertFalse("expected at least one split range", ranges.isEmpty());

        // buildRowGroupStats is wired separately from extractStatistics, so assert every temporal
        // column here too. date32 and timestamp[ms] publish epoch-millis; timestamp[us] is DATE_NANOS
        // and publishes epoch-nanos.
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            Map<String, Object> stats = range.statistics();
            for (String col : List.of("d32", "tus", "tms")) {
                long lo = col.equals("tus") ? nanos2000 : millis2000;
                long hi = col.equals("tus") ? nanos2020 : millis2020;
                Object min = stats.get("_stats.columns." + col + ".min");
                Object max = stats.get("_stats.columns." + col + ".max");
                if (min != null) {
                    long minVal = ((Number) min).longValue();
                    assertTrue(col + " split min must match scan-path decode", minVal == lo || minVal == hi);
                }
                if (max != null) {
                    long maxVal = ((Number) max).longValue();
                    assertTrue(col + " split max must match scan-path decode", maxVal == lo || maxVal == hi);
                }
            }
        }

        // --- scan-vs-stats parity ---
        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 100)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            LongBlock d32Block = (LongBlock) page.getBlock(0);
            LongBlock tusBlock = (LongBlock) page.getBlock(1);
            LongBlock tmsBlock = (LongBlock) page.getBlock(2);

            long scanD32Min = Long.MAX_VALUE, scanD32Max = Long.MIN_VALUE;
            long scanTusMin = Long.MAX_VALUE, scanTusMax = Long.MIN_VALUE;
            long scanTmsMin = Long.MAX_VALUE, scanTmsMax = Long.MIN_VALUE;
            for (int i = 0; i < page.getPositionCount(); i++) {
                long d = d32Block.getLong(i);
                scanD32Min = Math.min(scanD32Min, d);
                scanD32Max = Math.max(scanD32Max, d);
                long u = tusBlock.getLong(i);
                scanTusMin = Math.min(scanTusMin, u);
                scanTusMax = Math.max(scanTusMax, u);
                long m = tmsBlock.getLong(i);
                scanTmsMin = Math.min(scanTmsMin, m);
                scanTmsMax = Math.max(scanTmsMax, m);
            }
            assertEquals("scan d32 min == stats d32 min", scanD32Min, ((Number) d32Stats.minValue().get()).longValue());
            assertEquals("scan d32 max == stats d32 max", scanD32Max, ((Number) d32Stats.maxValue().get()).longValue());
            assertEquals("scan tus min == stats tus min", scanTusMin, ((Number) tusStats.minValue().get()).longValue());
            assertEquals("scan tus max == stats tus max", scanTusMax, ((Number) tusStats.maxValue().get()).longValue());
            assertEquals("scan tms min == stats tms min", scanTmsMin, ((Number) tmsStats.minValue().get()).longValue());
            assertEquals("scan tms max == stats tms max", scanTmsMax, ((Number) tmsStats.maxValue().get()).longValue());
            page.releaseBlocks();
        }
    }

    /**
     * Verifies that Parquet footer statistics for Binary-backed FLOAT16 and DECIMAL columns (logical
     * types over BINARY/FIXED_LEN_BYTE_ARRAY) are decoded to {@code double}, matching the scan-path
     * decode. Before the fix, {@code normalizeStatValue} stringified these via
     * {@code Binary#toStringUsingUTF8}, and the DOUBLE-typed MIN/MAX aggregate would throw
     * {@code ClassCastException} trying to read the stat as a Double.
     */
    public void testBinaryBackedFloat16AndDecimalStatsDecodeToDouble() throws Exception {
        float f16Lo = -1.0f;
        float f16Hi = 3.14f;
        double f16LoExpected = Float.float16ToFloat(Float.floatToFloat16(f16Lo));
        double f16HiExpected = Float.float16ToFloat(Float.floatToFloat16(f16Hi));

        int decimalScale = 2;
        long decimalLoUnscaled = -100; // -1.00
        long decimalHiUnscaled = 1234567; // 12345.67
        double decimalLoExpected = new BigDecimal(BigInteger.valueOf(decimalLoUnscaled), decimalScale).doubleValue();
        double decimalHiExpected = new BigDecimal(BigInteger.valueOf(decimalHiUnscaled), decimalScale).doubleValue();

        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(2)
            .as(LogicalTypeAnnotation.float16Type())
            .named("f16")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.decimalType(decimalScale, 10))
            .named("dec")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("f16", Binary.fromConstantByteArray(toFloat16Bytes(f16Lo)));
            g1.add("dec", Binary.fromConstantByteArray(BigInteger.valueOf(decimalLoUnscaled).toByteArray()));
            Group g2 = factory.newGroup();
            g2.add("f16", Binary.fromConstantByteArray(toFloat16Bytes(f16Hi)));
            g2.add("dec", Binary.fromConstantByteArray(BigInteger.valueOf(decimalHiUnscaled).toByteArray()));
            return List.of(g1, g2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // --- extractStatistics path (metadata) ---
        SourceMetadata metadata = reader.metadata(storageObject);
        assertTrue("expected source statistics", metadata.statistics().isPresent());
        var colStats = metadata.statistics().get().columnStatistics().get();

        var f16Stats = colStats.get("f16");
        assertEquals(Optional.of(f16LoExpected), f16Stats.minValue());
        assertEquals(Optional.of(f16HiExpected), f16Stats.maxValue());
        assertThat(f16Stats.minValue().get(), instanceOf(Double.class));

        var decStats = colStats.get("dec");
        assertEquals(Optional.of(decimalLoExpected), decStats.minValue());
        assertEquals(Optional.of(decimalHiExpected), decStats.maxValue());
        assertThat(decStats.minValue().get(), instanceOf(Double.class));

        // --- buildRowGroupStats path (discoverSplitRanges) ---
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertFalse("expected at least one split range", ranges.isEmpty());
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            Map<String, Object> stats = range.statistics();
            Object f16Min = stats.get("_stats.columns.f16.min");
            if (f16Min != null) {
                assertThat(f16Min, instanceOf(Double.class));
            }
            Object decMin = stats.get("_stats.columns.dec.min");
            if (decMin != null) {
                assertThat(decMin, instanceOf(Double.class));
            }
        }
    }

    public void testZeroMinimumOfFloat16IsNotServedAndZeroMinimumOfBinaryDecimalIs() throws Exception {
        assertFloat16AndDecimalZeroMinimum(ColumnOrder.typeDefined(), null);
    }

    public void testZeroMinimumOfFloat16IsServedUnderTotalOrder() throws Exception {
        assertFloat16AndDecimalZeroMinimum(ColumnOrder.ieee754TotalOrder(), 0.0);
    }

    private void assertFloat16AndDecimalZeroMinimum(ColumnOrder float16Order, Double expectedFloat16Min) throws Exception {
        MessageType schema = Types.buildMessage()
            .addField(
                Types.required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                    .length(2)
                    .as(LogicalTypeAnnotation.float16Type())
                    .columnOrder(float16Order)
                    .named("f16")
            )
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.decimalType(2, 10))
            .named("dec")
            .named("test_schema");
        float[] halves = { 0.0f, 1.5f, 2.0f };
        long[] decimals = { 0, 250, 700 };
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int i = 0; i < halves.length; i++) {
                Group g = factory.newGroup();
                g.add("f16", Binary.fromConstantByteArray(toFloat16Bytes(halves[i])));
                g.add("dec", Binary.fromConstantByteArray(BigInteger.valueOf(decimals[i]).toByteArray()));
                rows.add(g);
            }
            return rows;
        });
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        var colStats = reader.metadata(createStorageObject(parquetData)).statistics().get().columnStatistics().get();
        assertEquals(Optional.ofNullable(expectedFloat16Min), colStats.get("f16").minValue());
        assertEquals(Optional.of(2.0), colStats.get("f16").maxValue());
        assertEquals(Optional.of(0.0), colStats.get("dec").minValue());
        assertEquals(Optional.of(7.0), colStats.get("dec").maxValue());

        Map<String, Object> stats = reader.discoverSplitRanges(createStorageObject(parquetData)).getFirst().statistics();
        assertEquals(expectedFloat16Min, stats.get("_stats.columns.f16.min"));
        assertEquals(2.0, stats.get("_stats.columns.f16.max"));
        assertEquals(0.0, stats.get("_stats.columns.dec.min"));
        assertEquals(7.0, stats.get("_stats.columns.dec.max"));
    }

    /**
     * An empty unscaled value in a BINARY-backed DECIMAL column (which no valid writer emits) is ordered as 0 by
     * parquet-java when it computes the footer min/max, so such a stat must decode as 0, the value the scan reads
     * for it. Before the fix the stat failed in {@link BigInteger}. Bounds that bracket every scanned value are
     * what keep split pruning from dropping matching rows, so this also checks the bounds equal the scan's extremes.
     * {@code dec_max} holds the empty value as its max (above a negative value), {@code dec_min} as its min (below
     * a positive value).
     */
    public void testBinaryDecimalEmptyStatDecodesAsZero() throws Exception {
        int scale = 2;
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.decimalType(scale, 9))
            .named("dec_max")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.decimalType(scale, 9))
            .named("dec_min")
            .named("test_schema");
        byte[] empty = new byte[0];
        byte[] negative = BigInteger.valueOf(-678).toByteArray(); // -6.78
        byte[] positive = BigInteger.valueOf(12345).toByteArray(); // 123.45
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("dec_max", Binary.fromConstantByteArray(negative));
            g1.add("dec_min", Binary.fromConstantByteArray(empty));
            Group g2 = factory.newGroup();
            g2.add("dec_max", Binary.fromConstantByteArray(empty));
            g2.add("dec_min", Binary.fromConstantByteArray(positive));
            return List.of(g1, g2);
        });
        StorageObject storageObject = createStorageObject(parquetData);

        // The fixture must really carry empty stats: parquet-java orders the empty value as 0.
        List<BlockMetaData> rowGroups = footerOf(storageObject).getBlocks();
        assertEquals(1, rowGroups.size());
        Statistics<?> maxColStats = rowGroups.getFirst().getColumns().get(0).getStatistics();
        Statistics<?> minColStats = rowGroups.getFirst().getColumns().get(1).getStatistics();
        assertEquals(Binary.fromConstantByteArray(negative), maxColStats.genericGetMin());
        assertEquals(0, ((Binary) maxColStats.genericGetMax()).length());
        assertEquals(0, ((Binary) minColStats.genericGetMin()).length());
        assertEquals(Binary.fromConstantByteArray(positive), minColStats.genericGetMax());

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        double[][] expectedBounds = { { -6.78, 0.0 }, { 0.0, 123.45 } };
        List<String> columns = List.of("dec_max", "dec_min");

        // --- extractStatistics path (metadata) ---
        var colStats = reader.metadata(storageObject).statistics().get().columnStatistics().get();
        for (int c = 0; c < columns.size(); c++) {
            var stats = colStats.get(columns.get(c));
            assertEquals(columns.get(c) + " min", Optional.of(expectedBounds[c][0]), stats.minValue());
            assertEquals(columns.get(c) + " max", Optional.of(expectedBounds[c][1]), stats.maxValue());
        }

        // --- buildRowGroupStats path (discoverSplitRanges), which split pruning reads ---
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertFalse("expected at least one split range", ranges.isEmpty());
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            for (int c = 0; c < columns.size(); c++) {
                assertEquals(expectedBounds[c][0], range.statistics().get("_stats.columns." + columns.get(c) + ".min"));
                assertEquals(expectedBounds[c][1], range.statistics().get("_stats.columns." + columns.get(c) + ".max"));
            }
        }

        // --- scan-vs-stats parity: the bounds are exactly the scanned extremes ---
        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 100)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            try {
                for (int c = 0; c < columns.size(); c++) {
                    DoubleBlock block = page.getBlock(c);
                    assertEquals(2, block.getPositionCount());
                    double scanMin = Math.min(block.getDouble(0), block.getDouble(1));
                    double scanMax = Math.max(block.getDouble(0), block.getDouble(1));
                    assertEquals(columns.get(c) + " scan min", expectedBounds[c][0], scanMin, 0.0);
                    assertEquals(columns.get(c) + " scan max", expectedBounds[c][1], scanMax, 0.0);
                }
            } finally {
                page.releaseBlocks();
            }
            assertFalse(iterator.hasNext());
        }
    }

    /**
     * A FIXED_LEN_BYTE_ARRAY DECIMAL value always has the declared width, and parquet-java never truncates such bounds,
     * so a footer statistic of any other length is corrupt. Unlike the empty BINARY case above it must not be decoded:
     * a short (or empty) DECIMAL reads as a value the column never holds, which could prune a split or answer MIN/MAX
     * from stats. The file has two row groups and only one carries the corrupt bound, so the test also catches a bound
     * refilled from the intact sibling: the corrupt row group's min and max are withheld from its split statistics,
     * and the file-level and merged min and max are withheld too. Null counts and an intact sibling column are kept.
     * No writer produces this shape, so the footer is rewritten by hand.
     */
    public void testFixedLenDecimalStatOfWrongWidthIsWithheld() throws Exception {
        int scale = 2;
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(4)
            .as(LogicalTypeAnnotation.decimalType(scale, 9))
            .named("dec")
            .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(4)
            .as(LogicalTypeAnnotation.decimalType(scale, 9))
            .named("ok")
            .named("test_schema");
        int[] unscaled = { -678, 12345 }; // -6.78, 123.45
        double[] decimals = { -6.78, 123.45 };
        // One single-row row group per value, so the corrupt row group has an intact sibling that could refill its bounds.
        Path[] rowGroupFiles = new Path[2];
        for (int rg = 0; rg < 2; rg++) {
            byte[] decimal = ByteBuffer.allocate(4).putInt(unscaled[rg]).array();
            rowGroupFiles[rg] = createTempFile();
            Files.write(rowGroupFiles[rg], createParquetFile(schema, factory -> {
                Group g = factory.newGroup();
                g.add("dec", Binary.fromConstantByteArray(decimal));
                g.add("ok", Binary.fromConstantByteArray(decimal));
                return List.of(g);
            }));
        }
        int corruptRowGroup = randomIntBetween(0, 1);
        boolean corruptMin = randomBoolean();
        byte[] corruptBound = randomByteArrayOfLength(randomIntBetween(0, 3));
        byte[] data = rewriteColumnStats(
            mergeRowGroups(schema, rowGroupFiles),
            corruptRowGroup,
            "dec",
            stats -> setStatBound(stats, corruptMin, corruptBound)
        );
        StorageObject storageObject = createStorageObject(data);

        // The fixture must really carry the corrupt stat, as parquet-java reads it back.
        List<BlockMetaData> rowGroups = footerOf(storageObject).getBlocks();
        assertEquals(2, rowGroups.size());
        Statistics<?> decColStats = rowGroups.get(corruptRowGroup).getColumns().get(0).getStatistics();
        assertTrue(decColStats.hasNonNullValue());
        assertEquals(corruptBound.length, ((Binary) (corruptMin ? decColStats.genericGetMin() : decColStats.genericGetMax())).length());

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // --- extractStatistics path (metadata), which MIN/MAX pushdown reads: nothing is refilled from the sibling ---
        var colStats = reader.metadata(storageObject).statistics().get().columnStatistics().get();
        assertEquals("dec min withheld", Optional.empty(), colStats.get("dec").minValue());
        assertEquals("dec max withheld", Optional.empty(), colStats.get("dec").maxValue());
        assertEquals("dec null count kept", OptionalLong.of(0L), colStats.get("dec").nullCount());
        assertEquals(Optional.of(decimals[0]), colStats.get("ok").minValue());
        assertEquals(Optional.of(decimals[1]), colStats.get("ok").maxValue());

        // --- buildRowGroupStats path (discoverSplitRanges), which split pruning reads ---
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertEquals("one split range per row group", 2, ranges.size());
        for (int rg = 0; rg < 2; rg++) {
            Map<String, Object> stats = ranges.get(rg).statistics();
            Object expectedBound = rg == corruptRowGroup ? null : decimals[rg];
            assertEquals("dec min in row group " + rg, expectedBound, stats.get("_stats.columns.dec.min"));
            assertEquals("dec max in row group " + rg, expectedBound, stats.get("_stats.columns.dec.max"));
            assertEquals("dec null count kept", 0L, stats.get("_stats.columns.dec.null_count"));
            assertEquals(decimals[rg], stats.get("_stats.columns.ok.min"));
            assertEquals(decimals[rg], stats.get("_stats.columns.ok.max"));
        }
        // Folding the splits must not refill the corrupt row group's bounds from its sibling either.
        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(
            ranges.stream().map(RangeAwareFormatReader.SplitRange::statistics).toList()
        );
        assertNull("dec merged min withheld", merged.get("_stats.columns.dec.min"));
        assertNull("dec merged max withheld", merged.get("_stats.columns.dec.max"));
        assertEquals(decimals[0], merged.get("_stats.columns.ok.min"));
        assertEquals(decimals[1], merged.get("_stats.columns.ok.max"));

        // The scan is unaffected: it reads the declared width, never the footer.
        List<Double> scanned = new ArrayList<>();
        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 100)) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                try {
                    DoubleBlock block = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        scanned.add(block.getDouble(p));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(List.of(decimals[0], decimals[1]), scanned);
    }

    /**
     * A FLOAT16 footer statistic shorter than its two bytes is withheld rather than decoded past its end. It cannot
     * reach the reader through a file today, as parquet-java's own footer parser rejects it, so the check is exercised
     * directly; the parser's rejection is pinned too, so the end-to-end case can be covered should parquet-java ever
     * let the shape through.
     */
    public void testShortFloat16StatIsWithheld() throws Exception {
        PrimitiveType f16 = Types.required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(2)
            .as(LogicalTypeAnnotation.float16Type())
            .named("f16");
        byte[] shortBound = randomByteArrayOfLength(randomIntBetween(0, 1));
        byte[] value = toFloat16Bytes(1.5f);
        assertFalse(ParquetColumnDecoding.isUsableStatBound(Binary.fromConstantByteArray(shortBound), f16));
        assertTrue(ParquetColumnDecoding.isUsableStatBound(Binary.fromConstantByteArray(value), f16));

        MessageType schema = Types.buildMessage().addField(f16).named("test_schema");
        byte[] written = createParquetFile(
            schema,
            factory -> List.of(factory.newGroup().append("f16", Binary.fromConstantByteArray(value)))
        );
        boolean corruptMin = randomBoolean();
        StorageObject storageObject = createStorageObject(
            rewriteColumnStats(written, 0, "f16", stats -> setStatBound(stats, corruptMin, shortBound))
        );
        expectThrows(IllegalArgumentException.class, () -> footerOf(storageObject));
    }

    /**
     * A UUID footer statistic is published as the hex text the scan renders, not as its raw bytes decoded as UTF-8,
     * which no scanned value matches. One that is not 16 bytes is withheld, as for FIXED_LEN_BYTE_ARRAY DECIMAL and
     * FLOAT16, since it has no text at all. parquet-java's V2 writer folds a wrong-width UUID value into the
     * statistics and its footer parser accepts them, so the corrupt bound comes from a real write; the scan reads that
     * value as empty text.
     */
    public void testUuidStatIsHexAndWrongWidthIsWithheld() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(16)
            .as(LogicalTypeAnnotation.uuidType())
            .named("u")
            .named("test_schema");
        // Unsigned byte order: low < high, an all-zero value shorter than 16 bytes sorts first and 0xFF bytes past 16 last.
        UUID low = UUID.fromString("00000000-0000-0000-0000-0000000000ff");
        UUID high = UUID.fromString("ff000000-0000-0000-0000-00000000000a");
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        StorageObject valid = createStorageObject(
            createParquetFileWithoutDictionary(
                schema,
                ParquetProperties.WriterVersion.PARQUET_2_0,
                factory -> List.of(
                    factory.newGroup().append("u", Binary.fromConstantByteArray(toUuidBytes(high))),
                    factory.newGroup().append("u", Binary.fromConstantByteArray(toUuidBytes(low)))
                )
            )
        );
        var validStats = reader.metadata(valid).statistics().get().columnStatistics().get().get("u");
        assertEquals(Optional.of(low.toString()), validStats.minValue());
        assertEquals(Optional.of(high.toString()), validStats.maxValue());
        Map<String, Object> validSplit = reader.discoverSplitRanges(valid).getFirst().statistics();
        assertEquals(low.toString(), validSplit.get("_stats.columns.u.min"));
        assertEquals(high.toString(), validSplit.get("_stats.columns.u.max"));

        boolean corruptMin = randomBoolean();
        byte[] corrupt = corruptMin ? new byte[between(0, 15)] : bytesOf((byte) 0xFF, between(17, 32));
        StorageObject storageObject = createStorageObject(
            createParquetFileWithoutDictionary(
                schema,
                ParquetProperties.WriterVersion.PARQUET_2_0,
                factory -> List.of(
                    factory.newGroup().append("u", Binary.fromConstantByteArray(toUuidBytes(high))),
                    factory.newGroup().append("u", Binary.fromConstantByteArray(corrupt)),
                    factory.newGroup().append("u", Binary.fromConstantByteArray(toUuidBytes(low)))
                )
            )
        );
        // The fixture must really carry the corrupt bound, as parquet-java reads it back.
        Statistics<?> footerStats = footerOf(storageObject).getBlocks().getFirst().getColumns().getFirst().getStatistics();
        assertEquals(corrupt.length, ((Binary) (corruptMin ? footerStats.genericGetMin() : footerStats.genericGetMax())).length());

        var colStats = reader.metadata(storageObject).statistics().get().columnStatistics().get().get("u");
        assertEquals("u min withheld", Optional.empty(), colStats.minValue());
        assertEquals("u max withheld", Optional.empty(), colStats.maxValue());
        assertEquals("u null count kept", OptionalLong.of(0L), colStats.nullCount());
        Map<String, Object> split = reader.discoverSplitRanges(storageObject).getFirst().statistics();
        assertNull("u split min withheld", split.get("_stats.columns.u.min"));
        assertNull("u split max withheld", split.get("_stats.columns.u.max"));
        assertEquals("u split null count kept", 0L, split.get("_stats.columns.u.null_count"));

        for (ParquetFormatReader scan : List.of(reader, new ParquetFormatReader(blockFactory).withBaselinePath())) {
            try (CloseableIterator<Page> iterator = scan.read(storageObject, null, 10)) {
                Page page = iterator.next();
                try {
                    BytesRefBlock block = page.getBlock(0);
                    assertEquals(3, block.getPositionCount());
                    assertEquals(new BytesRef(high.toString()), block.getBytesRef(0, new BytesRef()));
                    assertEquals(new BytesRef(), block.getBytesRef(1, new BytesRef()));
                    assertEquals(new BytesRef(low.toString()), block.getBytesRef(2, new BytesRef()));
                } finally {
                    page.releaseBlocks();
                }
                assertFalse(iterator.hasNext());
            }
        }
    }

    /**
     * A LIST&lt;UUID&gt; element that is not 16 bytes reads as an empty-text element, as the scalar read does, in both
     * readers; its neighbours keep their hex text.
     */
    public void testWrongWidthUuidListElementReadsAsEmpty() throws Exception {
        Type listType = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(16)
            .as(LogicalTypeAnnotation.uuidType())
            .named("ids");
        MessageType schema = new MessageType("test_schema", listType);
        UUID uuid1 = new UUID(randomLong(), randomLong());
        UUID uuid2 = new UUID(randomLong(), randomLong());
        byte[] corrupt = randomBoolean() ? randomByteArrayOfLength(between(0, 15)) : randomByteArrayOfLength(between(17, 32));
        byte[] data = createParquetFileWithoutDictionary(schema, ParquetProperties.WriterVersion.PARQUET_2_0, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("ids");
            list.addGroup("list").append("element", Binary.fromConstantByteArray(toUuidBytes(uuid1)));
            list.addGroup("list").append("element", Binary.fromConstantByteArray(corrupt));
            list.addGroup("list").append("element", Binary.fromConstantByteArray(toUuidBytes(uuid2)));
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(data);
        for (ParquetFormatReader reader : List.of(
            new ParquetFormatReader(blockFactory),
            new ParquetFormatReader(blockFactory).withBaselinePath()
        )) {
            try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
                Page page = iterator.next();
                try {
                    BytesRefBlock block = page.getBlock(0);
                    assertEquals(3, block.getValueCount(0));
                    int start = block.getFirstValueIndex(0);
                    assertEquals(new BytesRef(uuid1.toString()), block.getBytesRef(start, new BytesRef()));
                    assertEquals(new BytesRef(), block.getBytesRef(start + 1, new BytesRef()));
                    assertEquals(new BytesRef(uuid2.toString()), block.getBytesRef(start + 2, new BytesRef()));
                } finally {
                    page.releaseBlocks();
                }
            }
        }
    }

    /**
     * The wrong-width shapes the readers leave alone (see the ParquetColumnDecoding class Javadoc), pinned on the
     * parquet-java checks that rule them out, so a parquet-java upgrade that drops one fails here. FLOAT16 and UUID
     * annotate only FIXED_LEN_BYTE_ARRAY(2) and (16): the schema builder, which the footer parser builds the schema
     * with, rejects any other shape. An INT96 value is always 12 bytes: the writer rejects another width under either
     * writer version, no variable-width encoding reads INT96, and its footer min/max are dropped on read, so no INT96
     * statistic needs a width check either.
     */
    public void testWrongWidthShapesRejectedByParquetJava() throws Exception {
        var flba = PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
        var binary = PrimitiveType.PrimitiveTypeName.BINARY;
        expectThrows(IllegalStateException.class, () -> Types.required(flba).length(3).as(LogicalTypeAnnotation.float16Type()).named("f"));
        expectThrows(IllegalStateException.class, () -> Types.required(binary).as(LogicalTypeAnnotation.float16Type()).named("f"));
        expectThrows(IllegalStateException.class, () -> Types.required(flba).length(15).as(LogicalTypeAnnotation.uuidType()).named("u"));
        expectThrows(IllegalStateException.class, () -> Types.required(binary).as(LogicalTypeAnnotation.uuidType()).named("u"));

        MessageType int96 = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT96).named("t").named("test_schema");
        for (ParquetProperties.WriterVersion version : ParquetProperties.WriterVersion.values()) {
            expectThrows(
                IllegalArgumentException.class,
                () -> createParquetFileWithoutDictionary(
                    int96,
                    version,
                    factory -> List.of(factory.newGroup().append("t", Binary.fromConstantByteArray(new byte[11])))
                )
            );
        }
        ColumnDescriptor int96Column = int96.getColumnDescription(new String[] { "t" });
        expectThrows(ParquetDecodingException.class, () -> Encoding.DELTA_BYTE_ARRAY.getValuesReader(int96Column, ValuesType.VALUES));
        expectThrows(
            ParquetDecodingException.class,
            () -> Encoding.DELTA_LENGTH_BYTE_ARRAY.getValuesReader(int96Column, ValuesType.VALUES)
        );

        byte[] written = createParquetFile(
            int96,
            factory -> List.of(
                factory.newGroup().append("t", new NanoTime(2_451_545, 0L)),
                factory.newGroup().append("t", new NanoTime(2_451_546, 1L))
            )
        );
        Statistics<?> stats = footerOf(createStorageObject(written)).getBlocks().getFirst().getColumns().getFirst().getStatistics();
        assertFalse("parquet-java drops INT96 min/max", stats.hasNonNullValue());
    }

    private static byte[] bytesOf(byte b, int length) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, b);
        return bytes;
    }

    /** Records {@code bound} as the min (when {@code min} is set) or max statistic, in both the current and the legacy fields. */
    private static void setStatBound(org.apache.parquet.format.Statistics stats, boolean min, byte[] bound) {
        if (min) {
            stats.setMin_value(bound);
            if (stats.isSetMin()) {
                stats.setMin(bound);
            }
        } else {
            stats.setMax_value(bound);
            if (stats.isSetMax()) {
                stats.setMax(bound);
            }
        }
    }

    /**
     * Verifies that Parquet footer statistics for INT32/INT64-backed DECIMAL columns are scale-decoded
     * to {@code double}, matching the scan-path decode.
     */
    public void testInt32AndInt64BackedDecimalStatsDecodeToDouble() throws Exception {
        int decimalScale = 2;
        long decimalLoUnscaled = -100; // -1.00
        long decimalHiUnscaled = 1234567; // 12345.67
        double decimalLoExpected = new BigDecimal(BigInteger.valueOf(decimalLoUnscaled), decimalScale).doubleValue();
        double decimalHiExpected = new BigDecimal(BigInteger.valueOf(decimalHiUnscaled), decimalScale).doubleValue();

        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.decimalType(decimalScale, 9))
            .named("dec32")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.decimalType(decimalScale, 18))
            .named("dec64")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("dec32", (int) decimalLoUnscaled);
            g1.add("dec64", decimalLoUnscaled);
            Group g2 = factory.newGroup();
            g2.add("dec32", (int) decimalHiUnscaled);
            g2.add("dec64", decimalHiUnscaled);
            return List.of(g1, g2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // --- extractStatistics path (metadata) ---
        SourceMetadata metadata = reader.metadata(storageObject);
        assertTrue("expected source statistics", metadata.statistics().isPresent());
        var colStats = metadata.statistics().get().columnStatistics().get();

        for (String col : List.of("dec32", "dec64")) {
            var stats = colStats.get(col);
            assertEquals(col + " min must be scale-decoded, not the raw unscaled value", Optional.of(decimalLoExpected), stats.minValue());
            assertEquals(col + " max must be scale-decoded, not the raw unscaled value", Optional.of(decimalHiExpected), stats.maxValue());
        }

        // --- buildRowGroupStats path (discoverSplitRanges) ---
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertFalse("expected at least one split range", ranges.isEmpty());
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            Map<String, Object> stats = range.statistics();
            for (String col : List.of("dec32", "dec64")) {
                Object min = stats.get("_stats.columns." + col + ".min");
                if (min != null) {
                    assertEquals(decimalLoExpected, ((Number) min).doubleValue(), 0.0);
                }
                Object max = stats.get("_stats.columns." + col + ".max");
                if (max != null) {
                    assertEquals(decimalHiExpected, ((Number) max).doubleValue(), 0.0);
                }
            }
        }
    }

    /**
     * Direct coverage of {@link ParquetColumnDecoding#decodeTemporalStat} for the timestamp[nanos]
     * and TIME_* branches, which parquet-mr does not always emit footer statistics for (so they are
     * hard to exercise via a written file). Also pins date32/micros/millis, the INT96 opt-out (its
     * footer stats are not chronological, so the helper must return null), and the non-temporal
     * null fall-through.
     */
    public void testDecodeTemporalStatHelper() {
        long millis = Instant.parse("2000-01-01T00:00:00Z").toEpochMilli();
        long days = millis / ParquetColumnDecoding.MILLIS_PER_DAY;

        PrimitiveType date32 = Types.required(PrimitiveType.PrimitiveTypeName.INT32).as(LogicalTypeAnnotation.dateType()).named("d");
        assertEquals(Long.valueOf(millis), ParquetColumnDecoding.decodeTemporalStat((int) days, date32));

        // timestamp[us]/[ns] resolve to DATE_NANOS, so their stats decode to epoch-nanos (matching the scan).
        PrimitiveType tsMicros = Types.required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("us");
        assertEquals(Long.valueOf(millis * 1_000_000), ParquetColumnDecoding.decodeTemporalStat(millis * 1_000, tsMicros));
        // A timestamp[us] stat beyond the date_nanos range returns null so the caller falls back to a scan.
        assertNull(ParquetColumnDecoding.decodeTemporalStat(20_000_000_000_000_000L, tsMicros));

        PrimitiveType tsMillis = Types.required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ms");
        assertEquals(Long.valueOf(millis), ParquetColumnDecoding.decodeTemporalStat(millis, tsMillis));

        PrimitiveType tsNanos = Types.required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ns");
        assertEquals(Long.valueOf(millis * 1_000_000), ParquetColumnDecoding.decodeTemporalStat(millis * 1_000_000, tsNanos));

        // TIME must mirror the scan path: TIME_MILLIS (physical INT32) stays raw ms; TIME_MICROS
        // scales x1_000 to nanos; TIME_NANOS is as-is.
        long midMillis = 12 * 3_600_000L; // 12:00:00 of a day
        PrimitiveType timeMillis = Types.required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("tm");
        assertEquals(Long.valueOf(midMillis), ParquetColumnDecoding.decodeTemporalStat((int) midMillis, timeMillis));

        long midMicros = midMillis * 1_000L;
        PrimitiveType timeMicros = Types.required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("tu");
        assertEquals(Long.valueOf(midMicros * 1_000L), ParquetColumnDecoding.decodeTemporalStat(midMicros, timeMicros));
        // A TIME(MICROS) stat beyond the date_nanos range returns null, exactly as the timestamp[us] arm does, so the
        // caller falls back to a scan. Without this the stat would wrap to a negative long and publish a ~1677
        // instant as the column's min while the scan nulls that value -- a bound no row can produce. Only a file
        // violating its own annotation gets here (a microsecond of day is at most 86_400_000_000), which is the same
        // standard decodeCanNull declines TIME(MICROS) under.
        assertNull(ParquetColumnDecoding.decodeTemporalStat(20_000_000_000_000_000L, timeMicros));

        long midNanos = midMillis * 1_000_000L;
        PrimitiveType timeNanos = Types.required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("tn");
        assertEquals(Long.valueOf(midNanos), ParquetColumnDecoding.decodeTemporalStat(midNanos, timeNanos));

        // INT96 footer min/max are compared as unsigned little-endian bytes, not chronologically, so
        // the helper must opt out (return null) and let the query fall back to a scan.
        int julianDay = (int) (days + 2_440_588);
        byte[] int96 = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN).putLong(0L).putInt(julianDay).array();
        PrimitiveType int96Type = Types.required(PrimitiveType.PrimitiveTypeName.INT96).named("i96");
        assertNull(ParquetColumnDecoding.decodeTemporalStat(Binary.fromConstantByteArray(int96), int96Type));

        // Non-temporal types return null so the caller falls through to other normalization.
        PrimitiveType plainInt = Types.required(PrimitiveType.PrimitiveTypeName.INT32).named("n");
        assertNull(ParquetColumnDecoding.decodeTemporalStat(5, plainInt));
        PrimitiveType plainLong = Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("l");
        assertNull(ParquetColumnDecoding.decodeTemporalStat(5L, plainLong));
    }

    /**
     * A timestamp[us] column that mixes an in-range value with one beyond the date_nanos range: the scan
     * nulls the out-of-range value out, so the physical footer statistics no longer describe the scan.
     * Both min/max and the null count must be poisoned (omitted / unknown) so MIN/MAX/COUNT fall back to a
     * scan instead of trusting a raw micros extremum or an under-counted null count. Covered on both the
     * {@code extractStatistics} (metadata) and {@code buildRowGroupStats} (split ranges) paths.
     */
    public void testOutOfRangeTimestampMicrosPoisonsStats() throws Exception {
        long millis2000 = Instant.parse("2000-01-01T00:00:00Z").toEpochMilli();
        long micros2000 = millis2000 * 1_000;
        // micros * 1000 overflows Long, i.e. beyond the representable date_nanos range; the scan nulls it.
        long microsOverflow = 20_000_000_000_000_000L;

        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("tus")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g1 = factory.newGroup();
            g1.add("tus", micros2000);
            Group g2 = factory.newGroup();
            g2.add("tus", microsOverflow);
            return List.of(g1, g2);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // --- extractStatistics path (metadata): min/max omitted, null count unknown ---
        SourceMetadata metadata = reader.metadata(storageObject);
        assertTrue("expected source statistics", metadata.statistics().isPresent());
        var tusStats = metadata.statistics().get().columnStatistics().get().get("tus");
        assertNotNull("column statistics entry must still exist (size is published)", tusStats);
        assertEquals("out-of-range timestamp[us] min must be omitted", Optional.empty(), tusStats.minValue());
        assertEquals("out-of-range timestamp[us] max must be omitted", Optional.empty(), tusStats.maxValue());
        assertEquals("out-of-range timestamp[us] null count must be unknown", OptionalLong.empty(), tusStats.nullCount());
        assertEquals("poisoned temporal must not invent value_count", OptionalLong.empty(), tusStats.valueCount());

        // --- buildRowGroupStats path (discoverSplitRanges): min/max + null_count keys dropped ---
        List<RangeAwareFormatReader.SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertFalse("expected at least one split range", ranges.isEmpty());
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            Map<String, Object> stats = range.statistics();
            if (stats.containsKey("_stats.columns.tus.min") || stats.containsKey("_stats.columns.tus.max")) {
                // The row group that only holds the in-range value may still publish a usable min/max; the
                // one covering the overflow value must publish neither, and never a raw micros extremum.
                Object min = stats.get("_stats.columns.tus.min");
                Object max = stats.get("_stats.columns.tus.max");
                if (min != null) {
                    assertNotEquals("must never publish raw micros as min", microsOverflow, ((Number) min).longValue());
                }
                if (max != null) {
                    assertNotEquals("must never publish raw micros as max", microsOverflow, ((Number) max).longValue());
                }
            }
            if (stats.containsKey("_stats.columns.tus.null_count") == false) {
                assertFalse("poisoned temporal drops value_count with null_count", stats.containsKey("_stats.columns.tus.value_count"));
            }
        }

        // --- scan parity: the overflow row is nulled, so the scan sees one null the footer never counted ---
        int nullsSeen = 0;
        int rows = 0;
        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 100)) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                LongBlock block = (LongBlock) page.getBlock(0);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    rows++;
                    if (block.isNull(i)) {
                        nullsSeen++;
                    }
                }
                page.releaseBlocks();
            }
        }
        assertEquals("both rows scanned", 2, rows);
        assertEquals("the out-of-range value must be nulled on scan", 1, nullsSeen);
    }

    public void testCompareStatExtremumUsesUtf8OrderForStrings() {
        // The cross-row-group keyword MIN/MAX fold must order string extrema by UTF-8 bytes (matching the runtime
        // keyword aggregators and the cross-file fold), not String.compareTo's UTF-16 code units. U+FFFD (BMP)
        // vs U+1F600 (astral): UTF-16 would rank the emoji first (surrogate 0xD83D < 0xFFFD), but UTF-8 orders the
        // replacement char first (0xEF < 0xF0). A regression to String.compareTo would flip both assertions.
        String bmp = "�";
        String astral = "😀";
        assertTrue("string extrema compare in UTF-8 byte order", ParquetFormatReader.compareStatExtremum(bmp, astral) < 0);
        assertTrue(ParquetFormatReader.compareStatExtremum(astral, bmp) > 0);
        // Non-string extrema compare naturally.
        assertTrue("numeric extrema compare naturally", ParquetFormatReader.compareStatExtremum(5L, 10L) < 0);
    }

    /**
     * A direct delegate leaks native memory until GC, so a revert must fail here rather than in a heap dump.
     * Rationale in {@code ParquetFormatReader#readOptionsBuilder}. Asserted on both the type and the observable
     * behaviour: {@code isDirect()} and {@code hasArray()} each flip on their own when the delegate changes.
     */
    public void testReadOptionsAllocatorIsHeapBackedAndBreakerAccounted() {
        var breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        var factory = new BlockFactory(breaker, blockFactory.bigArrays());
        ParquetReadOptions options = new ParquetFormatReader(factory).readOptionsBuilder().build();

        var allocator = options.getAllocator();
        assertThat(allocator, instanceOf(CircuitBreakerByteBufferAllocator.class));
        assertThat(((CircuitBreakerByteBufferAllocator) allocator).delegate(), instanceOf(PoolingHeapByteBufferAllocator.class));
        assertFalse("parquet's allocator must not be direct — its release() cannot free direct memory", allocator.isDirect());

        long before = breaker.getUsed();
        ByteBuffer buffer = allocator.allocate(128);
        try {
            assertTrue("a heap-backed delegate yields array-backed buffers", buffer.hasArray());
            assertFalse(buffer.isDirect());
            assertEquals(
                "allocation must be charged to the request breaker",
                before + HeapFootprint.byteArrayBytes(buffer.capacity()),
                breaker.getUsed()
            );
        } finally {
            allocator.release(buffer);
        }
        assertEquals("release must return the full charge even if the pool retained the array", before, breaker.getUsed());
    }

    public void testDerivedReadersShareHeapBufferPool() {
        var factory = new BlockFactory(new LimitedBreaker("test", ByteSizeValue.ofMb(64)), blockFactory.bigArrays());
        ParquetFormatReader reader = new ParquetFormatReader(factory);
        PoolingHeapByteBufferAllocator pool = reader.heapBufferPool();
        assertSame(pool, reader.withBaselinePath().heapBufferPool());
        assertSame(pool, reader.withIoWatermark(new ParquetIoWatermark(1024)).heapBufferPool());
        assertSame(pool, reader.copySharingCachesForTests().heapBufferPool());
        assertSame(pool, reader.withPushedFilter(FilterCompat.NOOP).heapBufferPool());
        assertSame(pool, ((ParquetFormatReader) reader.withDeclaredDateFormats(Map.of("ts", "epoch_second"))).heapBufferPool());
        assertSame(pool, ((ParquetFormatReader) reader.withDeclaredTypeColumns(Set.of("x"))).heapBufferPool());
        BlockFactory otherFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        assertSame(pool, reader.withBlockFactory(otherFactory).heapBufferPool());
        PoolingHeapByteBufferAllocator other = new PoolingHeapByteBufferAllocator(1024);
        assertSame(other, reader.withHeapBufferPool(other).heapBufferPool());
        assertSame("withHeapBufferPool must not mutate the original reader", pool, reader.heapBufferPool());
    }

    /**
     * End-to-end proof over real files that parquet-mr honors the pool's contract: every buffer the
     * read-options allocator hands out is {@code release}d as the same instance (a slice or copy
     * would strand the checkout), the request breaker returns to baseline, idle pooled bytes stay
     * under the cap, and — the point of the pool — sequential opens actually reuse arrays instead
     * of allocating fresh ones per file. Each open uses a distinct URI so the footer caches cannot
     * absorb the footer parse: like the distinct files of the incident workload, every open pays
     * the full footer and page cost. Alternates the optimized and (parquet-mr driven) baseline
     * paths, whose allocator traffic differs.
     */
    public void testSequentialOpensRecycleHeapBuffersAndReleaseEveryCheckout() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .named("pool_probe");
        int rowCount = 5000;
        byte[] parquetData = createParquetFile(schema, factory -> {
            var groups = new ArrayList<Group>();
            for (int i = 0; i < rowCount; i++) {
                Group group = factory.newGroup();
                group.add("id", (long) i);
                group.add("name", "name-" + (i % 16)); // repetitive values so the column is dictionary-encoded
                group.add("score", i * 1.5);
                groups.add(group);
            }
            return groups;
        });

        var pool = new PoolingHeapByteBufferAllocator(ByteSizeValue.ofMb(4).getBytes());
        var breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        var factory = new BlockFactory(breaker, blockFactory.bigArrays());
        ParquetFormatReader optimized = new ParquetFormatReader(factory).withHeapBufferPool(pool);
        ParquetFormatReader baseline = optimized.withBaselinePath();

        int opens = 10;
        for (int i = 0; i < opens; i++) {
            ParquetFormatReader reader = i % 2 == 0 ? optimized : baseline;
            StorageObject object = createStorageObject(parquetData, "s3://bucket/pool-probe-" + i + ".parquet");
            long rows = 0;
            try (CloseableIterator<Page> iterator = reader.read(object, null, 512)) {
                while (iterator.hasNext()) {
                    Page page = iterator.next();
                    rows += page.getPositionCount();
                    page.releaseBlocks();
                }
            }
            assertEquals(rowCount, rows);
            assertEquals("every parquet-mr checkout must be back after open " + i, 0, pool.checkedOutCount());
            assertEquals("the request breaker must return to baseline after open " + i, 0, breaker.getUsed());
            assertThat("idle pooled bytes must stay under the cap", pool.pooledBytes(), lessThanOrEqualTo(pool.cap()));
        }
        assertThat("sequential opens must reuse pooled arrays: " + pool.allocationHistogram(), pool.poolHits(), greaterThan(0L));
        assertEquals("no allocation of this workload may outsize the pool: " + pool.allocationHistogram(), 0, pool.bypassedAllocations());
        assertEquals(0, pool.leakedCheckouts());
    }

    /**
     * The footer parse allocates the exact serialized footer length through the read-options
     * allocator (parquet-mr {@code readFooter}); with wide schemas that length grows with column
     * count, and at the incident's file counts it is the allocation class that scales with files.
     * Distinct URIs defeat the footer caches, so each {@code metadata()} call pays a full footer
     * parse; from the second file on, that parse must be served from the pool.
     */
    public void testWideSchemaFooterBuffersArePooledAcrossOpens() throws Exception {
        int columns = 150;
        var messageBuilder = Types.buildMessage();
        for (int c = 0; c < columns; c++) {
            messageBuilder.required(PrimitiveType.PrimitiveTypeName.INT64).named("col_" + c);
        }
        MessageType schema = messageBuilder.named("wide");
        byte[] parquetData = createParquetFile(schema, factory -> {
            var groups = new ArrayList<Group>();
            for (int i = 0; i < 100; i++) {
                Group group = factory.newGroup();
                for (int c = 0; c < columns; c++) {
                    group.add("col_" + c, (long) i);
                }
                groups.add(group);
            }
            return groups;
        });

        var pool = new PoolingHeapByteBufferAllocator(ByteSizeValue.ofMb(4).getBytes());
        var breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        var factory = new BlockFactory(breaker, blockFactory.bigArrays());
        ParquetFormatReader reader = new ParquetFormatReader(factory).withHeapBufferPool(pool);

        for (int i = 0; i < 5; i++) {
            SourceMetadata metadata = reader.metadata(createStorageObject(parquetData, "s3://bucket/wide-" + i + ".parquet"));
            assertEquals(columns, metadata.schema().size());
            assertEquals("every footer-parse checkout must be back after file " + i, 0, pool.checkedOutCount());
            assertEquals("the request breaker must return to baseline after file " + i, 0, breaker.getUsed());
        }
        assertThat("footer parses must reuse pooled arrays: " + pool.allocationHistogram(), pool.poolHits(), greaterThan(0L));
        assertEquals("footer buffers must not outsize the pool: " + pool.allocationHistogram(), 0, pool.bypassedAllocations());
        assertEquals(0, pool.leakedCheckouts());
    }

    /**
     * Test double for {@code RangeStorageObject}: {@code length()} is the split span while footer
     * cache keys use the underlying file size.
     */
    private static final class SplitSpanStorageObject extends AbstractTestStorageObject {
        private final StorageObject file;
        private final long span;

        SplitSpanStorageObject(StorageObject file, long span) {
            this.file = file;
            this.span = span;
        }

        @Override
        public InputStream newStream() throws IOException {
            return file.newStream();
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            return file.newStream(position, length);
        }

        @Override
        public long length() {
            return span;
        }

        @Override
        public String version() {
            return file.version();
        }

        @Override
        public long lengthForFooterCacheKey() throws IOException {
            return file.lengthForFooterCacheKey();
        }

        @Override
        public Instant lastModified() throws IOException {
            return file.lastModified();
        }

        @Override
        public boolean exists() throws IOException {
            return file.exists();
        }

        @Override
        public StoragePath path() {
            return file.path();
        }
    }

    /**
     * The scale from a sub-millisecond unit to milliseconds floors; it does not truncate toward zero. The two
     * disagree only below the epoch, by one millisecond, and they must not: the same value read through
     * {@code DeclaredTypeCoercions}' narrowing floors, so a value that changed route would change answer.
     */
    public void testSubMillisecondScaleToDatetimeFloorsBelowTheEpoch() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", -152_366_400_000_001L); // one microsecond before 1965-03-04T12:00:00Z
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        for (String decoder : List.of("pageReader", "rowAtATime")) {
            ParquetFormatReader base = new ParquetFormatReader(blockFactory);
            ParquetFormatReader r = (ParquetFormatReader) (decoder.equals("rowAtATime") ? base.withBaselinePath() : base)
                .withDeclaredTypeColumns(Set.of("ts"));
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.STRICT)
                )
            ) {
                LongBlock l = (LongBlock) it.next().getBlock(0);
                // floorDiv: -152_366_400_001. Truncation toward zero would give -152_366_400_000.
                assertEquals(decoder, -152_366_400_001L, l.getLong(0));
            }
        }
    }

    /**
     * A microsecond timestamp outside the nanosecond domain, read as a declared {@code date}. {@code date} is
     * milliseconds and represents both of these exactly, and the decode materialises no nanoseconds on the
     * way. Asserted on every route: the eager readers consult {@code fusedInDecode} themselves while the extractor
     * retypes its column view, so fixing one without the other makes the answer depend on the plan's shape.
     */
    public void testOutOfNanosRangeMicrosTimestampDeclaredDatetimeReadsOnEveryRoute() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group beforeFloor = factory.newGroup();
            beforeFloor.add("ts", -14_831_769_600_000_000L); // 1500-01-01T00:00:00Z
            Group afterCeiling = factory.newGroup();
            afterCeiling.add("ts", 32_503_680_000_000_000L); // 3000-01-01T00:00:00Z
            return List.of(beforeFloor, afterCeiling);
        });
        assertDeclaredDatetimeReads(parquetData, "ts", -14_831_769_600_000L, 32_503_680_000_000L);
    }

    /**
     * The same read with a {@code format} declared beside the type. {@code date_nanos -> datetime} is the one fused
     * pair a declared format does not defuse, because {@code castBlock}'s arm for it is a unit scale that never
     * consults the formatter -- the annotation has already stated the unit. Defusing on the format would route this
     * column back through nanoseconds and null both values, which is the original defect surviving for exactly the
     * declaration people copy over from an index mapping. All three routes, since the extractor decides whether to
     * retype from the same predicate.
     */
    public void testDeclaredDateWithAFormatStillReadsTheWholeMicrosRange() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group beforeFloor = factory.newGroup();
            beforeFloor.add("ts", -14_831_769_600_000_000L); // 1500-01-01T00:00:00Z
            Group afterCeiling = factory.newGroup();
            afterCeiling.add("ts", 32_503_680_000_000_000L); // 3000-01-01T00:00:00Z
            return List.of(beforeFloor, afterCeiling);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://declared_micros_with_format.parquet");
        ParquetFormatReader formatted = (ParquetFormatReader) declaredReader("ts").withDeclaredDateFormats(Map.of("ts", "epoch_second"));
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        long[] expected = { -14_831_769_600_000L, 32_503_680_000_000L };
        for (String decoder : List.of("pageReader", "rowAtATime")) {
            ParquetFormatReader r = decoder.equals("rowAtATime") ? formatted.withBaselinePath() : formatted;
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.STRICT)
                )
            ) {
                LongBlock l = (LongBlock) it.next().getBlock(0);
                assertEquals(decoder, expected.length, l.getPositionCount());
                for (int i = 0; i < expected.length; i++) {
                    assertFalse(decoder + " position " + i + " is null", l.isNull(i));
                    assertEquals(decoder + " position " + i, expected[i], l.getLong(i));
                }
            }
        }
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, formatted, footerOf(storageObject), ErrorPolicy.STRICT)
        ) {
            Block[] blocks = extractor.extract(
                new String[] { "ts" },
                new DataType[] { DataType.DATETIME },
                new long[] { 0L, 1L },
                blockFactory
            );
            try {
                LongBlock l = (LongBlock) blocks[0];
                assertEquals("deferred", expected.length, l.getPositionCount());
                for (int i = 0; i < expected.length; i++) {
                    assertFalse("deferred position " + i + " is null", l.isNull(i));
                    assertEquals("deferred position " + i, expected[i], l.getLong(i));
                }
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    /**
     * A {@code TIMESTAMP(MICROS)} column — the unit pyarrow writes for a {@code datetime64[us]} column — infers {@code date_nanos}, so
     * declaring it {@code date} decodes straight to millis. A value before 1970 is an ordinary instant for
     * {@code date}, and it must read rather than fail the whole column: the 1970 floor belongs to the source type.
     * The scaling is shared, but the decode beneath it is not -- one decoder scales its batch
     * array, the other reads value by value -- so the case runs both, selected with
     * {@link ParquetFormatReader#withBaselinePath()}.
     */
    public void testPreEpochMicrosTimestampDeclaredDatetimeReads() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group early = factory.newGroup();
            early.add("ts", -152_366_400_000_000L); // 1965-03-04T12:00:00Z
            Group late = factory.newGroup();
            late.add("ts", 1_704_067_200_000_000L); // 2024-01-01T00:00:00Z
            return List.of(early, late);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        for (String decoder : List.of("pageReader", "rowAtATime")) {
            ParquetFormatReader base = new ParquetFormatReader(blockFactory);
            ParquetFormatReader r = (ParquetFormatReader) (decoder.equals("rowAtATime") ? base.withBaselinePath() : base)
                .withDeclaredTypeColumns(Set.of("ts"));
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.STRICT)
                )
            ) {
                LongBlock l = (LongBlock) it.next().getBlock(0);
                assertEquals(decoder, -152_366_400_000L, l.getLong(0));
                assertEquals(decoder, 1_704_067_200_000L, l.getLong(1));
            }
        }
    }

    public void testListOfUnsignedInt32WidensElements() throws Exception {
        assertListOfUnsignedInt32WidensElements(new ParquetFormatReader(blockFactory, false)); // baseline reader
    }

    public void testListOfUnsignedInt32WidensElementsOptimizedReader() throws Exception {
        assertListOfUnsignedInt32WidensElements(new ParquetFormatReader(blockFactory, true)); // optimized reader
    }

    /**
     * A LIST of {@code uint32} widens each element the way a scalar {@code uint32} column does — unsigned, because an
     * unsigned 32-bit value can exceed {@code Integer.MAX_VALUE}, which is exactly why the type renders ESQL
     * {@code long}. No declaration is involved, which the inferred-type assertion pins: the element renders
     * {@code long} from the file. The row shapes follow the {@code unsigned_long} list precedent above — a null list,
     * a null element inside a list, and an empty list — so the widening is pinned alongside the null handling it
     * shares a loop with, and {@code 0xFFFFFFFF} pins the top of the domain.
     */
    private void assertListOfUnsignedInt32WidensElements(ParquetFormatReader reader) throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList()
                .optionalElement(PrimitiveType.PrimitiveTypeName.INT32)
                .as(LogicalTypeAnnotation.intType(32, false))
                .named("ids")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            // Row 0: [1, 2^31, 4e9, 2^32-1] -- one below the sign boundary and three above it
            Group g1 = factory.newGroup();
            Group list1 = g1.addGroup("ids");
            list1.addGroup("list").append("element", 1);
            list1.addGroup("list").append("element", (int) 2_147_483_648L);
            list1.addGroup("list").append("element", (int) 4_000_000_000L);
            list1.addGroup("list").append("element", (int) 0xFFFFFFFFL);

            // Row 1: null list (no addGroup call)
            Group g2 = factory.newGroup();

            // Row 2: [7, null element, 2^31]
            Group g3 = factory.newGroup();
            Group list3 = g3.addGroup("ids");
            list3.addGroup("list").append("element", 7);
            list3.addGroup("list"); // element absent -> null within the list
            list3.addGroup("list").append("element", (int) 2_147_483_648L);

            // Row 3: [] (empty, non-null list)
            Group g4 = factory.newGroup();
            g4.addGroup("ids");

            return List.of(g1, g2, g3, g4);
        });

        StorageObject storageObject = createStorageObject(parquetData);
        assertEquals(DataType.LONG, reader.metadata(storageObject).schema().get(0).dataType());

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 10)) {
            Page page = iterator.next();
            assertEquals(4, page.getPositionCount());

            LongBlock block = (LongBlock) page.getBlock(0);
            assertFalse(block.isNull(0));
            assertEquals(4, block.getValueCount(0));
            int start0 = block.getFirstValueIndex(0);
            assertEquals(1L, block.getLong(start0));
            assertEquals(2_147_483_648L, block.getLong(start0 + 1));
            assertEquals(4_000_000_000L, block.getLong(start0 + 2));
            assertEquals(4_294_967_295L, block.getLong(start0 + 3));

            assertTrue("a null list stays null", block.isNull(1));

            assertFalse(block.isNull(2));
            assertEquals("a null element is dropped from the list, as elsewhere in this reader", 2, block.getValueCount(2));
            int start2 = block.getFirstValueIndex(2);
            assertEquals(7L, block.getLong(start2));
            assertEquals(2_147_483_648L, block.getLong(start2 + 1));

            assertTrue("an empty list reads as null", block.isNull(3));
            page.releaseBlocks();
        }
    }

    /**
     * The second half of the control. The bare-INT32 case below cannot tell {@code isSigned() == false} from a plain
     * {@code instanceof IntLogicalTypeAnnotation}, because an unannotated column fails both; dropping the signedness
     * half of the predicate therefore passes it. An explicitly signed {@code INT(32, true)} annotation separates them:
     * under that mutation its elements widen unsigned and {@code -1} reads 4294967295.
     */
    public void testListOfSignedAnnotatedInt32SignExtendsElements() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList()
                .optionalElement(PrimitiveType.PrimitiveTypeName.INT32)
                .as(LogicalTypeAnnotation.intType(32, true))
                .named("vals")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("vals");
            list.addGroup("list").append("element", -1);
            list.addGroup("list").append("element", Integer.MIN_VALUE);
            list.addGroup("list").append("element", 5);
            return List.of(g);
        });
        assertListLongReads(parquetData, "vals", -1L, Integer.MIN_VALUE, 5L);
    }

    /**
     * The discriminating control: a plain {@code INT32} list declared {@code long} reaches the same arm, and its
     * elements must sign-extend. Widening every element unsigned reads {@code -1} as 4294967295 here, which is the
     * regression the unsigned widening above could otherwise introduce unnoticed.
     */
    public void testListOfPlainInt32SignExtendsElements() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("vals")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("vals");
            list.addGroup("list").append("element", -1);
            list.addGroup("list").append("element", Integer.MIN_VALUE);
            list.addGroup("list").append("element", 5);
            return List.of(g);
        });
        assertListLongReads(parquetData, "vals", -1L, Integer.MIN_VALUE, 5L);
    }

    /**
     * A {@code LIST<TIME(MILLIS)>} reads each element exactly as a scalar {@code TIME(MILLIS)} column does -- the
     * element type is {@code datetime}, the millisecond of day, with no scaling. The list arm reached that value by
     * a different route before this change (the {@code long} arm, from which a declared {@code date} then had to
     * reinterpret it), so the element type is asserted and not only the number.
     */
    public void testListOfTimeMillisReadsElementsAsDatetime() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList()
                .optionalElement(PrimitiveType.PrimitiveTypeName.INT32)
                .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
                .named("tods")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("tods");
            list.addGroup("list").append("element", 37_230_000); // 10:20:30.000
            list.addGroup("list").append("element", 1);
            return List.of(g);
        });
        assertEquals(
            DataType.DATETIME,
            new ParquetFormatReader(blockFactory).metadata(createStorageObject(parquetData)).schema().get(0).dataType()
        );
        assertListTemporalReads(parquetData, "tods", DataType.DATETIME, 37_230_000L, 1L);
    }

    /**
     * A {@code LIST<TIME(MICROS)>} likewise matches the scalar: {@code date_nanos} elements, each the microsecond of
     * day scaled x1_000. The scalar and list paths disagreed about this shape's unit before the two were brought
     * onto one classification.
     */
    public void testListOfTimeMicrosReadsElementsAsDateNanos() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList()
                .optionalElement(PrimitiveType.PrimitiveTypeName.INT64)
                .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
                .named("tods")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("tods");
            list.addGroup("list").append("element", 37_230_000_000L);     // 10:20:30
            list.addGroup("list").append("element", 37_230_123_456L);     // 10:20:30.123456
            return List.of(g);
        });
        assertEquals(
            DataType.DATE_NANOS,
            new ParquetFormatReader(blockFactory).metadata(createStorageObject(parquetData)).schema().get(0).dataType()
        );
        assertListTemporalReads(parquetData, "tods", DataType.DATE_NANOS, 37_230_000_000_000L, 37_230_123_456_000L);
    }

    /**
     * Reads a one-row LIST {@code column} at its own temporal element type. Shaped like {@link #assertListLongReads}
     * but without a declaration: these elements render temporal from the file.
     *
     * <p>Unlike the flat columns, a LIST has only one decoder to assert: {@link PageColumnReader} is built only for
     * columns with {@code maxRepLevel() == 0}, so every list decodes through {@code ParquetColumnDecoding}'s list
     * arms under either iterator. The loop therefore pins that the two iterators agree on framing and nulls, not two
     * implementations of the element arithmetic -- there is only one.
     */
    private void assertListTemporalReads(byte[] parquetData, String column, DataType elementType, long... expected) throws Exception {
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> inferred = List.of(datasetColumn(column, elementType, false));
        for (boolean optimized : List.of(true, false)) {
            try (
                CloseableIterator<Page> it = new ParquetFormatReader(blockFactory, optimized).readRange(
                    storageObject,
                    new RangeReadContext(List.of(column), 10, 0, parquetData.length, inferred, ErrorPolicy.STRICT)
                )
            ) {
                Page page = it.next();
                try {
                    LongBlock l = (LongBlock) page.getBlock(0);
                    String where = "optimized=" + optimized;
                    assertEquals(where, 1, l.getPositionCount());
                    assertEquals(where + " element count", expected.length, l.getValueCount(0));
                    int first = l.getFirstValueIndex(0);
                    for (int i = 0; i < expected.length; i++) {
                        assertEquals(where + " element " + i, expected[i], l.getLong(first + i));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
    }

    /**
     * Reads a one-row LIST {@code column} as a DECLARED ESQL {@code long} and asserts the row's elements. The
     * declared route is what brings a plain {@code INT32} list to the {@code long} arm at all. As above, the list
     * decode is shared: {@code PageColumnReader} never handles a repeated column, so the loop pins the iterators'
     * agreement rather than two element decoders.
     */
    private void assertListLongReads(byte[] parquetData, String column, long... expected) throws Exception {
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> asLong = List.of(datasetColumn(column, DataType.LONG, false));
        for (boolean optimized : List.of(true, false)) {
            ParquetFormatReader r = new ParquetFormatReader(blockFactory, optimized);
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of(column), 10, 0, parquetData.length, asLong, ErrorPolicy.STRICT)
                )
            ) {
                LongBlock l = (LongBlock) it.next().getBlock(0);
                String where = "optimized=" + optimized;
                assertEquals(where, 1, l.getPositionCount());
                assertEquals(where + " element count", expected.length, l.getValueCount(0));
                int first = l.getFirstValueIndex(0);
                for (int i = 0; i < expected.length; i++) {
                    assertEquals(where + " element " + i, expected[i], l.getLong(first + i));
                }
            }
        }
    }

    /**
     * A {@code LIST} element is parsed from the same text the inferred read of that column renders. For a
     * {@code UUID}-annotated element that text is the canonical hex form, which is not a timestamp, so a declared
     * {@code date} over such a list is refused -- exactly as a scalar column of the identical shape is refused.
     * Parsing the raw 16 bytes instead returned 1704067200000 here, an instant decoded out of UUID bytes, which is
     * both a wrong answer and a disagreement with the scalar arm.
     */
    public void testDeclaredDatetimeOverListOfUuidIsRefusedLikeTheScalar() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList()
                .optionalElement(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                .length(16)
                .as(LogicalTypeAnnotation.uuidType())
                .named("ts")
        );
        // Sixteen ASCII bytes are exactly a UUID's width, and these spell a timestamp the parser accepts.
        byte[] spellsATimestamp = "2024-01-01T00:00".getBytes(StandardCharsets.US_ASCII);
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("ts");
            list.addGroup("list").append("element", Binary.fromConstantByteArray(spellsATimestamp));
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        for (boolean optimized : List.of(true, false)) {
            ParquetFormatReader r = (ParquetFormatReader) new ParquetFormatReader(blockFactory, optimized).withDeclaredTypeColumns(
                Set.of("ts")
            );
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.PERMISSIVE)
                )
            ) {
                LongBlock l = (LongBlock) it.next().getBlock(0);
                assertTrue("optimized=" + optimized + ": a UUID's hex form is not a timestamp, so the element is refused", l.isNull(0));
            }
        }
    }

    /**
     * The scalar baseline the list case above is matched against, which nothing pinned: the list arm is only correct
     * because it agrees with this, and "agrees with the scalar" was asserted by reading rather than by a test. The
     * identical sixteen bytes under a non-repeated {@code FIXED_LEN_BYTE_ARRAY(16)+UUID} column declared {@code date}
     * must be refused here too. The fused-pair guard cannot carry this shape -- it asserts a non-null first value, so
     * a shape refused by contract is inexpressible in it -- which is why it needs its own case.
     */
    public void testDeclaredDatetimeOverScalarUuidIsRefused() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16).as(LogicalTypeAnnotation.uuidType()).named("ts")
        );
        // The same sixteen ASCII bytes the list case uses: a UUID's exact width, spelling a parseable timestamp.
        byte[] spellsATimestamp = "2024-01-01T00:00".getBytes(StandardCharsets.US_ASCII);
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.append("ts", Binary.fromConstantByteArray(spellsATimestamp));
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        for (String decoder : List.of("pageReader", "rowAtATime")) {
            ParquetFormatReader base = new ParquetFormatReader(blockFactory);
            ParquetFormatReader r = (ParquetFormatReader) (decoder.equals("rowAtATime") ? base.withBaselinePath() : base)
                .withDeclaredTypeColumns(Set.of("ts"));
            try (
                CloseableIterator<Page> it = r.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.PERMISSIVE)
                )
            ) {
                LongBlock l = (LongBlock) it.next().getBlock(0);
                assertTrue(decoder + ": a UUID's hex form is not a timestamp, so the scalar value is refused", l.isNull(0));
            }
        }
    }

    public void testFileStatisticsForDoubleColumnsFollowSkipNaNRule() throws Exception {
        PrimitiveType.PrimitiveTypeName dbl = PrimitiveType.PrimitiveTypeName.DOUBLE;
        MessageType schema = Types.buildMessage()
            .addField(Types.optional(dbl).columnOrder(ColumnOrder.typeDefined()).named("zeros"))
            .addField(Types.optional(dbl).columnOrder(ColumnOrder.ieee754TotalOrder()).named("zeros_total_order"))
            .addField(Types.optional(dbl).columnOrder(ColumnOrder.typeDefined()).named("mixed"))
            .addField(Types.optional(dbl).columnOrder(ColumnOrder.typeDefined()).named("only_nan"))
            .named("test");
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            double[] zeros = { 0.0, 0.0 };
            double[] mixed = { 1.0, Double.NaN, 2.0 };
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                if (r < zeros.length) {
                    g.add("zeros", zeros[r]);
                    g.add("zeros_total_order", zeros[r]);
                }
                g.add("mixed", mixed[r]);
                g.add("only_nan", Double.NaN);
                rows.add(g);
            }
            return rows;
        });

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(parquetData));
        Map<String, SourceStatistics.ColumnStatistics> cols = metadata.statistics().get().columnStatistics().get();

        assertEquals(Optional.empty(), cols.get("zeros").minValue());
        assertEquals(Optional.empty(), cols.get("zeros").maxValue());
        assertEquals(Optional.of(0.0), cols.get("zeros_total_order").minValue());
        assertEquals(Optional.of(0.0), cols.get("zeros_total_order").maxValue());
        assertEquals(Optional.of(1.0), cols.get("mixed").minValue());
        assertEquals(Optional.of(2.0), cols.get("mixed").maxValue());
        assertEquals(Optional.empty(), cols.get("only_nan").minValue());
        assertEquals(Optional.empty(), cols.get("only_nan").maxValue());
    }

    public void testFloatingBoundsThatCannotMatchAScanAreUnservable() {
        for (PrimitiveType.PrimitiveTypeName name : new PrimitiveType.PrimitiveTypeName[] {
            PrimitiveType.PrimitiveTypeName.DOUBLE,
            PrimitiveType.PrimitiveTypeName.FLOAT }) {
            boolean isFloat = name == PrimitiveType.PrimitiveTypeName.FLOAT;
            Object nan = isFloat ? (Object) Float.NaN : (Object) Double.NaN;
            Object zero = isFloat ? (Object) 0.0f : (Object) 0.0d;
            Object negZero = isFloat ? (Object) (-0.0f) : (Object) (-0.0d);
            Object finite = isFloat ? (Object) 1.5f : (Object) 1.5d;

            PrimitiveType typeDefined = Types.optional(name).columnOrder(ColumnOrder.typeDefined()).named("x");
            assertTrue(ParquetFormatReader.isUnservableFloatingBound(nan, typeDefined));
            assertTrue(ParquetFormatReader.isUnservableFloatingBound(zero, typeDefined));
            assertTrue(ParquetFormatReader.isUnservableFloatingBound(negZero, typeDefined));
            assertFalse(ParquetFormatReader.isUnservableFloatingBound(finite, typeDefined));

            PrimitiveType totalOrder = Types.optional(name).columnOrder(ColumnOrder.ieee754TotalOrder()).named("x");
            assertTrue(ParquetFormatReader.isUnservableFloatingBound(nan, totalOrder));
            assertFalse(ParquetFormatReader.isUnservableFloatingBound(zero, totalOrder));
            assertFalse(ParquetFormatReader.isUnservableFloatingBound(negZero, totalOrder));
            assertFalse(ParquetFormatReader.isUnservableFloatingBound(finite, totalOrder));
        }
        PrimitiveType longType = Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("x");
        assertFalse(ParquetFormatReader.isUnservableFloatingBound(0L, longType));
    }

    public void testFileBoundsOfMultiRowGroupColumnWithAllNaNRowGroupAreNotServedUnderDefaultOrder() throws Exception {
        assertAllNaNRowGroupColumnHasNoFileBounds();
    }

    public void testFileBoundsServeTheMaximumWhenOnlyAnEarlyRowGroupHasAZeroMinimum() throws Exception {
        double[] values = new double[3000];
        for (int i = 0; i < values.length; i++) {
            values[i] = i;
        }
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.typeDefined(), values);
        assertThat("the fixture must span several row groups", rowGroupRowCounts(parquetData).size(), greaterThan(2));

        SourceStatistics.ColumnStatistics d = fileColumnStatistics(parquetData);

        assertEquals(Optional.empty(), d.minValue());
        assertEquals(Optional.of(2999.0), d.maxValue());
    }

    public void testFileBoundsServeTheMinimumWhenOnlyALateRowGroupHasAZeroMaximum() throws Exception {
        double[] values = new double[3000];
        for (int i = 0; i < values.length; i++) {
            values[i] = i - 2999.0;
        }
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.typeDefined(), values);
        assertThat("the fixture must span several row groups", rowGroupRowCounts(parquetData).size(), greaterThan(2));

        SourceStatistics.ColumnStatistics d = fileColumnStatistics(parquetData);

        assertEquals(Optional.of(-2999.0), d.minValue());
        assertEquals(Optional.empty(), d.maxValue());
    }

    public void testFileBoundsOfMultiRowGroupColumnSkipAllNaNRowGroupUnderTotalOrder() throws Exception {
        int rowsPerGroup = rowGroupRowCounts(createDoubleColumnFile(ColumnOrder.ieee754TotalOrder(), new double[4800])).get(0).intValue();
        int phase = 2 * rowsPerGroup;
        double[] values = new double[3 * phase];
        for (int i = 0; i < values.length; i++) {
            values[i] = i >= phase && i < 2 * phase ? Double.NaN : i + 1.0;
        }
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.ieee754TotalOrder(), values);
        assertThat("row groups must align with the phases", rowGroupRowCounts(parquetData), everyItem(equalTo((long) rowsPerGroup)));

        SourceStatistics.ColumnStatistics d = fileColumnStatistics(parquetData);

        assertEquals(Optional.of(1.0), d.minValue());
        assertEquals(Optional.of((double) values.length), d.maxValue());
    }

    public void testFileBoundsOfMultiRowGroupColumnSkipLeadingAllNaNRowGroupUnderTotalOrder() throws Exception {
        int rowsPerGroup = rowGroupRowCounts(createDoubleColumnFile(ColumnOrder.ieee754TotalOrder(), new double[4800])).get(0).intValue();
        int nanRows = 2 * rowsPerGroup;
        double[] values = new double[3 * nanRows];
        for (int i = 0; i < values.length; i++) {
            values[i] = i < nanRows ? Double.NaN : i + 1.0;
        }
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.ieee754TotalOrder(), values);
        assertThat("row groups must align with the NaN rows", rowGroupRowCounts(parquetData), everyItem(equalTo((long) rowsPerGroup)));

        SourceStatistics.ColumnStatistics d = fileColumnStatistics(parquetData);

        assertEquals(Optional.of(nanRows + 1.0), d.minValue());
        assertEquals(Optional.of((double) values.length), d.maxValue());
    }

    public void testFileBoundsOfTotalOrderColumnOfOnlyNaNAreNotServed() throws Exception {
        double[] values = new double[2400];
        Arrays.fill(values, Double.NaN);
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.ieee754TotalOrder(), values);
        assertThat("the fixture must span several row groups", rowGroupRowCounts(parquetData).size(), greaterThan(2));

        SourceStatistics.ColumnStatistics d = fileColumnStatistics(parquetData);

        assertEquals(Optional.empty(), d.minValue());
        assertEquals(Optional.empty(), d.maxValue());
    }

    public void testSplitBoundsOfTotalOrderColumnOfOnlyNaNAreNotPublished() throws Exception {
        double[] values = new double[2400];
        Arrays.fill(values, Double.NaN);
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.ieee754TotalOrder(), values);

        List<RangeAwareFormatReader.SplitRange> ranges = new ParquetFormatReader(blockFactory).discoverSplitRanges(
            createStorageObject(parquetData)
        );

        assertThat(ranges.size(), greaterThan(0));
        for (RangeAwareFormatReader.SplitRange range : ranges) {
            Map<String, Object> stats = range.statistics();
            assertFalse(stats.containsKey("_stats.columns.d.min"));
            assertFalse(stats.containsKey("_stats.columns.d.max"));
            assertNotNull(stats.get("_stats.columns.d.null_count"));
        }
    }

    public void testSplitBoundsOfAnAllNaNRowGroupDoNotPoisonTheFiniteSplitsUnderTotalOrder() throws Exception {
        int rowsPerGroup = rowGroupRowCounts(createDoubleColumnFile(ColumnOrder.ieee754TotalOrder(), new double[4800])).get(0).intValue();
        int phase = 2 * rowsPerGroup;
        double[] values = new double[3 * phase];
        for (int i = 0; i < values.length; i++) {
            values[i] = i >= phase && i < 2 * phase ? Double.NaN : i + 1.0;
        }
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.ieee754TotalOrder(), values);
        assertThat("row groups must align with the phases", rowGroupRowCounts(parquetData), everyItem(equalTo((long) rowsPerGroup)));

        List<RangeAwareFormatReader.SplitRange> ranges = new ParquetFormatReader(blockFactory).discoverSplitRanges(
            createStorageObject(parquetData)
        );

        List<RangeAwareFormatReader.SplitRange> byOffset = ranges.stream()
            .sorted(Comparator.comparingLong(RangeAwareFormatReader.SplitRange::offset))
            .toList();
        assertThat("one split per row group", byOffset.size(), equalTo(rowGroupRowCounts(parquetData).size()));
        for (int i = 0; i < byOffset.size(); i++) {
            Map<String, Object> stats = byOffset.get(i).statistics();
            Object min = stats.get("_stats.columns.d.min");
            Object max = stats.get("_stats.columns.d.max");
            assertNotNull(stats.get("_stats.columns.d.null_count"));
            boolean allNaN = i * rowsPerGroup >= phase && (i + 1) * rowsPerGroup <= 2 * phase;
            if (allNaN) {
                assertNull("an all-NaN row group publishes no minimum", min);
                assertNull("an all-NaN row group publishes no maximum", max);
            } else {
                assertEquals("minimum of row group " + i, i * (double) rowsPerGroup + 1.0, min);
                assertEquals("maximum of row group " + i, (i + 1) * (double) rowsPerGroup, max);
            }
        }
    }

    public void testFileBoundsServeTheMaximumWhenOnlyTheMinimumIsAZero() throws Exception {
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.typeDefined(), new double[] { 0.0, 5.0, 100.0 });

        SourceStatistics.ColumnStatistics d = fileColumnStatistics(parquetData);

        assertEquals(Optional.empty(), d.minValue());
        assertEquals(Optional.of(100.0), d.maxValue());
    }

    public void testFileBoundsServeTheMinimumWhenOnlyTheMaximumIsAZero() throws Exception {
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.typeDefined(), new double[] { -100.0, -5.0, 0.0 });

        SourceStatistics.ColumnStatistics d = fileColumnStatistics(parquetData);

        assertEquals(Optional.of(-100.0), d.minValue());
        assertEquals(Optional.empty(), d.maxValue());
    }

    public void testSplitBoundsServeTheMaximumWhenOnlyTheMinimumIsAZero() throws Exception {
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.typeDefined(), new double[] { 0.0, 5.0, 100.0 });

        Map<String, Object> stats = new ParquetFormatReader(blockFactory).discoverSplitRanges(createStorageObject(parquetData))
            .getFirst()
            .statistics();

        assertFalse(stats.containsKey("_stats.columns.d.min"));
        assertEquals(100.0, stats.get("_stats.columns.d.max"));
        assertEquals(0L, stats.get("_stats.columns.d.null_count"));
    }

    public void testSplitBoundsServeTheMinimumWhenOnlyTheMaximumIsAZero() throws Exception {
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.typeDefined(), new double[] { -100.0, -5.0, 0.0 });

        Map<String, Object> stats = new ParquetFormatReader(blockFactory).discoverSplitRanges(createStorageObject(parquetData))
            .getFirst()
            .statistics();

        assertEquals(-100.0, stats.get("_stats.columns.d.min"));
        assertFalse(stats.containsKey("_stats.columns.d.max"));
        assertEquals(0L, stats.get("_stats.columns.d.null_count"));
    }

    public void testZeroBoundOfADecimalColumnIsServable() {
        PrimitiveType decimal = Types.optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.decimalType(2, 10))
            .named("x");

        assertFalse(ParquetFormatReader.isUnservableFloatingBound(0.0, decimal));
        assertFalse(ParquetFormatReader.isUnservableMinBound(0.0, 5.0, decimal));
        assertFalse(ParquetFormatReader.isUnservableMaxBound(-5.0, 0.0, decimal));
    }

    public void testRowGroupBoundsOfOnlyNaNAreServableOnlyUnderTotalOrderAndOneSign() {
        double negativeNaN = Double.longBitsToDouble(0xfff8000000000000L);
        float negativeFloatNaN = Float.intBitsToFloat(0xffc00000);
        PrimitiveType totalOrder = Types.optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .columnOrder(ColumnOrder.ieee754TotalOrder())
            .named("x");
        PrimitiveType typeDefined = Types.optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .columnOrder(ColumnOrder.typeDefined())
            .named("x");

        assertUnservable(Double.NaN, Double.NaN, totalOrder, false, false);
        assertUnservable(negativeNaN, negativeNaN, totalOrder, false, false);
        assertUnservable(Float.NaN, Float.NaN, totalOrder, false, false);
        assertUnservable(negativeFloatNaN, negativeFloatNaN, totalOrder, false, false);
        assertUnservable(negativeNaN, Double.NaN, totalOrder, true, true);
        assertUnservable(negativeFloatNaN, Float.NaN, totalOrder, true, true);
        assertUnservable(1.0, Double.NaN, totalOrder, false, true);
        assertUnservable(Double.NaN, 1.0, totalOrder, true, false);
        assertUnservable(Double.NaN, Double.NaN, typeDefined, true, true);
        assertUnservable(1.0, Double.NaN, typeDefined, false, true);
        assertUnservable(1.0, 2.0, totalOrder, false, false);
        assertUnservable(1.0, 2.0, typeDefined, false, false);
        assertUnservable(0.0, 2.0, typeDefined, true, false);
        assertUnservable(-2.0, 0.0, typeDefined, false, true);
        assertUnservable(0.0, 2.0, totalOrder, false, false);
    }

    private static void assertUnservable(Object min, Object max, PrimitiveType type, boolean minUnservable, boolean maxUnservable) {
        String label = "min=" + min + " max=" + max + " order=" + type.columnOrder();
        assertEquals("min of " + label, minUnservable, ParquetFormatReader.isUnservableMinBound(min, max, type));
        assertEquals("max of " + label, maxUnservable, ParquetFormatReader.isUnservableMaxBound(min, max, type));
    }

    public void testFileBoundsSkipNaNWhenEveryRowGroupHoldsAFiniteValue() throws Exception {
        double[] values = new double[2400];
        for (int i = 0; i < values.length; i++) {
            values[i] = i % 2 == 0 ? Double.NaN : i;
        }
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.typeDefined(), values);
        assertThat("the fixture must span several row groups", rowGroupRowCounts(parquetData).size(), greaterThan(2));

        SourceStatistics.ColumnStatistics d = fileColumnStatistics(parquetData);

        assertEquals(Optional.of(1.0), d.minValue());
        assertEquals(Optional.of(2399.0), d.maxValue());
    }

    public void testFileBoundsOfFloatColumnWithNaNAreNotServedWhenEveryValueIsNaN() throws Exception {
        MessageType schema = Types.buildMessage()
            .addField(Types.optional(PrimitiveType.PrimitiveTypeName.FLOAT).columnOrder(ColumnOrder.typeDefined()).named("f"))
            .named("test");
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> rows = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                Group g = factory.newGroup();
                g.add("f", Float.NaN);
                rows.add(g);
            }
            return rows;
        });

        SourceMetadata metadata = new ParquetFormatReader(blockFactory).metadata(createStorageObject(parquetData));
        SourceStatistics.ColumnStatistics f = metadata.statistics().get().columnStatistics().get().get("f");

        assertEquals(Optional.empty(), f.minValue());
        assertEquals(Optional.empty(), f.maxValue());
    }

    private void assertAllNaNRowGroupColumnHasNoFileBounds() throws Exception {
        int phase = 1200;
        double[] values = new double[3 * phase];
        for (int i = 0; i < values.length; i++) {
            values[i] = i >= phase && i < 2 * phase ? Double.NaN : i + 1.0;
        }
        byte[] parquetData = createDoubleColumnFile(ColumnOrder.typeDefined(), values);

        long start = 0;
        boolean sawAllNaNRowGroup = false;
        boolean sawFiniteRowGroup = false;
        for (long rows : rowGroupRowCounts(parquetData)) {
            sawAllNaNRowGroup |= start >= phase && start + rows <= 2 * phase;
            sawFiniteRowGroup |= start + rows <= phase || start >= 2 * phase;
            start += rows;
        }
        assertTrue("the fixture must hold a row group of only NaN", sawAllNaNRowGroup);
        assertTrue("the fixture must hold a row group of only finite values", sawFiniteRowGroup);

        SourceStatistics.ColumnStatistics d = fileColumnStatistics(parquetData);

        assertEquals(Optional.empty(), d.minValue());
        assertEquals(Optional.empty(), d.maxValue());
    }

    private SourceStatistics.ColumnStatistics fileColumnStatistics(byte[] parquetData) throws IOException {
        SourceMetadata metadata = new ParquetFormatReader(blockFactory).metadata(createStorageObject(parquetData));
        return metadata.statistics().get().columnStatistics().get().get("d");
    }

    private List<Long> rowGroupRowCounts(byte[] parquetData) throws IOException {
        try (
            ParquetFileReader pfr = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(createStorageObject(parquetData), footerByteCache, blockFactory.breaker()),
                ParquetReadOptions.builder(new PlainParquetConfiguration()).build()
            )
        ) {
            List<Long> counts = new ArrayList<>();
            for (BlockMetaData rowGroup : pfr.getRowGroups()) {
                counts.add(rowGroup.getRowCount());
            }
            return counts;
        }
    }

    private byte[] createDoubleColumnFile(ColumnOrder order, double[] values) throws IOException {
        MessageType schema = Types.buildMessage()
            .addField(Types.optional(PrimitiveType.PrimitiveTypeName.DOUBLE).columnOrder(order).named("d"))
            .named("test");
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(1024L)
                .withMinRowCountForPageSizeCheck(1)
                .withMaxRowCountForPageSizeCheck(1)
                .build()
        ) {
            for (double value : values) {
                Group group = groupFactory.newGroup();
                group.add("d", value);
                writer.write(group);
            }
        }
        return outputStream.toByteArray();
    }

    // The deferred route decodes a fused pair natively, so it has to carry what the eager readers' view carries:
    // the formatter, the error policy, and the declared-vs-inferred gate. One test per thing, flat and list.

    /** A declared {@code format} reaches the deferred native decode: with it the token parses, without it the cell nulls. */
    public void testDeferredNativeDecodeHonorsTheDeclaredDateFormat() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", "1704067200");
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://declared_format_deferred.parquet");
        ParquetFormatReader reader = (ParquetFormatReader) declaredReader("ts").withDeclaredDateFormats(Map.of("ts", "epoch_second"));
        // eager, for the oracle
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        long eager;
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.PERMISSIVE)
            )
        ) {
            LongBlock l = (LongBlock) it.next().getBlock(0);
            eager = l.isNull(0) ? Long.MIN_VALUE : l.getLong(0);
        }
        assertEquals("the eager route is the oracle, so pin it too", 1704067200000L, eager);
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footerOf(storageObject), ErrorPolicy.PERMISSIVE)
        ) {
            Block[] blocks = extractor.extract(
                new String[] { "ts" },
                new DataType[] { DataType.DATETIME },
                new long[] { 0L },
                blockFactory
            );
            try {
                LongBlock l = (LongBlock) blocks[0];
                Object deferred = l.isNull(0) ? null : l.getLong(0);
                assertEquals("eager=" + eager + " deferred=" + deferred, (Object) 1704067200000L, deferred);
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    /**
     * The numeric half of the same contract, and the one the string tests above cannot reach. A bare {@code INT64}
     * declared {@code date} with a {@code format} is <b>defused</b> -- {@code fusedInDecode(LONG, DATETIME, true)}
     * is false, because the native epoch-millis loop cannot honor a format -- so the decode has to recurse at the
     * file's type and let {@code castBlock} parse through the format, which reads 1704067200 as SECONDS.
     *
     * <p>Drop the formatter from the retyped view and the decode loop sees {@code hasDeclaredFormat == false},
     * fuses the pair, and reinterprets the same number as epoch MILLIS: 1704067200 instead of 1704067200000, a
     * silently wrong instant rather than a failure. The deferred format tests beside this one all read BINARY
     * string columns, which take {@code STRING_PARSE} and carry the formatter by a different route, so none of
     * them observes the numeric defuse.
     */
    public void testDeferredDefusedLongWithAFormatCoercesThroughCastBlock() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("ts").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", 1704067200L);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://defused_long_format_deferred.parquet");
        ParquetFormatReader reader = (ParquetFormatReader) declaredReader("ts").withDeclaredDateFormats(Map.of("ts", "epoch_second"));
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        // The eager scan is the oracle: it has always defused this pair.
        long eager;
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.PERMISSIVE)
            )
        ) {
            LongBlock l = (LongBlock) it.next().getBlock(0);
            eager = l.isNull(0) ? Long.MIN_VALUE : l.getLong(0);
        }
        assertEquals("the eager route must read the format as seconds", 1704067200000L, eager);
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footerOf(storageObject), ErrorPolicy.PERMISSIVE)
        ) {
            Block[] blocks = extractor.extract(
                new String[] { "ts" },
                new DataType[] { DataType.DATETIME },
                new long[] { 0L },
                blockFactory
            );
            try {
                LongBlock l = (LongBlock) blocks[0];
                Object deferred = l.isNull(0) ? null : l.getLong(0);
                assertEquals("eager=" + eager + " deferred=" + deferred, (Object) 1704067200000L, deferred);
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    /**
     * Contract: a per-value coercion failure costs the warning budget once per DECODED value, however many caller
     * slots replay that value. {@code stitchAndGather} filters with {@code mayContainDuplicates}, so one bucket
     * position can serve several requested positions, and {@code SkipWarnings.MAX_ADDED_WARNINGS} must not be spent
     * at the rate a caller happens to repeat a row.
     */
    public void testDeferredCoercionWarnsOncePerDecodedValueNotPerCallerSlot() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", "not-a-date");
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://dup_slot_warnings.parquet");
        List<String> warnings = new ArrayList<>();
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(
                storageObject,
                declaredReader("ts"),
                footerOf(storageObject),
                ErrorPolicy.PERMISSIVE,
                warnings::add
            )
        ) {
            // The one row of the file, requested three times: the gather replays bucket position 0 into three slots.
            Block[] blocks = extractor.extract(
                new String[] { "ts" },
                new DataType[] { DataType.DATETIME },
                new long[] { 0L, 0L, 0L },
                blockFactory
            );
            try {
                assertEquals("three requested positions", 3, blocks[0].getPositionCount());
                for (int p = 0; p < 3; p++) {
                    assertTrue("null_field nulls every replayed slot, position " + p, blocks[0].isNull(p));
                }
            } finally {
                Releasables.close(blocks);
            }
        }
        assertEquals(
            "one summary and one detail; a cast after the gather would charge the detail once per caller slot: " + warnings,
            2,
            warnings.size()
        );
    }

    /** The deferred native decode follows the error policy: an unparseable token nulls the cell under null_field. */
    public void testDeferredNativeDecodeFollowsTheErrorPolicyOnABadToken() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", "not-a-date");
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://bad_token_deferred.parquet");
        ParquetFormatReader reader = declaredReader("ts");
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footerOf(storageObject), ErrorPolicy.PERMISSIVE)
        ) {
            Block[] blocks = extractor.extract(
                new String[] { "ts" },
                new DataType[] { DataType.DATETIME },
                new long[] { 0L },
                blockFactory
            );
            try {
                assertTrue("null_field must null the cell", blocks[0].isNull(0));
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    /**
     * An INFERRED {@code date} over a file rendering {@code date_nanos} is not a widening pair, so both routes null
     * the column. Reachable under first_file_wins, where a later file's drift is left to the readers.
     */
    public void testInferredDatetimeOverADateNanosFileNullsOnEveryRoute() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", 971211336000L * 1_000L);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://inferred_date_nanos.parquet");
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory); // NOT declared: inferred planner type
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        Object eager;
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Block b = it.next().getBlock(0);
            eager = b.isNull(0) ? null : ((LongBlock) b).getLong(0);
        }
        Object deferred;
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footerOf(storageObject), ErrorPolicy.PERMISSIVE)
        ) {
            Block[] blocks = extractor.extract(
                new String[] { "ts" },
                new DataType[] { DataType.DATETIME },
                new long[] { 0L },
                blockFactory
            );
            try {
                deferred = blocks[0].isNull(0) ? null : ((LongBlock) blocks[0]).getLong(0);
            } finally {
                Releasables.close(blocks);
            }
        }
        assertNull("the eager scan must null an inferred narrowing", eager);
        assertEquals("eager vs deferred for an inferred date over a date_nanos file", eager, deferred);
    }

    /** The LIST twin: the sink reaches {@code decodeList} too. Reverting that argument to {@code null} throws. */
    public void testDeferredNativeListDecodeFollowsTheErrorPolicy() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("ts")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.addGroup("ts").addGroup("list").append("element", "not-a-date");
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://bad_token_list_deferred.parquet");
        ParquetFormatReader reader = declaredReader("ts");
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footerOf(storageObject), ErrorPolicy.PERMISSIVE)
        ) {
            Block[] blocks = extractor.extract(
                new String[] { "ts" },
                new DataType[] { DataType.DATETIME },
                new long[] { 0L },
                blockFactory
            );
            try {
                assertTrue("null_field must null the element", blocks[0].isNull(0));
            } finally {
                Releasables.close(blocks);
            }
            drainWarnings();
        }
    }

    /** The LIST twin of the declared-format case: the retyped view carries the formatter into the list arms too. */
    public void testDeferredNativeListDecodeHonorsTheDeclaredDateFormat() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("ts")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.addGroup("ts").addGroup("list").append("element", "1704067200");
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://declared_format_list_deferred.parquet");
        ParquetFormatReader reader = (ParquetFormatReader) declaredReader("ts").withDeclaredDateFormats(Map.of("ts", "epoch_second"));
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footerOf(storageObject), ErrorPolicy.PERMISSIVE)
        ) {
            Block[] blocks = extractor.extract(
                new String[] { "ts" },
                new DataType[] { DataType.DATETIME },
                new long[] { 0L },
                blockFactory
            );
            try {
                assertEquals(1704067200000L, ((LongBlock) blocks[0]).getLong(0));
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    /** A LIST of {@code TIMESTAMP(MICROS)} declared {@code date}, outside the nanosecond domain, on both routes. */
    public void testDeclaredDateOverListOfMicrosTimestampReadsOutsideTheNanosecondDomain() throws Exception {
        MessageType schema = new MessageType(
            "test_schema",
            Types.optionalList()
                .optionalElement(PrimitiveType.PrimitiveTypeName.INT64)
                .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
                .named("ts")
        );
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("ts");
            list.addGroup("list").append("element", -14_831_769_600_000_000L); // 1500-01-01, no nanosecond form
            list.addGroup("list").append("element", 1_704_067_200_123_456L);   // 2024-01-01, inside the domain
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://micros_list_declared.parquet");
        ParquetFormatReader reader = declaredReader("ts");
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.PERMISSIVE)
            )
        ) {
            LongBlock eager = (LongBlock) it.next().getBlock(0);
            assertEquals(2, eager.getValueCount(0));
            assertEquals(-14_831_769_600_000L, eager.getLong(eager.getFirstValueIndex(0)));
            assertEquals(1_704_067_200_123L, eager.getLong(eager.getFirstValueIndex(0) + 1));
        }
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footerOf(storageObject), ErrorPolicy.PERMISSIVE)
        ) {
            Block[] blocks = extractor.extract(
                new String[] { "ts" },
                new DataType[] { DataType.DATETIME },
                new long[] { 0L },
                blockFactory
            );
            try {
                LongBlock deferred = (LongBlock) blocks[0];
                assertEquals("deferred must agree with the eager scan", 2, deferred.getValueCount(0));
                assertEquals(-14_831_769_600_000L, deferred.getLong(deferred.getFirstValueIndex(0)));
                assertEquals(1_704_067_200_123L, deferred.getLong(deferred.getFirstValueIndex(0) + 1));
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    /** The same, for {@code long -> date} over a bare INT64 column. */
    public void testInferredDatetimeOverABareInt64NullsOnEveryRoute() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("ts").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g = factory.newGroup();
            g.add("ts", 971211336000L);
            return List.of(g);
        });
        StorageObject storageObject = createStorageObject(parquetData, "memory://inferred_bare_int64.parquet");
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));
        Object eager;
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, parquetData.length, asDatetime, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Block b = it.next().getBlock(0);
            eager = b.isNull(0) ? null : ((LongBlock) b).getLong(0);
        }
        Object deferred;
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footerOf(storageObject), ErrorPolicy.PERMISSIVE)
        ) {
            Block[] blocks = extractor.extract(
                new String[] { "ts" },
                new DataType[] { DataType.DATETIME },
                new long[] { 0L },
                blockFactory
            );
            try {
                deferred = blocks[0].isNull(0) ? null : ((LongBlock) blocks[0]).getLong(0);
            } finally {
                Releasables.close(blocks);
            }
        }
        assertNull("the eager scan must null an inferred narrowing", eager);
        assertEquals("eager vs deferred for an inferred date over a bare INT64 file", eager, deferred);
    }

    public void testUnsignedInt32DeclaredIpReadsAllPaths() throws Exception {
        MessageType scalarSchema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(32, false))
            .named("ip")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("tag")
            .named("test_schema");
        byte[] scalarData = createParquetFile(scalarSchema, factory -> {
            Group g0 = factory.newGroup();
            g0.add("ip", 0);
            g0.add("tag", 1L);
            Group g1 = factory.newGroup();
            g1.add("ip", 167_772_161); // 10.0.0.1
            g1.add("tag", 0L);
            Group g2 = factory.newGroup();
            g2.add("ip", (int) 0x8000_0000L); // 128.0.0.0
            g2.add("tag", 1L);
            Group g3 = factory.newGroup();
            g3.add("ip", (int) 0xFFFF_FFFFL); // 255.255.255.255
            g3.add("tag", 0L);
            Group g4 = factory.newGroup(); // null ip
            g4.add("tag", 1L);
            return List.of(g0, g1, g2, g3, g4);
        });
        StorageObject scalarObj = createStorageObject(scalarData);
        List<DatasetField> plannerTypes = List.of(datasetColumn("ip", DataType.IP, false));
        List<String> expectedAll = Arrays.asList("0.0.0.0", "10.0.0.1", "128.0.0.0", "255.255.255.255", null);
        List<String> expectedSelected = Arrays.asList("0.0.0.0", "128.0.0.0", null);

        for (ParquetFormatReader reader : List.of(declaredReader("ip"), declaredReader("ip").withBaselinePath())) {
            assertSinglePageIpValues(reader, scalarObj, List.of("ip"), scalarData.length, plannerTypes, ErrorPolicy.STRICT, 0, expectedAll);
        }

        // Noncontiguous late-materialization selection exercises PageColumnReader#readBatchFiltered.
        ParquetFormatReader filteredReader = declaredReader("ip").withPushedFilter(
            new ParquetPushedExpressions(
                List.of(
                    new Equals(
                        Source.EMPTY,
                        new ReferenceAttribute(Source.EMPTY, "tag", DataType.LONG),
                        new Literal(Source.EMPTY, 1L, DataType.LONG)
                    )
                )
            )
        );
        List<DatasetField> filteredPlannerTypes = List.of(
            datasetColumn("tag", DataType.LONG, false),
            datasetColumn("ip", DataType.IP, false)
        );
        assertSinglePageIpValues(
            filteredReader,
            scalarObj,
            List.of("tag", "ip"),
            scalarData.length,
            filteredPlannerTypes,
            ErrorPolicy.STRICT,
            1,
            expectedSelected
        );

        // Noncontiguous extractor selection exercises PageColumnReader#readBatchSparse.
        assertExtractedIpValues(scalarObj, declaredReader("ip"), ErrorPolicy.STRICT, new long[] { 0L, 2L, 4L }, expectedSelected);

        MessageType listSchema = new MessageType(
            "test_schema",
            Types.optionalList()
                .optionalElement(PrimitiveType.PrimitiveTypeName.INT32)
                .as(LogicalTypeAnnotation.intType(32, false))
                .named("ip")
        );
        byte[] listData = createParquetFile(listSchema, factory -> {
            Group g = factory.newGroup();
            Group list = g.addGroup("ip");
            list.addGroup("list").append("element", 167_772_161);
            list.addGroup("list").append("element", (int) 0xFFFF_FFFFL);
            return List.of(g);
        });
        StorageObject listObj = createStorageObject(listData);
        try (
            CloseableIterator<Page> it = declaredReader("ip").readRange(
                listObj,
                new RangeReadContext(List.of("ip"), 10, 0, listData.length, plannerTypes, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            try {
                assertEquals(1, page.getPositionCount());
                BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
                assertEquals(2, block.getValueCount(0));
                assertEquals(StringUtils.parseIP("10.0.0.1"), block.getBytesRef(0, new BytesRef()));
                assertEquals(StringUtils.parseIP("255.255.255.255"), block.getBytesRef(1, new BytesRef()));
            } finally {
                page.releaseBlocks();
            }
        }
    }

    public void testInt64DeclaredIpFollowsErrorPolicy() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("ip").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g0 = factory.newGroup();
            g0.add("ip", 167_772_161L); // 10.0.0.1
            Group g1 = factory.newGroup();
            g1.add("ip", -1L);
            Group g2 = factory.newGroup();
            g2.add("ip", 4_294_967_296L);
            Group g3 = factory.newGroup();
            g3.add("ip", 0xFFFF_FFFFL); // 255.255.255.255
            return List.of(g0, g1, g2, g3);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> plannerTypes = List.of(datasetColumn("ip", DataType.IP, false));
        ParquetFormatReader reader = declaredReader("ip");

        InvalidArgumentException strictEx = expectThrows(InvalidArgumentException.class, () -> {
            try (
                CloseableIterator<Page> it = reader.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ip"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(strictEx.getMessage(), containsString("unsigned 32-bit integer [0..4294967295]"));

        assertSinglePageIpValues(
            reader,
            storageObject,
            List.of("ip"),
            parquetData.length,
            plannerTypes,
            ErrorPolicy.PERMISSIVE,
            0,
            Arrays.asList("10.0.0.1", null, null, "255.255.255.255")
        );
        List<String> permissiveWarnings = drainWarnings();
        assertThat(permissiveWarnings, hasItem(allOf(containsString("column [ip]"), containsString("[-1]"))));
        assertThat(permissiveWarnings, hasItem(allOf(containsString("column [ip]"), containsString("[4294967296]"))));

        ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 10, 0.0, false);
        assertSinglePageIpValues(
            reader,
            storageObject,
            List.of("ip"),
            parquetData.length,
            plannerTypes,
            skipRow,
            0,
            List.of("10.0.0.1", "255.255.255.255")
        );
        List<String> skipWarnings = drainWarnings();
        assertThat(skipWarnings, hasItem(allOf(containsString("column [ip]"), containsString("[-1]"))));
        assertThat(skipWarnings, hasItem(allOf(containsString("column [ip]"), containsString("[4294967296]"))));

        assertExtractedIpValues(
            storageObject,
            reader,
            ErrorPolicy.PERMISSIVE,
            new long[] { 0L, 1L, 3L },
            Arrays.asList("10.0.0.1", null, "255.255.255.255")
        );
        List<String> extractorWarnings = drainWarnings();
        assertThat(extractorWarnings, hasItem(allOf(containsString("column [ip]"), containsString("[-1]"))));
    }

    public void testInt64DeclaredIpWithPushedIpPredicateAndOutOfRangeRows() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("ip").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            Group g0 = factory.newGroup();
            g0.add("ip", 167_772_161L); // 10.0.0.1
            Group g1 = factory.newGroup();
            g1.add("ip", -1L);
            Group g2 = factory.newGroup();
            g2.add("ip", 4_294_967_296L);
            Group g3 = factory.newGroup();
            g3.add("ip", 0xFFFF_FFFFL); // 255.255.255.255
            return List.of(g0, g1, g2, g3);
        });
        StorageObject storageObject = createStorageObject(parquetData);
        List<DatasetField> plannerTypes = List.of(datasetColumn("ip", DataType.IP, false));
        ReferenceAttribute ipAttr = new ReferenceAttribute(Source.EMPTY, "ip", DataType.IP);
        // Range matching CIDR_MATCH(ip, "10.0.0.0/8") pushed on the ip column itself.
        ParquetFormatReader cidrRangeReader = declaredReader("ip").withPushedFilter(
            new ParquetPushedExpressions(
                List.of(
                    new GreaterThanOrEqual(
                        Source.EMPTY,
                        ipAttr,
                        new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.0"), DataType.IP),
                        null
                    ),
                    new LessThanOrEqual(
                        Source.EMPTY,
                        ipAttr,
                        new Literal(Source.EMPTY, StringUtils.parseIP("10.255.255.255"), DataType.IP),
                        null
                    )
                )
            )
        );
        InvalidArgumentException strictEx = expectThrows(InvalidArgumentException.class, () -> {
            try (
                CloseableIterator<Page> it = cidrRangeReader.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ip"), 10, 0, parquetData.length, plannerTypes, ErrorPolicy.STRICT)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(strictEx.getMessage(), containsString("unsigned 32-bit integer [0..4294967295]"));

        assertSinglePageIpValues(
            cidrRangeReader,
            storageObject,
            List.of("ip"),
            parquetData.length,
            plannerTypes,
            ErrorPolicy.PERMISSIVE,
            0,
            List.of("10.0.0.1")
        );
        List<String> rangeWarnings = drainWarnings();
        assertThat(rangeWarnings, hasItem(allOf(containsString("column [ip]"), containsString("[-1]"))));
        assertThat(rangeWarnings, hasItem(allOf(containsString("column [ip]"), containsString("[4294967296]"))));

        ParquetFormatReader isNullReader = declaredReader("ip").withPushedFilter(
            new ParquetPushedExpressions(List.of(new IsNull(Source.EMPTY, ipAttr)))
        );
        assertSinglePageIpValues(
            isNullReader,
            storageObject,
            List.of("ip"),
            parquetData.length,
            plannerTypes,
            ErrorPolicy.PERMISSIVE,
            0,
            Arrays.asList(null, null)
        );
        List<String> isNullWarnings = drainWarnings();
        assertThat(isNullWarnings, hasItem(allOf(containsString("column [ip]"), containsString("[-1]"))));
        assertThat(isNullWarnings, hasItem(allOf(containsString("column [ip]"), containsString("[4294967296]"))));
    }

    private void assertSinglePageIpValues(
        ParquetFormatReader reader,
        StorageObject storageObject,
        List<String> projection,
        long fileLength,
        List<DatasetField> plannerTypes,
        ErrorPolicy errorPolicy,
        int ipBlockIndex,
        List<String> expectedIps
    ) throws IOException {
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(projection, 10, 0, fileLength, plannerTypes, errorPolicy)
            )
        ) {
            int offset = 0;
            BytesRef scratch = new BytesRef();
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    BytesRefBlock block = (BytesRefBlock) page.getBlock(ipBlockIndex);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        assertTrue("unexpected extra row at " + offset, offset < expectedIps.size());
                        String expected = expectedIps.get(offset++);
                        if (expected == null) {
                            assertTrue("row " + (offset - 1) + " expected null", block.isNull(i));
                        } else {
                            assertFalse("row " + (offset - 1) + " expected non-null", block.isNull(i));
                            assertEquals(StringUtils.parseIP(expected), block.getBytesRef(i, scratch));
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertEquals(expectedIps.size(), offset);
        }
    }

    private void assertExtractedIpValues(
        StorageObject storageObject,
        ParquetFormatReader reader,
        ErrorPolicy errorPolicy,
        long[] positions,
        List<String> expectedIps
    ) throws IOException {
        try (ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, footerOf(storageObject), errorPolicy)) {
            Block[] blocks = extractor.extract(new String[] { "ip" }, new DataType[] { DataType.IP }, positions, blockFactory);
            try {
                assertIpBlockValues((BytesRefBlock) blocks[0], expectedIps);
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    private static void assertIpBlockValues(BytesRefBlock block, List<String> expectedIps) {
        BytesRef scratch = new BytesRef();
        for (int i = 0; i < expectedIps.size(); i++) {
            String expected = expectedIps.get(i);
            if (expected == null) {
                assertTrue("row " + i + " expected null", block.isNull(i));
            } else {
                assertFalse("row " + i + " expected non-null", block.isNull(i));
                assertEquals(StringUtils.parseIP(expected), block.getBytesRef(i, scratch));
            }
        }
    }

    public void testNonUint32NumericTypesRemainUncoercibleToIp() throws Exception {
        MessageType signedInt32 = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("ip").named("test_schema");
        MessageType uint64 = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.intType(64, false))
            .named("ip")
            .named("test_schema");
        MessageType tsMillis = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ip")
            .named("test_schema");
        List<DatasetField> plannerTypes = List.of(datasetColumn("ip", DataType.IP, false));
        ParquetFormatReader reader = declaredReader("ip");

        for (MessageType schema : List.of(signedInt32, uint64, tsMillis)) {
            byte[] data = createParquetFile(schema, factory -> {
                Group g = factory.newGroup();
                if (schema == signedInt32) {
                    g.add("ip", 167_772_161);
                } else {
                    g.add("ip", 167_772_161L);
                }
                return List.of(g);
            });
            StorageObject obj = createStorageObject(data);
            Exception e = expectThrows(Exception.class, () -> {
                try (
                    CloseableIterator<Page> it = reader.readRange(
                        obj,
                        new RangeReadContext(List.of("ip"), 10, 0, data.length, plannerTypes, ErrorPolicy.STRICT)
                    )
                ) {
                    while (it.hasNext()) {
                        it.next().releaseBlocks();
                    }
                }
            });
            assertThat(e.getMessage(), containsString("column [ip]"));
            assertThat(e.getMessage(), containsString("cannot be read as its declared type [ip]"));
        }
    }

    public void testSupportsDeclaredCoercionLongToIpIsParquetOnly() {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        assertTrue(reader.supportsDeclaredCoercion(DataType.LONG, DataType.IP));
        assertFalse(DeclaredTypeCoercions.supports(DataType.LONG, DataType.IP));
        assertFalse(reader.supportsDeclaredCoercion(DataType.INTEGER, DataType.IP));
        assertFalse(reader.supportsDeclaredCoercion(DataType.UNSIGNED_LONG, DataType.IP));
        assertFalse(reader.supportsDeclaredCoercion(DataType.DATETIME, DataType.IP));
        assertFalse(reader.supportsDeclaredCoercion(DataType.DOUBLE, DataType.IP));
        assertFalse(reader.supportsDeclaredCoercion(DataType.BOOLEAN, DataType.IP));
    }

    private record RawIpCase(
        String tag,
        PrimitiveType.PrimitiveTypeName physical,
        int length,
        @Nullable LogicalTypeAnnotation logical,
        List<byte[]> rawRows,
        List<String> expectedAll
    ) {
        MessageType scalarSchema() {
            var builder = Types.optional(physical).length(length);
            if (logical != null) {
                builder = builder.as(logical);
            }
            return Types.buildMessage()
                .addField(builder.named("ip"))
                .required(PrimitiveType.PrimitiveTypeName.INT64)
                .named("tag")
                .named("test_schema");
        }

        MessageType listSchema() {
            var elem = Types.optionalList().optionalElement(physical).length(length);
            if (logical != null) {
                elem = elem.as(logical);
            }
            return new MessageType("test_schema", elem.named("ip"));
        }
    }

    public void testRawBinaryIpFormatsReadAllPaths() throws Exception {
        byte[] ipv4Compatible = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 10, 0, 0, 1 };
        List<RawIpCase> cases = List.of(
            new RawIpCase(
                "FLBA(16)",
                PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
                16,
                null,
                Arrays.asList(rawIp16("2001:db8::1"), rawIp16("fe80::ff"), rawIp16("::ffff:192.168.1.1"), ipv4Compatible, null),
                Arrays.asList("2001:db8::1", "fe80::ff", "::ffff:192.168.1.1", "::a00:1", null)
            ),
            new RawIpCase(
                "UUID",
                PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
                16,
                LogicalTypeAnnotation.uuidType(),
                Arrays.asList(rawIp16("fe80::1"), rawIp16("2001:db8::1"), rawIp16("::ffff:192.168.1.1"), rawIp16("::1"), null),
                Arrays.asList("fe80::1", "2001:db8::1", "::ffff:192.168.1.1", "::1", null)
            ),
            new RawIpCase(
                "FLBA(4)",
                PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
                4,
                null,
                Arrays.asList(
                    new byte[] { 0, 0, 0, 0 },
                    new byte[] { 10, 0, 0, 1 },
                    new byte[] { (byte) 128, 0, 0, 1 },
                    new byte[] { (byte) 192, (byte) 168, 1, 1 },
                    null,
                    new byte[] { (byte) 255, (byte) 255, (byte) 255, (byte) 255 }
                ),
                Arrays.asList("0.0.0.0", "10.0.0.1", "128.0.0.1", "192.168.1.1", null, "255.255.255.255")
            )
        );
        List<DatasetField> plannerTypes = List.of(datasetColumn("ip", DataType.IP, false));
        List<DatasetField> filteredPlannerTypes = List.of(
            datasetColumn("tag", DataType.LONG, false),
            datasetColumn("ip", DataType.IP, false)
        );
        ParquetFormatReader filteredReader = declaredReader("ip").withPushedFilter(
            new ParquetPushedExpressions(
                List.of(
                    new Equals(
                        Source.EMPTY,
                        new ReferenceAttribute(Source.EMPTY, "tag", DataType.LONG),
                        new Literal(Source.EMPTY, 1L, DataType.LONG)
                    )
                )
            )
        );

        for (RawIpCase spec : cases) {
            MessageType scalarSchema = spec.scalarSchema();
            int n = spec.rawRows().size();
            GroupCreator smallCreator = createIpTagGroups(spec.rawRows(), 1);
            // Repeat rows in V2 so dictionary encoding beats PLAIN and the IP page uses dictionary IDs.
            int dictRepeats = 6;
            GroupCreator dictCreator = createIpTagGroups(spec.rawRows(), dictRepeats);

            byte[] dictData = createParquetFileWithWriter(scalarSchema, ParquetProperties.WriterVersion.PARQUET_2_0, true, dictCreator);
            StorageObject dictObj = createStorageObject(dictData);
            ColumnChunkMetaData ipCol = footerOf(dictObj).getBlocks().getFirst().getColumns().getFirst();
            assertTrue(spec.tag + " must write a dictionary page", ipCol.hasDictionaryPage());
            assertTrue(
                spec.tag + " must use dictionary-encoded data pages",
                ipCol.getEncodingStats() != null
                    && ipCol.getEncodingStats().hasDictionaryPages()
                    && ipCol.getEncodingStats().hasNonDictionaryEncodedPages() == false
            );

            List<String> dictExpected = new ArrayList<>(n * dictRepeats);
            List<String> dictSelected = new ArrayList<>();
            List<Long> dictExtractPos = new ArrayList<>();
            for (int row = 0; row < n * dictRepeats; row++) {
                String expected = spec.expectedAll().get(row % n);
                dictExpected.add(expected);
                if (row % 2 == 0) {
                    dictSelected.add(expected);
                    dictExtractPos.add((long) row);
                }
            }
            long[] dictPosArr = dictExtractPos.stream().mapToLong(Long::longValue).toArray();
            assertScalarIpPaths(
                dictObj,
                dictData.length,
                plannerTypes,
                filteredReader,
                filteredPlannerTypes,
                dictExpected,
                dictSelected,
                dictPosArr
            );

            List<String> smallSelected = new ArrayList<>();
            List<Long> smallPos = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                if (i % 2 == 0) {
                    smallSelected.add(spec.expectedAll().get(i));
                    smallPos.add((long) i);
                }
            }
            long[] smallPosArr = smallPos.stream().mapToLong(Long::longValue).toArray();
            for (byte[] data : List.of(
                createParquetFileWithoutDictionary(scalarSchema, ParquetProperties.WriterVersion.PARQUET_1_0, smallCreator),
                createParquetFileWithoutDictionary(scalarSchema, ParquetProperties.WriterVersion.PARQUET_2_0, smallCreator)
            )) {
                assertScalarIpPaths(
                    createStorageObject(data),
                    data.length,
                    plannerTypes,
                    filteredReader,
                    filteredPlannerTypes,
                    spec.expectedAll(),
                    smallSelected,
                    smallPosArr
                );
            }

            byte[] listData = createParquetFile(spec.listSchema(), factory -> {
                Group g0 = factory.newGroup();
                Group list0 = g0.addGroup("ip");
                list0.addGroup("list").append("element", Binary.fromConstantByteArray(spec.rawRows().get(0)));
                list0.addGroup("list").append("element", Binary.fromConstantByteArray(spec.rawRows().get(1)));
                Group g1 = factory.newGroup();
                g1.addGroup("ip").addGroup("list").append("element", Binary.fromConstantByteArray(spec.rawRows().get(2)));
                return List.of(g0, g1);
            });
            StorageObject listObj = createStorageObject(listData);
            List<String> listExpected = spec.expectedAll().subList(0, 3);
            for (ParquetFormatReader reader : List.of(declaredReader("ip"), declaredReader("ip").withBaselinePath())) {
                try (
                    CloseableIterator<Page> it = reader.readRange(
                        listObj,
                        new RangeReadContext(List.of("ip"), 10, 0, listData.length, plannerTypes, ErrorPolicy.STRICT)
                    )
                ) {
                    Page page = it.next();
                    try {
                        assertEquals(2, page.getPositionCount());
                        assertIpListBlock((BytesRefBlock) page.getBlock(0), listExpected);
                    } finally {
                        page.releaseBlocks();
                    }
                }
            }
            try (
                ColumnExtractor extractor = new ParquetColumnExtractor(listObj, declaredReader("ip"), footerOf(listObj), ErrorPolicy.STRICT)
            ) {
                Block[] blocks = extractor.extract(
                    new String[] { "ip" },
                    new DataType[] { DataType.IP },
                    new long[] { 0L, 1L },
                    blockFactory
                );
                try {
                    assertIpListBlock((BytesRefBlock) blocks[0], listExpected);
                } finally {
                    Releasables.close(blocks);
                }
            }
        }
    }

    public void testWrongWidthBinaryIpDeltaThrows() throws Exception {
        record CorruptWidthCase(String tag, MessageType scalarSchema, MessageType listSchema, byte[] valid, byte[] corrupt) {}
        List<CorruptWidthCase> cases = List.of(
            new CorruptWidthCase(
                "FLBA(16)",
                Types.buildMessage()
                    .optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                    .length(16)
                    .named("ip")
                    .named("test_schema"),
                new MessageType(
                    "test_schema",
                    Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16).named("ip")
                ),
                rawIp16("2001:db8::1"),
                new byte[] { 1, 2, 3, 4, 5 }
            ),
            new CorruptWidthCase(
                "UUID",
                Types.buildMessage()
                    .optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                    .length(16)
                    .as(LogicalTypeAnnotation.uuidType())
                    .named("ip")
                    .named("test_schema"),
                new MessageType(
                    "test_schema",
                    Types.optionalList()
                        .optionalElement(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                        .length(16)
                        .as(LogicalTypeAnnotation.uuidType())
                        .named("ip")
                ),
                rawIp16("fe80::1"),
                new byte[] { 1, 2, 3 }
            ),
            new CorruptWidthCase(
                "FLBA(4)",
                Types.buildMessage()
                    .optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                    .length(4)
                    .named("ip")
                    .named("test_schema"),
                new MessageType(
                    "test_schema",
                    Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(4).named("ip")
                ),
                new byte[] { 10, 0, 0, 1 },
                new byte[] { 10, 0 }
            )
        );
        List<DatasetField> plannerTypes = List.of(datasetColumn("ip", DataType.IP, false));

        for (CorruptWidthCase spec : cases) {
            byte[] scalarData = createParquetFileWithoutDictionary(
                spec.scalarSchema(),
                ParquetProperties.WriterVersion.PARQUET_2_0,
                factory -> List.of(
                    factory.newGroup().append("ip", Binary.fromConstantByteArray(spec.valid())),
                    factory.newGroup().append("ip", Binary.fromConstantByteArray(spec.corrupt()))
                )
            );
            StorageObject scalarObj = createStorageObject(scalarData);
            for (ParquetFormatReader reader : List.of(declaredReader("ip"), declaredReader("ip").withBaselinePath())) {
                for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.PERMISSIVE)) {
                    expectThrows(ParquetDecodingException.class, () -> {
                        try (
                            CloseableIterator<Page> it = reader.readRange(
                                scalarObj,
                                new RangeReadContext(List.of("ip"), 10, 0, scalarData.length, plannerTypes, policy)
                            )
                        ) {
                            while (it.hasNext()) {
                                it.next().releaseBlocks();
                            }
                        }
                    });
                }
            }
            try (
                ColumnExtractor extractor = new ParquetColumnExtractor(
                    scalarObj,
                    declaredReader("ip"),
                    footerOf(scalarObj),
                    ErrorPolicy.PERMISSIVE
                )
            ) {
                expectThrows(
                    ParquetDecodingException.class,
                    () -> extractor.extract(new String[] { "ip" }, new DataType[] { DataType.IP }, new long[] { 0L, 1L }, blockFactory)
                );
            }

            byte[] listData = createParquetFileWithoutDictionary(
                spec.listSchema(),
                ParquetProperties.WriterVersion.PARQUET_2_0,
                factory -> {
                    Group g = factory.newGroup();
                    Group list = g.addGroup("ip");
                    list.addGroup("list").append("element", Binary.fromConstantByteArray(spec.valid()));
                    list.addGroup("list").append("element", Binary.fromConstantByteArray(spec.corrupt()));
                    return List.of(g);
                }
            );
            StorageObject listObj = createStorageObject(listData);
            expectThrows(ParquetDecodingException.class, () -> {
                try (
                    CloseableIterator<Page> it = declaredReader("ip").readRange(
                        listObj,
                        new RangeReadContext(List.of("ip"), 10, 0, listData.length, plannerTypes, ErrorPolicy.PERMISSIVE)
                    )
                ) {
                    while (it.hasNext()) {
                        it.next().releaseBlocks();
                    }
                }
            });
        }
    }

    public void testUnannotatedBinaryAndStringIpRemainUtf8Text() throws Exception {
        record TextIpCase(MessageType schema, List<String> inputs, ErrorPolicy policy, List<String> expected) {}
        List<TextIpCase> cases = List.of(
            new TextIpCase(
                Types.buildMessage().optional(PrimitiveType.PrimitiveTypeName.BINARY).named("ip").named("test_schema"),
                List.of("1::1", "2001:0db8:0:0::1", "10.0.0.1", "not-an-ip"),
                ErrorPolicy.PERMISSIVE,
                Arrays.asList("1::1", "2001:db8::1", "10.0.0.1", null)
            ),
            new TextIpCase(
                Types.buildMessage()
                    .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                    .as(LogicalTypeAnnotation.stringType())
                    .named("ip")
                    .named("test_schema"),
                List.of("1::1", "2001:0db8:0:0::1"),
                ErrorPolicy.STRICT,
                List.of("1::1", "2001:db8::1")
            ),
            new TextIpCase(
                Types.buildMessage()
                    .optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                    .length(8)
                    .named("ip")
                    .named("test_schema"),
                List.of("10.0.0.1"),
                ErrorPolicy.STRICT,
                List.of("10.0.0.1")
            )
        );
        List<DatasetField> plannerTypes = List.of(datasetColumn("ip", DataType.IP, false));

        for (TextIpCase spec : cases) {
            byte[] data = createParquetFile(
                spec.schema(),
                factory -> spec.inputs().stream().map(s -> factory.newGroup().append("ip", Binary.fromString(s))).toList()
            );
            StorageObject obj = createStorageObject(data);
            long[] positions = new long[spec.inputs().size()];
            for (int i = 0; i < positions.length; i++) {
                positions[i] = i;
            }
            for (ParquetFormatReader reader : List.of(declaredReader("ip"), declaredReader("ip").withBaselinePath())) {
                assertSinglePageIpValues(reader, obj, List.of("ip"), data.length, plannerTypes, spec.policy(), 0, spec.expected());
            }
            assertExtractedIpValues(obj, declaredReader("ip"), spec.policy(), positions, spec.expected());
        }
    }

    public void testBinaryIpDecodeClassification() {
        PrimitiveType flba16 = Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16).named("ip");
        PrimitiveType uuid = Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(16)
            .as(LogicalTypeAnnotation.uuidType())
            .named("ip");
        PrimitiveType flba4 = Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(4).named("ip");
        PrimitiveType flba8 = Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(8).named("ip");
        PrimitiveType binary = Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).named("ip");
        PrimitiveType flbaDecimal = Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(16)
            .as(LogicalTypeAnnotation.decimalType(2, 34))
            .named("ip");

        assertEquals(ParquetColumnDecoding.IpDecode.RAW_FLBA_16, ParquetColumnDecoding.ipDecodeFor(flba16));
        assertEquals(ParquetColumnDecoding.IpDecode.RAW_FLBA_16, ParquetColumnDecoding.ipDecodeFor(uuid));
        assertEquals(ParquetColumnDecoding.IpDecode.RAW_FLBA_4, ParquetColumnDecoding.ipDecodeFor(flba4));
        assertEquals(ParquetColumnDecoding.IpDecode.STRING_CAST, ParquetColumnDecoding.ipDecodeFor(flba8));
        assertEquals(ParquetColumnDecoding.IpDecode.STRING_CAST, ParquetColumnDecoding.ipDecodeFor(binary));
        assertEquals(ParquetColumnDecoding.IpDecode.STRING_CAST, ParquetColumnDecoding.ipDecodeFor(flbaDecimal));

        assertEquals(DataType.IP, ParquetColumnDecoding.effectiveFileEsqlType(flba16, DataType.IP));
        assertEquals(DataType.IP, ParquetColumnDecoding.effectiveFileEsqlType(uuid, DataType.IP));
        assertEquals(DataType.IP, ParquetColumnDecoding.effectiveFileEsqlType(flba4, DataType.IP));
        assertEquals(DataType.KEYWORD, ParquetColumnDecoding.effectiveFileEsqlType(flba16, DataType.KEYWORD));
        assertEquals(DataType.KEYWORD, ParquetColumnDecoding.effectiveFileEsqlType(flba8, DataType.IP));
        assertEquals(DataType.KEYWORD, ParquetColumnDecoding.effectiveFileEsqlType(binary, DataType.IP));
        assertEquals(DataType.DOUBLE, ParquetColumnDecoding.effectiveFileEsqlType(flbaDecimal, DataType.IP));

        ColumnInfo flba16Info = ColumnInfo.of(new ColumnDescriptor(new String[] { "ip" }, flba16, 1, 0), DataType.IP, null);
        ColumnInfo flba4Info = ColumnInfo.of(new ColumnDescriptor(new String[] { "ip" }, flba4, 1, 0), DataType.IP, null);
        assertFalse(ParquetColumnDecoding.decodeCanFailOrWarn(flba16Info));
        assertFalse(ParquetColumnDecoding.decodeCanFailOrWarn(flba4Info));
        // RAW_FLBA_16 (FLBA(16), UUID) and RAW_FLBA_4 (FLBA(4)) are total decodes, so decodeCanNull is false.
        assertFalse(ParquetColumnDecoding.decodeCanNull(flba16, DataType.IP, null));
        assertFalse(ParquetColumnDecoding.decodeCanNull(uuid, DataType.IP, null));
        assertFalse(ParquetColumnDecoding.decodeCanNull(flba4, DataType.IP, null));
        assertTrue(ParquetColumnDecoding.decodeCanNull(flba8, DataType.IP, null));
        assertTrue(ParquetColumnDecoding.decodeCanNull(binary, DataType.IP, null));
        assertTrue(ParquetColumnDecoding.decodeCanNull(flbaDecimal, DataType.IP, null));
    }

    private static GroupCreator createIpTagGroups(List<byte[]> rawRows, int repeats) {
        return factory -> {
            List<Group> groups = new ArrayList<>(rawRows.size() * repeats);
            for (int r = 0; r < repeats; r++) {
                for (int i = 0; i < rawRows.size(); i++) {
                    int rowIdx = r * rawRows.size() + i;
                    Group g = factory.newGroup().append("tag", rowIdx % 2 == 0 ? 1L : 0L);
                    if (rawRows.get(i) != null) {
                        g.append("ip", Binary.fromConstantByteArray(rawRows.get(i)));
                    }
                    groups.add(g);
                }
            }
            return groups;
        };
    }

    private byte[] createParquetFileWithWriter(
        MessageType schema,
        ParquetProperties.WriterVersion version,
        boolean dictionaryEncoding,
        GroupCreator groupCreator
    ) throws IOException {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        List<Group> groups = groupCreator.create(new SimpleGroupFactory(schema));
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withWriterVersion(version)
                .withDictionaryEncoding(dictionaryEncoding)
                .build()
        ) {
            for (Group group : groups) {
                writer.write(group);
            }
        }
        return outputStream.toByteArray();
    }

    private void assertScalarIpPaths(
        StorageObject obj,
        long fileLength,
        List<DatasetField> plannerTypes,
        ParquetFormatReader filteredReader,
        List<DatasetField> filteredPlannerTypes,
        List<String> expectedAll,
        List<String> expectedSelected,
        long[] extractPositions
    ) throws IOException {
        for (ParquetFormatReader reader : List.of(declaredReader("ip"), declaredReader("ip").withBaselinePath())) {
            assertSinglePageIpValues(reader, obj, List.of("ip"), fileLength, plannerTypes, ErrorPolicy.STRICT, 0, expectedAll);
        }
        assertSinglePageIpValues(
            filteredReader,
            obj,
            List.of("tag", "ip"),
            fileLength,
            filteredPlannerTypes,
            ErrorPolicy.STRICT,
            1,
            expectedSelected
        );
        assertExtractedIpValues(obj, declaredReader("ip"), ErrorPolicy.STRICT, extractPositions, expectedSelected);
    }

    private static void assertIpListBlock(BytesRefBlock block, List<String> expected) {
        assertEquals(2, block.getValueCount(0));
        assertEquals(StringUtils.parseIP(expected.get(0)), block.getBytesRef(0, new BytesRef()));
        assertEquals(StringUtils.parseIP(expected.get(1)), block.getBytesRef(1, new BytesRef()));
        assertEquals(1, block.getValueCount(1));
        assertEquals(StringUtils.parseIP(expected.get(2)), block.getBytesRef(2, new BytesRef()));
    }

    private static byte[] rawIp16(String ip) {
        BytesRef parsed = StringUtils.parseIP(ip);
        return Arrays.copyOfRange(parsed.bytes, parsed.offset, parsed.offset + parsed.length);
    }
}
