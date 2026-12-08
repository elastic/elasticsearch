/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * PROTOTYPE, THROWAWAY. Runs a pushed {@code NESTED_ANY} predicate inside the Parquet reader over the DNS responses of the Parquet
 * representation proposal, plus the edge rows of a list of structs: absent list, empty list, absent element, absent field. The
 * collection is never returned, only the rows that pass.
 */
public class ParquetNestedAnyReaderPrototypeTests extends ESTestCase {
    private static final String SCHEMA = """
        message dns {
          required binary question (STRING);
          optional group answers (LIST) {
            repeated group list {
              optional group element {
                optional binary name (STRING);
                optional binary type (STRING);
                optional int64 ttl;
                optional binary data (STRING);
              }
            }
          }
        }
        """;

    record Answer(String name, String type, Long ttl, String data) {}

    static final List<String> QUESTIONS = List.of(
        "www.example.com",
        "api.example.com",
        "nx.example.com",
        "cdn.example.com",
        "absent.example.com",
        "nullelement.example.com",
        "nullfield.example.com",
        "mixed.example.com"
    );

    static List<List<Answer>> rows() {
        List<List<Answer>> rows = new ArrayList<>();
        rows.add(
            List.of(new Answer("www.example.com", "CNAME", 30L, "lb.example.net"), new Answer("lb.example.net", "A", 300L, "93.184.1.1"))
        );
        rows.add(List.of(new Answer("api.example.com", "A", 60L, "93.184.1.2")));
        rows.add(List.of());
        rows.add(List.of(new Answer(null, "A", 10L, null), new Answer(null, "CNAME", 300L, null)));
        rows.add(null);
        rows.add(Arrays.asList(new Answer(null, "A", 60L, null), null));
        rows.add(List.of(new Answer(null, "CNAME", null, null)));
        rows.add(List.of(new Answer(null, "A", 5L, null), new Answer(null, "CNAME", 59L, null)));
        return rows;
    }

    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    public void testDocExampleKeepsOnlyTheCnameWithShortTtl() throws IOException {
        byte[] file = write(rows().subList(0, 4), QUESTIONS.subList(0, 4), 1024);
        assertThat(questions(file, anyOf(cnameShort()), true, List.of("question"), 1024), contains("www.example.com"));
    }

    public void testTheBaselineReaderRefusesAPushedNestedPredicate() throws IOException {
        byte[] file = write(rows().subList(0, 4), QUESTIONS.subList(0, 4), 1024);
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> open(file, anyOf(cnameShort()), false, List.of("question"), 1024)
        );
        assertThat(e.getMessage(), containsString("optimized Parquet reader"));
    }

    public void testEdgeRows() throws IOException {
        byte[] file = write(rows(), QUESTIONS, 1024);
        assertThat(questions(file, anyOf(cnameShort()), true, List.of("question"), 1024), contains("www.example.com", "mixed.example.com"));
    }

    public void testNegatedPredicateKeepsRowsWithoutAMatchIncludingAbsentAndEmptyLists() throws IOException {
        byte[] file = write(rows(), QUESTIONS, 1024);
        NestedPredicate predicate = anyOf(cnameShort());
        assertThat(
            questions(file, new Not(Source.EMPTY, predicate), true, List.of("question"), 1024),
            contains(
                "api.example.com",
                "nx.example.com",
                "cdn.example.com",
                "absent.example.com",
                "nullelement.example.com",
                "nullfield.example.com"
            )
        );
    }

    public void testNotInsideTheBodyIsThreeValued() throws IOException {
        byte[] file = write(rows(), QUESTIONS, 1024);
        Expression body = new Not(Source.EMPTY, new Equals(Source.EMPTY, type(), keyword("A"), null));
        assertThat(
            questions(file, anyOf(body), true, List.of("question"), 1024),
            contains("www.example.com", "cdn.example.com", "nullfield.example.com", "mixed.example.com")
        );
    }

    public void testOrInsideTheBody() throws IOException {
        byte[] file = write(rows(), QUESTIONS, 1024);
        Expression shortA = new And(
            Source.EMPTY,
            new Equals(Source.EMPTY, type(), keyword("A"), null),
            new LessThan(Source.EMPTY, ttl(), longLiteral(20), null)
        );
        Expression body = new Or(Source.EMPTY, shortA, new GreaterThan(Source.EMPTY, ttl(), longLiteral(250), null));
        assertThat(
            questions(file, anyOf(body), true, List.of("question"), 1024),
            contains("www.example.com", "cdn.example.com", "mixed.example.com")
        );
    }

    public void testAcrossRowGroupsAndSmallBatches() throws IOException {
        byte[] file = write(rows(), QUESTIONS, 3);
        for (int batch : new int[] { 1, 2, 3, 5, 1024 }) {
            assertThat(
                questions(file, anyOf(cnameShort()), true, List.of("question"), batch),
                contains("www.example.com", "mixed.example.com")
            );
            assertThat(questions(file, new Not(Source.EMPTY, anyOf(cnameShort())), true, List.of("question"), batch).size(), equalTo(6));
        }
    }

    public void testChildAbsentFromTheFileReadsAsNull() throws IOException {
        byte[] file = write(rows(), QUESTIONS, 1024);
        Attribute missing = new ReferenceAttribute(Source.EMPTY, "answers.class", DataType.KEYWORD);
        Attribute ttl = ttl();
        Expression shortOrIn = new Or(
            Source.EMPTY,
            new LessThan(Source.EMPTY, ttl, longLiteral(60), null),
            new Equals(Source.EMPTY, missing, keyword("IN"), null)
        );
        NestedPredicate predicate = new NestedPredicate(
            Source.EMPTY,
            "answers",
            shortOrIn,
            List.of(ttl, missing),
            List.of("ttl", "class"),
            null,
            TEST_CFG
        );
        assertThat(
            questions(file, predicate, true, List.of("question"), 1024),
            contains("www.example.com", "cdn.example.com", "mixed.example.com")
        );
        NestedPredicate onlyMissing = new NestedPredicate(
            Source.EMPTY,
            "answers",
            new Equals(Source.EMPTY, missing, keyword("IN"), null),
            List.of(missing),
            List.of("class"),
            null,
            TEST_CFG
        );
        assertThat(questions(file, onlyMissing, true, List.of("question"), 1024).size(), equalTo(0));
    }

    public void testListAbsentFromTheFileMatchesNothing() throws IOException {
        byte[] file = write(rows(), QUESTIONS, 1024);
        Attribute ref = new ReferenceAttribute(Source.EMPTY, "other.type", DataType.KEYWORD);
        NestedPredicate predicate = new NestedPredicate(
            Source.EMPTY,
            "other",
            new Equals(Source.EMPTY, ref, keyword("A"), null),
            List.of(ref),
            List.of("type"),
            null,
            TEST_CFG
        );
        assertThat(questions(file, predicate, true, List.of("question"), 1024).size(), equalTo(0));
        assertThat(questions(file, new Not(Source.EMPTY, predicate), true, List.of("question"), 1024).size(), equalTo(8));
    }

    public void testEmptyProjectionStillFiltersRows() throws IOException {
        byte[] file = write(rows(), QUESTIONS, 3);
        assertThat(positions(file, anyOf(cnameShort()), List.of(), 4), equalTo(2));
    }

    public void testRowLimitCountsSurvivors() throws IOException {
        byte[] file = write(rows(), QUESTIONS, 3);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withPushedFilter(
            filterSupport().pushFilters(List.of(anyOf(cnameShort()))).pushedFilter()
        );
        int count = 0;
        try (
            CloseableIterator<Page> iterator = reader.read(
                storage(file),
                FormatReadContext.builder().projectedColumns(List.of("question")).batchSize(2).rowLimit(1).build()
            )
        ) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                count += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        assertThat(count, equalTo(1));
    }

    public void testPushdownSupportAnswersYesAndKeepsOtherConjunctsAsRemainder() {
        FilterPushdownSupport support = filterSupport();
        NestedPredicate predicate = anyOf(cnameShort());
        Expression flat = new Equals(Source.EMPTY, new ReferenceAttribute(Source.EMPTY, "question", DataType.KEYWORD), keyword("x"), null);
        assertThat(support.canPush(predicate), equalTo(FilterPushdownSupport.Pushability.YES));
        assertThat(support.canPush(new Not(Source.EMPTY, predicate)), equalTo(FilterPushdownSupport.Pushability.YES));
        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(flat, predicate));
        assertThat(result.pushedFilter(), instanceOf(ParquetNestedFilter.class));
        assertThat(result.pushedExpressions(), contains(predicate));
        assertThat(result.remainder(), contains(flat));
    }

    public void testPushdownSupportRefusesOuterReferencesAndUnsupportedTypes() {
        FilterPushdownSupport support = filterSupport();
        Attribute outer = new ReferenceAttribute(Source.EMPTY, "limit", DataType.LONG);
        Attribute ttl = ttl();
        NestedPredicate withOuter = new NestedPredicate(
            Source.EMPTY,
            "answers",
            new LessThan(Source.EMPTY, ttl, outer, null),
            List.of(ttl),
            List.of("ttl"),
            null,
            TEST_CFG
        );
        assertThat(support.canPush(withOuter), equalTo(FilterPushdownSupport.Pushability.NO));
        assertThat(support.pushFilters(List.of(withOuter)).hasPushedFilter(), equalTo(false));

        Attribute when = new ReferenceAttribute(Source.EMPTY, "answers.when", DataType.DATETIME);
        NestedPredicate datetime = new NestedPredicate(
            Source.EMPTY,
            "answers",
            new Equals(Source.EMPTY, when, new Literal(Source.EMPTY, 1L, DataType.DATETIME), null),
            List.of(when),
            List.of("when"),
            null,
            TEST_CFG
        );
        assertThat(support.canPush(datetime), equalTo(FilterPushdownSupport.Pushability.NO));
    }

    private static FilterPushdownSupport filterSupport() {
        return new ParquetFilterPushdownSupport();
    }

    private static Attribute type() {
        return new ReferenceAttribute(Source.EMPTY, "answers.type", DataType.KEYWORD);
    }

    private static Attribute ttl() {
        return new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.LONG);
    }

    private static Literal keyword(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }

    private static Literal longLiteral(long value) {
        return new Literal(Source.EMPTY, value, DataType.LONG);
    }

    private static Expression cnameShort() {
        return new And(
            Source.EMPTY,
            new Equals(Source.EMPTY, type(), keyword("CNAME"), null),
            new LessThan(Source.EMPTY, ttl(), longLiteral(60), null)
        );
    }

    private static NestedPredicate anyOf(Expression body) {
        List<Attribute> inputs = new ArrayList<>();
        List<String> relative = new ArrayList<>();
        body.forEachDown(Attribute.class, attribute -> {
            if (inputs.stream().noneMatch(i -> i.id().equals(attribute.id())) && attribute.name().startsWith("answers.")) {
                inputs.add(attribute);
                relative.add(attribute.name().substring("answers.".length()));
            }
        });
        return new NestedPredicate(Source.EMPTY, "answers", body, inputs, relative, null, TEST_CFG);
    }

    private List<String> questions(byte[] file, Expression filter, boolean optimized, List<String> projection, int batchSize)
        throws IOException {
        List<String> questions = new ArrayList<>();
        try (CloseableIterator<Page> iterator = open(file, filter, optimized, projection, batchSize)) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                try {
                    assertThat(page.getBlockCount(), equalTo(1));
                    BytesRefBlock block = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        questions.add(block.getBytesRef(block.getFirstValueIndex(p), new BytesRef()).utf8ToString());
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return questions;
    }

    private int positions(byte[] file, Expression filter, List<String> projection, int batchSize) throws IOException {
        int positions = 0;
        try (CloseableIterator<Page> iterator = open(file, filter, true, projection, batchSize)) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                positions += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        return positions;
    }

    private CloseableIterator<Page> open(byte[] file, Expression filter, boolean optimized, List<String> projection, int batchSize)
        throws IOException {
        FilterPushdownSupport.PushdownResult pushed = filterSupport().pushFilters(List.of(filter));
        assertTrue("the nested predicate must be pushed", pushed.hasPushedFilter());
        assertFalse("nothing is left for a FilterExec", pushed.hasRemainder());
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, optimized).withPushedFilter(pushed.pushedFilter());
        return reader.read(storage(file), FormatReadContext.of(projection, batchSize));
    }

    static byte[] write(List<List<Answer>> rows, List<String> questions, int rowGroupRows) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupRowCountLimit(rowGroupRows)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int r = 0; r < rows.size(); r++) {
                Group group = factory.newGroup();
                group.add("question", questions.get(r));
                List<Answer> row = rows.get(r);
                if (row != null) {
                    Group list = group.addGroup("answers");
                    for (Answer answer : row) {
                        Group slot = list.addGroup("list");
                        if (answer != null) {
                            Group element = slot.addGroup("element");
                            if (answer.name() != null) {
                                element.append("name", answer.name());
                            }
                            if (answer.type() != null) {
                                element.append("type", answer.type());
                            }
                            if (answer.ttl() != null) {
                                element.append("ttl", answer.ttl());
                            }
                            if (answer.data() != null) {
                                element.append("data", answer.data());
                            }
                        }
                    }
                }
                writer.write(group);
            }
        }
        return out.toByteArray();
    }

    static StorageObject storage(byte[] data) {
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
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://dns.parquet");
            }
        };
    }

    static OutputFile outputFile(ByteArrayOutputStream out) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return positionStream(out);
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return positionStream(out);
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
                return "memory://dns.parquet";
            }
        };
    }

    private static PositionOutputStream positionStream(ByteArrayOutputStream out) {
        return new PositionOutputStream() {
            @Override
            public long getPos() {
                return out.size();
            }

            @Override
            public void write(int b) {
                out.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) {
                out.write(b, off, len);
            }
        };
    }
}
