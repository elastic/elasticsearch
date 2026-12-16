/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.ndjson;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonProcessingException;

import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * The decoder rejects a repeated field name itself, reading through {@link NdJsonUtils#DECODE_JSON_FACTORY}, where it
 * used to leave that to Jackson. Two checks hold it to the old answer, and each sees what the other cannot.
 * <p>
 * The first decodes the same random records once through each factory. Handing the decoder
 * {@link NdJsonUtils#JSON_FACTORY} makes Jackson's detector fire as well, so a repeat the decoder misses shows up as
 * a difference. Both arms still run the decoder's own check, so a record it rejects wrongly is rejected in both and
 * this comparison cannot see it.
 * <p>
 * The second needs no decoder to know the answer: the generator knows which records it gave a repeat, the values are
 * ones no column can fail to read, and exactly the other records must come back.
 * <p>
 * The records go through one decoder, so whatever it carries from one record to the next is exercised: names it
 * has seen, the scopes it reuses for skipped values, names past the per-node cap.
 */
public class NdJsonDuplicateFieldParityTests extends ESTestCase {

    /** Names a member can take. Dotted ones address the same columns as nested spellings of their segments. */
    private static final List<String> NAMES = List.of("a", "b", "c", "v", "id", "x", "y", "a.b", "b.c", "a.b.c", "x.y", "");

    private static final List<String> COLUMNS = List.of("a", "a.b", "a.b.c", "b", "b.c", "c", "v", "id", "x", "x.y");

    private static final List<DataType> TYPES = List.of(DataType.LONG, DataType.KEYWORD, DataType.DOUBLE, DataType.BOOLEAN, DataType.NULL);

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    @After
    public void clearWarningHeaders() {
        if (threadContext != null) {
            threadContext.stashContext();
        }
    }

    public void testDecoderRejectsEveryRepeatJacksonRejects() throws IOException {
        int rounds = scaledRandomIntBetween(40, 200);
        for (int round = 0; round < rounds; round++) {
            ErrorPolicy policy = randomFrom(ErrorPolicy.STRICT, ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE);
            assertSameOutcome(between(20, 400), randomFrom(0.0, 0.05, 0.5), between(0, 12), policy);
        }
    }

    /** Enough records through one decoder that state it keeps for a long file is in play. */
    public void testDecoderRejectsEveryRepeatJacksonRejectsOverALongFile() throws IOException {
        assertSameOutcome(between(15_000, 25_000), 0.001, 1, randomFrom(ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE));
    }

    /**
     * Every value is a whole number, an object or an array of those, and every column is a {@code long} or untyped,
     * so no value can fail to be read and a record can only drop for repeating a name. Each record carries its own
     * number, so the records that come back can be named and compared with the ones written without a repeat.
     */
    public void testExactlyTheRecordsThatRepeatANameAreDropped() throws IOException {
        int rounds = scaledRandomIntBetween(20, 100);
        for (int round = 0; round < rounds; round++) {
            List<DatasetField> projection = new ArrayList<>();
            projection.add(NdJsonSchemaInferrer.attribute(RecordWriter.NUMBER, DataType.LONG, true));
            for (String name : randomSubsetOf(between(0, 6), COLUMNS)) {
                projection.add(NdJsonSchemaInferrer.attribute(name, randomFrom(DataType.LONG, DataType.NULL), true));
            }
            RecordWriter writer = new RecordWriter(randomFrom(0.05, 0.3), between(0, 12), true);
            List<Long> clean = new ArrayList<>();
            int records = between(50, 1000);
            for (long r = 0; r < records; r++) {
                if (writer.appendRecord(r) == false) {
                    clean.add(r);
                }
            }
            ErrorPolicy policy = randomFrom(ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE);
            Outcome outcome = decode(writer.bytes(), projection, policy, between(1, 64), NdJsonUtils.DECODE_JSON_FACTORY);
            try {
                String context = policy + " " + writer.excerpt();
                assertNull(context, outcome.failure);
                List<Long> read = new ArrayList<>();
                for (Page page : outcome.pages) {
                    LongBlock number = page.getBlock(0);
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        assertEquals(context, 1, number.getValueCount(position));
                        read.add(number.getLong(number.getFirstValueIndex(position)));
                    }
                }
                assertEquals(context, clean, read);
            } finally {
                Releasables.close(Releasables.wrap(outcome.pages));
            }
        }
    }

    /**
     * Shapes the random records reach too rarely to rely on: a repeat inside what is left of an array after one of
     * its values failed, directly and through a nested array. A strict read stops at the value that failed. The
     * lenient policy drains the rest of the array and meets the repeat there; the permissive one drops the failed
     * value, carries on, and meets the repeat in an object it skips.
     */
    public void testRepeatInsideADrainedArrayIsRejectedAsJacksonRejectsIt() throws IOException {
        List<DatasetField> projection = List.of(NdJsonSchemaInferrer.attribute("v", DataType.LONG, true));
        for (String line : List.of(
            "{\"v\":[\"x\",{\"a\":1,\"a\":2}]}",
            "{\"v\":[\"x\",3,[{\"a\":1,\"b\":2,\"c\":3,\"a\":4}]]}",
            "{\"v\":[1,[\"x\",{\"a\":1,\"a\":2}],2]}",
            "{\"v\":[1,[\"x\",[{\"a\":1,\"a\":2}]],2]}"
        )) {
            byte[] bytes = ("{\"v\":1}\n" + line + "\n{\"v\":5}\n").getBytes(StandardCharsets.UTF_8);
            for (ErrorPolicy policy : List.of(ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
                assertSameOutcome(bytes, projection, policy, 10, policy + " " + line);
            }
        }
    }

    private void assertSameOutcome(int records, double repeatShare, int maxDepth, ErrorPolicy policy) throws IOException {
        List<DatasetField> projection = randomProjection();
        int batchSize = between(1, 64);
        RecordWriter writer = new RecordWriter(repeatShare, maxDepth, false);
        for (long r = 0; r < records; r++) {
            writer.appendRecord(r);
        }
        String context = String.format(
            Locale.ROOT,
            "projection %s, policy %s, batch %d, file:%n%s",
            projection.stream().map(f -> f.name() + ":" + f.dataType().typeName()).toList(),
            policy,
            batchSize,
            writer.excerpt()
        );
        assertSameOutcome(writer.bytes(), projection, policy, batchSize, context);
    }

    private void assertSameOutcome(byte[] bytes, List<DatasetField> projection, ErrorPolicy policy, int batchSize, String context)
        throws IOException {
        Outcome expected = decode(bytes, projection, policy, batchSize, NdJsonUtils.JSON_FACTORY);
        Outcome actual = decode(bytes, projection, policy, batchSize, NdJsonUtils.DECODE_JSON_FACTORY);
        try {
            assertEquals("failure: " + context, expected.failure, actual.failure);
            assertEquals("warnings: " + context, expected.warnings, actual.warnings);
            assertEquals("header warnings: " + context, expected.headerWarnings, actual.headerWarnings);
            assertEquals("projection-dependent drop: " + context, expected.projectionDependentDrop, actual.projectionDependentDrop);
            assertEquals("page count: " + context, expected.pages.size(), actual.pages.size());
            for (int p = 0; p < expected.pages.size(); p++) {
                assertEquals("page " + p + ": " + context, expected.pages.get(p), actual.pages.get(p));
            }
        } finally {
            Releasables.close(Releasables.wrap(expected.pages), Releasables.wrap(actual.pages));
        }
    }

    private record Outcome(
        List<Page> pages,
        List<String> warnings,
        List<String> headerWarnings,
        String failure,
        boolean projectionDependentDrop
    ) {}

    private Outcome decode(byte[] bytes, List<DatasetField> projection, ErrorPolicy policy, int batchSize, JsonFactory factory)
        throws IOException {
        List<Page> pages = new ArrayList<>();
        List<String> warnings = new ArrayList<>();
        String failure = null;
        boolean projectionDependentDrop;
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(bytes),
                projection,
                null,
                batchSize,
                blockFactory,
                policy,
                "test://parity",
                factory,
                warnings::add
            )
        ) {
            try {
                Page page;
                while ((page = decoder.decodePage()) != null) {
                    pages.add(page);
                }
            } catch (RuntimeException e) {
                // Where in the line the cause points is not compared: Jackson's detector stops just past the repeated
                // name, the decoder's check one token later.
                String cause = e.getCause() instanceof JsonProcessingException json
                    ? json.getOriginalMessage()
                    : String.valueOf(e.getCause());
                failure = e.getClass().getName() + ": " + e.getMessage() + " <- " + cause;
            }
            projectionDependentDrop = decoder.projectionDependentDrop();
        }
        List<String> headerWarnings = threadContext.getResponseHeaders()
            .getOrDefault("Warning", List.of())
            .stream()
            .map(s -> HeaderWarning.extractWarningValueFromWarningHeader(s, false))
            .toList();
        threadContext.stashContext();
        return new Outcome(pages, warnings, headerWarnings, failure, projectionDependentDrop);
    }

    /** Anything from no columns at all, which leaves the root with nothing below it, to most of {@link #COLUMNS}. */
    private static List<DatasetField> randomProjection() {
        List<String> names = randomSubsetOf(between(0, 6), COLUMNS);
        List<DatasetField> projection = new ArrayList<>(names.size());
        for (String name : names) {
            projection.add(NdJsonSchemaInferrer.attribute(name, randomFrom(TYPES), true));
        }
        return projection;
    }

    /** Writes random records, some of them with one name repeated in one of their objects. */
    private static final class RecordWriter {
        /** A member every record opens with, holding the record's own number. No nested object has a member of this name. */
        static final String NUMBER = "rid";

        private final StringBuilder out = new StringBuilder();
        private final double repeatShare;
        private final int maxDepth;
        /** Whether scalars are whole numbers only, which every {@code long} column reads. */
        private final boolean longsOnly;
        /** Objects still to open in the current record before the one that gets a repeated name; negative for none. */
        private int repeatIn;
        private boolean repeated;
        /** Values the current record may still spend on objects and arrays, which is what keeps a record finite. */
        private int nestingBudget;

        RecordWriter(double repeatShare, int maxDepth, boolean longsOnly) {
            this.repeatShare = repeatShare;
            this.maxDepth = maxDepth;
            this.longsOnly = longsOnly;
        }

        byte[] bytes() {
            return out.toString().getBytes(StandardCharsets.UTF_8);
        }

        String excerpt() {
            return out.length() > 20_000 ? out.substring(0, 20_000) + "..." : out.toString();
        }

        /** Appends one record on its own line and says whether it repeats a name. */
        boolean appendRecord(long number) {
            // A record with fewer objects than this gets no repeat.
            repeatIn = randomDouble() < repeatShare ? between(0, 5) : -1;
            repeated = false;
            nestingBudget = between(10, 300);
            appendObject(maxDepth, number);
            out.append('\n');
            return repeated;
        }

        private void appendObject(int depthLeft, long number) {
            boolean repeatHere = repeatIn-- == 0;
            List<String> names = new ArrayList<>();
            if (number >= 0) {
                names.add(NUMBER);
            }
            if (rarely()) {
                // More distinct names than a node keeps slots for before it has seen a wide object, and (two more, for
                // the names a scope keeps in fields) than a skipped object's scope keeps a set for; both limits are 256.
                int count = between(NdJsonPageDecoder.IDENTITY_CACHE_MIN_CAP + 3, NdJsonPageDecoder.IDENTITY_CACHE_MIN_CAP * 3);
                int offset = between(0, 2000);
                for (int i = 0; i < count; i++) {
                    names.add("k" + (offset + i));
                }
            }
            names.addAll(randomSubsetOf(between(0, 6), NAMES));
            if (repeatHere && names.isEmpty() == false) {
                names.add(between(1, names.size()), randomFrom(names));
                repeated = true;
            }
            out.append('{');
            for (int i = 0; i < names.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }
                appendName(names.get(i));
                out.append(':');
                if (i == 0 && number >= 0) {
                    out.append(number);
                } else {
                    appendValue(depthLeft);
                }
            }
            out.append('}');
        }

        /** A name, now and then with its first character escaped, which is the same name spelled differently. */
        private void appendName(String name) {
            out.append('"');
            if (name.isEmpty() == false && rarely()) {
                out.append(String.format(Locale.ROOT, "\\u%04x", (int) name.charAt(0))).append(name, 1, name.length());
            } else {
                out.append(name);
            }
            out.append('"');
        }

        private void appendValue(int depthLeft) {
            boolean mayNest = depthLeft > 0 && nestingBudget-- > 0;
            int kind = between(longsOnly ? 4 : 0, mayNest ? 10 : 6);
            switch (kind) {
                case 0 -> out.append('"').append(randomAlphaOfLengthBetween(0, 8)).append('"');
                case 1 -> out.append("null");
                case 2 -> out.append(randomBoolean());
                case 3 -> out.append(randomIntBetween(-100, 100)).append(".5");
                case 4, 5, 6 -> out.append(randomLongBetween(-1000, 1000));
                case 7, 8 -> appendObject(depthLeft - 1, -1);
                case 9 -> {
                    out.append('[');
                    int elements = between(0, 4);
                    for (int i = 0; i < elements; i++) {
                        if (i > 0) {
                            out.append(',');
                        }
                        appendValue(depthLeft - 1);
                    }
                    out.append(']');
                }
                case 10 -> appendChain(depthLeft - 1);
                default -> throw new AssertionError("unexpected value kind [" + kind + "]");
            }
        }

        /** An object at the bottom of a run of arrays and one-member objects, far deeper than the values around it. */
        private void appendChain(int depthLeft) {
            int links = between(1, 40);
            StringBuilder closers = new StringBuilder();
            for (int i = 0; i < links; i++) {
                if (randomBoolean()) {
                    out.append('[');
                    closers.append(']');
                } else {
                    out.append("{\"c\":");
                    closers.append('}');
                }
            }
            appendObject(depthLeft, -1);
            out.append(closers.reverse());
        }
    }
}
