/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.ndjson;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.SerializableString;
import com.fasterxml.jackson.core.io.IOContext;
import com.fasterxml.jackson.core.util.JsonParserDelegate;

import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * {@link NdJsonPageDecoder} guesses each field name from the one that followed the previous name last time. These
 * tests hold the guessing to two things: it never changes what is decoded, whatever order a file spells its names
 * in, and it stops when it keeps missing and starts again later.
 */
public class NdJsonPageDecoderNamePredictionTests extends ESTestCase {

    private static final int NAMES = 24;

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * Every value is derived from its record and its name, so the expected cell is known without decoding anything.
     * The file changes how it orders its names every few dozen records: a fixed order, the reverse, another fixed
     * order, with now and then a member left out or a few records shuffled afresh. That is few enough misses for the
     * decoder to keep guessing, which the count of guesses confirms, so a guess that bound a value to the wrong
     * column, or dropped one, shows up as a wrong cell.
     * <p>
     * The records also carry what guessing has to survive: a name spelled with an escape, names no column asks for
     * and more of them than a node keeps slots for, an array of objects whose members are guessed once per element,
     * and lines that do not parse, after which the decoder carries on with what it had learned.
     */
    public void testEveryValueReachesItsOwnColumnWhateverTheKeyOrder() throws IOException {
        int records = between(20_000, 30_000);
        List<Integer> order = new ArrayList<>(NAMES);
        for (int n = 0; n < NAMES; n++) {
            order.add(n);
        }
        boolean[][] present = new boolean[records][NAMES];
        int[] elements = new int[records];
        StringBuilder file = new StringBuilder();
        long names = 0;
        int blockLeft = 0;
        int shuffleLeft = 0;
        boolean optional = false;
        for (int r = 0; r < records; r++) {
            if (blockLeft-- == 0) {
                blockLeft = between(30, 80);
                optional = randomInt(3) == 0;
                switch (between(0, 2)) {
                    case 0 -> Collections.sort(order);
                    case 1 -> {
                        Collections.sort(order);
                        Collections.reverse(order);
                    }
                    case 2 -> Collections.shuffle(order, random());
                    default -> throw new AssertionError("unexpected order");
                }
                shuffleLeft = randomInt(29) == 0 ? between(1, 2) : 0;
            }
            if (shuffleLeft > 0) {
                shuffleLeft--;
                Collections.shuffle(order, random());
            }
            if (randomInt(199) == 0) {
                file.append("{\"").append(name(0)).append("\":1,\"").append(name(1)).append("\":tru}\n");
            }
            file.append("{\"nested\":{\"p\":").append(value(r, NAMES)).append(",\"q\":0}");
            for (int n : order) {
                if (optional && randomInt(39) == 0) {
                    continue;
                }
                present[r][n] = true;
                String name = name(n);
                if (randomInt(49) == 0) {
                    name = "\\u006b" + name.substring(1);
                }
                file.append(",\"").append(name).append("\":").append(value(r, n));
                names++;
                if (randomInt(199) == 0) {
                    // A name no other record has: past the first few hundred of these the node has no slot for it.
                    file.append(",\"u").append(r).append('_').append(n).append("\":{\"z\":1}");
                }
            }
            elements[r] = between(0, 3);
            file.append(",\"items\":[");
            for (int e = 0; e < elements[r]; e++) {
                file.append(e == 0 ? "" : ",").append("{\"a\":").append(value(r, e)).append(",\"b\":0,\"c\":1}");
            }
            file.append("]}\n");
        }

        List<Integer> projected = randomSubsetOf(between(1, 8), order);
        List<DatasetField> attributes = new ArrayList<>();
        for (int n : projected) {
            attributes.add(NdJsonSchemaInferrer.attribute(name(n), DataType.LONG, true));
        }
        attributes.add(NdJsonSchemaInferrer.attribute("nested.p", DataType.LONG, true));
        attributes.add(NdJsonSchemaInferrer.attribute("items.a", DataType.LONG, true));

        long[] guesses = new long[2];
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(file.toString().getBytes(StandardCharsets.UTF_8)),
                attributes,
                null,
                between(100, 2000),
                blockFactory,
                ErrorPolicy.PERMISSIVE,
                "test://prediction",
                guessCountingFactory(guesses)
            )
        ) {
            int r = 0;
            Page page;
            while ((page = decoder.decodePage()) != null) {
                try {
                    for (int p = 0; p < page.getPositionCount(); p++, r++) {
                        for (int c = 0; c < projected.size(); c++) {
                            LongBlock block = page.getBlock(c);
                            int n = projected.get(c);
                            String cell = "record " + r + ", column " + name(n);
                            if (present[r][n]) {
                                assertFalse(cell, block.isNull(p));
                                assertEquals(cell, 1, block.getValueCount(p));
                                assertEquals(cell, value(r, n), block.getLong(block.getFirstValueIndex(p)));
                            } else {
                                assertTrue(cell, block.isNull(p));
                            }
                        }
                        LongBlock nested = page.getBlock(projected.size());
                        assertEquals("record " + r + ", column nested.p", value(r, NAMES), nested.getLong(nested.getFirstValueIndex(p)));
                        LongBlock items = page.getBlock(projected.size() + 1);
                        String cell = "record " + r + ", column items.a";
                        assertEquals(cell, elements[r], items.getValueCount(p));
                        for (int e = 0; e < elements[r]; e++) {
                            assertEquals(cell, value(r, e), items.getLong(items.getFirstValueIndex(p) + e));
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertEquals(records, r);
        }
        threadContext.stashContext();
        // A pause would leave thousands of records unguessed and the count well short of one guess a name.
        assertThat("names were read by guessing throughout", guesses[0], greaterThan(names));
    }

    /**
     * Counts the guesses the decoder makes. A file that keeps one key order is read almost entirely by guessing. Once
     * it starts shuffling its keys, guessing costs more than it saves, so the decoder gives it up within two windows
     * and makes no guess at all for {@link NdJsonPageDecoder#PREDICTION_PAUSE_OBJECTS} objects, to within the two
     * pages the test can tell apart. By then the file has settled back into one order, and the decoder is guessing
     * again.
     */
    public void testGuessingPausesOnShuffledKeysAndResumes() throws IOException {
        int keys = 8;
        int batch = 64;
        int pause = NdJsonPageDecoder.PREDICTION_PAUSE_OBJECTS;
        // Two windows of guesses is the most a node spends finding out: the window in progress when the order
        // changes may not gather enough misses to decide, the next one must.
        int recordsToDecide = roundUp(2 * NdJsonPageDecoder.PREDICTION_WINDOW / keys + batch, batch);
        int steady = roundUp(recordsToDecide, batch);
        int shuffled = recordsToDecide + roundUp(NdJsonPageDecoder.PREDICTION_PAUSE_OBJECTS / 2, batch);
        int settled = roundUp(NdJsonPageDecoder.PREDICTION_PAUSE_OBJECTS + recordsToDecide, batch) + 16 * batch;
        List<Integer> order = new ArrayList<>(keys);
        for (int n = 0; n < keys; n++) {
            order.add(n);
        }
        StringBuilder file = new StringBuilder();
        for (int r = 0; r < steady + shuffled + settled; r++) {
            if (r >= steady && r < steady + shuffled) {
                Collections.shuffle(order, random());
            } else {
                Collections.sort(order);
            }
            String separator = "{";
            for (int n : order) {
                file.append(separator).append('"').append(name(n)).append("\":").append(value(r, n));
                separator = ",";
            }
            file.append("}\n");
        }

        long[] guesses = new long[2];
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(file.toString().getBytes(StandardCharsets.UTF_8)),
                List.of(NdJsonSchemaInferrer.attribute(name(3), DataType.LONG, true)),
                null,
                batch,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://prediction",
                guessCountingFactory(guesses)
            )
        ) {
            int r = 0;
            int pausedFrom = -1;
            int resumedAt = -1;
            long missesSinceResuming = 0;
            while (true) {
                long before = guesses[0];
                long missesBefore = guesses[1];
                Page page = decoder.decodePage();
                if (page == null) {
                    break;
                }
                int first = r;
                try {
                    LongBlock block = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++, r++) {
                        assertEquals("record " + r, value(r, 3), block.getLong(block.getFirstValueIndex(p)));
                    }
                } finally {
                    page.releaseBlocks();
                }
                long inPage = guesses[0] - before;
                String where = "records [" + first + ", " + r + ")";
                if (first >= steady && pausedFrom < 0 && inPage == 0) {
                    pausedFrom = first;
                } else if (pausedFrom >= 0 && resumedAt < 0 && inPage > 0) {
                    resumedAt = first;
                }
                if (resumedAt >= 0) {
                    missesSinceResuming += guesses[1] - missesBefore;
                }
                if (first >= batch && r <= steady) {
                    assertThat("a steady key order is read by guessing: " + where, inPage, greaterThan((long) keys * batch - 1));
                } else if (first >= steady + recordsToDecide && r <= steady + shuffled) {
                    assertEquals("no guesses while paused: " + where, 0L, inPage);
                } else if (first >= steady + shuffled + settled - 8 * batch) {
                    // One guess a name and none at the closing brace: the shuffle left no guess behind that a
                    // record in the settled order has to pay for.
                    assertEquals("guessing has resumed, one guess a name: " + where, (long) keys * batch, inPage);
                }
            }
            assertEquals(steady + shuffled + settled, r);
            // The pause was decided somewhere in the page before the first one without a guess, and the first
            // guess after it falls somewhere in the page that resumes, so the two page starts are the pause apart
            // to within two pages.
            assertThat("the pause is not shorter than its length", resumedAt, greaterThan(pausedFrom + pause - 2 * batch));
            assertThat("the pause is not longer than its length", resumedAt, lessThanOrEqualTo(pausedFrom + pause));
            // The order is learned again from the first record read after the pause, so only that record can miss.
            assertThat("misses after the pause", missesSinceResuming, lessThanOrEqualTo((long) keys));
        }
    }

    /**
     * A node keeps a slot for a bounded number of names, and a name past that bound has no slot to remember what
     * followed it. An object holding such a name is guessed up to that name and no further: the first name is
     * guessed and found, the second is guessed and turns out to be the name without a slot, and the names after it
     * are read without a guess.
     */
    public void testNoGuessAfterANameWithoutASlot() throws IOException {
        int slots = NdJsonPageDecoder.IDENTITY_CACHE_MIN_CAP;
        int records = 200;
        StringBuilder file = new StringBuilder();
        String separator = "{";
        for (int n = 0; n < slots; n++) {
            file.append(separator).append('"').append(name(n)).append("\":").append(value(0, n));
            separator = ",";
        }
        file.append("}\n");
        for (int r = 1; r < records; r++) {
            file.append("{\"").append(name(0)).append("\":").append(value(r, 0));
            file.append(",\"unslotted\":").append(r);
            for (int n = 1; n <= 3; n++) {
                file.append(",\"").append(name(n)).append("\":").append(value(r, n));
            }
            file.append("}\n");
        }

        long[] guesses = new long[2];
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(file.toString().getBytes(StandardCharsets.UTF_8)),
                List.of(NdJsonSchemaInferrer.attribute(name(3), DataType.LONG, true)),
                null,
                64,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://prediction",
                guessCountingFactory(guesses)
            )
        ) {
            int r = 0;
            Page page;
            while ((page = decoder.decodePage()) != null) {
                try {
                    LongBlock block = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++, r++) {
                        assertEquals("record " + r, value(r, 3), block.getLong(block.getFirstValueIndex(p)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertEquals(records, r);
        }
        assertEquals("two guesses a record after the first", 2L * (records - 1), guesses[0]);
        assertEquals("one of them finds the name without a slot", records - 1, guesses[1]);
    }

    /**
     * Names that are awkward to compare as bytes: one that needs escaping when quoted, one outside ASCII, and one
     * Jackson reads out of bytes that encode no Unicode code point and then cannot encode again. The first two are
     * guessed and found like any other name. The last is never offered as a guess, where offering it would fail the
     * read of every later record.
     */
    public void testNamesThatAreAwkwardToCompareAsBytes() throws IOException {
        int records = 50;
        ByteArrayOutputStream file = new ByteArrayOutputStream();
        byte[] notACodePoint = { (byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80 };
        for (int r = 0; r < records; r++) {
            String head = "{\"a\\\"b\":" + value(r, 1) + ",\"caf\u00e9\":" + value(r, 2) + ",\"" + name(3) + "\":" + value(r, 3) + ",\"";
            file.writeBytes(head.getBytes(StandardCharsets.UTF_8));
            file.writeBytes(notACodePoint);
            file.writeBytes(("\":" + r + "}\n").getBytes(StandardCharsets.UTF_8));
        }

        long[] guesses = new long[2];
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(file.toByteArray()),
                List.of(
                    NdJsonSchemaInferrer.attribute("a\"b", DataType.LONG, true),
                    NdJsonSchemaInferrer.attribute("caf\u00e9", DataType.LONG, true),
                    NdJsonSchemaInferrer.attribute(name(3), DataType.LONG, true)
                ),
                null,
                64,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://prediction",
                guessCountingFactory(guesses)
            )
        ) {
            Page page = decoder.decodePage();
            try {
                assertEquals(records, page.getPositionCount());
                for (int c = 0; c < 3; c++) {
                    LongBlock block = page.getBlock(c);
                    for (int r = 0; r < records; r++) {
                        assertEquals("record " + r + ", column " + c, value(r, c + 1), block.getLong(block.getFirstValueIndex(r)));
                    }
                }
            } finally {
                page.releaseBlocks();
            }
            assertNull(decoder.decodePage());
        }
        assertEquals("three guesses a record after the first", 3L * (records - 1), guesses[0]);
        assertEquals("all of them found", 0L, guesses[1]);
    }

    private static int roundUp(int value, int multiple) {
        return (value + multiple - 1) / multiple * multiple;
    }

    private static String name(int n) {
        return "k" + n;
    }

    private static long value(int record, int n) {
        return (long) record * 100 + n;
    }

    /**
     * A factory whose parsers count every guessed-name read in {@code guesses[0]}, and in {@code guesses[1]} the ones
     * that found another name there, and otherwise behave as Jackson's own.
     */
    private static JsonFactory guessCountingFactory(long[] guesses) {
        return new JsonFactory() {
            @Override
            protected JsonParser _createParser(byte[] data, int offset, int len, IOContext ctxt) throws IOException {
                return counting(super._createParser(data, offset, len, ctxt), guesses);
            }

            @Override
            protected JsonParser _createParser(InputStream in, IOContext ctxt) throws IOException {
                return counting(super._createParser(in, ctxt), guesses);
            }
        };
    }

    private static JsonParser counting(JsonParser base, long[] guesses) {
        return new JsonParserDelegate(base) {
            @Override
            public boolean nextFieldName(SerializableString expected) throws IOException {
                guesses[0]++;
                boolean hit = delegate.nextFieldName(expected);
                if (hit == false && delegate.currentToken() == JsonToken.FIELD_NAME) {
                    guesses[1]++;
                }
                return hit;
            }

            /** Forwarded, because the inherited one is built on {@code nextToken()} rather than on the wrapped parser's own. */
            @Override
            public String nextFieldName() throws IOException {
                return delegate.nextFieldName();
            }
        };
    }
}
