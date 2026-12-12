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
 * used to leave that to Jackson. This holds the two to the same answer: the same random records are decoded once
 * through each factory, under the same projection and error mode, and everything a caller can observe must agree.
 * Handing the decoder {@link NdJsonUtils#JSON_FACTORY} makes Jackson's detector the one that fires, which is the old
 * behaviour exactly.
 * <p>
 * The records go through one decoder per arm, so whatever the decoder carries from one record to the next is
 * exercised: names it has seen, the scopes it reuses for skipped values, names past the per-node cap.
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

    public void testDecoderRejectsExactlyWhatJacksonRejects() throws IOException {
        int rounds = scaledRandomIntBetween(40, 200);
        for (int round = 0; round < rounds; round++) {
            assertSameOutcome(between(20, 400), randomFrom(0.0, 0.05, 0.5), between(0, 3));
        }
    }

    /**
     * Enough records through one decoder that state it keeps for a long file is in play, with repeats rare enough
     * that the lenient modes keep nearly all of them.
     */
    public void testDecoderRejectsExactlyWhatJacksonRejectsOverALongFile() throws IOException {
        assertSameOutcome(between(15_000, 25_000), 0.001, 1);
    }

    /**
     * Shapes the random records reach too rarely to rely on: a repeat inside what is left of an array after one of
     * its values failed and the rest is being drained, directly and through a nested array.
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
            for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
                assertSameOutcome(bytes, projection, policy, 10, policy + " " + line);
            }
        }
    }

    private void assertSameOutcome(int records, double repeatShare, int maxDepth) throws IOException {
        List<DatasetField> projection = randomProjection();
        ErrorPolicy policy = rarely() ? ErrorPolicy.STRICT : randomFrom(ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE);
        int batchSize = between(1, 64);
        StringBuilder file = new StringBuilder();
        for (int r = 0; r < records; r++) {
            appendRecord(file, repeatShare, maxDepth);
            file.append('\n');
        }
        byte[] bytes = file.toString().getBytes(StandardCharsets.UTF_8);
        String context = String.format(
            Locale.ROOT,
            "projection %s, policy %s, batch %d, file:%n%s",
            projection.stream().map(f -> f.name() + ":" + f.dataType().typeName()).toList(),
            policy,
            batchSize,
            file.length() > 20_000 ? file.substring(0, 20_000) + "..." : file
        );

        assertSameOutcome(bytes, projection, policy, batchSize, context);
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

    private static void appendRecord(StringBuilder out, double repeatShare, int maxDepth) {
        // Which of the record's objects, counted as they open, gets a repeated name. A record with fewer objects
        // than that gets none.
        int[] repeatIn = { randomDouble() < repeatShare ? between(0, 5) : -1 };
        appendObject(out, maxDepth, repeatIn, rarely());
    }

    private static void appendObject(StringBuilder out, int depthLeft, int[] repeatIn, boolean wide) {
        boolean repeatHere = repeatIn[0]-- == 0;
        List<String> names = new ArrayList<>();
        if (wide) {
            // More distinct names than a node keeps slots for, so the tail is checked by the fallback.
            int count = between(NdJsonPageDecoder.IDENTITY_CACHE_MIN_CAP + 1, NdJsonPageDecoder.IDENTITY_CACHE_MIN_CAP * 3);
            int offset = between(0, 2000);
            for (int i = 0; i < count; i++) {
                names.add("k" + (offset + i));
            }
        }
        names.addAll(randomSubsetOf(between(0, 6), NAMES));
        if (repeatHere && names.isEmpty() == false) {
            names.add(between(1, names.size()), randomFrom(names));
        }
        out.append('{');
        for (int i = 0; i < names.size(); i++) {
            if (i > 0) {
                out.append(',');
            }
            appendName(out, names.get(i));
            out.append(':');
            appendValue(out, depthLeft, repeatIn);
        }
        out.append('}');
    }

    /** A name, now and then with its first character escaped, which is the same name spelled differently. */
    private static void appendName(StringBuilder out, String name) {
        out.append('"');
        if (name.isEmpty() == false && rarely()) {
            out.append(String.format(Locale.ROOT, "\\u%04x", (int) name.charAt(0))).append(name, 1, name.length());
        } else {
            out.append(name);
        }
        out.append('"');
    }

    private static void appendValue(StringBuilder out, int depthLeft, int[] repeatIn) {
        int kind = between(0, depthLeft > 0 ? 9 : 6);
        switch (kind) {
            case 0, 1, 2 -> out.append(randomLongBetween(-1000, 1000));
            case 3 -> out.append('"').append(randomAlphaOfLengthBetween(0, 8)).append('"');
            case 4 -> out.append("null");
            case 5 -> out.append(randomBoolean());
            case 6 -> out.append(randomIntBetween(-100, 100)).append(".5");
            case 7, 8 -> appendObject(out, depthLeft - 1, repeatIn, false);
            case 9 -> {
                out.append('[');
                int elements = between(0, 4);
                for (int i = 0; i < elements; i++) {
                    if (i > 0) {
                        out.append(',');
                    }
                    appendValue(out, depthLeft - 1, repeatIn);
                }
                out.append(']');
            }
            default -> throw new AssertionError("unexpected value kind [" + kind + "]");
        }
    }
}
