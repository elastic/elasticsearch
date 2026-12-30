/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.xcontent;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.compress.CompressorFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class BoundedXContentCopyTests extends ESTestCase {

    /** The empty fragment that ends every iterator, so that it can be composed with an eager flatMap, see {@link BoundedXContentCopy}. */
    private static final int END = 1;

    private static void randomValue(XContentBuilder b, int depth) throws IOException {
        switch (depth >= 4 ? randomIntBetween(0, 4) : randomIntBetween(0, 6)) {
            case 0 -> b.value(randomAlphaOfLengthBetween(0, 12));
            case 1 -> b.value(randomLong());
            case 2 -> b.value(randomDouble());
            case 3 -> b.value(randomBoolean());
            case 4 -> b.nullValue();
            case 5 -> {
                b.startObject();
                for (int i = 0, n = randomIntBetween(0, 4); i < n; i++) {
                    b.field("f" + i);
                    randomValue(b, depth + 1);
                }
                b.endObject();
            }
            case 6 -> {
                b.startArray();
                for (int i = 0, n = randomIntBetween(0, 4); i < n; i++) {
                    randomValue(b, depth + 1);
                }
                b.endArray();
            }
            default -> throw new AssertionError();
        }
    }

    private static BytesReference randomDocument(XContentType type) throws IOException {
        try (XContentBuilder b = XContentBuilder.builder(type.xContent())) {
            b.startObject();
            for (int i = 0, n = randomIntBetween(1, 6); i < n; i++) {
                b.field("a" + i);
                randomValue(b, 0);
            }
            b.endObject();
            return BytesReference.bytes(b);
        }
    }

    private static XContentParser parserOn(BytesReference source, XContentType type) throws IOException {
        XContentParser parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, source, type);
        parser.nextToken();
        return parser;
    }

    private static int countEvents(BytesReference source, XContentType type) throws IOException {
        try (XContentParser parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, source, type)) {
            int events = 0;
            while (parser.nextToken() != null) {
                events++;
            }
            return events;
        }
    }

    private static BytesReference copyWhole(BytesReference source, XContentType from, XContentType to, boolean pretty, Set<String> includes)
        throws IOException {
        try (XContentParser parser = parserOn(source, from); XContentBuilder b = builder(to, pretty, includes)) {
            b.copyCurrentStructure(parser);
            return BytesReference.bytes(b);
        }
    }

    private static BytesReference copyInFragments(
        BytesReference source,
        XContentType from,
        XContentType to,
        boolean pretty,
        Set<String> includes,
        int maxEvents,
        int[] fragmentCount
    ) throws IOException {
        XContentParser parser = parserOn(source, from);
        try (XContentBuilder b = builder(to, pretty, includes)) {
            Iterator<ToXContent> fragments = BoundedXContentCopy.copyValue(parser, maxEvents);
            while (fragments.hasNext()) {
                fragments.next().toXContent(b, ToXContent.EMPTY_PARAMS);
                fragmentCount[0]++;
            }
            assertThat("the parser is closed once the value is copied", parser.isClosed(), is(true));
            return BytesReference.bytes(b);
        }
    }

    private static BytesReference copySerialized(
        BytesReference source,
        XContentType to,
        boolean pretty,
        Set<String> includes,
        int maxEvents,
        boolean allowRaw,
        int[] fragmentCount
    ) throws IOException {
        try (XContentBuilder b = builder(to, pretty, includes)) {
            Iterator<ToXContent> fragments = BoundedXContentCopy.copySerialized(source, maxEvents, allowRaw);
            while (fragments.hasNext()) {
                fragments.next().toXContent(b, ToXContent.EMPTY_PARAMS);
                fragmentCount[0]++;
            }
            return BytesReference.bytes(b);
        }
    }

    private static XContentBuilder builder(XContentType type, boolean pretty, Set<String> includes) throws IOException {
        XContentBuilder b = includes == null ? XContentBuilder.builder(type.xContent()) : XContentBuilder.builder(type, includes, Set.of());
        return pretty ? b.prettyPrint() : b;
    }

    /** The fragments write exactly what one copy of the whole structure writes, for every format and every fragment size. */
    public void testSameBytesAsCopyingTheWholeStructure() throws IOException {
        for (int run = 0; run < 50; run++) {
            XContentType from = randomFrom(XContentType.values());
            XContentType to = randomFrom(XContentType.values());
            boolean pretty = randomBoolean();
            BytesReference source = randomDocument(from);
            int[] count = new int[1];
            BytesReference whole = copyWhole(source, from, to, pretty, null);
            BytesReference parts = copyInFragments(source, from, to, pretty, null, randomIntBetween(1, 40), count);
            assertThat("from " + from + " to " + to + " pretty " + pretty, parts, equalTo(whole));
        }
    }

    /** A filter sees the same events whether they come in one call or in many. */
    public void testSameBytesWithAFilter() throws IOException {
        Set<String> includes = Set.of("a0", "a1.*", "a2.f0");
        for (int run = 0; run < 50; run++) {
            XContentType type = randomFrom(XContentType.values());
            boolean pretty = randomBoolean();
            BytesReference source = randomDocument(type);
            BytesReference whole = copyWhole(source, type, type, pretty, includes);
            BytesReference parts = copyInFragments(source, type, type, pretty, includes, randomIntBetween(1, 40), new int[1]);
            assertThat(type.toString(), parts, equalTo(whole));
        }
    }

    /** Every fragment but the last copies the full number of events, so no fragment copies more than the bound. */
    public void testFragmentsAreBounded() throws IOException {
        for (int run = 0; run < 30; run++) {
            XContentType type = randomFrom(XContentType.values());
            BytesReference source = randomDocument(type);
            int events = countEvents(source, type);
            int maxEvents = randomIntBetween(1, 30);
            int[] count = new int[1];
            copyInFragments(source, type, type, false, null, maxEvents, count);
            assertThat("events " + events + " bound " + maxEvents, count[0], equalTo((events + maxEvents - 1) / maxEvents + END));
        }
    }

    public void testScalarAndEmptyValues() throws IOException {
        for (XContentType type : XContentType.values()) {
            for (String json : new String[] { "{}", "[]", "[[]]", "{\"a\":{}}", "{\"a\":[]}" }) {
                BytesReference source;
                try (XContentParser p = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
                    p.nextToken();
                    try (XContentBuilder b = XContentBuilder.builder(type.xContent())) {
                        b.copyCurrentStructure(p);
                        source = BytesReference.bytes(b);
                    }
                }
                int[] count = new int[1];
                assertThat(
                    type + " " + json,
                    copyInFragments(source, type, type, false, null, 1, count),
                    equalTo(copyWhole(source, type, type, false, null))
                );
            }
        }
    }

    public void testAtLeastOneEventPerFragment() throws IOException {
        BytesReference source = randomDocument(XContentType.JSON);
        try (XContentParser parser = parserOn(source, XContentType.JSON)) {
            expectThrows(IllegalArgumentException.class, () -> BoundedXContentCopy.copyValue(parser, 0));
        }
    }

    public void testAParserWithoutATokenIsRejected() throws IOException {
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, "{\"a\":1}")) {
            expectThrows(IllegalArgumentException.class, () -> BoundedXContentCopy.copyValue(parser, 3));
        }
    }

    public void testRunningOutOfInputBeforeTheValueEndsIsAnError() throws IOException {
        // A value that is cut off, which a stored source can be, must fail and not loop or end quietly.
        // The parser reports the truncation itself; BoundedXContentCopy's own EOFException is only a backstop.
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, "{\"a\":[1,2")) {
            parser.nextToken();
            Iterator<ToXContent> fragments = BoundedXContentCopy.copyValue(parser, 100);
            // Not closed on purpose: the builder is left inside the array, and closing it would assert on that.
            XContentBuilder b = XContentBuilder.builder(XContentType.JSON.xContent());
            expectThrows(XContentParseException.class, () -> fragments.next().toXContent(b, ToXContent.EMPTY_PARAMS));
        }
    }

    /** Compact JSON into compact JSON is copied as it is, in one piece, whatever its size: there is nothing to bound. */
    public void testSerializedBytesAreCopiedRawWhenTheBuilderCanCopyThemAsTheyAre() throws IOException {
        // Whitespace that a copy token by token would drop shows that the bytes were not parsed.
        BytesReference source = new BytesArray("{ \"a\" :  [ 1,  2 ] }");
        int[] fragments = new int[1];
        BytesReference copied = copySerialized(source, XContentType.JSON, false, null, 1, true, fragments);
        assertThat(copied.utf8ToString(), equalTo("{ \"a\" :  [ 1,  2 ] }"));
        assertThat(fragments[0], equalTo(1 + END));
    }

    /** A caller that needs normalised output can ask for the value to be written again even when it could be copied as it is. */
    public void testSerializedBytesAreWrittenAgainWhenRawIsNotAllowed() throws IOException {
        BytesReference source = new BytesArray("{ \"a\" :  [ 1,  2 ] }");
        int[] fragments = new int[1];
        BytesReference copied = copySerialized(source, XContentType.JSON, false, null, 100, false, fragments);
        assertThat(copied.utf8ToString(), equalTo("{\"a\":[1,2]}"));
    }

    /** Otherwise the same bytes as copying the whole structure, in fragments of at most the bound, for every format and filter. */
    public void testSerializedValueIsWrittenInBoundedSteps() throws IOException {
        for (int iter = 0; iter < 50; iter++) {
            XContentType from = randomFrom(XContentType.values());
            XContentType to = randomFrom(XContentType.values());
            boolean pretty = randomBoolean();
            Set<String> includes = randomBoolean() ? null : Set.of("a0", "a1.*");
            int maxEvents = randomIntBetween(1, 40);
            BytesReference source = randomDocument(from);
            int[] fragments = new int[1];
            BytesReference copied = copySerialized(source, to, pretty, includes, maxEvents, true, fragments);
            // The vendor flavour of JSON is written by the same generator, so JSON in either flavour can be copied as it is.
            if (from.canonical() == XContentType.JSON && to.canonical() == XContentType.JSON && pretty == false && includes == null) {
                assertThat(copied, equalTo(source));
                assertThat(fragments[0], equalTo(1 + END));
            } else {
                assertThat(copied, equalTo(copyWhole(source, from, to, pretty, includes)));
                assertThat(
                    "from [" + from + "] to [" + to + "] pretty [" + pretty + "] includes [" + includes + "] maxEvents [" + maxEvents + "]",
                    fragments[0],
                    equalTo((countEvents(source, from) + maxEvents - 1) / maxEvents + END)
                );
            }
        }
    }

    private static String copySource(BytesReference source, XContentType to, int maxEvents) throws IOException {
        try (XContentBuilder b = builder(to, false, null)) {
            b.startObject().field("value");
            Iterator<ToXContent> fragments = BoundedXContentCopy.copySource(source, maxEvents);
            while (fragments.hasNext()) {
                fragments.next().toXContent(b, ToXContent.EMPTY_PARAMS);
            }
            b.endObject();
            return BytesReference.bytes(b).utf8ToString();
        }
    }

    /** A {@code _source} that is YAML stored without its leading {@code ---} is read, as it is on the single fragment path. */
    public void testSourceStoredAsYamlWithoutAMarkerIsCopied() throws IOException {
        BytesReference source = new BytesArray("id: \"1\"\nextra:\n  a: x\n  b: [1, 2]\n");
        assertThat(copySource(source, XContentType.JSON, 1), equalTo("{\"value\":{\"id\":\"1\",\"extra\":{\"a\":\"x\",\"b\":[1,2]}}}"));
    }

    /** JSON that starts with a comment is read, and written again, so the comment does not reach the response. */
    public void testSourceStoredAsJsonWithALeadingCommentIsWrittenAgain() throws IOException {
        BytesReference source = new BytesArray("/* note */ {\"id\":\"1\",\"a\":{\"b\":2}}");
        assertThat(copySource(source, XContentType.JSON, 2), equalTo("{\"value\":{\"id\":\"1\",\"a\":{\"b\":2}}}"));
    }

    /** Bytes that are no xcontent are a {@code null}, not an exception, because the response has started when they are written. */
    public void testSourceThatIsNoXContentIsNull() throws IOException {
        BytesReference source = new BytesArray("this is not xcontent {");
        assertThat(copySource(source, XContentType.JSON, 10), equalTo("{\"value\":null}"));
    }

    /** A part that {@code filter_path} drops is neither read nor written, so a value in it that cannot be read is not an error. */
    public void testAFilteredOutValueIsNeverRead() throws IOException {
        BytesReference notAValue = new BytesArray("this is not xcontent {");
        int[] fragments = new int[1];
        try (XContentBuilder b = XContentBuilder.builder(XContentType.JSON, Set.of("keep"), Set.of())) {
            b.startObject();
            // The state is only visible inside a container that the filter excludes, which is where an ES|QL value always is.
            b.startArray("drop");
            Iterator<ToXContent> all = BoundedXContentCopy.copySerialized(notAValue, 10, true);
            while (all.hasNext()) {
                all.next().toXContent(b, ToXContent.EMPTY_PARAMS);
                fragments[0]++;
            }
            b.endArray();
            b.field("keep", 1);
            b.endObject();
            assertThat(BytesReference.bytes(b).utf8ToString(), equalTo("{\"keep\":1}"));
        }
        assertThat(fragments[0], equalTo(1 + END));
    }

    /** A stored source can be compressed, which hides its type, so it takes the general path and is still read in steps. */
    public void testACompressedSourceIsReadInSteps() throws IOException {
        BytesReference plain = randomDocument(XContentType.JSON);
        BytesReference compressed = CompressorFactory.COMPRESSOR.compress(plain);
        int maxEvents = randomIntBetween(1, 10);
        int[] fragments = new int[1];
        BytesReference copied = copySerialized(compressed, XContentType.JSON, false, null, maxEvents, true, fragments);
        assertThat(copied, equalTo(copyWhole(plain, XContentType.JSON, XContentType.JSON, false, null)));
        assertThat(fragments[0], equalTo((countEvents(plain, XContentType.JSON) + maxEvents - 1) / maxEvents + END));
    }

    /**
     * {@code Iterators#flatMap} asks {@code hasNext()} of the iterator it has just taken a fragment from, before that fragment is
     * written. A fragment only learns that it was the last one while it is written, so without the empty fragment at the end the
     * helper asks a finished value for another fragment.
     */
    public void testComposesWithAnEagerFlatMap() throws IOException {
        List<BytesReference> sources = List.of(
            randomDocument(XContentType.JSON),
            randomDocument(XContentType.JSON),
            randomDocument(XContentType.JSON)
        );
        for (boolean steps : new boolean[] { true, false }) {
            int maxEvents = randomIntBetween(1, 20);
            BytesReference expected;
            try (XContentBuilder b = XContentBuilder.builder(XContentType.JSON.xContent()).prettyPrint()) {
                b.startArray();
                for (BytesReference source : sources) {
                    try (XContentParser parser = parserOn(source, XContentType.JSON)) {
                        b.copyCurrentStructure(parser);
                    }
                }
                b.endArray();
                expected = BytesReference.bytes(b);
            }
            try (XContentBuilder b = XContentBuilder.builder(XContentType.JSON.xContent()).prettyPrint()) {
                b.startArray();
                Iterator<ToXContent> all = Iterators.flatMap(sources.iterator(), source -> {
                    try {
                        return steps
                            ? BoundedXContentCopy.copyValue(parserOn(source, XContentType.JSON), maxEvents)
                            : BoundedXContentCopy.copySerialized(source, maxEvents, true);
                    } catch (IOException e) {
                        throw new AssertionError(e);
                    }
                });
                while (all.hasNext()) {
                    all.next().toXContent(b, ToXContent.EMPTY_PARAMS);
                }
                b.endArray();
                assertThat(BytesReference.bytes(b), equalTo(expected));
            }
        }
    }

    /**
     * The bytes are fetched once, when the first fragment is written, and not at all for a value that a filter drops. A fetch can copy
     * the value (when it spans the pages of a block), and one made early is made for a value that may be dropped, and ahead of the
     * values before it.
     */
    public void testTheBytesAreFetchedWhenTheFirstFragmentIsWrittenAndOnlyIfTheValueIsWritten() throws IOException {
        BytesReference document = randomDocument(XContentType.JSON);
        AtomicInteger fetches = new AtomicInteger();
        Iterator<ToXContent> all = BoundedXContentCopy.copySerialized(() -> {
            fetches.incrementAndGet();
            return document;
        }, randomIntBetween(1, 10), false);
        assertThat(all.hasNext(), is(true));
        ToXContent first = all.next();
        assertThat("neither the iterator nor taking its first fragment fetches", fetches.get(), equalTo(0));
        try (XContentBuilder b = builder(XContentType.JSON, false, null)) {
            first.toXContent(b, ToXContent.EMPTY_PARAMS);
            assertThat(fetches.get(), equalTo(1));
            while (all.hasNext()) {
                all.next().toXContent(b, ToXContent.EMPTY_PARAMS);
            }
            assertThat("later fragments do not fetch again", fetches.get(), equalTo(1));
            assertThat(BytesReference.bytes(b), equalTo(copyWhole(document, XContentType.JSON, XContentType.JSON, false, null)));
        }

        AtomicInteger dropped = new AtomicInteger();
        try (XContentBuilder b = XContentBuilder.builder(XContentType.JSON, Set.of("keep"), Set.of())) {
            b.startObject().startArray("drop");
            Iterator<ToXContent> none = BoundedXContentCopy.copySource(() -> {
                dropped.incrementAndGet();
                return document;
            }, 10);
            while (none.hasNext()) {
                none.next().toXContent(b, ToXContent.EMPTY_PARAMS);
            }
            b.endArray().field("keep", 1).endObject();
            assertThat(BytesReference.bytes(b).utf8ToString(), equalTo("{\"keep\":1}"));
        }
        assertThat("a value that the filter drops is not fetched", dropped.get(), equalTo(0));
    }

    /**
     * The structural copy that fragments replace writes a {@code BigDecimal} that SMILE and CBOR can hold, and
     * {@code copyCurrentEvent} alone asserts and writes nothing for it, which leaves a field name without a value.
     */
    public void testABigDecimalIsWrittenAsTheStructuralCopyWritesIt() throws IOException {
        for (XContentType type : List.of(XContentType.SMILE, XContentType.CBOR)) {
            BytesReference source;
            try (XContentBuilder b = XContentBuilder.builder(type.xContent())) {
                b.startObject().field("small", 1).field("exact", new BigDecimal("12345678901234567890.123456789")).field("after", "x");
                source = BytesReference.bytes(b.endObject());
            }
            BytesReference expected = copyWhole(source, type, XContentType.JSON, false, null);
            assertThat(expected.utf8ToString(), containsString("\"after\":\"x\""));
            BytesReference actual = copySerialized(source, XContentType.JSON, false, null, randomIntBetween(1, 5), false, new int[1]);
            assertThat(type.toString(), actual, equalTo(expected));
        }
    }

    /**
     * Compressed values are read without the pooled per-thread {@code Inflater}, because the parser of a value stays open while other
     * values are written on the same thread. That the pool is left alone cannot be seen from here, so this checks what can: two
     * compressed values written in turns, one fragment of each at a time, are each written correctly.
     */
    public void testTwoCompressedValuesCanBeWrittenInTurns() throws IOException {
        BytesReference firstDocument = randomDocument(XContentType.JSON);
        BytesReference secondDocument = randomDocument(XContentType.JSON);
        int maxEvents = randomIntBetween(1, 5);
        Iterator<ToXContent> first = randomBoolean()
            ? BoundedXContentCopy.copySource(CompressorFactory.COMPRESSOR.compress(firstDocument), maxEvents)
            : BoundedXContentCopy.copySerialized(CompressorFactory.COMPRESSOR.compress(firstDocument), maxEvents, false);
        Iterator<ToXContent> second = BoundedXContentCopy.copySerialized(
            CompressorFactory.COMPRESSOR.compress(secondDocument),
            maxEvents,
            false
        );
        try (XContentBuilder b1 = builder(XContentType.JSON, false, null); XContentBuilder b2 = builder(XContentType.JSON, false, null)) {
            while (first.hasNext() || second.hasNext()) {
                if (first.hasNext()) {
                    first.next().toXContent(b1, ToXContent.EMPTY_PARAMS);
                }
                if (second.hasNext()) {
                    second.next().toXContent(b2, ToXContent.EMPTY_PARAMS);
                }
            }
            assertThat(BytesReference.bytes(b1), equalTo(copyWhole(firstDocument, XContentType.JSON, XContentType.JSON, false, null)));
            assertThat(BytesReference.bytes(b2), equalTo(copyWhole(secondDocument, XContentType.JSON, XContentType.JSON, false, null)));
        }
    }
}
