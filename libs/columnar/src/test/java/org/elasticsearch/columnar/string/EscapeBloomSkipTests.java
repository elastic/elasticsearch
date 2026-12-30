/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.greaterThan;

public class EscapeBloomSkipTests extends ESTestCase {

    /** Escapes an entry holds in these tests, which feed the writer the chunk of each escape. */
    private static final int PER_ENTRY = 2048;

    private record Escape(int doc, BytesRef value) {}

    private static List<Escape> randomEscapes(int count) {
        final List<Escape> escapes = new ArrayList<>();
        int doc = between(0, 10);
        while (escapes.size() < count) {
            // A document holds a few escapes, so one can sit at either end of an entry.
            final int held = between(1, 4);
            for (int i = 0; i < held && escapes.size() < count; i++) {
                escapes.add(new Escape(doc, new BytesRef("escaped-" + escapes.size() + "-" + randomAlphaOfLength(6))));
            }
            doc += between(1, 20);
        }
        return escapes;
    }

    /** What a test asks of the reader of the escapes it wrote, which reads {@code skip} until the input is closed. */
    private interface ReaderCheck {
        void check(PlainSkipKind.Reader reader) throws IOException;
    }

    private static void withReader(Directory dir, List<Escape> escapes, ReaderCheck check) throws IOException {
        final StringColumnMetadata.Plain.Skipper skipper;
        try (IndexOutput out = dir.createOutput("skip", IOContext.DEFAULT)) {
            final PlainSkipKind.Writer writer = BloomSkip.forWritingEscapes(10)
                .newWriter(dir, IOContext.DEFAULT, "escapes", PlainSkipKind.UNKNOWN_VALUES);
            for (int i = 0; i < escapes.size(); i++) {
                writer.add(i, escapes.get(i).doc(), i / PER_ENTRY, escapes.get(i).value(), false);
            }
            skipper = writer.finish(out, true);
        }
        assertNotNull(skipper);
        assertEquals(BloomSkip.ESCAPES_ID, skipper.kind());
        try (IndexInput in = dir.openInput("skip", IOContext.DEFAULT)) {
            check.check(PlainSkipKind.forId(skipper.kind()).newReader(skipper, escapes.size(), in));
        }
    }

    public void testNoEscapeIsMissedWhateverTheSpanAndTheEntriesItReaches() throws IOException {
        final int count = randomFrom(1, 5, 2048, 2049, 5000, 9000);
        final List<Escape> escapes = randomEscapes(count);
        final int lastDoc = escapes.get(count - 1).doc();
        try (Directory dir = newDirectory()) {
            withReader(dir, escapes, reader -> {
                assertEquals((count + PER_ENTRY - 1) / PER_ENTRY, reader.entryCount());
                for (int q = 0; q < 300; q++) {
                    final int from = between(0, lastDoc + 5);
                    final int to = between(from, from + randomFrom(0, 3, 50, 5000));
                    final Set<BytesRef> terms = new HashSet<>();
                    for (int t = between(1, 3); t > 0; t--) {
                        terms.add(randomBoolean() ? randomFrom(escapes).value() : new BytesRef("absent-" + randomAlphaOfLength(8)));
                    }
                    final boolean held = escapes.stream().anyMatch(e -> e.doc() >= from && e.doc() <= to && terms.contains(e.value()));
                    if (held) {
                        assertTrue(
                            "docs [" + from + ", " + to + "] hold one of the terms",
                            reader.mayMatchInDocs(from, to, PlainSkipQuery.anyOf(terms))
                        );
                    }
                    final boolean any = escapes.stream().anyMatch(e -> e.doc() >= from && e.doc() <= to);
                    if (any) {
                        assertTrue(reader.mayMatchInDocs(from, to, PlainSkipQuery.prefix(new BytesRef("e"))));
                    }
                }
                // Before the first escape, and after the last, nothing is there to match.
                assertFalse(reader.mayMatchInDocs(0, escapes.get(0).doc() - 1, PlainSkipQuery.prefix(new BytesRef("e"))));
            });
        }
    }

    public void testTermsNoEntryHoldsRuleOutTheSpan() throws IOException {
        final List<Escape> escapes = randomEscapes(6000);
        try (Directory dir = newDirectory()) {
            withReader(dir, escapes, reader -> {
                int ruledOut = 0;
                for (int q = 0; q < 100; q++) {
                    final Set<BytesRef> absent = Set.of(new BytesRef("absent-" + randomAlphaOfLength(10)), new BytesRef("gone-" + q));
                    if (reader.mayMatchInDocs(0, Integer.MAX_VALUE - 1, PlainSkipQuery.anyOf(absent)) == false) {
                        ruledOut++;
                    }
                }
                // Three entries at 10 bits a value let about one in a hundred absent terms pass each.
                assertThat(ruledOut, greaterThan(80));
            });
        }
    }

    public void testASingleEntryIsWritten() throws IOException {
        try (Directory dir = newDirectory(); IndexOutput out = dir.createOutput("skip", IOContext.DEFAULT)) {
            final PlainSkipKind.Writer writer = BloomSkip.forWritingEscapes(10)
                .newWriter(dir, IOContext.DEFAULT, "single", PlainSkipKind.UNKNOWN_VALUES);
            writer.add(0, 4, 0, new BytesRef("only"), false);
            final StringColumnMetadata.Plain.Skipper skipper = writer.finish(out, true);
            assertNotNull(skipper);
            assertEquals(1, skipper.entryCount());
            assertEquals(skipper.regionLength(), out.getFilePointer());
        }
    }

    public void testNoEscapesWriteNoRegion() throws IOException {
        try (Directory dir = newDirectory(); IndexOutput out = dir.createOutput("skip", IOContext.DEFAULT)) {
            final PlainSkipKind.Writer writer = BloomSkip.forWritingEscapes(10)
                .newWriter(dir, IOContext.DEFAULT, "none", PlainSkipKind.UNKNOWN_VALUES);
            assertNull(writer.finish(out, true));
            assertEquals(0, out.getFilePointer());
        }
    }
}
