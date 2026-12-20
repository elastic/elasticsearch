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
import java.util.List;
import java.util.Locale;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;

/** Writes intervals in several partitions and reads them back through the reader of the region. */
public class IntervalSkipPartitionTests extends ESTestCase {

    private static BytesRef id(long counter) {
        return new BytesRef(String.format(Locale.ROOT, "id-%012d", counter));
    }

    /** The values of each entry: a run that counts down, and now and then a value from far away. */
    private List<List<BytesRef>> entriesInRuns(int entries) {
        final List<List<BytesRef>> values = new ArrayList<>();
        long counter = 900_000_000_000L;
        for (int entry = 0; entry < entries; entry++) {
            final List<BytesRef> held = new ArrayList<>();
            for (int i = between(20, 120); i > 0; i--) {
                counter -= between(1, 4);
                held.add(id(counter));
            }
            if (randomInt(3) == 0) {
                held.add(id(between(1, 800_000_000)));
            }
            values.add(held);
        }
        return values;
    }

    private static IntervalSkipWriter fill(List<List<BytesRef>> entries, int partitionEntries) throws IOException {
        final IntervalSkipWriter writer = new IntervalSkipWriter(partitionEntries);
        for (int entry = 0; entry < entries.size(); entry++) {
            for (BytesRef value : entries.get(entry)) {
                writer.setLast(value);
                writer.addLast();
            }
            writer.endEntry(entry * 1000L, entry * 1000, 1L << 40);
        }
        return writer;
    }

    public void testEveryEntryHoldingATermIsACandidateWhateverThePartitions() throws IOException {
        for (int round = 0; round < 10; round++) {
            final List<List<BytesRef>> entries = entriesInRuns(between(5, 300));
            final IntervalSkipWriter writer = fill(entries, between(1, 40));
            try (Directory dir = newDirectory()) {
                final StringColumnMetadata.Plain.Skipper skipper;
                try (IndexOutput out = dir.createOutput("skip", IOContext.DEFAULT)) {
                    skipper = writer.finishIfWorthwhile(1L << 40, out);
                }
                assertNotNull("values in runs are worth intervals", skipper);
                assertEquals(entries.size(), skipper.entryCount());
                try (IndexInput in = dir.openInput("skip", IOContext.DEFAULT)) {
                    final PlainSkipKind.Reader reader = new IntervalSkipReader(skipper, entries.size() * 1000L + 1, in);
                    long candidates = 0;
                    int queries = 0;
                    for (int q = 0; q < 200; q++) {
                        final int holder = between(0, entries.size() - 1);
                        final BytesRef term = randomBoolean()
                            ? randomFrom(entries.get(holder))
                            : id(randomLongBetween(1, 900_000_000_000L));
                        final PlainSkipQuery query = PlainSkipQuery.term(term);
                        for (int entry = 0; entry < entries.size(); entry++) {
                            if (entries.get(entry).contains(term)) {
                                assertFalse("entry " + entry + " holds the term", reader.excludes(entry, query));
                            }
                            if (reader.excludes(entry, query) == false) {
                                candidates++;
                            }
                        }
                        queries++;
                    }
                    assertThat("most entries are ruled out", (double) candidates / queries, lessThan(entries.size() / 2.0 + 2));
                }
            }
        }
    }

    public void testIntervalsAreGivenUpWhereTheFiltersAreSmaller() throws IOException {
        final IntervalSkipWriter writer = fill(entriesInRuns(50), 8);
        try (Directory dir = newDirectory(); IndexOutput out = dir.createOutput("skip", IOContext.DEFAULT)) {
            assertNull(writer.finishIfWorthwhile(10, out));
        }
    }

    public void testAWayOfCuttingWhoseRegionOutgrowsTheFiltersIsGivenUp() throws IOException {
        final IntervalSkipWriter writer = new IntervalSkipWriter(4);
        // Values in no run: every entry takes many intervals, and the filters of its entries take little.
        for (int entry = 0; entry < 200; entry++) {
            for (int i = 0; i < 50; i++) {
                final BytesRef value = new BytesRef(randomAlphaOfLength(12));
                writer.setLast(value);
                writer.addLast();
            }
            writer.endEntry(entry * 1000L, entry * 1000, 100);
        }
        try (Directory dir = newDirectory(); IndexOutput out = dir.createOutput("skip", IOContext.DEFAULT)) {
            assertNull(writer.finishIfWorthwhile(1L << 40, out));
            assertThat(out.getFilePointer(), greaterThanOrEqualTo(0L));
        }
    }

    public void testAWayOfCuttingWhoseIntervalsOverlapTooMuchIsGivenUp() throws IOException {
        final IntervalSkipWriter writer = new IntervalSkipWriter(4);
        // Values in no run, as the filters of the column are not yet known to be smaller: the overlap alone decides.
        for (int entry = 0; entry < 200; entry++) {
            for (int i = 0; i < 50; i++) {
                writer.setLast(new BytesRef(randomAlphaOfLength(12)));
                writer.addLast();
            }
            writer.endEntry(entry * 1000L, entry * 1000, 1L << 40);
        }
        try (Directory dir = newDirectory(); IndexOutput out = dir.createOutput("skip", IOContext.DEFAULT)) {
            assertNull(writer.finishIfWorthwhile(1L << 40, out));
        }
    }
}
