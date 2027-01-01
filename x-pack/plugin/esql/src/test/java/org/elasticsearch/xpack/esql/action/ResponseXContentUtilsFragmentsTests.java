/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.is;

/**
 * A {@code _source}, {@code _unmapped_fields} or flattened value that has to be parsed and written again is written in bounded
 * fragments, so that one chunk of a response does not hold the network thread for the time it takes to write a large value.
 * <p>
 * The reference is what these classes wrote before: every cell of a row in one piece. The fragments must write the same bytes, in every
 * format, pretty printed or not, filtered or not, by row or by column.
 */
public class ResponseXContentUtilsFragmentsTests extends ESTestCase {

    private static final BlockFactory BLOCKS = TestBlockFactory.getNonBreakingInstance();
    private static final ZoneId ZONE = ZoneId.of("UTC");

    private static final List<ColumnInfoImpl> COLUMNS = List.of(
        new ColumnInfoImpl("id", DataType.LONG, null),
        new ColumnInfoImpl("doc", DataType.SOURCE, null),
        new ColumnInfoImpl("note", DataType.KEYWORD, null),
        new ColumnInfoImpl("flat", DataType.FLATTENED, null)
    );

    private static BytesRef document(XContentType type, int items) throws IOException {
        try (XContentBuilder b = XContentBuilder.builder(type.xContent())) {
            b.startObject();
            b.field("name", randomAlphaOfLength(5));
            b.startArray("items");
            for (int i = 0; i < items; i++) {
                b.startObject().field("k", i).field("v", randomAlphaOfLength(3)).endObject();
            }
            b.endArray();
            b.endObject();
            return BytesReference.bytes(b).toBytesRef();
        }
    }

    /**
     * Three rows. The first has every kind of cell, the second has nulls where a value may be, and the third has a multi-valued
     * {@code _source}.
     */
    private static Page page(int items) throws IOException {
        LongBlock ids;
        try (LongBlock.Builder b = BLOCKS.newLongBlockBuilder(3)) {
            ids = b.appendLong(1).appendLong(2).appendLong(3).build();
        }
        BytesRefBlock docs;
        try (BytesRefBlock.Builder b = BLOCKS.newBytesRefBlockBuilder(3)) {
            b.appendBytesRef(document(randomFrom(XContentType.values()), items));
            b.appendNull();
            b.beginPositionEntry();
            b.appendBytesRef(document(randomFrom(XContentType.values()), items));
            b.appendBytesRef(document(XContentType.JSON, items));
            b.endPositionEntry();
            docs = b.build();
        }
        BytesRefBlock notes;
        try (BytesRefBlock.Builder b = BLOCKS.newBytesRefBlockBuilder(3)) {
            notes = b.appendBytesRef(new BytesRef("a")).appendNull().appendBytesRef(new BytesRef("b")).build();
        }
        BytesRefBlock flats;
        try (BytesRefBlock.Builder b = BLOCKS.newBytesRefBlockBuilder(3)) {
            flats = b.appendBytesRef(document(XContentType.JSON, items))
                .appendBytesRef(document(XContentType.JSON, items))
                .appendNull()
                .build();
        }
        return new Page(ids, docs, notes, flats);
    }

    private static XContentBuilder builder(XContentType type, boolean pretty, Set<String> includes) throws IOException {
        XContentBuilder b = includes == null ? XContentBuilder.builder(type.xContent()) : XContentBuilder.builder(type, includes, Set.of());
        return pretty ? b.prettyPrint() : b;
    }

    private static PositionToXContent[] writers(Page page, List<ColumnInfoImpl> columns) {
        PositionToXContent[] writers = new PositionToXContent[columns.size()];
        for (int c = 0; c < writers.length; c++) {
            writers[c] = PositionToXContent.positionToXContent(columns.get(c), page.getBlock(c), ZONE, new BytesRef());
        }
        return writers;
    }

    /** What was written before fragments: every cell, of a row or of a column, in one piece. */
    private static BytesReference reference(
        List<Page> pages,
        List<ColumnInfoImpl> columns,
        boolean columnar,
        boolean[] nullColumns,
        XContentType type,
        boolean pretty,
        Set<String> includes
    ) throws IOException {
        try (XContentBuilder b = builder(type, pretty, includes)) {
            b.startObject().startArray("values");
            if (columnar) {
                for (int c = 0; c < columns.size(); c++) {
                    if (nullColumns != null && nullColumns[c]) {
                        continue;
                    }
                    b.startArray();
                    for (Page page : pages) {
                        PositionToXContent writer = writers(page, columns)[c];
                        for (int position = 0; position < page.getPositionCount(); position++) {
                            writer.positionToXContent(b, ToXContent.EMPTY_PARAMS, position);
                        }
                    }
                    b.endArray();
                }
            } else {
                for (Page page : pages) {
                    PositionToXContent[] writers = writers(page, columns);
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        b.startArray();
                        for (int c = 0; c < columns.size(); c++) {
                            if (nullColumns == null || nullColumns[c] == false) {
                                writers[c].positionToXContent(b, ToXContent.EMPTY_PARAMS, position);
                            }
                        }
                        b.endArray();
                    }
                }
            }
            b.endArray().endObject();
            return BytesReference.bytes(b);
        }
    }

    /** What is written now, by the fragments of {@link ResponseXContentUtils}. {@code fragments[0]} counts them. */
    private static BytesReference actual(
        List<Page> pages,
        List<ColumnInfoImpl> columns,
        boolean columnar,
        boolean[] nullColumns,
        XContentType type,
        boolean pretty,
        Set<String> includes,
        int[] fragments
    ) throws IOException {
        try (XContentBuilder b = builder(type, pretty, includes)) {
            b.startObject().startArray("values");
            Iterator<? extends ToXContent> iterator = columnar
                ? ResponseXContentUtils.columnarValues(columns, pages, nullColumns, ZONE)
                : ResponseXContentUtils.rowValues(columns, pages, nullColumns, ZONE);
            while (iterator.hasNext()) {
                iterator.next().toXContent(b, ToXContent.EMPTY_PARAMS);
                fragments[0]++;
            }
            b.endArray().endObject();
            return BytesReference.bytes(b);
        }
    }

    /** The fragments write the bytes that the cells wrote in one piece, in every format and for every shape of the response. */
    public void testSameBytesAsWritingEachCellInOnePiece() throws IOException {
        for (int iter = 0; iter < 60; iter++) {
            List<Page> pages = new ArrayList<>();
            for (int i = 0, n = randomIntBetween(1, 2); i < n; i++) {
                pages.add(page(randomIntBetween(0, 800)));
            }
            boolean columnar = randomBoolean();
            boolean[] nullColumns = null;
            if (randomBoolean()) {
                nullColumns = new boolean[COLUMNS.size()];
                for (int c = 0; c < nullColumns.length; c++) {
                    nullColumns[c] = randomInt(4) == 0;
                }
            }
            XContentType type = randomFrom(XContentType.values());
            boolean pretty = randomBoolean();
            Set<String> includes = randomFrom(Set.of("values"), Set.of("columns"), Set.of("values.*"), null);
            BytesReference expected = reference(pages, COLUMNS, columnar, nullColumns, type, pretty, includes);
            BytesReference actual = actual(pages, COLUMNS, columnar, nullColumns, type, pretty, includes, new int[1]);
            assertThat("type=" + type + " pretty=" + pretty + " columnar=" + columnar + " includes=" + includes, actual, equalTo(expected));
            for (Page page : pages) {
                page.releaseBlocks();
            }
        }
    }

    /** A query that returns no such value is written exactly as before, a fragment per row: nothing is split for no reason. */
    public void testRowsWithoutAValueThatMayTakeLongAreOneFragmentEach() throws IOException {
        List<ColumnInfoImpl> plain = COLUMNS.subList(0, 1);
        List<ColumnInfoImpl> plainAndNote = List.of(COLUMNS.get(0), COLUMNS.get(2));
        Page page = page(5);
        Block ids = page.getBlock(0);
        Block notes = page.getBlock(2);
        Page onlyPlain = new Page(ids);
        Page plainWithNote = new Page(ids, notes);
        int[] fragments = new int[1];
        actual(List.of(onlyPlain), plain, false, null, XContentType.JSON, true, null, fragments);
        assertThat(fragments[0], equalTo(3));
        fragments[0] = 0;
        actual(List.of(plainWithNote), plainAndNote, false, null, randomFrom(XContentType.values()), randomBoolean(), null, fragments);
        assertThat(fragments[0], equalTo(3));
    }

    /** What cannot be copied as it is takes many fragments, and what can is copied in one piece however large it is. */
    public void testALargeSourceIsBoundedUnlessItCanBeCopiedAsItIs() throws IOException {
        int items = 5_000;
        BytesRefBlock docs;
        try (BytesRefBlock.Builder b = BLOCKS.newBytesRefBlockBuilder(1)) {
            docs = b.appendBytesRef(document(XContentType.JSON, items)).build();
        }
        Page page = new Page(docs);
        List<ColumnInfoImpl> columns = List.of(COLUMNS.get(1));
        int events = 5 * items + 8;

        int[] compact = new int[1];
        actual(List.of(page), columns, false, null, XContentType.JSON, false, null, compact);
        // The row is opened, the value copied as it is, the empty fragment that ends the value, and the row closed.
        assertThat(compact[0], equalTo(4));

        for (XContentType type : XContentType.values()) {
            int[] pretty = new int[1];
            actual(List.of(page), columns, false, null, type, true, null, pretty);
            assertThat(type + " pretty", pretty[0], greaterThanOrEqualTo(events / PositionToXContent.MAX_EVENTS_PER_FRAGMENT));
        }
        int[] cbor = new int[1];
        actual(List.of(page), columns, false, null, XContentType.CBOR, false, null, cbor);
        assertThat("cbor", cbor[0], greaterThanOrEqualTo(events / PositionToXContent.MAX_EVENTS_PER_FRAGMENT));
    }

    /**
     * A client that disconnects, or a request that is cancelled, stops the response part way through a value. Nothing is kept between
     * fragments except in the iterator that is dropped, so the same pages written afterwards are complete and unchanged, and the pages
     * can still be released.
     */
    public void testStoppingPartWayLeavesThePagesReadable() throws IOException {
        Page page = page(500);
        for (boolean columnar : new boolean[] { false, true }) {
            XContentType type = randomFrom(XContentType.values());
            boolean pretty = randomBoolean();
            int[] expectedCount = new int[1];
            BytesReference expected = actual(List.of(page), COLUMNS, columnar, null, type, pretty, null, expectedCount);
            assertThat(
                "the response has to have more than a few fragments for this to stop part way",
                expectedCount[0] > 10,
                equalTo(true)
            );

            int stopAfter = randomIntBetween(1, expectedCount[0] - 2);
            // Not closed on purpose: a response that is cut short leaves its builder inside the array, and closing it would assert on that.
            XContentBuilder cutShort = builder(type, pretty, null);
            cutShort.startObject().startArray("values");
            Iterator<? extends ToXContent> abandoned = columnar
                ? ResponseXContentUtils.columnarValues(COLUMNS, List.of(page), null, ZONE)
                : ResponseXContentUtils.rowValues(COLUMNS, List.of(page), null, ZONE);
            for (int i = 0; i < stopAfter; i++) {
                abandoned.next().toXContent(cutShort, ToXContent.EMPTY_PARAMS);
            }
            // The iterator is dropped here, as a response is when its channel closes.

            int[] again = new int[1];
            assertThat(actual(List.of(page), COLUMNS, columnar, null, type, pretty, null, again), equalTo(expected));
            assertThat(again[0], equalTo(expectedCount[0]));
        }
        page.releaseBlocks();
    }

    /** A value that the filter drops is not read at all, which is the case that made a response slow before it was added. */
    public void testAValueThatTheFilterDropsIsNeverRead() throws IOException {
        BytesRefBlock notADocument;
        try (BytesRefBlock.Builder b = BLOCKS.newBytesRefBlockBuilder(1)) {
            notADocument = b.appendBytesRef(new BytesRef(new byte[] { 0x7f, 0x7f, 0x7f, 0x7f })).build();
        }
        Page page = new Page(notADocument, notADocument);
        List<ColumnInfoImpl> columns = List.of(COLUMNS.get(1), COLUMNS.get(3));
        try (XContentBuilder b = XContentBuilder.builder(XContentType.JSON, Set.of("columns"), Set.of())) {
            b.startObject().startArray("columns").value("doc").value("flat").endArray().startArray("values");
            Iterator<? extends ToXContent> iterator = ResponseXContentUtils.rowValues(columns, List.of(page), null, ZONE);
            while (iterator.hasNext()) {
                iterator.next().toXContent(b, ToXContent.EMPTY_PARAMS);
            }
            b.endArray().endObject();
            assertThat(BytesReference.bytes(b).utf8ToString(), equalTo("{\"columns\":[\"doc\",\"flat\"]}"));
        }
    }

    /**
     * One scratch {@code BytesRef} serves every column of a page. A value of at least 8 KB that spans the 16 KB pages of its block is
     * copied into a buffer that the block caches and hands out again to the next such read of the same block through the same
     * {@code BytesRef}. Fragments that kept a view of that buffer then read the bytes of a later value. It happens when the fragments of
     * the next row are made before the last cell of the row before is written, and a column after the flattened one reads the same
     * block, as {@code TO_STRING(flat)} does. Here that column is a keyword on the very same block.
     */
    public void testValuesThatSpanBlockPagesDoNotShareTheirBytes() throws IOException {
        BytesRef firstDocument = document(XContentType.JSON, 1500);
        BytesRef secondDocument = document(XContentType.JSON, 1500);
        assertThat("the values must span a page", firstDocument.length > 16 * 1024, is(true));
        assertThat("the values must be of one length", secondDocument.length, equalTo(firstDocument.length));
        assertThat("the values must differ", firstDocument.equals(secondDocument), is(false));
        BytesRefBlock shared;
        try (BytesRefBlock.Builder b = BLOCKS.newBytesRefBlockBuilder(2)) {
            shared = b.appendBytesRef(firstDocument).appendBytesRef(secondDocument).build();
        }
        shared.incRef();
        Page page = new Page(shared, shared);
        List<ColumnInfoImpl> columns = List.of(
            new ColumnInfoImpl("flat", DataType.FLATTENED, null),
            new ColumnInfoImpl("text", DataType.KEYWORD, null)
        );
        for (boolean columnar : new boolean[] { false, true }) {
            XContentType type = randomFrom(XContentType.values());
            BytesReference expected = reference(List.of(page), columns, columnar, null, type, false, null);
            BytesReference actual = actual(List.of(page), columns, columnar, null, type, false, null, new int[1]);
            assertThat("type=" + type + " columnar=" + columnar, actual, equalTo(expected));
        }
        page.releaseBlocks();
    }
}
