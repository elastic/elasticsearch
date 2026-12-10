/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;

/**
 * An {@code ip} field stored as a ColumNAR payload ({@code multi_value} left on) or as plain bytes ({@code multi_value: false}),
 * read out of a real index with the codec in use: the queries are answered from the column and the fielddata sees the order
 * the values were written in.
 */
public class IpColumnarPayloadTests extends MapperServiceTestCase {

    private static final String FIELD = "field";

    /** Whether the field under test has points. */
    private boolean indexed;

    /** Runs the test once for a field without points and once for a field with them. */
    private void forEachIndexing(CheckedRunnable<IOException> test) throws IOException {
        for (boolean indexed : new boolean[] { false, true }) {
            this.indexed = indexed;
            test.run();
        }
    }

    @Override
    protected Settings getIndexSettings() {
        return Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
    }

    /** A document holding no value is the empty list, and a null element is {@code null}. */
    private static List<String> doc(String... values) {
        return Arrays.asList(values);
    }

    private static final List<List<String>> MULTI_VALUED = List.of(
        doc("192.168.1.1"),
        doc("192.168.1.1", "10.0.0.1", "192.168.1.1"),
        doc("2001:db8::1", null, "10.0.0.1"),
        doc(),
        doc("10.0.0.2"),
        // Nothing but nulls: the payload keeps no null slots, so these documents have no value.
        doc((String) null),
        doc(null, null)
    );

    private static final List<List<String>> SINGLE_VALUED = List.of(doc("192.168.1.1"), doc("10.0.0.1"), doc(), doc("10.0.0.2"));

    private MapperService mapperService(boolean multiValue) throws IOException {
        return createMapperService(IndexVersions.COLUMNAR_IP_FIELD, getIndexSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "ip").field("index", indexed);
            if (multiValue == false) {
                b.field("multi_value", false);
            }
            b.endObject();
        }));
    }

    public void testLayoutIsColumnar() throws IOException {
        forEachIndexing(() -> {
            assertEquals(
                BinaryDocValuesFormat.COLUMNAR_PAYLOAD,
                ((IpFieldMapper.IpFieldType) mapperService(true).fieldType(FIELD)).binaryFormat()
            );
            assertEquals(BinaryDocValuesFormat.PLAIN, ((IpFieldMapper.IpFieldType) mapperService(false).fieldType(FIELD)).binaryFormat());
        });
    }

    public void testTermQueryMultiValued() throws IOException {
        forEachIndexing(() -> {
            withSearcher(true, MULTI_VALUED, (searcher, context) -> {
                assertHits(searcher, term(context, "192.168.1.1"), 0, 1);
                assertHits(searcher, term(context, "10.0.0.1"), 1, 2);
                assertHits(searcher, term(context, "2001:db8::1"), 2);
                assertHits(searcher, term(context, "8.8.8.8"));
            });
        });
    }

    public void testTermQuerySingleValued() throws IOException {
        forEachIndexing(() -> {
            withSearcher(false, SINGLE_VALUED, (searcher, context) -> {
                assertHits(searcher, term(context, "192.168.1.1"), 0);
                assertHits(searcher, term(context, "10.0.0.2"), 3);
                assertHits(searcher, term(context, "8.8.8.8"));
            });
        });
    }

    public void testCidrAndRangeQueries() throws IOException {
        forEachIndexing(() -> {
            withSearcher(true, MULTI_VALUED, (searcher, context) -> {
                assertHits(searcher, term(context, "10.0.0.0/24"), 1, 2, 4);
                assertHits(searcher, term(context, "2001:db8::/32"), 2);
                assertHits(searcher, range(context, "10.0.0.2", "192.168.1.1", true, true), 0, 1, 4);
                assertHits(searcher, range(context, "10.0.0.1", "192.168.1.1", false, false), 4);
            });
        });
    }

    public void testRangeQueriesSingleValued() throws IOException {
        forEachIndexing(() -> {
            withSearcher(false, SINGLE_VALUED, (searcher, context) -> {
                assertHits(searcher, term(context, "10.0.0.0/24"), 1, 3);
                assertHits(searcher, range(context, "10.0.0.2", null, true, true), 0, 3);
            });
        });
    }

    public void testTermsQuery() throws IOException {
        forEachIndexing(() -> {
            withSearcher(true, MULTI_VALUED, (searcher, context) -> {
                Query query = context.getFieldType(FIELD).termsQuery(List.of("10.0.0.1", "10.0.0.2", "8.8.8.8"), context);
                assertHits(searcher, query, 1, 2, 4);
            });
        });
    }

    public void testFielddataKeepsWrittenOrderAndDuplicates() throws IOException {
        forEachIndexing(() -> {
            MapperService mapperService = mapperService(true);
            withIndex(mapperService, MULTI_VALUED, reader -> {
                LeafReaderContext leaf = reader.leaves().get(0);
                IndexFieldData<?> fieldData = mapperService.fieldType(FIELD)
                    .fielddataBuilder(FieldDataContext.noRuntimeFields("test", "test"))
                    .build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService());
                SortableBinaryDocValues values = fieldData.load(leaf).getBytesValues();
                assertThat(read(values, 0), contains("192.168.1.1"));
                assertThat(read(values, 1), contains("192.168.1.1", "10.0.0.1", "192.168.1.1"));
                assertThat(read(values, 2), contains("2001:db8::1", "10.0.0.1"));
                assertFalse(values.advanceExact(3));
                assertThat(read(values, 4), contains("10.0.0.2"));
            });
        });
    }

    public void testFielddataSingleValued() throws IOException {
        forEachIndexing(() -> {
            MapperService mapperService = mapperService(false);
            withIndex(mapperService, SINGLE_VALUED, reader -> {
                LeafReaderContext leaf = reader.leaves().get(0);
                IndexFieldData<?> fieldData = mapperService.fieldType(FIELD)
                    .fielddataBuilder(FieldDataContext.noRuntimeFields("test", "test"))
                    .build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService());
                SortableBinaryDocValues values = fieldData.load(leaf).getBytesValues();
                assertThat(read(values, 0), contains("192.168.1.1"));
                assertThat(read(values, 1), contains("10.0.0.1"));
                assertFalse(values.advanceExact(2));
            });
        });
    }

    private static List<String> read(SortableBinaryDocValues values, int doc) throws IOException {
        assertTrue("doc " + doc, values.advanceExact(doc));
        List<String> read = new ArrayList<>();
        for (int i = 0; i < values.docValueCount(); i++) {
            BytesRef value = values.nextValue();
            byte[] bytes = new byte[value.length];
            System.arraycopy(value.bytes, value.offset, bytes, 0, value.length);
            read.add(NetworkAddress.format(InetAddressPoint.decode(bytes)));
        }
        return read;
    }

    private Query term(SearchExecutionContext context, String value) {
        return context.getFieldType(FIELD).termQuery(value, context);
    }

    private Query range(SearchExecutionContext context, String lower, String upper, boolean includeLower, boolean includeUpper) {
        return context.getFieldType(FIELD).rangeQuery(lower, upper, includeLower, includeUpper, null, null, null, context);
    }

    private static void assertHits(IndexSearcher searcher, Query query, int... expected) throws IOException {
        if (query instanceof IndexOrDocValuesQuery indexOrDocValues) {
            // The searcher runs one side of the pair, so check both: the points and the column.
            assertHits(searcher, indexOrDocValues.getIndexQuery(), expected);
            assertHits(searcher, indexOrDocValues.getRandomAccessQuery(), expected);
            return;
        }
        Set<Integer> hits = new TreeSet<>();
        for (ScoreDoc scoreDoc : searcher.search(query, 100).scoreDocs) {
            hits.add(scoreDoc.doc);
        }
        Set<Integer> expectedSet = new TreeSet<>();
        for (int doc : expected) {
            expectedSet.add(doc);
        }
        assertThat(query.toString(), hits, equalTo(expectedSet));
        assertThat(query.toString(), searcher.count(query), equalTo(expected.length));
    }

    private interface SearcherBody {
        void accept(IndexSearcher searcher, SearchExecutionContext context) throws IOException;
    }

    private void withSearcher(boolean multiValue, List<List<String>> documents, SearcherBody body) throws IOException {
        MapperService mapperService = mapperService(multiValue);
        withIndex(
            mapperService,
            documents,
            reader -> body.accept(new IndexSearcher(reader), createSearchExecutionContext(mapperService, newSearcher(reader)))
        );
    }

    private void withIndex(
        MapperService mapperService,
        List<List<String>> documents,
        CheckedConsumer<org.apache.lucene.index.DirectoryReader, IOException> body
    ) throws IOException {
        withLuceneIndex(mapperService, iw -> {
            List<LuceneDocument> docs = new ArrayList<>();
            for (List<String> values : documents) {
                docs.add(mapperService.documentMapper().parse(source(b -> writeValues(b, values))).rootDoc());
            }
            iw.addDocuments(docs);
        }, reader -> {
            assertEquals("the documents are in one segment", 1, reader.leaves().size());
            body.accept(reader);
        });
    }

    private static void writeValues(XContentBuilder b, List<String> values) throws IOException {
        if (values.isEmpty()) {
            return;
        }
        if (values.size() == 1) {
            b.field(FIELD, values.get(0));
            return;
        }
        b.startArray(FIELD);
        for (String value : values) {
            if (value == null) {
                b.nullValue();
            } else {
                b.value(value);
            }
        }
        b.endArray();
    }
}
