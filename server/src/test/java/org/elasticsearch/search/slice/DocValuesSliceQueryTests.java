/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.slice;

import com.carrotsearch.hppc.BitMixer;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.search.QueryUtils;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.columnar.numeric.NumericBinaryPayload;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.index.fielddata.SortedNumericLongValues;
import org.elasticsearch.index.fielddata.plain.ColumnarLongIndexFieldData;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.hamcrest.Matchers.equalTo;

public class DocValuesSliceQueryTests extends ESTestCase {

    /** A slice over {@code SORTED_NUMERIC} doc values, which is what {@code IndexNumericFieldData#storedLongValues} reads by default. */
    private static DocValuesSliceQuery sortedNumericQuery(String field, int id, int max) {
        return new DocValuesSliceQuery(field, id, max, r -> SortedNumericLongValues.getLongValues(field, r));
    }

    public void testBasics() {
        DocValuesSliceQuery query1 = sortedNumericQuery("field1", 1, 10);
        DocValuesSliceQuery query2 = sortedNumericQuery("field1", 1, 10);
        DocValuesSliceQuery query3 = sortedNumericQuery("field2", 1, 10);
        DocValuesSliceQuery query4 = sortedNumericQuery("field1", 2, 10);
        QueryUtils.check(query1);
        QueryUtils.checkEqual(query1, query2);
        QueryUtils.checkUnequal(query1, query3);
        QueryUtils.checkUnequal(query1, query4);
    }

    public void testSearch() throws Exception {
        final int numDocs = randomIntBetween(100, 200);
        final Directory dir = newDirectory();
        final RandomIndexWriter w = new RandomIndexWriter(random(), dir);
        int max = randomIntBetween(2, 10);
        int[] sliceCounters1 = new int[max];
        int[] sliceCounters2 = new int[max];
        Set<String> keys = ConcurrentHashMap.newKeySet();
        for (int i = 0; i < numDocs; ++i) {
            Document doc = new Document();
            String uuid = UUIDs.base64UUID();
            int intValue = randomInt();
            long doubleValue = NumericUtils.doubleToSortableLong(randomDouble());
            doc.add(new StringField("uuid", uuid, Field.Store.YES));
            doc.add(new SortedNumericDocValuesField("intField", intValue));
            doc.add(new SortedNumericDocValuesField("doubleField", doubleValue));
            w.addDocument(doc);
            sliceCounters1[Math.floorMod(BitMixer.mix((long) intValue), max)]++;
            sliceCounters2[Math.floorMod(BitMixer.mix(doubleValue), max)]++;
            keys.add(uuid);
        }
        final IndexReader reader = w.getReader();
        final IndexSearcher searcher = newSearcher(reader);

        for (int id = 0; id < max; id++) {
            DocValuesSliceQuery query1 = sortedNumericQuery("intField", id, max);
            assertThat(searcher.count(query1), equalTo(sliceCounters1[id]));

            DocValuesSliceQuery query2 = sortedNumericQuery("doubleField", id, max);
            assertThat(searcher.count(query2), equalTo(sliceCounters2[id]));
            searcher.search(query1, collectorManager(() -> new Collector() {
                @Override
                public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
                    StoredFields storedFields = context.reader().storedFields();
                    return new LeafCollector() {
                        @Override
                        public void setScorer(Scorable scorer) throws IOException {}

                        @Override
                        public void collect(int doc) throws IOException {
                            Document d = storedFields.document(doc, Collections.singleton("uuid"));
                            String uuid = d.get("uuid");
                            assertThat(keys.contains(uuid), equalTo(true));
                            keys.remove(uuid);
                        }
                    };
                }

                @Override
                public ScoreMode scoreMode() {
                    return ScoreMode.COMPLETE_NO_SCORES;
                }
            }));
        }
        assertThat(keys.size(), equalTo(0));
        w.close();
        reader.close();
        dir.close();
    }

    /** A field stored as a {@link NumericBinaryPayload} per document is sliced exactly as the same values in {@code SORTED_NUMERIC}. */
    public void testSearchBinaryNumericPayload() throws Exception {
        final int numDocs = randomIntBetween(100, 200);
        final int max = randomIntBetween(2, 10);
        final int[] expected = new int[max];
        final BytesRefBuilder payload = new BytesRefBuilder();
        try (Directory dir = newDirectory(); RandomIndexWriter w = new RandomIndexWriter(random(), dir)) {
            for (int i = 0; i < numDocs; ++i) {
                Document doc = new Document();
                // A document without a value lands in slice 0, as it does for SORTED_NUMERIC.
                final long[] values = new long[randomBoolean() ? 0 : randomIntBetween(1, 4)];
                for (int v = 0; v < values.length; v++) {
                    values[v] = randomLong();
                    doc.add(new SortedNumericDocValuesField("sorted", values[v]));
                }
                if (values.length > 0) {
                    doc.add(new BinaryDocValuesField("binary", NumericBinaryPayload.encode(values, values.length, payload)));
                }
                final Set<Integer> slices = new HashSet<>();
                for (long value : values) {
                    slices.add(Math.floorMod(BitMixer.mix(value), max));
                }
                if (values.length == 0) {
                    slices.add(0);
                }
                for (int slice : slices) {
                    expected[slice]++;
                }
                w.addDocument(doc);
            }
            try (IndexReader reader = w.getReader()) {
                final IndexSearcher searcher = newSearcher(reader);
                for (int id = 0; id < max; id++) {
                    final DocValuesSliceQuery binary = new DocValuesSliceQuery(
                        "binary",
                        id,
                        max,
                        r -> ColumnarLongIndexFieldData.longValues(r, "binary")
                    );
                    assertThat(searcher.count(binary), equalTo(expected[id]));
                    assertThat(searcher.count(sortedNumericQuery("sorted", id, max)), equalTo(expected[id]));
                }
            }
        }
    }
}
