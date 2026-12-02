/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.queries;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

public class DocValuesFieldExistsQueryTests extends ESTestCase {

    /**
     * A document that has a norm but no doc value is matched by {@link FieldExistsQuery} and not by this query, which is the
     * difference this query exists for.
     */
    public void testIgnoresNorms() throws IOException {
        final FieldType withNorms = new FieldType();
        withNorms.setIndexOptions(IndexOptions.DOCS);
        withNorms.setOmitNorms(false);
        withNorms.setTokenized(true);
        withNorms.freeze();

        try (Directory dir = newDirectory(); IndexWriter iw = new IndexWriter(dir, newIndexWriterConfig())) {
            // Every document that has the field indexes it with norms, as the row path does; only one also has a doc value.
            final Document withDocValue = new Document();
            withDocValue.add(new Field("f", "a", withNorms));
            withDocValue.add(new BinaryDocValuesField("f", new BytesRef("a")));
            iw.addDocument(withDocValue);

            final Document withNormOnly = new Document();
            withNormOnly.add(new Field("f", "", withNorms));
            iw.addDocument(withNormOnly);

            final Document neither = new Document();
            neither.add(new StringField("other", "x", Field.Store.NO));
            iw.addDocument(neither);

            try (DirectoryReader reader = DirectoryReader.open(iw)) {
                final IndexSearcher searcher = newSearcher(reader);
                assertEquals("the plain query is answered by the norms", 2, searcher.count(new FieldExistsQuery("f")));
                assertEquals(1, searcher.count(new DocValuesFieldExistsQuery("f")));
                assertEquals(0, searcher.count(new DocValuesFieldExistsQuery("missing")));
            }
        }
    }

    /** A supplier may be asked for more than one scorer, and each must see every document. */
    public void testScorerSupplierCanBeUsedTwice() throws IOException {
        try (Directory dir = newDirectory(); IndexWriter iw = new IndexWriter(dir, newIndexWriterConfig())) {
            for (String value : new String[] { "a", "b" }) {
                final Document doc = new Document();
                doc.add(new BinaryDocValuesField("f", new BytesRef(value)));
                iw.addDocument(doc);
            }
            try (DirectoryReader reader = DirectoryReader.open(iw)) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                final Weight weight = searcher.createWeight(
                    searcher.rewrite(new DocValuesFieldExistsQuery("f")),
                    ScoreMode.COMPLETE_NO_SCORES,
                    1f
                );
                final LeafReaderContext leaf = reader.leaves().get(0);
                final ScorerSupplier supplier = weight.scorerSupplier(leaf);
                for (int i = 0; i < 2; i++) {
                    final DocIdSetIterator iterator = supplier.get(Long.MAX_VALUE).iterator();
                    assertEquals(0, iterator.nextDoc());
                    assertEquals(1, iterator.nextDoc());
                    assertEquals(DocIdSetIterator.NO_MORE_DOCS, iterator.nextDoc());
                }
            }
        }
    }

    public void testEqualsAndHashCode() {
        final DocValuesFieldExistsQuery query = new DocValuesFieldExistsQuery("f");
        assertEquals(query, new DocValuesFieldExistsQuery("f"));
        assertEquals(query.hashCode(), new DocValuesFieldExistsQuery("f").hashCode());
        assertNotEquals(query, new DocValuesFieldExistsQuery("g"));
    }
}
