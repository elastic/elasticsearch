/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.lucene.search;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.FilterWeight;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

public class EagerTermQueryTests extends ESTestCase {

    private static Document doc(String value) {
        Document doc = new Document();
        doc.add(new StringField("f", value, Field.Store.NO));
        return doc;
    }

    public void testMissingTermInsideSegmentTermRangeHasNoScorerSupplier() throws IOException {
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
            // "b" is absent but sorts between the segment's min ("a") and max ("c") terms
            w.addDocument(doc("a"));
            w.addDocument(doc("c"));
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                IndexSearcher searcher = newSearcher(reader);
                LeafReaderContext leaf = searcher.getIndexReader().leaves().get(0);

                Query missing = searcher.rewrite(new EagerTermQuery(new Term("f", "b")));
                Weight missingWeight = searcher.createWeight(missing, ScoreMode.COMPLETE_NO_SCORES, 1f);
                assertNull(missingWeight.scorerSupplier(leaf));

                Query present = searcher.rewrite(new EagerTermQuery(new Term("f", "a")));
                ScorerSupplier supplier = searcher.createWeight(present, ScoreMode.COMPLETE_NO_SCORES, 1f).scorerSupplier(leaf);
                assertNotNull(supplier);
                assertEquals(1, supplier.cost());
            }
        }
    }

    public void testMissingRequiredTermSkipsSiblingClause() throws IOException {
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
            w.addDocument(doc("a"));
            w.addDocument(doc("c"));
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                IndexSearcher searcher = newSearcher(reader);
                // the sibling must never be asked for a scorer because the other required clause matches nothing
                Query sibling = new TermQuery(new Term("f", "a")) {
                    @Override
                    public Weight createWeight(IndexSearcher s, ScoreMode scoreMode, float boost) throws IOException {
                        return new FilterWeight(this, super.createWeight(s, scoreMode, boost)) {
                            @Override
                            public ScorerSupplier scorerSupplier(LeafReaderContext context) {
                                throw new AssertionError("sibling clause must not be evaluated");
                            }
                        };
                    }
                };
                BooleanQuery query = new BooleanQuery.Builder().add(new EagerTermQuery(new Term("f", "b")), Occur.FILTER)
                    .add(sibling, Occur.FILTER)
                    .build();
                Weight weight = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1f);
                assertNull(weight.scorerSupplier(searcher.getIndexReader().leaves().get(0)));
                assertEquals(0, searcher.count(new EagerTermQuery(new Term("f", "b"))));
            }
        }
    }
}
