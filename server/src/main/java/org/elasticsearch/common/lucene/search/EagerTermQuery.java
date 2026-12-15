/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.lucene.search;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.FilterWeight;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;

import java.io.IOException;

/**
 * A {@link TermQuery} that looks the term up in the terms dictionary when the {@link ScorerSupplier} is requested.
 * <p>
 * Since Lucene 10 {@link TermQuery} defers the terms dictionary lookup until the scorer is actually needed, so a term that
 * is absent from a segment no longer yields a {@code null} supplier when it sorts within the segment's term range. A
 * conjunction therefore cannot skip the segment and still evaluates its other, potentially expensive, clauses (for example a
 * leading wildcard). Resolving the term eagerly restores that short-circuit.
 * <p>
 * It extends {@link TermQuery} so scoring, query visitors and the query caching policy (which never caches {@link TermQuery}
 * instances) behave exactly as for a plain term query.
 */
public class EagerTermQuery extends TermQuery {

    public EagerTermQuery(Term term) {
        super(term);
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
        return new EagerTermWeight(this, super.createWeight(searcher, scoreMode, boost), getTerm());
    }

    private static final class EagerTermWeight extends FilterWeight {
        private final Term term;

        EagerTermWeight(Query query, Weight in, Term term) {
            super(query, in);
            this.term = term;
        }

        @Override
        public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
            Terms terms = context.reader().terms(term.field());
            if (terms == null || terms.iterator().seekExact(term.bytes()) == false) {
                return null;
            }
            return in.scorerSupplier(context);
        }
    }
}
