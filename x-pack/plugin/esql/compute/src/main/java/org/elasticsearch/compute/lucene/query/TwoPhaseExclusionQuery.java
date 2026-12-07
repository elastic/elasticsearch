/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.ConjunctionUtils;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.DisiWrapper;
import org.apache.lucene.search.DisjunctionDISIApproximation;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Matches;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.Bits;
import org.elasticsearch.core.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * A filter that requires several clauses and prohibits others, scored so that the plan Lucene has for it doesn't degrade.
 * <p>
 * Lucene scores such a {@link BooleanQuery} in bulk by letting the prohibited clauses lead: it walks the documents they match and
 * hands each gap between two of them to the bulk scorer of the required clauses. That suits a prohibited clause that is cheap to
 * iterate or matches few documents, as the gaps are long. It does not suit one that has to be confirmed on every document, as a scan
 * of doc values does, which is what {@code NOT field LIKE "*x*"} and {@code field != ""} push down to. Its {@link TwoPhaseIterator}
 * approximates every document, so every document ends a gap: the clause is confirmed on all of them, including those that the
 * required clauses would have discarded for less, and the required clauses are scored one document at a time by a bulk scorer that is
 * built for windows of thousands.
 * <p>
 * On a segment with such a prohibited clause this scores the filter as a single conjunction instead: the required clauses propose the
 * documents, and what is left to confirm, of required and prohibited clauses alike, runs cheapest first by
 * {@link TwoPhaseIterator#matchCost()}. Everywhere else it scores the way Lucene does. The required clauses are always scored by
 * Lucene's own weight for them, so this only decides how the prohibited ones take part.
 */
final class TwoPhaseExclusionQuery extends Query {

    private final BooleanQuery query;

    private TwoPhaseExclusionQuery(BooleanQuery query) {
        this.query = query;
    }

    /**
     * Returns {@code query} to be scored this way if it is a filter of two or more required clauses that prohibits some, and
     * {@code query} itself otherwise. A single required clause is left to Lucene: its bulk scorer takes one-document gaps in its
     * stride, and there is nothing to reorder the exclusion with. Expects a rewritten query, where Lucene has flattened what it could,
     * and looks for the filter through the wrappers that the operators give a query that isn't scored.
     */
    static Query wrap(Query query) {
        if (query instanceof ConstantScoreQuery constantScore) {
            final Query wrapped = wrap(constantScore.getQuery());
            return wrapped == constantScore.getQuery() ? query : new ConstantScoreQuery(wrapped);
        }
        if (query instanceof BoostQuery boost) {
            final Query wrapped = wrap(boost.getQuery());
            return wrapped == boost.getQuery() ? query : new BoostQuery(wrapped, boost.getBoost());
        }
        if (query instanceof BooleanQuery bool) {
            int required = 0;
            int prohibited = 0;
            for (BooleanClause clause : bool) {
                switch (clause.occur()) {
                    case MUST, FILTER -> required++;
                    case MUST_NOT -> prohibited++;
                    case SHOULD -> {
                        return query;
                    }
                }
            }
            if (required >= 2 && prohibited >= 1) {
                return new TwoPhaseExclusionQuery(bool);
            }
        }
        return query;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
        if (scoreMode.needsScores()) {
            return query.createWeight(searcher, scoreMode, boost);
        }
        return new ExclusionWeight(searcher, query, scoreMode, boost);
    }

    @Override
    public void visit(QueryVisitor visitor) {
        query.visit(visitor);
    }

    @Override
    public String toString(String field) {
        return query.toString(field);
    }

    @Override
    public boolean equals(Object obj) {
        return sameClassAs(obj) && query.equals(((TwoPhaseExclusionQuery) obj).query);
    }

    @Override
    public int hashCode() {
        return 31 * classHash() + query.hashCode();
    }

    /**
     * The weight of the filter. It reports the {@link BooleanQuery} as its query: it matches the same documents as Lucene's weight
     * for it, so it is cached under the same key, and whoever reads the query of a weight finds the clauses there.
     */
    static final class ExclusionWeight extends Weight {

        /** {@code BooleanWeight} does not cache a query of more clauses than this, which the weight of the required clauses can't tell. */
        private static final int MAX_CACHEABLE_CLAUSES = 16;

        private final IndexSearcher searcher;
        private final ScoreMode scoreMode;
        private final float boost;
        private final Weight required;
        private final List<Weight> prohibited;

        private ExclusionWeight(IndexSearcher searcher, BooleanQuery query, ScoreMode scoreMode, float boost) throws IOException {
            super(query);
            this.searcher = searcher;
            this.scoreMode = scoreMode;
            this.boost = boost;
            final BooleanQuery.Builder requiredClauses = new BooleanQuery.Builder();
            final List<Weight> prohibited = new ArrayList<>();
            for (BooleanClause clause : query) {
                if (clause.isProhibited()) {
                    prohibited.add(searcher.createWeight(clause.query(), ScoreMode.COMPLETE_NO_SCORES, boost));
                } else {
                    requiredClauses.add(clause);
                }
            }
            // Created by the query rather than the searcher, which would cache the required clauses as a filter of their own.
            this.required = requiredClauses.build().createWeight(searcher, scoreMode, boost);
            this.prohibited = prohibited;
        }

        @Override
        public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
            final ScorerSupplier required = this.required.scorerSupplier(context);
            if (required == null) {
                return null;
            }
            final List<ScorerSupplier> prohibited = new ArrayList<>(this.prohibited.size());
            for (Weight weight : this.prohibited) {
                final ScorerSupplier supplier = weight.scorerSupplier(context);
                if (supplier != null) {
                    prohibited.add(supplier);
                }
            }
            if (prohibited.isEmpty()) {
                return required;
            }
            final int maxDoc = context.reader().maxDoc();
            return new ScorerSupplier() {
                @Override
                public long cost() {
                    return required.cost();
                }

                @Override
                public Scorer get(long leadCost) throws IOException {
                    leadCost = Math.min(leadCost, cost());
                    final List<Exclusion> exclusions = new ArrayList<>();
                    final List<Scorer> others = exclusions(leadCost, exclusions);
                    if (others.isEmpty() == false) {
                        exclusions.add(Exclusion.anyOf(others, leadCost));
                    }
                    return conjunction(required.get(leadCost), exclusions);
                }

                @Override
                public BulkScorer bulkScorer() throws IOException {
                    final long leadCost = cost();
                    final List<Exclusion> exclusions = new ArrayList<>();
                    final List<Scorer> others = exclusions(leadCost, exclusions);
                    if (exclusions.isEmpty()) {
                        return new ExclusionBulkScorer(required.bulkScorer(), Exclusion.anyOf(others, leadCost));
                    }
                    if (others.isEmpty() == false) {
                        exclusions.add(Exclusion.anyOf(others, leadCost));
                    }
                    return new DefaultBulkScorer(conjunction(required.get(leadCost), exclusions));
                }

                /**
                 * Builds the scorers of the prohibited clauses. Those to confirm on every document are added to {@code everywhere},
                 * each to take its turn among the other confirmations. The others are returned to be merged: they lead when scoring
                 * in bulk, and most documents clear all of them in one comparison otherwise.
                 */
                private List<Scorer> exclusions(long leadCost, List<Exclusion> everywhere) throws IOException {
                    final List<Scorer> others = new ArrayList<>(prohibited.size());
                    for (ScorerSupplier supplier : prohibited) {
                        final Scorer scorer = supplier.get(leadCost);
                        final TwoPhaseIterator twoPhase = scorer.twoPhaseIterator();
                        if (twoPhase != null && twoPhase.approximation().cost() >= maxDoc) {
                            everywhere.add(new Exclusion(twoPhase.approximation(), twoPhase));
                        } else {
                            others.add(scorer);
                        }
                    }
                    return others;
                }
            };
        }

        /**
         * The conjunction of the required clauses with the negation of each exclusion: the iterators of the required clauses lead,
         * and the confirmations of both kinds follow in the order of their cost.
         */
        private Scorer conjunction(Scorer required, List<Exclusion> exclusions) {
            final List<DocIdSetIterator> iterators = new ArrayList<>();
            final List<TwoPhaseIterator> confirmations = new ArrayList<>();
            final TwoPhaseIterator twoPhase = required.twoPhaseIterator();
            if (twoPhase != null) {
                ConjunctionUtils.addTwoPhaseIterator(twoPhase, iterators, confirmations);
            } else {
                ConjunctionUtils.addIterator(required.iterator(), iterators, confirmations);
            }
            // A conjunction keeps its iterators on the same document, so the exclusions can read the one to confirm off any of them.
            for (Exclusion exclusion : exclusions) {
                confirmations.add(new Negation(iterators.get(0), exclusion));
            }
            final DocIdSetIterator conjunction = ConjunctionUtils.createConjunction(iterators, confirmations);
            return new ConstantScoreScorer(0f, scoreMode, TwoPhaseIterator.unwrap(conjunction));
        }

        @Override
        public int count(LeafReaderContext context) throws IOException {
            // The same deductions as BooleanWeight#count, which the weight of the required clauses makes for its part.
            final int requiredCount = required.count(context);
            if (requiredCount == 0) {
                return 0;
            }
            final int numDocs = context.reader().numDocs();
            int prohibitedCount = 0;
            boolean unknown = false;
            for (Weight weight : prohibited) {
                final int count = weight.count(context);
                if (count == numDocs) {
                    return 0;
                } else if (count == -1) {
                    unknown = true;
                } else if (count != 0) {
                    if (prohibitedCount == 0) {
                        prohibitedCount = count;
                    } else {
                        unknown = true;
                    }
                }
            }
            if (unknown) {
                return -1;
            } else if (prohibitedCount == 0) {
                return requiredCount;
            } else if (requiredCount == numDocs) {
                return numDocs - prohibitedCount;
            } else {
                return -1;
            }
        }

        @Override
        public Matches matches(LeafReaderContext context, int doc) throws IOException {
            for (Weight weight : prohibited) {
                if (weight.matches(context, doc) != null) {
                    return null;
                }
            }
            return required.matches(context, doc);
        }

        @Override
        public Explanation explain(LeafReaderContext context, int doc) throws IOException {
            // Explaining is rare enough to have Lucene's weight for the query built for it, so that the explanation reads the same.
            return getQuery().createWeight(searcher, scoreMode, boost).explain(context, doc);
        }

        @Override
        public boolean isCacheable(LeafReaderContext context) {
            if (((BooleanQuery) getQuery()).clauses().size() > MAX_CACHEABLE_CLAUSES) {
                return false;
            }
            for (Weight weight : prohibited) {
                if (weight.isCacheable(context) == false) {
                    return false;
                }
            }
            return required.isCacheable(context);
        }
    }

    /** The documents that prohibited clauses match: {@code approximation}, narrowed to those that {@code confirmation} matches. */
    private record Exclusion(DocIdSetIterator approximation, @Nullable TwoPhaseIterator confirmation) {

        /** The documents that any of {@code scorers} matches, merged the way Lucene merges the clauses of a disjunction. */
        static Exclusion anyOf(List<Scorer> scorers, long leadCost) {
            if (scorers.size() == 1) {
                final TwoPhaseIterator twoPhase = scorers.get(0).twoPhaseIterator();
                return twoPhase == null
                    ? new Exclusion(scorers.get(0).iterator(), null)
                    : new Exclusion(twoPhase.approximation(), twoPhase);
            }
            final List<DisiWrapper> wrappers = new ArrayList<>(scorers.size());
            boolean confirms = false;
            for (Scorer scorer : scorers) {
                final DisiWrapper wrapper = new DisiWrapper(scorer, false);
                confirms |= wrapper.twoPhaseView != null;
                wrappers.add(wrapper);
            }
            final DisjunctionDISIApproximation disjunction = DisjunctionDISIApproximation.of(wrappers, leadCost);
            if (confirms == false) {
                return new Exclusion(disjunction, null);
            }
            return new Exclusion(disjunction, new TwoPhaseIterator(disjunction) {
                @Override
                public boolean matches() throws IOException {
                    for (DisiWrapper wrapper = disjunction.topList(); wrapper != null; wrapper = wrapper.next) {
                        if (wrapper.twoPhaseView == null || wrapper.twoPhaseView.matches()) {
                            return true;
                        }
                    }
                    return false;
                }

                @Override
                public float matchCost() {
                    float cost = 0;
                    for (DisiWrapper wrapper : wrappers) {
                        cost = Math.max(cost, wrapper.matchCost);
                    }
                    return cost;
                }
            });
        }
    }

    /**
     * Confirms that a document is not excluded. It is one of the confirmations of a conjunction, and reads the document to confirm
     * off an iterator that the conjunction positions.
     */
    private static final class Negation extends TwoPhaseIterator {
        private final DocIdSetIterator excluded;
        @Nullable
        private final TwoPhaseIterator confirmation;

        Negation(DocIdSetIterator positioned, Exclusion exclusion) {
            super(positioned);
            this.excluded = exclusion.approximation();
            this.confirmation = exclusion.confirmation();
        }

        @Override
        public boolean matches() throws IOException {
            final int doc = approximation.docID();
            int excludedDoc = excluded.docID();
            if (excludedDoc < doc) {
                excludedDoc = excluded.advance(doc);
            }
            return excludedDoc != doc || (confirmation != null && confirmation.matches() == false);
        }

        @Override
        public float matchCost() {
            // Where a required clause costs as much to confirm, it goes first: an exclusion usually rules out the fewer documents.
            return Math.nextUp(confirmation == null ? 0f : confirmation.matchCost());
        }
    }

    /**
     * Scores the required clauses with the exclusion leading, the plan of Lucene's {@code ReqExclBulkScorer}: each run of documents
     * that the exclusion doesn't match is handed to the bulk scorer of the required clauses.
     */
    private static final class ExclusionBulkScorer extends BulkScorer {
        private final BulkScorer required;
        private final DocIdSetIterator excluded;
        @Nullable
        private final TwoPhaseIterator confirmation;

        ExclusionBulkScorer(BulkScorer required, Exclusion exclusion) {
            this.required = required;
            this.excluded = exclusion.approximation();
            this.confirmation = exclusion.confirmation();
        }

        @Override
        public int score(LeafCollector collector, Bits acceptDocs, int min, int max) throws IOException {
            int upTo = min;
            int excludedDoc = excluded.docID();
            while (upTo < max) {
                if (excludedDoc < upTo) {
                    excludedDoc = excluded.advance(upTo);
                }
                if (excludedDoc == upTo) {
                    if (confirmation == null) {
                        // every document of the run is excluded
                        upTo = Math.min(excluded.docIDRunEnd(), max);
                    } else if (confirmation.matches()) {
                        upTo += 1;
                    }
                    excludedDoc = excluded.nextDoc();
                } else {
                    upTo = required.score(collector, acceptDocs, upTo, Math.min(excludedDoc, max));
                }
            }
            if (upTo == max) {
                // let the required clauses say where their next match is
                upTo = required.score(collector, acceptDocs, upTo, upTo);
            }
            return upTo;
        }

        @Override
        public long cost() {
            return required.cost();
        }
    }
}
