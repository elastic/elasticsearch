/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.filter;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Runs a {@link DocFilter} tree as a Lucene query, so a source operator reads the docs that pass it through its ordinary
 * {@link BulkScorer} path. The bulk scorer cuts the requested range into windows, lets the tree reject docs in each, and
 * hands the survivors to the collector as one {@code DocIdStream}.
 * <p>
 * A tree keeps per-segment state and is not thread safe, so every bulk scorer builds its own from {@code tree}.
 * <p>
 * Lucene gives a {@link BulkScorer} no release hook, and a source operator drops its scorers without telling them. A
 * scorer therefore closes its tree once its segment is exhausted or a call fails. A scorer that stops earlier, because
 * the operator reached its limit or was cancelled, leaves its tree open, and so does a scorer that was built and never
 * used. The owner of this query closes it when it is done, which closes every tree still open. Closing is idempotent.
 * <p>
 * The query is a filter, not a scorer: every doc it passes has the constant score {@code 1}, and its native leaves are
 * built without scores (see {@link NativeDocFilter}). It is eligible only where no score is needed, so
 * {@link #createWeight} rejects a {@link ScoreMode} that needs them. A query never matches through
 * {@link ScorerSupplier#get}; only the bulk path is supported.
 */
public final class DocFilterQuery extends Query implements Releasable {
    private static final Scorable CONSTANT_SCORE = new Scorable() {
        @Override
        public float score() {
            return 1f;
        }
    };

    private final Supplier<DocFilter> tree;
    private final int windowSize;
    private final String description;
    private final Set<OwnedTree> open = ConcurrentHashMap.newKeySet();

    public DocFilterQuery(Supplier<DocFilter> tree, int windowSize, String description) {
        if (windowSize <= 0) {
            throw new IllegalArgumentException("window size must be positive, got [" + windowSize + "]");
        }
        this.tree = tree;
        this.windowSize = windowSize;
        this.description = description;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) {
        if (scoreMode.needsScores()) {
            throw new IllegalArgumentException(
                "a doc filter query cannot produce scores, but was asked for score mode [" + scoreMode + "]"
            );
        }
        return new ConstantScoreWeight(this, boost) {
            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext context) {
                int maxDoc = context.reader().maxDoc();
                return new ScorerSupplier() {
                    @Override
                    public Scorer get(long leadCost) {
                        throw new UnsupportedOperationException("a doc filter query only runs through its bulk scorer");
                    }

                    @Override
                    public BulkScorer bulkScorer() {
                        OwnedTree owned = new OwnedTree(tree.get());
                        open.add(owned);
                        return new TreeBulkScorer(owned, context, windowSize);
                    }

                    @Override
                    public long cost() {
                        return maxDoc;
                    }
                };
            }

            @Override
            public boolean isCacheable(LeafReaderContext ctx) {
                return false;
            }
        };
    }

    @Override
    public void close() {
        Releasables.closeWhileHandlingException(open.toArray(OwnedTree[]::new));
    }

    @Override
    public void visit(QueryVisitor visitor) {
        visitor.visitLeaf(this);
    }

    @Override
    public String toString(String field) {
        return "DocFilterQuery[" + description + "]";
    }

    @Override
    public boolean equals(Object obj) {
        return this == obj;
    }

    @Override
    public int hashCode() {
        return System.identityHashCode(this);
    }

    /** A tree that is closed once, whether by its scorer or by the query, and forgets itself in the query when it is. */
    private final class OwnedTree implements Releasable {
        private final DocFilter root;
        private final AtomicBoolean closed = new AtomicBoolean();

        private OwnedTree(DocFilter root) {
            this.root = root;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                open.remove(this);
                root.close();
            }
        }
    }

    private static final class TreeBulkScorer extends BulkScorer {
        private final OwnedTree owned;
        private final LeafReaderContext leaf;
        private final int windowSize;
        private final FixedBitSet inPlay;
        private boolean exhausted;

        private TreeBulkScorer(OwnedTree owned, LeafReaderContext leaf, int windowSize) {
            this.owned = owned;
            this.leaf = leaf;
            this.windowSize = windowSize;
            this.inPlay = new FixedBitSet(windowSize);
        }

        @Override
        public int score(LeafCollector collector, Bits acceptDocs, int min, int max) throws IOException {
            if (exhausted) {
                return DocIdSetIterator.NO_MORE_DOCS;
            }
            if (owned.closed.get()) {
                throw new IllegalStateException("the doc filter tree was released before this scorer finished");
            }
            boolean completed = false;
            try {
                collector.setScorer(CONSTANT_SCORE);
                int maxDoc = leaf.reader().maxDoc();
                int end = Math.min(max, maxDoc);
                for (int from = min; from < end; from += windowSize) {
                    DocWindow window = new DocWindow(leaf, from, Math.min(end, from + windowSize));
                    DocFilterPass.putLiveDocsInPlay(window, acceptDocs, inPlay);
                    owned.root.filter(window, inPlay);
                    collector.collect(new BitSetDocIdStream(inPlay, from));
                }
                completed = true;
                if (end >= maxDoc) {
                    exhausted = true;
                    return DocIdSetIterator.NO_MORE_DOCS;
                }
                return end;
            } finally {
                if (completed == false) {
                    Releasables.closeWhileHandlingException(owned);
                } else if (exhausted) {
                    owned.close();
                }
            }
        }

        @Override
        public long cost() {
            return leaf.reader().maxDoc();
        }
    }
}
