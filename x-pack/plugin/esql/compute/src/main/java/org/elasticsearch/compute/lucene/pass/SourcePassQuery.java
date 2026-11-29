/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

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
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Runs a {@link PassStage} tree as a Lucene query, so a source operator reads the docs that pass it through its ordinary
 * {@link BulkScorer} path. The bulk scorer cuts the requested range into windows, lets the tree reject docs in each, and
 * hands the survivors to the collector as one {@code DocIdStream}.
 * <p>
 * A tree keeps per-segment state and is not thread safe, so every bulk scorer builds its own from {@code tree}. A query
 * built from a function of {@link DriverContext} is shared by all drivers of a shard and builds each tree for the driver
 * whose {@link SourcePassScope} is bound on the calling thread; building one with no scope bound fails.
 * <p>
 * Lucene gives a {@link BulkScorer} no release hook, and a source operator drops its scorers without telling them. A
 * scorer therefore closes its tree once its segment is exhausted or a call fails. A scorer that stops earlier, because
 * the operator reached its limit or was cancelled, leaves its tree open, and so does a scorer that was built and never
 * used. The owner of a tree closes it when it is done: the bound {@link SourcePassScope} if there is one, otherwise this
 * query. Closing is idempotent.
 * <p>
 * The query is a filter, not a scorer: every doc it passes has the constant score {@code 1}, and its native leaves are
 * built without scores (see {@link NativeStage}). It is eligible only where no score is needed, so
 * {@link #createWeight} rejects a {@link ScoreMode} that needs them. A query never matches through
 * {@link ScorerSupplier#get}; only the bulk path is supported.
 */
public final class SourcePassQuery extends Query implements Releasable {
    private static final Scorable CONSTANT_SCORE = new Scorable() {
        @Override
        public float score() {
            return 1f;
        }
    };

    private final Function<DriverContext, PassStage> tree;
    private final boolean needsDriver;
    private final int windowSize;
    private final String description;
    private final OpenTrees open = new OpenTrees();

    public SourcePassQuery(Supplier<PassStage> tree, int windowSize, String description) {
        this(ignored -> tree.get(), false, windowSize, description);
    }

    public SourcePassQuery(Function<DriverContext, PassStage> tree, int windowSize, String description) {
        this(tree, true, windowSize, description);
    }

    private SourcePassQuery(Function<DriverContext, PassStage> tree, boolean needsDriver, int windowSize, String description) {
        if (windowSize <= 0) {
            throw new IllegalArgumentException("window size must be positive, got [" + windowSize + "]");
        }
        this.tree = tree;
        this.needsDriver = needsDriver;
        this.windowSize = windowSize;
        this.description = description;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) {
        if (scoreMode.needsScores()) {
            throw new IllegalArgumentException(
                "a source pass query cannot produce scores, but was asked for score mode [" + scoreMode + "]"
            );
        }
        return new ConstantScoreWeight(this, boost) {
            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext context) {
                int maxDoc = context.reader().maxDoc();
                return new ScorerSupplier() {
                    @Override
                    public Scorer get(long leadCost) {
                        throw new UnsupportedOperationException("a source pass query only runs through its bulk scorer");
                    }

                    @Override
                    public BulkScorer bulkScorer() {
                        return newScorer(context);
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

    private TreeBulkScorer newScorer(LeafReaderContext context) {
        SourcePassScope scope = SourcePassScope.current();
        if (needsDriver && scope == null) {
            throw new IllegalStateException("a source pass tree needs the driver that builds it, but no scope is bound");
        }
        OpenTrees owner = scope == null ? open : scope.open();
        OwnedTree owned = new OwnedTree(tree.apply(scope == null ? null : scope.driverContext()), owner);
        owner.add(owned);
        CarriesColumns carrier = scope != null && owned.root instanceof CarriesColumns carries ? carries : null;
        if (carrier != null) {
            scope.carriedTypes(carrier.carriedTypes());
        }
        return new TreeBulkScorer(owned, context, windowSize, scope, carrier);
    }

    @Override
    public void close() {
        open.closeAll();
    }

    @Override
    public void visit(QueryVisitor visitor) {
        visitor.visitLeaf(this);
    }

    @Override
    public String toString(String field) {
        return "SourcePassQuery[" + description + "]";
    }

    @Override
    public boolean equals(Object obj) {
        return this == obj;
    }

    @Override
    public int hashCode() {
        return System.identityHashCode(this);
    }

    /** A tree that is closed once, whether by its scorer or by its owner, and forgets itself in the owner when it is. */
    private static final class OwnedTree implements Releasable {
        private final PassStage root;
        private final OpenTrees owner;
        private final AtomicBoolean closed = new AtomicBoolean();

        private OwnedTree(PassStage root, OpenTrees owner) {
            this.root = root;
            this.owner = owner;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                owner.remove(this);
                root.close();
            }
        }
    }

    private static final class TreeBulkScorer extends BulkScorer {
        private final OwnedTree owned;
        private final LeafReaderContext leaf;
        private final int windowSize;
        private final FixedBitSet inPlay;
        private final SourcePassScope scope;
        private final CarriesColumns carrier;
        private boolean exhausted;

        private TreeBulkScorer(OwnedTree owned, LeafReaderContext leaf, int windowSize, SourcePassScope scope, CarriesColumns carrier) {
            this.owned = owned;
            this.leaf = leaf;
            this.windowSize = windowSize;
            this.inPlay = new FixedBitSet(windowSize);
            this.scope = scope;
            this.carrier = carrier;
        }

        @Override
        public int score(LeafCollector collector, Bits acceptDocs, int min, int max) throws IOException {
            if (exhausted) {
                return DocIdSetIterator.NO_MORE_DOCS;
            }
            if (owned.closed.get()) {
                throw new IllegalStateException("the source pass tree was released before this scorer finished");
            }
            boolean completed = false;
            try {
                collector.setScorer(CONSTANT_SCORE);
                int maxDoc = leaf.reader().maxDoc();
                int end = Math.min(max, maxDoc);
                for (int from = min; from < end; from += windowSize) {
                    DocWindow window = new DocWindow(leaf, from, Math.min(end, from + windowSize));
                    PassRunner.putLiveDocsInPlay(window, acceptDocs, inPlay);
                    owned.root.filter(window, inPlay);
                    if (carrier != null && inPlay.scanIsEmpty() == false) {
                        scope.carry(carrier.carry(window, PassRunner.docsInPlay(inPlay, window.from())));
                    }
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
