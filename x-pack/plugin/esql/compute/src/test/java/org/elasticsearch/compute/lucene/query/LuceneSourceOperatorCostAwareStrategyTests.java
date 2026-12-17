/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KeywordField;
import org.apache.lucene.document.LatLonDocValuesField;
import org.apache.lucene.document.LatLonPoint;
import org.apache.lucene.document.LatLonShape;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.ShapeField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.geo.Circle;
import org.apache.lucene.geo.Rectangle;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.store.Directory;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.stream.LongStream;

import static org.elasticsearch.compute.lucene.query.LuceneSliceQueue.PartitioningStrategy.DOC;
import static org.elasticsearch.compute.lucene.query.LuceneSliceQueue.PartitioningStrategy.SEGMENT;
import static org.elasticsearch.compute.lucene.query.LuceneSliceQueue.PartitioningStrategy.SHARD;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * Tests {@link LuceneSourceOperator.Factory#autoStrategy(long)}, the cost-aware source strategy.
 *
 * <p>A <b>no-limit</b> scan (e.g. {@code STATS}) visits every matching doc, so it shares the cost-threshold rule with
 * count and TopN: a scan-heavy doc-values filter → {@link LuceneSliceQueue.PartitioningStrategy#DOC}; a cheap indexed
 * lookup, an empty result, or the low-cost side of the threshold → {@link LuceneSliceQueue.PartitioningStrategy#SEGMENT};
 * a costly multi-term clause → SEGMENT; {@code MatchAll} → DOC. A point clause (a range, a point set) is not costly here,
 * whether required or under {@code MUST_NOT}.
 *
 * <p>A <b>limited</b> scan (implicit {@code LIMIT}) keeps {@link LuceneSliceQueue.PartitioningStrategy#SHARD} for
 * costly-to-build clauses (BKD point ranges, multi-term), for indexed spatial queries (their scorers walk a BKD
 * tree, so a doc split repeats that walk), and for cheap / {@code MatchAll} queries that trivially early-terminate.
 * Only a scan-heavy non-costly filter (doc-values-only, cost ≥ threshold) is promoted to
 * {@link LuceneSliceQueue.PartitioningStrategy#DOC} because it visits ~maxDoc regardless of match density.
 * A no-limit indexed spatial query is not treated as costly and still follows the cost threshold.
 */
public class LuceneSourceOperatorCostAwareStrategyTests extends ESTestCase {

    private static final int NUM_DOCS = 200;
    private static final long MIN_COST_FOR_DOC = 10;

    private static final String GEO = "geo";
    private static final String GEO_DV = "geo_dv";
    private static final String GEO_SHAPE = "geo_shape";
    /** Covers every indexed point, so a distance query estimates at or above {@link #MIN_COST_FOR_DOC}. */
    private static final double WORLD_RADIUS_METERS = 20_000_000d;

    private Directory directory;
    private IndexReader reader;
    private Directory geoDirectory;
    private IndexReader geoReader;

    @Before
    public void initIndex() throws Exception {
        directory = newDirectory();
        try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
            for (int i = 0; i < NUM_DOCS; i++) {
                Document doc = new Document();
                doc.add(new KeywordField("kw", "v" + i, Field.Store.NO)); // unique -> a term matches a single doc
                doc.add(new SortedNumericDocValuesField("dv", i));         // doc-values only, no points -> scan
                doc.add(new LongPoint("pt", i));
                doc.add(new NumericDocValuesField("pt", i));
                writer.addDocument(doc);
            }
        }
        reader = DirectoryReader.open(directory);

        // Separate from the keyword/points index: one indexed point plus doc values, a doc-values-only field, and a
        // shape with doc values. Every point and shape is the origin, inside a world-sized circle and the test boxes,
        // so estimateDocCount is the doc count.
        geoDirectory = newDirectory();
        try (IndexWriter writer = new IndexWriter(geoDirectory, new IndexWriterConfig())) {
            for (int i = 0; i < NUM_DOCS; i++) {
                Document doc = new Document();
                doc.add(new LatLonPoint(GEO, 0, 0));
                doc.add(new LatLonDocValuesField(GEO, 0, 0));
                doc.add(new LatLonDocValuesField(GEO_DV, 0, 0));
                for (Field field : LatLonShape.createIndexableFields(GEO_SHAPE, 0, 0)) {
                    doc.add(field);
                }
                doc.add(LatLonShape.createDocValueField(GEO_SHAPE, 0, 0));
                writer.addDocument(doc);
            }
        }
        geoReader = DirectoryReader.open(geoDirectory);
    }

    @After
    public void closeIndex() throws Exception {
        IOUtils.close(reader, directory, geoReader, geoDirectory);
    }

    // --- no-limit (STATS): the cost threshold applies, same as TopN/count ---

    public void testStatsDocValuesScanPicksDoc() throws IOException {
        assertThat(pick(SortedNumericDocValuesField.newSlowRangeQuery("dv", 0, NUM_DOCS / 2), NO_LIMIT), equalTo(DOC));
    }

    public void testStatsCheapIndexedTermPicksSegment() throws IOException {
        // one matching doc -> cost below the threshold -> not worth DOC's per-slice overhead.
        assertThat(pick(new TermQuery(new Term("kw", "v7")), NO_LIMIT), equalTo(SEGMENT));
    }

    public void testStatsMatchAllPicksDoc() throws IOException {
        assertThat(pick(Queries.ALL_DOCS_INSTANCE, NO_LIMIT), equalTo(DOC));
    }

    public void testStatsMatchNonePicksSegment() throws IOException {
        assertThat(pick(Queries.NO_DOCS_INSTANCE, NO_LIMIT), equalTo(SEGMENT));
    }

    public void testStatsPointRangePicksDoc() throws IOException {
        // A point range is not costly for a no-limit scan, so DOC spreads the matches of a window over the drivers.
        Query range = LongPoint.newRangeQuery("pt", 0, NUM_DOCS / 2);
        assertCostlyAfterRewrite(range);
        assertThat(pick(range, NO_LIMIT), equalTo(DOC));
    }

    public void testStatsPointSetPicksSegment() throws IOException {
        // Each DOC slice would build the set over the whole segment again, and the cost estimate of a set spread over
        // the tree is high even when few docs match, so a point set keeps SEGMENT like a multi-term clause.
        Query set = LongPoint.newSetQuery("pt", LongStream.range(0, NUM_DOCS / 2).toArray());
        assertCostlyAfterRewrite(set);
        assertThat(pick(set, NO_LIMIT), equalTo(SEGMENT));
        Query absent = LongPoint.newSetQuery("pt", NUM_DOCS + 1, NUM_DOCS + 3, NUM_DOCS + 5);
        assertThat(pick(absent, NO_LIMIT), equalTo(SEGMENT));
    }

    public void testStatsPointRangeBelowCostThresholdPicksSegment() throws IOException {
        // The cost threshold still applies: the range is estimated at the docs of the segment, below this threshold.
        assertThat(pick(reader, LongPoint.newRangeQuery("pt", 0, NUM_DOCS / 2), NO_LIMIT, 10 * NUM_DOCS), equalTo(SEGMENT));
    }

    public void testStatsMultiTermClausePicksSegment() throws IOException {
        // Each DOC slice would enumerate the terms again, with or without a point clause next to it.
        Query wildcard = new WildcardQuery(new Term("kw", "v*"));
        assertThat(pick(wildcard, NO_LIMIT), equalTo(SEGMENT));
        Query withRange = new BooleanQuery.Builder().add(LongPoint.newRangeQuery("pt", 0, NUM_DOCS / 2), BooleanClause.Occur.FILTER)
            .add(wildcard, BooleanClause.Occur.FILTER)
            .build();
        assertThat(pick(withRange, NO_LIMIT), equalTo(SEGMENT));
    }

    public void testStatsNegatedPointClausesPickDoc() throws IOException {
        // A point clause under MUST_NOT only removes docs from a scan that the other clauses define.
        Query scan = SortedNumericDocValuesField.newSlowRangeQuery("dv", 0, NUM_DOCS / 2);
        Query negatedIndexOrDocValues = new IndexOrDocValuesQuery(
            LongPoint.newExactQuery("pt", 7),
            SortedNumericDocValuesField.newSlowExactQuery("pt", 7)
        );
        Query negatedConjunction = new BooleanQuery.Builder().add(
            LongPoint.newRangeQuery("pt", 1, NUM_DOCS - 1),
            BooleanClause.Occur.FILTER
        ).add(new TermQuery(new Term("kw", "v7")), BooleanClause.Occur.FILTER).build();
        for (Query negated : new Query[] { LongPoint.newRangeQuery("pt", 1, NUM_DOCS - 1), negatedIndexOrDocValues, negatedConjunction }) {
            Query query = new BooleanQuery.Builder().add(scan, BooleanClause.Occur.FILTER)
                .add(negated, BooleanClause.Occur.MUST_NOT)
                .build();
            assertCostlyAfterRewrite(query);
            assertThat(pick(query, NO_LIMIT), equalTo(DOC));
            // The cost threshold still applies.
            assertThat(pick(reader, query, NO_LIMIT, 10 * NUM_DOCS), equalTo(SEGMENT));
        }
    }

    public void testStatsNegatedPointSetPicksSegment() throws IOException {
        // A point set under MUST_NOT is still built over the whole segment in every DOC slice.
        Query query = new BooleanQuery.Builder().add(
            SortedNumericDocValuesField.newSlowRangeQuery("dv", 0, NUM_DOCS / 2),
            BooleanClause.Occur.FILTER
        ).add(LongPoint.newSetQuery("pt", LongStream.range(0, NUM_DOCS / 2).toArray()), BooleanClause.Occur.MUST_NOT).build();
        assertThat(pick(query, NO_LIMIT), equalTo(SEGMENT));
    }

    public void testStatsNegatedMultiTermClausePicksSegment() throws IOException {
        // A multi-term clause under MUST_NOT still enumerates the terms in every DOC slice.
        Query query = new BooleanQuery.Builder().add(
            SortedNumericDocValuesField.newSlowRangeQuery("dv", 0, NUM_DOCS / 2),
            BooleanClause.Occur.FILTER
        ).add(new WildcardQuery(new Term("kw", "v1*")), BooleanClause.Occur.MUST_NOT).build();
        assertThat(pick(query, NO_LIMIT), equalTo(SEGMENT));
    }

    /**
     * A detection rule with an exception list: a term that matches every doc and a time range that covers the whole shard, which
     * is rewritten away, and the exceptions under {@code MUST_NOT}. One is an {@code IndexOrDocValuesQuery} with a point branch,
     * another a plain point clause in a conjunction with selective terms. Nothing the scan needs is costly, so it takes DOC.
     */
    public void testStatsExceptionListUnderMustNotPicksDoc() throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                for (int i = 0; i < NUM_DOCS; i++) {
                    Document doc = new Document();
                    doc.add(new KeywordField("ds", "panw.panos", Field.Store.NO));
                    doc.add(new LongPoint("ts", i));
                    doc.add(new SortedNumericDocValuesField("ts", i));
                    doc.add(new LongPoint("ip", i % 100));
                    doc.add(new SortedNumericDocValuesField("ip", i % 100));
                    doc.add(new LongPoint("sev", i % 4));
                    doc.add(new KeywordField("rule", "r" + (i % 50), Field.Store.NO));
                    doc.add(new KeywordField("action", "a" + (i % 3), Field.Store.NO));
                    writer.addDocument(doc);
                }
            }
            try (IndexReader r = DirectoryReader.open(dir)) {
                Query ipException = new IndexOrDocValuesQuery(
                    LongPoint.newExactQuery("ip", 7),
                    SortedNumericDocValuesField.newSlowExactQuery("ip", 7)
                );
                Query severityException = new BooleanQuery.Builder().add(LongPoint.newExactQuery("sev", 3), BooleanClause.Occur.FILTER)
                    .add(new TermQuery(new Term("rule", "r3")), BooleanClause.Occur.FILTER)
                    .add(new TermQuery(new Term("action", "a1")), BooleanClause.Occur.FILTER)
                    .build();
                Query query = new BooleanQuery.Builder().add(new TermQuery(new Term("ds", "panw.panos")), BooleanClause.Occur.FILTER)
                    .add(
                        new IndexOrDocValuesQuery(
                            LongPoint.newRangeQuery("ts", 0, NUM_DOCS - 1),
                            SortedNumericDocValuesField.newSlowRangeQuery("ts", 0, NUM_DOCS - 1)
                        ),
                        BooleanClause.Occur.FILTER
                    )
                    .add(ipException, BooleanClause.Occur.MUST_NOT)
                    .add(severityException, BooleanClause.Occur.MUST_NOT)
                    .build();
                assertCostlyAfterRewrite(r, query);
                assertThat(pick(r, query, NO_LIMIT), equalTo(DOC));
            }
        }
    }

    // --- implicit limit: cost-aware, not always SHARD ---

    public void testLimitedDocValuesScanPicksDoc() throws IOException {
        // Doc-values-only filter (no BKD): cost ≈ maxDoc, so SHARD would scan ~maxDoc single-threaded.
        // The limit is unlikely to fire (very few matches), so parallelise with DOC instead.
        assertThat(pick(SortedNumericDocValuesField.newSlowRangeQuery("dv", 0, NUM_DOCS / 2), between(1, 1000)), equalTo(DOC));
    }

    public void testLimitedMatchAllPicksShard() throws IOException {
        // FROM foo | LIMIT N: MatchAll early-terminates immediately, keep low-overhead SHARD.
        assertThat(pick(Queries.ALL_DOCS_INSTANCE, between(1, 1000)), equalTo(SHARD));
    }

    public void testLimitedCheapTermPicksShard() throws IOException {
        // Term query: not costly to build, cost = 1 (below threshold) → SHARD.
        assertThat(pick(new TermQuery(new Term("kw", "v7")), between(1, 1000)), equalTo(SHARD));
    }

    public void testLimitedPointRangePicksShard() throws IOException {
        // BKD point range: costly to build, so keep SHARD — single shard-level BKD walk beats
        // one scorer-rebuild per segment when the limit fires early.
        assertThat(pick(LongPoint.newRangeQuery("pt", 0, NUM_DOCS / 2), between(1, 1000)), equalTo(SHARD));
    }

    // --- indexed spatial: limited scans stay SHARD; doc-values-only and no-limit do not ---

    public void testLimitedGeoDistancePicksShard() throws IOException {
        Query query = LatLonPoint.newDistanceQuery(GEO, 0, 0, WORLD_RADIUS_METERS);
        assertGeoCostAtLeastDocThreshold(query);
        assertThat(pick(geoReader, query, between(1, 1000)), equalTo(SHARD));
    }

    public void testLimitedGeoDistanceIndexOrDocValuesPicksShard() throws IOException {
        // Shape produced by GeoPointFieldMapper.geoShapeQuery when the field has points and doc values.
        Query query = new IndexOrDocValuesQuery(
            LatLonPoint.newDistanceQuery(GEO, 0, 0, WORLD_RADIUS_METERS),
            LatLonDocValuesField.newSlowDistanceQuery(GEO, 0, 0, WORLD_RADIUS_METERS)
        );
        assertGeoCostAtLeastDocThreshold(query);
        assertThat(pick(geoReader, query, between(1, 1000)), equalTo(SHARD));
    }

    public void testLimitedGeoDistanceAndDisjointPicksShard() throws IOException {
        // One indexed spatial clause is enough. The disjoint circle is elsewhere, so both clauses estimate
        // at or above the threshold; a low conjunction cost would stay SHARD even without the spatial check.
        Query query = new BooleanQuery.Builder().add(
            LatLonPoint.newDistanceQuery(GEO, 0, 0, WORLD_RADIUS_METERS),
            BooleanClause.Occur.FILTER
        )
            .add(
                LatLonPoint.newGeometryQuery(GEO, ShapeField.QueryRelation.DISJOINT, new Circle(50, 50, 1_000)),
                BooleanClause.Occur.FILTER
            )
            .build();
        assertGeoCostAtLeastDocThreshold(query);
        assertThat(pick(geoReader, query, between(1, 1000)), equalTo(SHARD));
    }

    public void testLimitedGeoShapeBoundingBoxPicksShard() throws IOException {
        // GeoShapeWithDocValuesFieldMapper builds this for a geo_shape field queried with an envelope: a single
        // Rectangle becomes a LatLonShapeBoundingBoxQuery, which walks the BKD tree like any other shape query.
        Query query = LatLonShape.newGeometryQuery(GEO_SHAPE, ShapeField.QueryRelation.INTERSECTS, new Rectangle(-10, 10, -10, 10));
        assertGeoCostAtLeastDocThreshold(query);
        assertThat(pick(geoReader, query, between(1, 1000)), equalTo(SHARD));
    }

    public void testLimitedGeoShapeBoundingBoxIndexOrDocValuesPicksShard() throws IOException {
        // Shape produced by GeoShapeWithDocValuesFieldMapper.geoShapeQuery when the field has points and doc values.
        Query query = new IndexOrDocValuesQuery(
            LatLonShape.newGeometryQuery(GEO_SHAPE, ShapeField.QueryRelation.INTERSECTS, new Rectangle(-10, 10, -10, 10)),
            LatLonShape.newSlowDocValuesBoxQuery(GEO_SHAPE, ShapeField.QueryRelation.INTERSECTS, -10, 10, -10, 10)
        );
        assertGeoCostAtLeastDocThreshold(query);
        assertThat(pick(geoReader, query, between(1, 1000)), equalTo(SHARD));
    }

    public void testLimitedGeoDocValuesDistancePicksDoc() throws IOException {
        Query query = LatLonDocValuesField.newSlowDistanceQuery(GEO_DV, 0, 0, WORLD_RADIUS_METERS);
        assertGeoCostAtLeastDocThreshold(query);
        assertThat(pick(geoReader, query, between(1, 1000)), equalTo(DOC));
    }

    public void testStatsGeoDistancePicksDoc() throws IOException {
        // No limit: the spatial class check must not leak into isCostlyToBuildScorer (that would pick SEGMENT).
        Query query = LatLonPoint.newDistanceQuery(GEO, 0, 0, WORLD_RADIUS_METERS);
        assertGeoCostAtLeastDocThreshold(query);
        assertThat(pick(geoReader, query, NO_LIMIT), equalTo(DOC));
    }

    private static final int NO_LIMIT = LuceneOperator.NO_LIMIT;

    private LuceneSliceQueue.PartitioningStrategy pick(Query query, int limit) throws IOException {
        return pick(reader, query, limit);
    }

    private LuceneSliceQueue.PartitioningStrategy pick(IndexReader indexReader, Query query, int limit) throws IOException {
        return pick(indexReader, query, limit, MIN_COST_FOR_DOC);
    }

    private LuceneSliceQueue.PartitioningStrategy pick(IndexReader indexReader, Query query, int limit, long minCostForDoc)
        throws IOException {
        ShardContext ctx = new LuceneSourceOperatorTests.MockShardContext(indexReader, 0);
        Query rewritten = new IndexSearcher(indexReader).rewrite(query);
        return LuceneSourceOperator.Factory.autoStrategy(minCostForDoc).pickStrategy(limit).apply(ctx, rewritten);
    }

    /** The general check still flags the query, so the no-limit rule is what lets it take DOC. */
    private void assertCostlyAfterRewrite(Query query) throws IOException {
        assertCostlyAfterRewrite(reader, query);
    }

    private static void assertCostlyAfterRewrite(IndexReader indexReader, Query query) throws IOException {
        Query rewritten = new IndexSearcher(indexReader).rewrite(query);
        assertTrue("expected a costly clause after rewrite: " + rewritten, LuceneSourceOperator.Factory.containsCostlyClause(rewritten));
    }

    private void assertGeoCostAtLeastDocThreshold(Query query) throws IOException {
        ShardContext ctx = new LuceneSourceOperatorTests.MockShardContext(geoReader, 0);
        Query rewritten = new IndexSearcher(geoReader).rewrite(query);
        assertThat(LuceneSourceOperator.Factory.queryCost(ctx, rewritten, Long.MAX_VALUE), greaterThanOrEqualTo(MIN_COST_FOR_DOC));
    }
}
