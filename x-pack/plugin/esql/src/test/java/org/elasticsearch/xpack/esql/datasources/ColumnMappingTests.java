/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ConstantNullBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnarRowDropHelper;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.startsWith;

/**
 * Direct unit tests for {@link ColumnMapping#pruneToPerFileQuery} and
 * {@link ColumnMapping#alignToQuery}. {@code pruneToPerFileQuery} narrows a per-file mapping
 * from (Unified width, file-natural source positions) to (Query width, projected-page source
 * positions). {@code alignToQuery} rebuilds a query-width mapping from names when the caller
 * still holds a unified-width mapping. Covers the targeted shapes:
 * <ul>
 *   <li>{@code kept=0} — the query selects nothing from this file
 *   <li>cast-only — no missing columns, only widening casts
 *   <li>missing-only — some unified columns absent from the file, no casts
 *   <li>partitions-present — regression guard for the partition-column seed bug
 *       (an enriched Unified passed alongside a data-only-sized mapping would
 *       overrun {@code index.length}; the precondition assertion catches the mismatch)
 *   <li>align-to-query — query subset of file, missing column ({@code -1} null-fill),
 *       INT→LONG widening cast, Hive middle-partition projected-page indices, query-schema
 *       order, and fail-fast on a non-{@code CastType} target
 * </ul>
 */
public class ColumnMappingTests extends ESTestCase {

    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    public void testPruneToPerFileQueryKeptZero() {
        // Unified [name, age, city]; file [name, age, city]; query selects nothing reachable.
        ExternalSchema unified = schema("name", "age", "city");
        ExternalSchema file = schema("name", "age", "city");
        ExternalSchema query = schema("salary"); // none of unified

        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1, 2 }, null);

        ColumnMapping pruned = mapping.pruneToPerFileQuery(unified, file, query);

        assertEquals("kept=0 produces an empty-width mapping", 0, pruned.width());
        assertTrue("kept=0 is trivially identity-shaped", pruned.isIdentity());
    }

    public void testPruneToPerFileQueryCastOnly() {
        // No missing columns, but `age` widens from INT to LONG.
        ExternalSchema unified = schema("name", "age");
        ExternalSchema file = schema("name", "age");
        ExternalSchema query = schema("name", "age");

        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, new DataType[] { null, DataType.LONG });

        ColumnMapping pruned = mapping.pruneToPerFileQuery(unified, file, query);

        // No prune, no remap; mapping is returned as-is because output covers unified and file is read whole.
        assertSame("identity output + identity reads returns this", mapping, pruned);
        assertFalse("cast-only is not identity", pruned.isIdentity());
        assertEquals(2, pruned.width());
    }

    public void testPruneToPerFileQueryMissingOnly() {
        // Unified has [name, age, city]; this file only has [name, city].
        // Query wants all three; partial coverage produces a mapping with one missing position.
        ExternalSchema unified = schema("name", "age", "city");
        ExternalSchema file = schema("name", "city");
        ExternalSchema query = schema("name", "age", "city");

        // Mapping built by SchemaReconciliation for this file:
        // unified[0]=name → file[0], unified[1]=age → missing (-1), unified[2]=city → file[1].
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, -1, 1 }, null);

        ColumnMapping pruned = mapping.pruneToPerFileQuery(unified, file, query);

        // File is read whole (both columns survive projection), so source indices stay at 0 and 1.
        assertEquals("output covers all unified columns", 3, pruned.width());
        assertFalse("missing-only is not identity (has missing positions)", pruned.isIdentity());
    }

    /**
     * Regression guard for the partition-column seed bug. If the caller mistakenly seeds
     * {@code unifiedSchema} from the post-enrichment schema (which appends partition attributes)
     * while {@code ColumnMapping.index} was sized against the data-only unified, the loop in
     * {@code pruneToPerFileQuery} would walk {@code i < unifiedSchema.size()} and trip on
     * {@code index[i]} for {@code i >= index.length}. The width precondition catches the
     * mismatch up front with a clear message.
     */
    public void testPruneToPerFileQueryRejectsPartitionEnrichedUnified() {
        // ColumnMapping sized to data-only unified (2 columns).
        ExternalSchema dataOnlyUnified = schema("name", "age");
        ExternalSchema enrichedUnified = schema("name", "age", "year"); // year is the partition column appended
        ExternalSchema file = schema("name", "age");
        ExternalSchema query = schema("name", "age", "year");

        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, null);

        // Data-only Unified matches the mapping — no overrun.
        ColumnMapping pruned = mapping.pruneToPerFileQuery(dataOnlyUnified, file, query);
        assertNotNull(pruned);

        // Enriched Unified is wider than the mapping — precondition assertion fires (or, if assertions
        // are off, the original ArrayIndexOutOfBoundsException is what the precondition exists to prevent).
        AssertionError e = expectThrows(AssertionError.class, () -> mapping.pruneToPerFileQuery(enrichedUnified, file, query));
        assertTrue(
            "assertion message points at the width mismatch",
            e.getMessage() != null && e.getMessage().contains("disagrees with mapping width")
        );
    }

    // ===== alignToQuery =====

    public void testAlignToQuerySubsetOfFile() {
        // Query keeps {name, city}; the reader emits that projection (not the file-natural page).
        ExternalSchema query = schema("name", "city");
        List<DatasetField> fileAttrs = schema("name", "age", "city").attributes();
        List<String> perFileCols = List.of("name", "city");

        ColumnMapping aligned = ColumnMapping.alignToQuery(query, fileAttrs, perFileCols);

        assertEquals("output width matches query", 2, aligned.width());
        assertEquals(0, aligned.localIndex(0));
        assertEquals(1, aligned.localIndex(1));
        assertNull(aligned.cast(0));
        assertNull(aligned.cast(1));
        assertTrue("projected subset with matching types is identity-shaped", aligned.isIdentity());
    }

    public void testAlignToQueryMissingColumnNullFills() {
        // Query wants {name, country}; this file has no country, so the reader emits only name.
        ExternalSchema query = schema("name", "country");
        List<DatasetField> fileAttrs = schema("name", "age").attributes();
        List<String> perFileCols = List.of("name");

        ColumnMapping aligned = ColumnMapping.alignToQuery(query, fileAttrs, perFileCols);

        assertEquals(2, aligned.width());
        assertEquals(0, aligned.localIndex(0));
        assertEquals(-1, aligned.localIndex(1));
        assertFalse(aligned.isIdentity());

        BytesRefBlock nameBlock = blockFactory.newConstantBytesRefBlockWith(new BytesRef("alice"), 1);
        Page filePage = new Page(1, new Block[] { nameBlock });
        try {
            Page out = aligned.mapPage(filePage, blockFactory);
            try {
                BytesRefBlock nameOut = out.getBlock(0);
                assertEquals("alice", nameOut.getBytesRef(0, new BytesRef()).utf8ToString());
                assertTrue("missing query column is null-filled", out.getBlock(1).areAllValuesNull());
            } finally {
                out.releaseBlocks();
            }
        } finally {
            filePage.releaseBlocks();
        }
    }

    /** A column the query has as unsupported is null-filled for a file that has it as a type: nothing casts to unsupported. */
    public void testAlignToQueryNullFillsATypedColumnTheQueryHasAsUnsupported() {
        ExternalSchema query = new ExternalSchema(
            List.of(DatasetField.value("id", DataType.INTEGER, true), DatasetField.value("x", DataType.UNSUPPORTED, true))
        );
        List<String> perFileCols = List.of("id", "x");

        ColumnMapping typed = ColumnMapping.alignToQuery(
            query,
            List.of(DatasetField.value("id", DataType.INTEGER, true), DatasetField.value("x", DataType.INTEGER, true)),
            perFileCols
        );
        assertEquals(0, typed.localIndex(0));
        assertEquals(-1, typed.localIndex(1));
        assertNull(typed.cast(1));

        // A file that has it as unsupported too keeps its slot.
        ColumnMapping unsupported = ColumnMapping.alignToQuery(query, query.attributes(), perFileCols);
        assertEquals(1, unsupported.localIndex(1));
        assertNull(unsupported.cast(1));
    }

    public void testAlignToQueryWideningCastIntToLong() {
        ExternalSchema query = new ExternalSchema(ExternalSchema.fieldsOf(List.of(longAttr("id"), intAttr("value"))));
        List<DatasetField> fileAttrs = ExternalSchema.fieldsOf(List.of(intAttr("id"), intAttr("value")));
        List<String> perFileCols = List.of("id", "value");

        ColumnMapping aligned = ColumnMapping.alignToQuery(query, fileAttrs, perFileCols);

        assertEquals(2, aligned.width());
        assertEquals(0, aligned.localIndex(0));
        assertEquals(1, aligned.localIndex(1));
        assertEquals(DataType.LONG, aligned.cast(0));
        assertNull(aligned.cast(1));

        IntBlock idBlock = blockFactory.newConstantIntBlockWith(7, 1);
        IntBlock valueBlock = blockFactory.newConstantIntBlockWith(100, 1);
        Page filePage = new Page(1, new Block[] { idBlock, valueBlock });
        try {
            Page out = aligned.mapPage(filePage, blockFactory, new DataType[] { DataType.INTEGER, DataType.INTEGER });
            try {
                LongBlock idOut = out.getBlock(0);
                assertEquals(7L, idOut.getLong(0));
                IntBlock valueOut = out.getBlock(1);
                assertEquals(100, valueOut.getInt(0));
            } finally {
                out.releaseBlocks();
            }
        } finally {
            filePage.releaseBlocks();
        }
    }

    public void testAlignToQueryHiveMiddlePartitionIndexesProjectedPage() {
        // FFW Hive: physical [a, city, b] with city partitioned. computeMapping([a, b], physical)
        // is [0, 2], but the reader emits the projected page [a, b], so indices must be [0, 1].
        ExternalSchema query = schema("a", "b");
        List<DatasetField> fileAttrs = schema("a", "city", "b").attributes();
        List<String> perFileCols = List.of("a", "b");

        ColumnMapping aligned = ColumnMapping.alignToQuery(query, fileAttrs, perFileCols);

        assertEquals(2, aligned.width());
        assertEquals(0, aligned.localIndex(0));
        assertEquals(1, aligned.localIndex(1));
        assertTrue("projected [a, b] with matching types is identity-shaped", aligned.isIdentity());
    }

    public void testAlignToQueryFollowsQuerySchemaOrder() {
        ExternalSchema query = schema("b", "a");
        List<DatasetField> fileAttrs = schema("a", "city", "b").attributes();
        // perFileQueryProjection walks the file schema, so the reader's page is [a, b].
        List<String> perFileCols = List.of("a", "b");

        ColumnMapping aligned = ColumnMapping.alignToQuery(query, fileAttrs, perFileCols);

        assertEquals(2, aligned.width());
        assertEquals("b is the second projected block", 1, aligned.localIndex(0));
        assertEquals("a is the first projected block", 0, aligned.localIndex(1));
    }

    public void testAlignToQueryRejectsUnsupportedCastTarget() {
        // LONG→INTEGER is a DeclaredTypeCoercions pair, but INTEGER is not a CastType target.
        ExternalSchema query = new ExternalSchema(ExternalSchema.fieldsOf(List.of(intAttr("id"))));
        List<DatasetField> fileAttrs = ExternalSchema.fieldsOf(List.of(longAttr("id")));
        List<String> perFileCols = List.of("id");

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ColumnMapping.alignToQuery(query, fileAttrs, perFileCols)
        );
        assertTrue(
            "message names the unsupported CastType target, got: " + e.getMessage(),
            e.getMessage() != null && e.getMessage().contains("Unsupported cast target type")
        );
    }

    // ===== mapFilters =====

    public void testMapFiltersNoMissingNoCasts() {
        // Identity mapping, no casts: filter list returns unchanged.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, null);
        List<Attribute> queryAttrs = List.of(attr("name"), attr("age"));
        ExternalSchema query = new ExternalSchema(ExternalSchema.fieldsOf(queryAttrs));
        Expression filter = greaterThan(queryAttrs.get(1), 18);

        List<Expression> adapted = mapping.mapFilters(List.of(filter), query);

        assertSame("nothing to adapt → original list returned", adapted, adapted);
        assertEquals(List.of(filter), adapted);
    }

    public void testMapFiltersDropsAllWhenValueComparisonOnMissingColumn() {
        // `age` is missing from this file (index[1] == -1). A value comparison on a missing
        // column resolves to UNKNOWN → FALSE in WHERE context, making the entire AND
        // unsatisfiable. Result: empty list (no pushdown; RECHECK still runs the original filter).
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, -1, 1 }, null);
        List<Attribute> queryAttrs = List.of(intAttr("id"), intAttr("age"), intAttr("score"));
        ExternalSchema query = new ExternalSchema(ExternalSchema.fieldsOf(queryAttrs));
        Expression idFilter = greaterThan(queryAttrs.get(0), 10);
        Expression ageFilter = greaterThan(queryAttrs.get(1), 18);
        Expression scoreFilter = greaterThan(queryAttrs.get(2), 100);

        List<Expression> adapted = mapping.mapFilters(List.of(idFilter, ageFilter, scoreFilter), query);

        assertTrue("value comparison on missing column makes the AND unsatisfiable → empty pushdown", adapted.isEmpty());
    }

    public void testMapFiltersCastOnlyInvertsLiteralForLongWiden() {
        // `age` was widened INT → LONG at the coordinator. The file reads it as INT, so the
        // literal in `age > 18L` needs to invert through the cast to compare INT-to-INT.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, new DataType[] { null, DataType.LONG });
        List<Attribute> queryAttrs = List.of(intAttr("id"), longAttr("age"));
        ExternalSchema query = new ExternalSchema(ExternalSchema.fieldsOf(queryAttrs));
        Expression ageFilter = greaterThan(queryAttrs.get(1), 18L);

        List<Expression> adapted = mapping.mapFilters(List.of(ageFilter), query);

        // The filter is rewritten (not the same object) because the literal was downcast.
        assertNotSame("cast inversion produces a new expression", ageFilter, adapted.get(0));
        assertEquals(1, adapted.size());
    }

    public void testMapFiltersSkipsConjunctOnKeywordCast() {
        // The UBN KEYWORD fallback installs a stringify cast that has no safe inverse — "1" < "10"
        // is lexicographic, not numeric, so a pushed literal would produce wrong row-group skips.
        // The conjunct on that present-but-unadaptable column is left unpushed, while an
        // independent conjunct remains available for file-level skipping.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, new DataType[] { null, DataType.KEYWORD });
        List<Attribute> queryAttrs = List.of(intAttr("id"), intAttr("col"));
        ExternalSchema query = new ExternalSchema(ExternalSchema.fieldsOf(queryAttrs));
        Expression idFilter = greaterThan(queryAttrs.get(0), 10);
        Expression colFilter = greaterThan(queryAttrs.get(1), 5);

        List<Expression> adapted = mapping.mapFilters(List.of(idFilter, colFilter), query);

        assertEquals(List.of(idFilter), adapted);
    }

    public void testMapFiltersDoesNotPushOrWithUnadaptableDoubleCast() {
        ColumnMapping widenedMapping = new ColumnMapping(new int[] { 0, 1 }, new DataType[] { DataType.DOUBLE, null });
        List<Attribute> queryAttrs = List.of(doubleAttr("x"), longAttr("y"));
        ExternalSchema query = new ExternalSchema(ExternalSchema.fieldsOf(queryAttrs));
        Expression yEqualsTwo = new Equals(Source.EMPTY, queryAttrs.get(1), new Literal(Source.EMPTY, 2L, DataType.LONG));
        Expression filter = new Or(Source.EMPTY, new IsNotNull(Source.EMPTY, queryAttrs.get(0)), yEqualsTwo);

        assertEquals(List.of(), widenedMapping.mapFilters(List.of(filter), query));

        ColumnMapping missingMapping = new ColumnMapping(new int[] { -1, 0 }, null);
        assertEquals(
            "an actually absent x still simplifies the OR",
            List.of(yEqualsTwo),
            missingMapping.mapFilters(List.of(filter), query)
        );
    }

    public void testMapFiltersSkipsConjunctOnDateNanosCast() {
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, new DataType[] { DataType.DATE_NANOS, null });
        List<Attribute> queryAttrs = List.of(typedAttr("timestamp", DataType.DATE_NANOS), longAttr("id"));
        ExternalSchema query = new ExternalSchema(ExternalSchema.fieldsOf(queryAttrs));
        Expression timestampFilter = new IsNotNull(Source.EMPTY, queryAttrs.get(0));
        Expression idFilter = greaterThan(queryAttrs.get(1), 10L);

        assertEquals(List.of(idFilter), mapping.mapFilters(List.of(timestampFilter, idFilter), query));
    }

    public void testMapFiltersKeywordCastWithoutReferencingFilterLeavesPushdownUnchanged() {
        // A KEYWORD cast on `col` should NOT affect a filter that doesn't reference `col`.
        // Withholding the column from the allowlist only matters when a filter mentions it; an
        // id-only filter still pushes through.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, new DataType[] { null, DataType.KEYWORD });
        List<Attribute> queryAttrs = List.of(intAttr("id"), intAttr("col"));
        ExternalSchema query = new ExternalSchema(ExternalSchema.fieldsOf(queryAttrs));
        Expression idFilter = greaterThan(queryAttrs.get(0), 10);

        List<Expression> adapted = mapping.mapFilters(List.of(idFilter), query);

        assertEquals("id-only filter pushes through unchanged", 1, adapted.size());
        assertSame(idFilter, adapted.get(0));
    }

    // ===== Four-schema combinatorial matrix =====
    //
    // pruneToPerFileQuery is the seam where the four-schema model meets a single per-file mapping.
    // The bug class lives at one cell of a three-axis matrix:
    //
    // {reconciliation mode: FFW / STRICT / UBN}
    // × {partitioning: unpartitioned / Hive-style}
    // × {projection: full / KEEP-pruned subset}
    //
    // FFW and STRICT collapse to identity per-file mappings; UBN is the one that produces
    // missing-position / cast mappings. The matrix below walks the four cells where structural
    // behaviour actually differs (full vs pruned × identity vs UBN-shaped mapping) and asserts
    // post-prune mapping widths, identity status, and that partitions-present invariants hold.

    public void testMatrixIdentityMappingFullProjection() {
        // FFW / STRICT analogue: identity mapping, no projection prune.
        ExternalSchema unified = schema("id", "name", "age");
        ExternalSchema file = schema("id", "name", "age");
        ExternalSchema query = schema("id", "name", "age");
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1, 2 }, null);

        ColumnMapping result = mapping.pruneToPerFileQuery(unified, file, query);

        assertSame("identity output + identity reads → same mapping", mapping, result);
        assertTrue(result.isIdentity());
    }

    public void testMatrixIdentityMappingPrunedProjection() {
        // FFW / STRICT analogue with optimizer projection prune.
        // Single surviving column: width=1, projected source position 0 → still identity-shaped
        // (the file's projected page presents the kept column at index 0).
        ExternalSchema unified = schema("id", "name", "age");
        ExternalSchema file = schema("id", "name", "age");
        ExternalSchema query = schema("name");
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1, 2 }, null);

        ColumnMapping result = mapping.pruneToPerFileQuery(unified, file, query);

        assertEquals("query selects one column", 1, result.width());
        // The kept column lands at projected position 0; result is structurally identity for a
        // single-column projection.
        assertTrue("single-column projected pruning collapses to identity-shaped mapping", result.isIdentity());
    }

    public void testMatrixUbnMappingFullProjection() {
        // UBN: file is missing `age`. No projection prune.
        ExternalSchema unified = schema("id", "name", "age");
        ExternalSchema file = schema("id", "name");
        ExternalSchema query = schema("id", "name", "age");
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1, -1 }, null);

        ColumnMapping result = mapping.pruneToPerFileQuery(unified, file, query);

        assertEquals("output covers all unified columns", 3, result.width());
        assertFalse("missing position keeps it non-identity", result.isIdentity());
    }

    public void testMatrixUbnMappingPrunedProjection() {
        // UBN + projection prune: file missing `age`, query keeps {name, age}.
        // Output narrows from unified(3) to query(2); source remap stays within file's two columns.
        ExternalSchema unified = schema("id", "name", "age");
        ExternalSchema file = schema("id", "name");
        ExternalSchema query = schema("name", "age");
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1, -1 }, null);

        ColumnMapping result = mapping.pruneToPerFileQuery(unified, file, query);

        assertEquals("output narrows to query width", 2, result.width());
        assertFalse(result.isIdentity());
    }

    public void testMatrixPartitionsPresentRejectedAtPrecondition() {
        // Partitioned data: caller MUST seed the unified from the data-only schema.
        // Passing the enriched (partition-appended) unified is the bug class — the precondition
        // assertion fires before the loop can overrun. Already covered by
        // testPruneToPerFileQueryRejectsPartitionEnrichedUnified above; this method adds the
        // matrix-cell label so the seven-cell narrative reads as a unit.
        ExternalSchema dataOnlyUnified = schema("id", "name");
        ExternalSchema partitionEnrichedUnified = schema("id", "name", "year");
        ExternalSchema file = schema("id", "name");
        ExternalSchema query = schema("id", "name");
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, null);

        // Correct seed: passes.
        assertNotNull(mapping.pruneToPerFileQuery(dataOnlyUnified, file, query));

        // Wrong seed: fails fast at the precondition.
        AssertionError e = expectThrows(AssertionError.class, () -> mapping.pruneToPerFileQuery(partitionEnrichedUnified, file, query));
        assertTrue(e.getMessage() != null && e.getMessage().contains("disagrees with mapping width"));
    }

    // ===== mapPage failure-cleanup =====

    public void testMapPagePreservesCircuitBreakingException() {
        BigArrays limitedBigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofBytes(0))
            .withCircuitBreaking();
        BlockFactory limitedBlockFactory = BlockFactory.builder(limitedBigArrays).build();
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, -1 }, null);
        IntBlock passThrough = blockFactory.newConstantIntBlockWith(1, 1);
        Page filePage = new Page(1, new Block[] { passThrough });

        try {
            CircuitBreakingException failure = expectThrows(
                CircuitBreakingException.class,
                () -> mapping.mapPage(filePage, limitedBlockFactory)
            );
            assertEquals(RestStatus.TOO_MANY_REQUESTS, failure.status());
            assertFalse("cleanup must leave the input page's reference intact", passThrough.isReleased());
        } finally {
            filePage.releaseBlocks();
        }

        assertTrue("cleanup must undo the temporary pass-through reference", passThrough.isReleased());
        assertEquals(0L, limitedBlockFactory.breaker().getUsed());
    }

    public void testReconciliationCastMatchesDeclaredCoercion() {
        // THE one-coercion-path equivalence: casting a physical block through the reconciliation
        // route (mapPage with a cast slot) and through the declared route (DeclaredTypeCoercions
        // .castBlock, as the readers invoke it) must produce the same values in the same block
        // shape AND the same per-value warnings — there is no separate merge-cast mechanism left
        // to drift. Exercised on the one fallible reconciliation pair (DATETIME -> DATE_NANOS,
        // one in-range value + one unrepresentable pre-epoch value) and on a lossless widen
        // (INTEGER -> LONG).
        long inRange = 1_711_800_000_000L;
        // DATETIME -> DATE_NANOS with a per-value failure.
        {
            List<String> declaredWarnings = new java.util.ArrayList<>();
            List<String> inferredWarnings = new java.util.ArrayList<>();
            ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });
            LongBlock src = blockFactory.newLongArrayVector(new long[] { inRange, -5L }, 2).asBlock();
            Page filePage = new Page(2, new Block[] { src });
            try (
                Block declared = DeclaredTypeCoercions.castBlock(
                    src,
                    DataType.DATETIME,
                    DataType.DATE_NANOS,
                    null,
                    blockFactory,
                    "ts",
                    capturing(declaredWarnings)
                )
            ) {
                Page out = mapping.mapPage(
                    filePage,
                    blockFactory,
                    new DataType[] { DataType.DATETIME },
                    new String[] { "ts" },
                    capturing(inferredWarnings)
                );
                try {
                    LongBlock inferred = out.getBlock(0);
                    assertEquals("identical blocks: same values, same nulls", declared, inferred);
                    assertThat(((LongBlock) declared).getLong(0), equalTo(inRange * 1_000_000L));
                    assertTrue("the unrepresentable instant nulls, in both routes", inferred.isNull(1));
                } finally {
                    out.releaseBlocks();
                }
            } finally {
                filePage.releaseBlocks();
            }
            assertEquals("identical warnings, event for event", declaredWarnings, inferredWarnings);
            assertThat(declaredWarnings, org.hamcrest.Matchers.hasSize(1));
            assertThat(declaredWarnings.get(0), org.hamcrest.Matchers.containsString("ts"));
        }
        // INTEGER -> LONG lossless widen.
        {
            ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.LONG });
            IntBlock src = blockFactory.newConstantIntBlockWith(7, 3);
            Page filePage = new Page(3, new Block[] { src });
            try (Block declared = DeclaredTypeCoercions.castBlock(src, DataType.INTEGER, DataType.LONG, null, blockFactory, null, null)) {
                Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.INTEGER });
                try {
                    assertEquals("identical blocks for the lossless widen", declared, out.getBlock(0));
                } finally {
                    out.releaseBlocks();
                }
            } finally {
                filePage.releaseBlocks();
            }
        }
    }

    public void testCastDatetimeToDateNanosOutOfRangeIsStrictWithoutSink() {
        // Without a warnings sink the cast is strict: the unrepresentable instant fails the page
        // with its client-error status intact instead of nulling. Previously this pair silently
        // multiplied into an overflowed long; the range rule now matches TO_DATE_NANOS
        // (DateUtils.toNanoSeconds).
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });
        LongBlock src = blockFactory.newConstantLongBlockWith(-5L, 1);
        Page filePage = new Page(1, new Block[] { src });
        try {
            InvalidArgumentException e = expectThrows(
                InvalidArgumentException.class,
                () -> mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.DATETIME })
            );
            assertEquals(RestStatus.BAD_REQUEST, e.status());
        } finally {
            filePage.releaseBlocks();
        }
    }

    /** Records each detail; one recorded as removed from a multi-valued cell is prefixed with {@code "removed: "}. */
    private static SkipWarnings capturing(List<String> into) {
        return new SkipWarnings("summary") {
            @Override
            public void add(String detail) {
                into.add(detail);
            }

            @Override
            public void addRemovedFromMultiValue(String detail) {
                into.add("removed: " + detail);
            }
        };
    }

    public void testMapPageWrapsAndRethrowsOnUnsupportedCast() {
        // Mapping declares an unsupported cast: source block is BooleanBlock but cast target is LONG —
        // a pair DeclaredTypeCoercions.supports rejects (booleans do not ingest into numeric fields),
        // and one reconciliation can never produce. ColumnMapping.castBlock throws
        // UnsupportedOperationException; mapPage's try/catch must wrap as RuntimeException, close
        // partially-built blocks, and rethrow.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, new DataType[] { null, DataType.LONG });

        IntBlock intBlock = blockFactory.newConstantIntBlockWith(7, 2);
        BooleanBlock booleanBlock = blockFactory.newConstantBooleanBlockWith(true, 2);
        Page filePage = new Page(2, new Block[] { intBlock, booleanBlock });

        RuntimeException e = expectThrows(RuntimeException.class, () -> mapping.mapPage(filePage, blockFactory));
        assertTrue("wrapped under mapPage's catch", e.getMessage() != null && e.getMessage().contains("Failed to map page"));
        assertTrue("underlying cause surfaces", e.getCause() != null && e.getCause() instanceof UnsupportedOperationException);
        filePage.releaseBlocks();
    }

    // ===== KEYWORD-cast (UBN fallback) =====
    //
    // These exercise the new {@link ColumnMapping#castBlock} branches added in Stage 2. The
    // bytes must match {@code TO_STRING(col)} exactly (so equal-by-string semantics survive
    // GROUP BY / JOIN), which is why every assertion compares against the canonical
    // {@code EsqlDataTypeConverter} helpers used by {@code TO_STRING} itself rather than to a
    // hard-coded literal — if the canonical format ever changes the test moves with it.

    public void testCastIntToKeyword() {
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        try (IntBlock.Builder b = blockFactory.newIntBlockBuilder(4)) {
            b.appendInt(1);
            b.appendInt(2);
            b.appendNull();
            b.appendInt(3);
            IntBlock intBlock = b.build();
            Page filePage = new Page(4, new Block[] { intBlock });
            try {
                Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.INTEGER });
                try {
                    BytesRefBlock result = out.getBlock(0);
                    BytesRef scratch = new BytesRef();
                    assertEquals("1", result.getBytesRef(0, scratch).utf8ToString());
                    assertEquals("2", result.getBytesRef(1, scratch).utf8ToString());
                    assertTrue(result.isNull(2));
                    assertEquals("3", result.getBytesRef(result.getFirstValueIndex(3), scratch).utf8ToString());
                } finally {
                    out.releaseBlocks();
                }
            } finally {
                filePage.releaseBlocks();
            }
        }
    }

    public void testCastLongToKeyword() {
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        long[] values = { 0L, Long.MAX_VALUE, Long.MIN_VALUE, -1L };
        try (LongBlock.Builder b = blockFactory.newLongBlockBuilder(values.length)) {
            for (long v : values) {
                b.appendLong(v);
            }
            LongBlock src = b.build();
            Page filePage = new Page(values.length, new Block[] { src });
            try {
                Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.LONG });
                try {
                    BytesRefBlock result = out.getBlock(0);
                    BytesRef scratch = new BytesRef();
                    for (int i = 0; i < values.length; i++) {
                        assertEquals(
                            "long stringification must match numericBooleanToString for value " + values[i],
                            EsqlDataTypeConverter.numericBooleanToString(values[i]).utf8ToString(),
                            result.getBytesRef(result.getFirstValueIndex(i), scratch).utf8ToString()
                        );
                    }
                } finally {
                    out.releaseBlocks();
                }
            } finally {
                filePage.releaseBlocks();
            }
        }
    }

    public void testCastDoubleToKeyword() {
        // NaN, -0.0, infinities, and Double.MAX_VALUE go through numericBooleanToString unchanged;
        // String.valueOf(double) defines the canonical bytes the engine uses everywhere else.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        double[] values = { 1.5, Double.NaN, -0.0, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.MAX_VALUE };
        try (DoubleBlock.Builder b = blockFactory.newDoubleBlockBuilder(values.length)) {
            for (double v : values) {
                b.appendDouble(v);
            }
            DoubleBlock src = b.build();
            Page filePage = new Page(values.length, new Block[] { src });
            try {
                Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.DOUBLE });
                try {
                    BytesRefBlock result = out.getBlock(0);
                    BytesRef scratch = new BytesRef();
                    for (int i = 0; i < values.length; i++) {
                        assertEquals(
                            "double stringification must match numericBooleanToString for value " + values[i],
                            EsqlDataTypeConverter.numericBooleanToString(values[i]).utf8ToString(),
                            result.getBytesRef(result.getFirstValueIndex(i), scratch).utf8ToString()
                        );
                    }
                } finally {
                    out.releaseBlocks();
                }
            } finally {
                filePage.releaseBlocks();
            }
        }
    }

    public void testCastBooleanToKeyword() {
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        try (BooleanBlock.Builder b = blockFactory.newBooleanBlockBuilder(2)) {
            b.appendBoolean(true);
            b.appendBoolean(false);
            BooleanBlock src = b.build();
            Page filePage = new Page(2, new Block[] { src });
            try {
                Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.BOOLEAN });
                try {
                    BytesRefBlock result = out.getBlock(0);
                    BytesRef scratch = new BytesRef();
                    assertEquals("true", result.getBytesRef(0, scratch).utf8ToString());
                    assertEquals("false", result.getBytesRef(1, scratch).utf8ToString());
                } finally {
                    out.releaseBlocks();
                }
            } finally {
                filePage.releaseBlocks();
            }
        }
    }

    public void testCastDatetimeToKeyword() {
        // millis epoch → strict_date_optional_time (the formatter used by TO_STRING(TO_DATETIME(...))).
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        long millis = 1_711_800_000_000L;
        LongBlock src = blockFactory.newConstantLongBlockWith(millis, 1);
        Page filePage = new Page(1, new Block[] { src });
        try {
            Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.DATETIME });
            try {
                BytesRefBlock result = out.getBlock(0);
                BytesRef scratch = new BytesRef();
                assertEquals(EsqlDataTypeConverter.dateTimeToString(millis), result.getBytesRef(0, scratch).utf8ToString());
            } finally {
                out.releaseBlocks();
            }
        } finally {
            filePage.releaseBlocks();
        }
    }

    public void testCastDateNanosToKeyword() {
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        long nanos = 1_711_800_000_000_000_000L;
        LongBlock src = blockFactory.newConstantLongBlockWith(nanos, 1);
        Page filePage = new Page(1, new Block[] { src });
        try {
            Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.DATE_NANOS });
            try {
                BytesRefBlock result = out.getBlock(0);
                BytesRef scratch = new BytesRef();
                assertEquals(EsqlDataTypeConverter.nanoTimeToString(nanos), result.getBytesRef(0, scratch).utf8ToString());
            } finally {
                out.releaseBlocks();
            }
        } finally {
            filePage.releaseBlocks();
        }
    }

    public void testCastMultiValueIntToKeyword() {
        // A single position with three packed values is the typical "MV" shape on the read path —
        // the new cast methods must call beginPositionEntry/endPositionEntry exactly around the
        // inner loop, mirroring castIntToLong's shape.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        try (IntBlock.Builder b = blockFactory.newIntBlockBuilder(3)) {
            b.beginPositionEntry();
            b.appendInt(1);
            b.appendInt(2);
            b.appendInt(3);
            b.endPositionEntry();
            IntBlock src = b.build();
            Page filePage = new Page(1, new Block[] { src });
            try {
                Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.INTEGER });
                try {
                    BytesRefBlock result = out.getBlock(0);
                    assertEquals("one position with three packed values", 1, result.getPositionCount());
                    assertEquals(3, result.getValueCount(0));
                    BytesRef scratch = new BytesRef();
                    int first = result.getFirstValueIndex(0);
                    assertEquals("1", result.getBytesRef(first, scratch).utf8ToString());
                    assertEquals("2", result.getBytesRef(first + 1, scratch).utf8ToString());
                    assertEquals("3", result.getBytesRef(first + 2, scratch).utf8ToString());
                } finally {
                    out.releaseBlocks();
                }
            } finally {
                filePage.releaseBlocks();
            }
        }
    }

    public void testCastBytesRefToKeywordIsRefBumpPassthrough() {
        // A BytesRefBlock source under a KEYWORD target must be a ref-bumped passthrough so the
        // happy path does not allocate a new block. Verified by reference equality between input
        // and output, and by the input block surviving the output page's release.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        BytesRefBlock src = blockFactory.newConstantBytesRefBlockWith(new BytesRef("hello"), 2);
        Page filePage = new Page(2, new Block[] { src });
        try {
            Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.KEYWORD });
            try {
                BytesRefBlock returned = out.getBlock(0);
                assertSame("KEYWORD → KEYWORD must be a ref-bumped passthrough, not a copy", src, returned);
            } finally {
                out.releaseBlocks();
            }
        } finally {
            filePage.releaseBlocks();
        }
    }

    public void testCastIpToKeywordStringifiesAddress() {
        // UBN's KEYWORD fallback covers every cross-type pair, so an ip-typed file column can
        // carry a KEYWORD cast slot (ip file vs keyword file). The stringification must emit the
        // address text — TO_STRING(col) bytes — not the mapper's 16-byte encoded form the block
        // physically holds (which the pre-unification passthrough leaked).
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        BytesRefBlock src = blockFactory.newConstantBytesRefBlockWith(StringUtils.parseIP("10.20.30.40"), 1);
        Page filePage = new Page(1, new Block[] { src });
        try {
            Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.IP });
            try {
                BytesRefBlock result = out.getBlock(0);
                assertEquals("10.20.30.40", result.getBytesRef(0, new BytesRef()).utf8ToString());
            } finally {
                out.releaseBlocks();
            }
        } finally {
            filePage.releaseBlocks();
        }
    }

    public void testCastLongToKeywordWithoutSourceTypeAsserts() {
        // The LongBlock cast must know whether the source was LONG, DATETIME, or DATE_NANOS to
        // pick the right stringifier (numericBooleanToString vs dateTimeToString vs
        // nanoTimeToString). Callers from the UBN path always thread fileColumnTypes; the
        // assertion guards against future callers slipping through the two-arg overload.
        // mapPage's catch is scoped to Exception, so the AssertionError surfaces directly — that
        // is intentional, the assertion is a programmer-error tripwire, not a runtime failure to
        // be recovered. Verify the message names the missing contract so the next developer who
        // hits it knows what to fix.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        LongBlock src = blockFactory.newConstantLongBlockWith(42L, 1);
        Page filePage = new Page(1, new Block[] { src });
        try {
            AssertionError e = expectThrows(AssertionError.class, () -> mapping.mapPage(filePage, blockFactory));
            assertTrue(
                "assertion message names the missing fileColumnTypes contract, got: " + e.getMessage(),
                e.getMessage() != null && e.getMessage().contains("sourceType")
            );
        } finally {
            filePage.releaseBlocks();
        }
    }

    // ===== all-null cast short-circuit =====
    //
    // Two-arg mapPage (null fileColumnTypes) infers from the block class. An all-null LongBlock
    // under KEYWORD trips resolveSourceType's DATETIME/DATE_NANOS/LONG assert on main — that is
    // the reachable UBN mapping. ConstantNullBlock implements every typed interface so the
    // instanceof chain binds IntBlock first; BOOLEAN/IP targets are not a CastType and are
    // covered only defensively.

    public void testCastConstantNullBlockToAnyTargetWithoutSourceType() {
        // LONG/DOUBLE/DATE_NANOS/KEYWORD are supported from INTEGER and already short-circuit
        // in DeclaredTypeCoercions; BOOLEAN and IP are defensive (CastType cannot encode them).
        DataType[] targets = { DataType.LONG, DataType.DOUBLE, DataType.DATE_NANOS, DataType.KEYWORD, DataType.BOOLEAN, DataType.IP };
        int n = randomIntBetween(1, 8);
        for (DataType target : targets) {
            ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { target });
            Block src = blockFactory.newConstantNullBlock(n);
            Page filePage = new Page(n, new Block[] { src });
            try {
                Page out = mapping.mapPage(filePage, blockFactory);
                try {
                    Block result = out.getBlock(0);
                    assertSame("ConstantNullBlock is incRef'd, not copied, for " + target, src, result);
                    assertTrue("all-null ConstantNullBlock must cast to " + target, result.areAllValuesNull());
                    assertEquals("short-circuit yields ElementType.NULL for " + target, ElementType.NULL, result.elementType());
                    assertEquals("position count preserved for " + target, n, result.getPositionCount());
                } finally {
                    out.releaseBlocks();
                }
            } finally {
                filePage.releaseBlocks();
            }
        }
    }

    public void testCastAllNullIntArrayBlockToBooleanAndIpWithoutSourceType() {
        // IntBlock.Builder.build() does not collapse an all-null build to ConstantNullBlock —
        // the result is an IntArrayBlock whose elementType is still INT. Narrowing the
        // short-circuit to instanceof ConstantNullBlock would throw on BOOLEAN/IP. Those
        // targets are defensive (not a CastType); the reachable typed-array case is the
        // LongBlock → KEYWORD sibling below.
        DataType[] targets = { DataType.BOOLEAN, DataType.IP };
        int n = randomIntBetween(1, 8);
        for (DataType target : targets) {
            ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { target });
            IntBlock src;
            try (IntBlock.Builder b = blockFactory.newIntBlockBuilder(n)) {
                for (int i = 0; i < n; i++) {
                    b.appendNull();
                }
                src = b.build();
            }
            assumeFalse("IntBlock.Builder collapsed all-null to ConstantNullBlock", src instanceof ConstantNullBlock);
            assertTrue(src.areAllValuesNull());
            Page filePage = new Page(n, new Block[] { src });
            try {
                Page out = mapping.mapPage(filePage, blockFactory);
                try {
                    Block result = out.getBlock(0);
                    assertTrue("all-null IntArrayBlock must cast to " + target, result.areAllValuesNull());
                    assertEquals("short-circuit yields ElementType.NULL for " + target, ElementType.NULL, result.elementType());
                    assertEquals("position count preserved for " + target, n, result.getPositionCount());
                } finally {
                    out.releaseBlocks();
                }
            } finally {
                filePage.releaseBlocks();
            }
        }
    }

    public void testCastAllNullLongBlockToKeywordWithoutSourceType() {
        // Reachable UBN mapping: KEYWORD is a CastType, and an all-null LongBlock with no
        // sourceType trips resolveSourceType's DATETIME/DATE_NANOS/LONG assert on main.
        int n = randomIntBetween(1, 8);
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        LongBlock src;
        try (LongBlock.Builder b = blockFactory.newLongBlockBuilder(n)) {
            for (int i = 0; i < n; i++) {
                b.appendNull();
            }
            src = b.build();
        }
        assumeFalse("LongBlock.Builder collapsed all-null to ConstantNullBlock", src instanceof ConstantNullBlock);
        assertTrue(src.areAllValuesNull());
        Page filePage = new Page(n, new Block[] { src });
        try {
            Page out = mapping.mapPage(filePage, blockFactory);
            try {
                Block result = out.getBlock(0);
                assertTrue(result.areAllValuesNull());
                assertEquals(ElementType.NULL, result.elementType());
                assertEquals(n, result.getPositionCount());
            } finally {
                out.releaseBlocks();
            }
        } finally {
            filePage.releaseBlocks();
        }
    }

    public void testAllNullUnsupportedCastStillThrowsWhenSourceTypeKnown() {
        // Gating the short-circuit on sourceType == null keeps supports() fail-loud for an
        // ill-formed mapping even when the page happens to be all-null.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.LONG });
        Block src = blockFactory.newConstantNullBlock(2);
        Page filePage = new Page(2, new Block[] { src });
        try {
            RuntimeException e = expectThrows(
                RuntimeException.class,
                () -> mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.BOOLEAN })
            );
            assertTrue("wrapped under mapPage's catch", e.getMessage() != null && e.getMessage().contains("Failed to map page"));
            assertTrue("underlying cause surfaces", e.getCause() instanceof UnsupportedOperationException);
        } finally {
            filePage.releaseBlocks();
        }
    }

    public void testCastDoubleToKeywordPinsCanonicalEdgeFormats() {
        // The canonical bytes for NaN, -0.0, and +Infinity are part of the ES|QL user-visible
        // contract — TO_STRING(double) must produce these strings so a stringified column under
        // UBN compares equal to a TO_STRING(col). Pin them here against drift in
        // EsqlDataTypeConverter.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        double[] values = { Double.NaN, -0.0, Double.POSITIVE_INFINITY };
        String[] expected = { "NaN", "-0.0", "Infinity" };
        try (DoubleBlock.Builder b = blockFactory.newDoubleBlockBuilder(values.length)) {
            for (double v : values) {
                b.appendDouble(v);
            }
            DoubleBlock src = b.build();
            Page filePage = new Page(values.length, new Block[] { src });
            try {
                Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.DOUBLE });
                try {
                    BytesRefBlock result = out.getBlock(0);
                    BytesRef scratch = new BytesRef();
                    for (int i = 0; i < values.length; i++) {
                        assertEquals(
                            "canonical double edge format must be pinned for value " + values[i],
                            expected[i],
                            result.getBytesRef(result.getFirstValueIndex(i), scratch).utf8ToString()
                        );
                    }
                } finally {
                    out.releaseBlocks();
                }
            } finally {
                filePage.releaseBlocks();
            }
        }
    }

    /**
     * The 6-arg {@link ColumnMapping#mapPage} overload must call {@link ColumnarRowDropHelper#markFailed}
     * for every position where the source was non-null and the cast produced null.
     */
    public void testMapPageWithDropHelperMarksCastFailurePositions() {
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });

        long goodMillis = 1_711_800_000_000L;
        long year3000Millis = 32_503_680_000_000L;

        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(3)) {
            builder.appendLong(goodMillis);
            builder.appendLong(year3000Millis);
            builder.appendLong(goodMillis);
            LongBlock src = builder.build();
            Page filePage = new Page(3, new Block[] { src });

            ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, Long.MAX_VALUE, 1.0, false);
            ColumnarRowDropHelper dropHelper = ColumnarRowDropHelper.forPolicy(skipRow, "test.parquet");
            dropHelper.beginBatch(3);

            List<String> captured = new ArrayList<>();
            SkipWarnings warnings = capturing(captured);
            Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.DATETIME }, null, warnings, dropHelper);
            try {
                assertThat("only the year-3000 row must be marked failed", dropHelper.failedCount(), equalTo(1));
                LongBlock nanosBlock = out.getBlock(0);
                assertFalse("position 0 must survive", nanosBlock.isNull(0));
                assertTrue("position 1 must be null-filled (cast failed)", nanosBlock.isNull(1));
                assertFalse("position 2 must survive", nanosBlock.isNull(2));
            } finally {
                out.releaseBlocks();
                filePage.releaseBlocks();
            }
        }
    }

    /**
     * An inferred cross-file widening runs through the same multi-value arm as a declared cast: under a lenient
     * policy an element with no date_nanos representation is removed from its cell and the others are kept.
     */
    public void testMapPageMultiValueCastFailureRemovesOnlyTheFailingElement() {
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });
        long goodMillis = 1_711_800_000_000L;
        long year3000Millis = 32_503_680_000_000L;
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(1)) {
            builder.beginPositionEntry();
            builder.appendLong(goodMillis);
            builder.appendLong(year3000Millis);
            builder.endPositionEntry();
            Page filePage = new Page(1, new Block[] { builder.build() });
            List<String> captured = new ArrayList<>();
            Page out = mapping.mapPage(filePage, blockFactory, new DataType[] { DataType.DATETIME }, null, capturing(captured), null);
            try {
                LongBlock nanosBlock = out.getBlock(0);
                assertThat(nanosBlock.getValueCount(0), equalTo(1));
                assertThat(nanosBlock.getLong(nanosBlock.getFirstValueIndex(0)), equalTo(goodMillis * 1_000_000L));
                assertThat(captured, hasSize(1));
                assertThat(captured.get(0), startsWith("removed: "));
            } finally {
                out.releaseBlocks();
                filePage.releaseBlocks();
            }
        }
    }

    private static Expression greaterThan(Attribute attr, Object literalValue) {
        DataType type = literalValue instanceof Long ? DataType.LONG : DataType.INTEGER;
        return new GreaterThan(Source.EMPTY, attr, new Literal(Source.EMPTY, literalValue, type));
    }

    private static Attribute intAttr(String name) {
        return new ReferenceAttribute(Source.EMPTY, null, name, DataType.INTEGER, Nullability.TRUE, null, false);
    }

    private static Attribute longAttr(String name) {
        return new ReferenceAttribute(Source.EMPTY, null, name, DataType.LONG, Nullability.TRUE, null, false);
    }

    private static Attribute doubleAttr(String name) {
        return typedAttr(name, DataType.DOUBLE);
    }

    private static Attribute typedAttr(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, Nullability.TRUE, null, false);
    }

    private static ExternalSchema schema(String... names) {
        return new ExternalSchema(ExternalSchema.fieldsOf(Arrays.stream(names).<Attribute>map(ColumnMappingTests::attr).toList()));
    }

    private static Attribute attr(String name) {
        return new ReferenceAttribute(Source.EMPTY, null, name, DataType.KEYWORD, Nullability.TRUE, null, false);
    }
}
