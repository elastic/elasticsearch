/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnarRowDropHelper;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElements;
import org.elasticsearch.xpack.esql.datasources.spi.SharedErrorBudget;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.parser.ParsingException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.startsWith;

public class SchemaAdaptingIteratorTests extends ESTestCase {

    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    public void testIdentityPassThrough() {
        List<DatasetField> schema = List.of(attr("a", DataType.INTEGER), attr("b", DataType.KEYWORD));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, null);

        IntBlock aBlock = blockFactory.newConstantIntBlockWith(42, 3);
        Block bBlock = blockFactory.newConstantBytesRefBlockWith(new BytesRef("hello"), 3);
        Page inputPage = new Page(3, new Block[] { aBlock, bBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), schema, mapping, blockFactory)) {
            assertTrue(iter.hasNext());
            Page result = iter.next();
            assertThat(result.getPositionCount(), equalTo(3));
            assertThat(result.getBlockCount(), equalTo(2));

            IntBlock resultA = result.getBlock(0);
            assertThat(resultA.getInt(0), equalTo(42));

            assertFalse(iter.hasNext());
        }
    }

    public void testColumnReorder() {
        List<DatasetField> unified = List.of(attr("b", DataType.KEYWORD), attr("a", DataType.INTEGER));
        ColumnMapping mapping = new ColumnMapping(new int[] { 1, 0 }, null);

        IntBlock aBlock = blockFactory.newConstantIntBlockWith(10, 2);
        Block bBlock = blockFactory.newConstantBytesRefBlockWith(new BytesRef("x"), 2);
        Page inputPage = new Page(2, new Block[] { aBlock, bBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            Page result = iter.next();
            assertThat(result.getBlockCount(), equalTo(2));

            IntBlock resultA = result.getBlock(1);
            assertThat(resultA.getInt(0), equalTo(10));
        }
    }

    public void testMissingColumnNullFill() {
        List<DatasetField> unified = List.of(attr("a", DataType.INTEGER), attr("missing", DataType.LONG), attr("b", DataType.KEYWORD));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, -1, 1 }, null);

        IntBlock aBlock = blockFactory.newConstantIntBlockWith(1, 4);
        Block bBlock = blockFactory.newConstantBytesRefBlockWith(new BytesRef("v"), 4);
        Page inputPage = new Page(4, new Block[] { aBlock, bBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            Page result = iter.next();
            assertThat(result.getBlockCount(), equalTo(3));
            assertThat(result.getPositionCount(), equalTo(4));

            Block nullBlock = result.getBlock(1);
            assertTrue(nullBlock.isNull(0));
            assertTrue(nullBlock.isNull(3));
        }
    }

    public void testCastIntToLong() {
        List<DatasetField> unified = List.of(attr("val", DataType.LONG));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.LONG });

        IntBlock intBlock = blockFactory.newConstantIntBlockWith(123, 2);
        Page inputPage = new Page(2, new Block[] { intBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            Page result = iter.next();
            LongBlock longBlock = result.getBlock(0);
            assertThat(longBlock.getLong(0), equalTo(123L));
            assertThat(longBlock.getLong(1), equalTo(123L));
        }
    }

    public void testCastIntToDouble() {
        List<DatasetField> unified = List.of(attr("val", DataType.DOUBLE));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DOUBLE });

        IntBlock intBlock = blockFactory.newConstantIntBlockWith(42, 3);
        Page inputPage = new Page(3, new Block[] { intBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            Page result = iter.next();
            DoubleBlock doubleBlock = result.getBlock(0);
            assertThat(doubleBlock.getDouble(0), equalTo(42.0));
            assertThat(doubleBlock.getDouble(2), equalTo(42.0));
        }
    }

    public void testCastDatetimeToDateNanos() {
        List<DatasetField> unified = List.of(attr("ts", DataType.DATE_NANOS));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });

        long millisValue = 1711800000000L;
        LongBlock datetimeBlock = blockFactory.newConstantLongBlockWith(millisValue, 2);
        Page inputPage = new Page(2, new Block[] { datetimeBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            Page result = iter.next();
            LongBlock nanosBlock = result.getBlock(0);
            assertThat(nanosBlock.getLong(0), equalTo(millisValue * 1_000_000L));
            assertThat(nanosBlock.getLong(1), equalTo(millisValue * 1_000_000L));
        }
    }

    // --- UNION_BY_NAME explicit-scenario tests ---
    //
    // In UBN, the planner builds a unified schema across all files (e.g. [a, b, c]) and each file
    // has its own local physical schema (e.g. [a, b]). The reader honors the file-local schema
    // verbatim and emits a page in that local shape; the SchemaAdaptingIterator then applies the
    // ColumnMapping recipe to produce a page in the unified shape. The three UBN-specific recipe
    // operations are: null-fill for columns missing from the file, reorder when the file's column
    // order differs from unified, and widening cast when the file's local type is narrower than
    // unified. The tests below name each scenario explicitly, plus one combined scenario.

    /**
     * UBN scenario — missing column. File-local schema is [a, b]; unified is [a, b, c].
     * ColumnMapping marks c as missing (localIndex = -1). Adapter null-fills c.
     */
    public void testUnionByNameMissingColumn() {
        List<DatasetField> unified = List.of(attr("a", DataType.INTEGER), attr("b", DataType.KEYWORD), attr("c", DataType.LONG));
        // Reader emits a page in file-local layout [a, b]; mapping says c is missing.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1, -1 }, null);

        IntBlock aBlock = blockFactory.newConstantIntBlockWith(7, 3);
        Block bBlock = blockFactory.newConstantBytesRefBlockWith(new BytesRef("hello"), 3);
        Page inputPage = new Page(3, new Block[] { aBlock, bBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            Page result = iter.next();
            assertThat(result.getBlockCount(), equalTo(3));
            assertThat(result.getPositionCount(), equalTo(3));

            IntBlock resultA = result.getBlock(0);
            assertThat(resultA.getInt(0), equalTo(7));
            Block resultC = result.getBlock(2);
            for (int i = 0; i < 3; i++) {
                assertTrue("missing column c must be null at position " + i, resultC.isNull(i));
            }
        }
    }

    /**
     * UBN scenario — reordered columns. File-local schema is [b, a]; unified is [a, b].
     * ColumnMapping says a is at local index 1, b is at local index 0.
     */
    public void testUnionByNameReorderedColumns() {
        List<DatasetField> unified = List.of(attr("a", DataType.INTEGER), attr("b", DataType.KEYWORD));
        // File emits [b, a]; mapping reorders to [a, b] for unified output.
        ColumnMapping mapping = new ColumnMapping(new int[] { 1, 0 }, null);

        Block bBlock = blockFactory.newConstantBytesRefBlockWith(new BytesRef("greetings"), 2);
        IntBlock aBlock = blockFactory.newConstantIntBlockWith(99, 2);
        Page inputPage = new Page(2, new Block[] { bBlock, aBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            Page result = iter.next();
            assertThat(result.getBlockCount(), equalTo(2));
            IntBlock resultA = result.getBlock(0);
            assertThat(resultA.getInt(0), equalTo(99));
            assertThat(resultA.getInt(1), equalTo(99));
        }
    }

    /**
     * UBN scenario — widening cast. File-local has a:INTEGER; unified has a:LONG.
     * ColumnMapping casts INT → LONG.
     */
    public void testUnionByNameWideningIntToLong() {
        List<DatasetField> unified = List.of(attr("a", DataType.LONG));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.LONG });

        IntBlock aBlock = blockFactory.newConstantIntBlockWith(2_000_000_001, 2);
        Page inputPage = new Page(2, new Block[] { aBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            Page result = iter.next();
            LongBlock longA = result.getBlock(0);
            assertThat(longA.getLong(0), equalTo(2_000_000_001L));
            assertThat(longA.getLong(1), equalTo(2_000_000_001L));
        }
    }

    /**
     * UBN scenario — all three recipe operations in one file. File-local schema is [b, a_int];
     * unified is [a:LONG, b:KEYWORD, c:KEYWORD]. Mapping reorders (a at local 1, b at local 0),
     * widens (a INT → LONG), and null-fills (c missing).
     */
    public void testUnionByNameMixedReorderMissingAndWidening() {
        List<DatasetField> unified = List.of(attr("a", DataType.LONG), attr("b", DataType.KEYWORD), attr("c", DataType.KEYWORD));
        // unified[0]=a → local 1 with cast to LONG; unified[1]=b → local 0, no cast; unified[2]=c → missing.
        ColumnMapping mapping = new ColumnMapping(new int[] { 1, 0, -1 }, new DataType[] { DataType.LONG, null, null });

        Block bBlock = blockFactory.newConstantBytesRefBlockWith(new BytesRef("x"), 2);
        IntBlock aBlock = blockFactory.newConstantIntBlockWith(123_456, 2);
        Page inputPage = new Page(2, new Block[] { bBlock, aBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            Page result = iter.next();
            assertThat(result.getBlockCount(), equalTo(3));
            assertThat(result.getPositionCount(), equalTo(2));

            // a widened from INT to LONG, reordered from local position 1 to unified position 0.
            LongBlock resultA = result.getBlock(0);
            assertThat(resultA.getLong(0), equalTo(123_456L));

            // b kept as KEYWORD, reordered from local position 0 to unified position 1.
            Block resultB = result.getBlock(1);
            assertFalse(resultB.isNull(0));

            // c missing from file, null-filled at unified position 2.
            Block resultC = result.getBlock(2);
            assertTrue(resultC.isNull(0));
            assertTrue(resultC.isNull(1));
        }
    }

    public void testEmptyPage() {
        List<DatasetField> unified = List.of(attr("a", DataType.INTEGER), attr("b", DataType.LONG));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, -1 }, null);

        IntBlock emptyBlock = blockFactory.newConstantIntBlockWith(0, 0);
        Page inputPage = new Page(0, new Block[] { emptyBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            Page result = iter.next();
            assertThat(result.getPositionCount(), equalTo(0));
            assertThat(result.getBlockCount(), equalTo(2));
        }
    }

    public void testMemoryCleanupOnFailure() {
        List<DatasetField> unified = List.of(attr("a", DataType.INTEGER), attr("b", DataType.LONG));
        // VERSION is the cast target because this test only needs *a* failing cast: it pins that the blocks built
        // before the failure are released, not any particular pair's support status. VERSION is not a declarable
        // type and has no coercion arm, so it cannot drift into the supported set and quietly stop failing — which
        // is exactly what happened to the INTEGER -> DATE_NANOS pair this used to rely on.
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, 1 }, new DataType[] { null, DataType.VERSION });

        IntBlock intBlock1 = blockFactory.newConstantIntBlockWith(1, 2);
        IntBlock intBlock2 = blockFactory.newConstantIntBlockWith(2, 2);
        Page inputPage = new Page(2, new Block[] { intBlock1, intBlock2 });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, blockFactory)) {
            RuntimeException e = expectThrows(RuntimeException.class, iter::next);
            assertThat(e.getMessage(), containsString("Failed to map page"));
        }
    }

    public void testCloseDelegation() {
        List<DatasetField> unified = List.of(attr("a", DataType.INTEGER));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, null);

        AtomicBoolean closed = new AtomicBoolean(false);
        CloseableIterator<Page> delegate = new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public Page next() {
                throw new NoSuchElementException();
            }

            @Override
            public void close() {
                closed.set(true);
            }
        };

        SchemaAdaptingIterator iter = new SchemaAdaptingIterator(delegate, unified, mapping, blockFactory);
        assertFalse(closed.get());
        iter.close();
        assertTrue(closed.get());
    }

    /**
     * Mirrors production usage: full attributes include partition columns appended after
     * data columns, but only the data prefix is passed to SchemaAdaptingIterator (callers
     * derive the data-attribute view from their own attribute list, not from the mapping).
     * <p>
     * Mapping {@code {1, 0}} means the file emits blocks in [name, id] order; the adapter
     * reorders to the unified [id, name] order. The input page therefore carries nameBlock
     * at local position 0 and idBlock at local position 1.
     */
    public void testDataColumnSubListWithPartitionSuffix() {
        List<DatasetField> dataColumns = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        // mapping[0]=1: output slot 0 (id) comes from local slot 1; mapping[1]=0: output slot 1 (name) from local slot 0.
        ColumnMapping mapping = new ColumnMapping(new int[] { 1, 0 }, null);

        // File emits [name, id] — name at local position 0, id at local position 1.
        Block nameBlock = blockFactory.newConstantBytesRefBlockWith(new BytesRef("Alice"), 2);
        IntBlock idBlock = blockFactory.newConstantIntBlockWith(7, 2);
        Page inputPage = new Page(2, new Block[] { nameBlock, idBlock });

        List<DatasetField> fullAttributes = List.of(
            attr("id", DataType.INTEGER),
            attr("name", DataType.KEYWORD),
            attr("year", DataType.INTEGER)
        );
        List<DatasetField> subList = fullAttributes.subList(0, dataColumns.size());
        assertThat(subList.size(), equalTo(2));

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), subList, mapping, blockFactory)) {
            Page result = iter.next();
            assertThat(result.getBlockCount(), equalTo(2));
            assertThat(result.getPositionCount(), equalTo(2));

            // Output slot 0 is id (from local slot 1 = idBlock).
            IntBlock resultId = result.getBlock(0);
            assertThat(resultId.getInt(0), equalTo(7));
        }
    }

    /**
     * Collision regression: a Hive partition key ({@code year}) shadows a same-named physical
     * column. On the data node the unified attributes are [id, value, year] with {@code year} the
     * appended partition column; the file-backed mapping is data-only (width 2). The factory must
     * pass the data-only view ({@code dataAttributesOf(attrs, {"year"})}, width 2) — not the full
     * width-3 attribute list — so the size-vs-width guard does not misfire. Pairs with
     * {@link #testConstructorRejectsMismatchedSchemaSize}, the negative case.
     */
    public void testCollisionDataOnlySchemaMatchesMappingWidth() {
        List<Attribute> fullAttributes = List.of(
            referenceAttribute("id", DataType.INTEGER),
            referenceAttribute("value", DataType.KEYWORD),
            referenceAttribute("year", DataType.INTEGER) // partition column appended at tail; shadows a physical 'year'
        );
        // Mirrors AsyncExternalSourceOperatorFactory#queryDataSchema: data-only, partition excluded.
        List<DatasetField> dataOnly = ExternalSchema.dataAttributesOf(fullAttributes, Set.of("year")).attributes();
        assertThat(dataOnly.size(), equalTo(2));

        // Non-identity mapping (reorder) so adaptSchema does not short-circuit; width matches data-only.
        ColumnMapping mapping = new ColumnMapping(new int[] { 1, 0 }, null);

        Block valueBlock = blockFactory.newConstantBytesRefBlockWith(new BytesRef("alpha"), 2);
        IntBlock idBlock = blockFactory.newConstantIntBlockWith(7, 2);
        // File-natural order is [value, id]; mapping reorders to the unified [id, value].
        Page inputPage = new Page(2, new Block[] { valueBlock, idBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), dataOnly, mapping, blockFactory)) {
            Page result = iter.next();
            assertThat(result.getBlockCount(), equalTo(2));
            assertThat(result.getPositionCount(), equalTo(2));
            IntBlock resultId = result.getBlock(0);
            assertThat(resultId.getInt(0), equalTo(7));
        }
    }

    /**
     * Verifies the constructor rejects a schema whose size doesn't match the mapping's
     * column count. This guards against accidentally passing the full column list
     * (including partition columns) instead of just the data column prefix.
     */
    public void testConstructorRejectsMismatchedSchemaSize() {
        List<DatasetField> threeColumnSchema = List.of(attr("a", DataType.INTEGER), attr("b", DataType.KEYWORD), attr("c", DataType.LONG));
        ColumnMapping twoColumnMapping = new ColumnMapping(new int[] { 0, 1 }, null);

        CloseableIterator<Page> emptyIter = new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public Page next() {
                throw new NoSuchElementException();
            }

            @Override
            public void close() {}
        };

        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> new SchemaAdaptingIterator(emptyIter, threeColumnSchema, twoColumnMapping, blockFactory)
        );
        assertThat(ex.getMessage(), containsString("output schema size [3] does not match mapping width [2]"));
        assertThat(ex.getMessage(), containsString("partition columns"));
    }

    /**
     * Regression test for a latent thread-affinity bug. {@link SchemaAdaptingIterator} runs on
     * the producer side of {@link AsyncExternalSourceBuffer} (a generic-pool thread draining
     * pages from the format reader); the driver pins its own thread on the driver-local
     * {@link LocalCircuitBreaker} via {@link LocalCircuitBreaker#assertBeginRunLoop()}. If the
     * iterator were given the driver-local {@link BlockFactory}, its null-fill allocations
     * would trip {@link LocalCircuitBreaker#assertSingleThread()} (debug builds) and silently
     * corrupt the breaker's reserved-bytes accounting (production: assertions stripped).
     * <p>
     * The test pins a {@link LocalCircuitBreaker} to a sentinel "driver" thread, then runs
     * {@link SchemaAdaptingIterator#next()} from the test thread:
     * <ul>
     *   <li>Passing the driver-local factory must trip {@code assertSingleThread} — proving the
     *   pattern is dangerous and the test catches accidental regressions.</li>
     *   <li>Passing the root factory must succeed — proving the production wiring in
     *   {@link AsyncExternalSourceOperatorFactory#adaptSchema} is exactly what's needed.</li>
     * </ul>
     */
    public void testNullFillFromProducerThreadRequiresRootBlockFactory() throws Exception {
        assumeTrue("requires assertions enabled (-ea) to detect the producer-thread race", assertionsEnabled());

        // Tracking BigArrays (asserts no leaks at close), root factory shared across both cases.
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(1)).withCircuitBreaking();
        CircuitBreaker rootBreaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        BlockFactory rootFactory = BlockFactory.builder(bigArrays).breaker(rootBreaker).build();
        LocalCircuitBreaker driverLocalBreaker = new LocalCircuitBreaker(rootBreaker, 0, 0);
        BlockFactory driverFactory = rootFactory.newChildFactory(driverLocalBreaker);

        // Pin the driver-local breaker to a "driver" thread that simulates Driver.run(). We
        // call assertBeginRunLoop on a short-lived worker; activeThread is set to that worker
        // and never cleared, so it stays != this test thread — exactly the production race
        // shape (consumer/driver thread != producer thread).
        Thread setup = new Thread(() -> assertTrue(driverLocalBreaker.assertBeginRunLoop()), "setup-pin-driver-breaker");
        setup.start();
        setup.join();

        try {
            // 1. Buggy wiring: driver-local factory on a thread != the pinned active thread must
            // trip assertSingleThread on the very first allocation (the null-fill).
            AssertionError ae = expectThrows(AssertionError.class, () -> runNullFillOnCurrentThread(rootFactory, driverFactory));
            assertThat(ae.getMessage(), containsString("Local breaker must be accessed by a single thread"));

            // 2. Fixed wiring: root factory has no thread affinity, so the same flow succeeds.
            Page result = runNullFillOnCurrentThread(rootFactory, rootFactory);
            try {
                assertThat(result.getBlockCount(), equalTo(2));
                assertThat(result.getPositionCount(), equalTo(4));
                Block nullBlock = result.getBlock(0);
                for (int i = 0; i < 4; i++) {
                    assertTrue("missing column must be null at position " + i, nullBlock.isNull(i));
                }
            } finally {
                result.releaseBlocks();
            }
        } finally {
            // assertEndRunLoop just clears activeThread; close() then sees null and is happy.
            assertTrue(driverLocalBreaker.assertEndRunLoop());
            driverLocalBreaker.close();
            assertThat("root breaker must reset to zero after release", rootBreaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * Builds a fresh input page using {@code readerFactory} and runs the adapter's {@code
     * next()} on the current thread, with {@code adapterFactory} for null-fill. Re-throws any
     * {@link AssertionError} the iterator surfaces (including ones the iterator's own
     * {@code catch (Exception)} would not catch — they propagate naturally).
     */
    private static Page runNullFillOnCurrentThread(BlockFactory readerFactory, BlockFactory adapterFactory) {
        // File-local schema is [a]; unified is [missing, a]. The null-fill at unified index 0
        // must be allocated BEFORE the incRef at unified index 1, so when assertSingleThread
        // trips on the very first allocation no partial state has been built up — the outer
        // finally simply releases filePage and we exit cleanly with no ref-counted leak.
        List<DatasetField> unified = List.of(attr("missing", DataType.LONG), attr("a", DataType.INTEGER));
        ColumnMapping mapping = new ColumnMapping(new int[] { -1, 0 }, null);

        IntBlock aBlock = readerFactory.newConstantIntBlockWith(1, 4);
        Page inputPage = new Page(4, new Block[] { aBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), unified, mapping, adapterFactory)) {
            return iter.next();
        }
    }

    // --- Block type validation tests ---

    /**
     * A reader that emits an IntBlock for a LONG column (the identity-mapping shape of issue #1399)
     * must fail immediately with the column name and both element types — not with a bare
     * ClassCastException somewhere inside the compute engine.
     */
    public void testBlockTypeMismatchIdentityMappingThrowsWithColumnName() {
        List<DatasetField> schema = List.of(attr("emp_no", DataType.LONG));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, null); // identity, no cast

        IntBlock wrongBlock = blockFactory.newConstantIntBlockWith(42, 2); // INT, not LONG
        Page inputPage = new Page(2, new Block[] { wrongBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), schema, mapping, blockFactory)) {
            IllegalStateException ex = expectThrows(IllegalStateException.class, iter::next);
            assertThat(ex.getMessage(), containsString("column [emp_no]"));
            assertThat(ex.getMessage(), containsString("INT"));
            assertThat(ex.getMessage(), containsString("LONG"));
        }
    }

    /**
     * Same mismatch on the non-identity (reorder) pass-through arm — column name and both types
     * must appear in the message.
     */
    public void testBlockTypeMismatchNonIdentityPassThroughThrowsWithColumnName() {
        List<DatasetField> schema = List.of(attr("b", DataType.KEYWORD), attr("salary", DataType.LONG));
        ColumnMapping mapping = new ColumnMapping(new int[] { 1, 0 }, null); // reorder, no cast

        // File emits [salary_as_int, b]; after reorder, position 1 in output is salary_as_int (INT).
        IntBlock salaryBlock = blockFactory.newConstantIntBlockWith(50000, 3); // INT, not LONG
        Block bBlock = blockFactory.newConstantBytesRefBlockWith(new BytesRef("eng"), 3);
        Page inputPage = new Page(3, new Block[] { salaryBlock, bBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), schema, mapping, blockFactory)) {
            IllegalStateException ex = expectThrows(IllegalStateException.class, iter::next);
            assertThat(ex.getMessage(), containsString("column [salary]"));
            assertThat(ex.getMessage(), containsString("INT"));
            assertThat(ex.getMessage(), containsString("LONG"));
        }
    }

    /**
     * A constant-null block (ElementType.NULL, produced by the -1 arm of mapPage) must not trigger
     * the type check even when the declared type differs — null-fill is valid for any declared type.
     */
    public void testConstantNullBlockExemptFromTypeCheck() {
        List<DatasetField> schema = List.of(attr("a", DataType.INTEGER), attr("absent", DataType.LONG));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, -1 }, null);

        IntBlock aBlock = blockFactory.newConstantIntBlockWith(1, 2);
        Page inputPage = new Page(2, new Block[] { aBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), schema, mapping, blockFactory)) {
            Page result = iter.next(); // must not throw despite null-fill ElementType.NULL vs declared LONG
            assertThat(result.getPositionCount(), equalTo(2));
            assertTrue(result.getBlock(1).isNull(0));
        }
    }

    /**
     * A cast slot produces the correct output type via castBlock; the type check must pass
     * even though the source block type (INT) differs from the declared output type (LONG).
     */
    public void testCastSlotOutputTypePassesCheck() {
        List<DatasetField> schema = List.of(attr("val", DataType.LONG));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.LONG });

        IntBlock intBlock = blockFactory.newConstantIntBlockWith(7, 2); // INT source, LONG declared
        Page inputPage = new Page(2, new Block[] { intBlock });

        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), schema, mapping, blockFactory)) {
            Page result = iter.next(); // must not throw: castBlock produced a LongBlock
            LongBlock longBlock = result.getBlock(0);
            assertThat(longBlock.getLong(0), equalTo(7L));
        }
    }

    // --- Warning sink tests ---

    /**
     * Reconciliation casts can run on a producer thread, so their warnings must use the supplied relay rather than
     * the invoking thread's response headers. The pair is the one production actually widens into DATE_NANOS: a
     * DATETIME instant past 2262 has no nanosecond representation, so the cell nulls and a warning names the column.
     */
    public void testCastWarningsUseProvidedSink() {
        List<DatasetField> schema = List.of(attr("value", DataType.DATE_NANOS));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });
        long year3000Millis = 32_503_680_000_000L; // 3000-01-01T00:00:00Z, beyond the date_nanos range (~2262)
        Block valueBlock = blockFactory.newConstantLongBlockWith(year3000Millis, 1);
        List<String> warnings = new ArrayList<>();

        try (
            SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                singlePageIterator(new Page(valueBlock)),
                schema,
                mapping,
                blockFactory,
                -1,
                new DataType[] { DataType.DATETIME },
                warnings::add
            )
        ) {
            Page result = iter.next();
            try {
                assertTrue(result.getBlock(0).isNull(0));
            } finally {
                result.releaseBlocks();
            }
        }

        assertThat(warnings.size(), equalTo(2));
        assertThat(warnings.get(0), equalTo("Some values cannot be read as the merged column type; returning null"));
        assertThat(warnings.get(1), startsWith("column [value]: cannot read [datetime] as [date_nanos]: "));
    }

    /**
     * When a mapping has -1 slots and an informationalWarningSink is provided, the iterator
     * must emit exactly one warning per absent column on the first page, with the CSV-identical
     * message text so dedup works across formats. Warnings are deferred to the first
     * {@code adaptPage} call (not fired at construction) so that splits whose row groups are
     * entirely pruned by predicate statistics do not emit spurious warnings.
     */
    public void testAbsentColumnWarningDeferredToFirstPage() {
        List<DatasetField> schema = List.of(attr("emp_no", DataType.INTEGER), attr("department", DataType.KEYWORD));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, -1 }, null); // department absent

        List<String> warnings = new ArrayList<>();

        IntBlock empNoBlock = blockFactory.newConstantIntBlockWith(1, 2);
        Page inputPage = new Page(2, new Block[] { empNoBlock });

        try (
            SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                singlePageIterator(inputPage),
                schema,
                mapping,
                blockFactory,
                -1,
                null,
                warnings::add
            )
        ) {
            assertThat("no warning before first page", warnings.size(), equalTo(0));
            iter.next(); // warning fires lazily on first adaptPage
        }

        assertThat(warnings.size(), equalTo(1));
        assertThat(warnings.get(0), equalTo(SkipWarnings.absentColumnMessage("department")));
    }

    /**
     * Multiple absent columns must each emit their own warning.
     */
    public void testMultipleAbsentColumnsEachWarn() {
        List<DatasetField> schema = List.of(
            attr("emp_no", DataType.INTEGER),
            attr("dept", DataType.KEYWORD),
            attr("salary", DataType.LONG)
        );
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, -1, -1 }, null);

        List<String> warnings = new ArrayList<>();

        IntBlock empNoBlock = blockFactory.newConstantIntBlockWith(1, 1);
        Page inputPage = new Page(1, new Block[] { empNoBlock });

        try (
            SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                singlePageIterator(inputPage),
                schema,
                mapping,
                blockFactory,
                -1,
                null,
                warnings::add
            )
        ) {
            iter.next();
        }

        assertThat(warnings.size(), equalTo(2));
        assertThat(warnings.get(0), containsString("[dept]"));
        assertThat(warnings.get(1), containsString("[salary]"));
    }

    public void testNullUnsupportedAbsentColumnsDoNotWarn() {
        // NULL and UNSUPPORTED typed absent columns must not emit a warning — they are already
        // semantically null and do not represent a user-visible declared column.
        List<String> emitted = new ArrayList<>();

        List<DatasetField> schema = List.of(
            attr("real", DataType.LONG),
            attr("nullTyped", DataType.NULL),
            attr("unsupportedTyped", DataType.UNSUPPORTED)
        );
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, -1, -1 }, null);

        LongBlock realBlock = blockFactory.newConstantLongBlockWith(7L, 1);
        Page inputPage = new Page(1, new Block[] { realBlock });

        try (
            SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                singlePageIterator(inputPage),
                schema,
                mapping,
                blockFactory,
                -1,
                null,
                emitted::add
            )
        ) {
            iter.next(); // consume
        }
        assertThat("NULL/UNSUPPORTED absent columns must not produce a warning", emitted, empty());
    }

    /**
     * When no warning sink is supplied (null), absent columns must be null-filled silently
     * with no NullPointerException.
     */
    public void testNoWarningWhenSinkIsNull() {
        List<DatasetField> schema = List.of(attr("a", DataType.INTEGER), attr("absent", DataType.KEYWORD));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0, -1 }, null);

        IntBlock aBlock = blockFactory.newConstantIntBlockWith(5, 2);
        Page inputPage = new Page(2, new Block[] { aBlock });

        // 4-arg constructor passes null as warningSink implicitly via the 7-arg chain
        try (SchemaAdaptingIterator iter = new SchemaAdaptingIterator(singlePageIterator(inputPage), schema, mapping, blockFactory)) {
            Page result = iter.next(); // must not throw
            assertTrue(result.getBlock(1).isNull(0));
        }
    }

    // --- skip_row reconciliation-cast tests ---

    /**
     * Under {@code error_mode: skip_row}, a DATETIME→DATE_NANOS cast failure (year-3000 value beyond
     * the nanosecond epoch) must drop the whole row rather than null-filling the cell.
     */
    public void testSkipRowDropsRowWithFailedReconciliationCast() {
        List<DatasetField> schema = List.of(attr("ts", DataType.DATE_NANOS));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });
        long year3000Millis = 32_503_680_000_000L;
        LongBlock tsBlock = blockFactory.newConstantLongBlockWith(year3000Millis, 1);
        Page inputPage = new Page(1, new Block[] { tsBlock });

        ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, Long.MAX_VALUE, 1.0, false);
        ColumnarRowDropHelper dropHelper = ColumnarRowDropHelper.forPolicy(skipRow, "test.parquet");
        List<String> warnings = new ArrayList<>();

        try (
            SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                singlePageIterator(inputPage),
                schema,
                mapping,
                blockFactory,
                -1,
                new DataType[] { DataType.DATETIME },
                warnings::add,
                dropHelper
            )
        ) {
            Page result = iter.next();
            try {
                assertThat("failed cast row must be dropped", result.getPositionCount(), equalTo(0));
            } finally {
                result.releaseBlocks();
            }
        }
        assertThat(warnings.get(0), equalTo("Some values cannot be read as the merged column type; skipping their rows"));
    }

    /**
     * Under {@code error_mode: skip_row}, a successful reconciliation cast keeps the row intact.
     */
    public void testSkipRowKeepsRowsWithSuccessfulCast() {
        List<DatasetField> schema = List.of(attr("val", DataType.LONG));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.LONG });
        IntBlock intBlock = blockFactory.newConstantIntBlockWith(42, 3);
        Page inputPage = new Page(3, new Block[] { intBlock });

        ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, Long.MAX_VALUE, 1.0, false);
        ColumnarRowDropHelper dropHelper = ColumnarRowDropHelper.forPolicy(skipRow, "test.parquet");

        try (
            SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                singlePageIterator(inputPage),
                schema,
                mapping,
                blockFactory,
                -1,
                null,
                null,
                dropHelper
            )
        ) {
            Page result = iter.next();
            try {
                assertThat(result.getPositionCount(), equalTo(3));
                LongBlock longBlock = result.getBlock(0);
                assertThat(longBlock.getLong(0), equalTo(42L));
            } finally {
                result.releaseBlocks();
            }
        }
    }

    /**
     * Under {@code error_mode: skip_row}, only positions with cast failures are dropped; rows with
     * successful casts survive.
     */
    public void testSkipRowDropsOnlyFailedRows() {
        List<DatasetField> schema = List.of(attr("ts", DataType.DATE_NANOS));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });

        long goodMillis = 1_711_800_000_000L; // a date well before 2262
        long year3000Millis = 32_503_680_000_000L; // beyond DATE_NANOS range

        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(3)) {
            builder.appendLong(goodMillis);
            builder.appendLong(year3000Millis);
            builder.appendLong(goodMillis);
            LongBlock tsBlock = builder.build();
            Page inputPage = new Page(3, new Block[] { tsBlock });

            ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, Long.MAX_VALUE, 1.0, false);
            ColumnarRowDropHelper dropHelper = ColumnarRowDropHelper.forPolicy(skipRow, "test.parquet");
            List<String> warnings = new ArrayList<>();

            try (
                SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                    singlePageIterator(inputPage),
                    schema,
                    mapping,
                    blockFactory,
                    -1,
                    new DataType[] { DataType.DATETIME },
                    warnings::add,
                    dropHelper
                )
            ) {
                Page result = iter.next();
                try {
                    assertThat("only one row should be dropped", result.getPositionCount(), equalTo(2));
                    LongBlock nanosBlock = result.getBlock(0);
                    assertFalse("surviving rows must not be null", nanosBlock.isNull(0));
                    assertFalse("surviving rows must not be null", nanosBlock.isNull(1));
                } finally {
                    result.releaseBlocks();
                }
            }
        }
    }

    /**
     * Under {@code error_mode: skip_row}, exceeding the {@code max_errors} budget throws a
     * {@link ParsingException}.
     */
    public void testSkipRowRespectsMaxErrors() {
        List<DatasetField> schema = List.of(attr("ts", DataType.DATE_NANOS));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });
        long year3000Millis = 32_503_680_000_000L;

        // Build a page with 2 failing rows; set max_errors=1 so the second one trips the budget.
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(2)) {
            builder.appendLong(year3000Millis);
            builder.appendLong(year3000Millis);
            LongBlock tsBlock = builder.build();
            Page inputPage = new Page(2, new Block[] { tsBlock });

            ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 1L, 0.0, false);
            ColumnarRowDropHelper dropHelper = ColumnarRowDropHelper.forPolicy(skipRow, "test.parquet");
            List<String> warnings = new ArrayList<>();

            try (
                SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                    singlePageIterator(inputPage),
                    schema,
                    mapping,
                    blockFactory,
                    -1,
                    new DataType[] { DataType.DATETIME },
                    warnings::add,
                    dropHelper
                )
            ) {
                expectThrows(ParsingException.class, iter::next);
            }
        }
    }

    /**
     * Errors accumulated across multiple pages must be summed correctly: a budget of N must be tripped
     * when the cumulative error count exceeds N, even if each individual page stays within N.
     */
    public void testSkipRowBudgetAccumulatesAcrossPages() {
        List<DatasetField> schema = List.of(attr("ts", DataType.DATE_NANOS));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });
        long goodMillis = 1_711_800_000_000L;
        long year3000Millis = 32_503_680_000_000L;

        // Page 1: one failing row (cumulative errors = 1, within budget of 1).
        LongBlock page1Block = blockFactory.newConstantLongBlockWith(year3000Millis, 1);
        // Page 2: one more failing row (cumulative errors = 2, exceeds budget of 1).
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(2)) {
            builder.appendLong(goodMillis);
            builder.appendLong(year3000Millis);
            LongBlock page2Block = builder.build();

            Page page1 = new Page(1, new Block[] { page1Block });
            Page page2 = new Page(2, new Block[] { page2Block });

            ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 1L, 0.0, false);
            ColumnarRowDropHelper dropHelper = ColumnarRowDropHelper.forPolicy(skipRow, "test.parquet");
            List<String> warnings = new ArrayList<>();

            try (
                SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                    pagesIterator(page1, page2),
                    schema,
                    mapping,
                    blockFactory,
                    -1,
                    new DataType[] { DataType.DATETIME },
                    warnings::add,
                    dropHelper
                )
            ) {
                // First page: 1 error consumed; budget allows exactly 1, so this returns normally.
                Page result1 = iter.next();
                try {
                    assertThat(result1.getPositionCount(), equalTo(0));
                } finally {
                    result1.releaseBlocks();
                }
                // Second page: 1 more error pushes cumulative total to 2, which exceeds max_errors=1.
                expectThrows(ParsingException.class, iter::next);
            }
        }
    }

    /**
     * Reader drops and adapter reconciliation-cast drops must be counted against the same budget
     * when a {@link SharedErrorBudget} is shared. Pre-charge 1 reader error into the budget;
     * then drive a single adapter error to push the combined total past max_errors=1.
     */
    public void testSkipRowSharedBudgetCoversAdapterDrops() {
        List<DatasetField> schema = List.of(attr("ts", DataType.DATE_NANOS));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });
        long year3000Millis = 32_503_680_000_000L;

        ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 1L, 0.0, false);
        SharedErrorBudget budget = SharedErrorBudget.forPolicy(skipRow, "test.parquet");
        assertNotNull("forPolicy must return a budget for SKIP_ROW", budget);

        // Pre-charge 1 reader row + 1 reader error (simulates one reader-side drop).
        budget.addReaderBatch(1, 1);
        assertEquals("reader batch sets rowCount=1", 1L, budget.rowCount());

        // Adapter helper shares the same budget (adapter mode: does not add row count).
        ColumnarRowDropHelper adapterHelper = ColumnarRowDropHelper.forSharedBudget(budget);

        LongBlock tsBlock = blockFactory.newConstantLongBlockWith(year3000Millis, 1);
        Page inputPage = new Page(1, new Block[] { tsBlock });
        List<String> warnings = new ArrayList<>();

        try (
            SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                singlePageIterator(inputPage),
                schema,
                mapping,
                blockFactory,
                -1,
                new DataType[] { DataType.DATETIME },
                warnings::add,
                adapterHelper
            )
        ) {
            // The adapter drop (1 error) + the pre-charged reader drop (1 error) = 2 > max_errors=1.
            expectThrows(ParsingException.class, iter::next);
            // Adapter mode must not increment rowCount — the reader already owns the row count.
            assertEquals("adapter-mode helper must not increment rowCount", 1L, budget.rowCount());
        }
    }

    /**
     * Under {@code error_mode: null_field}, a failed reconciliation cast still null-fills the cell
     * and keeps the row (unchanged behavior — not affected by this fix).
     */
    public void testNullFieldStillNullFillsReconciliationCast() {
        List<DatasetField> schema = List.of(attr("ts", DataType.DATE_NANOS));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });
        long year3000Millis = 32_503_680_000_000L;
        LongBlock tsBlock = blockFactory.newConstantLongBlockWith(year3000Millis, 1);
        Page inputPage = new Page(1, new Block[] { tsBlock });

        // NULL_FIELD: no drop helper — null is the correct value to pass (forPolicy returns null for non-SKIP_ROW)
        List<String> warnings = new ArrayList<>();
        try (
            SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                singlePageIterator(inputPage),
                schema,
                mapping,
                blockFactory,
                -1,
                new DataType[] { DataType.DATETIME },
                warnings::add,
                null
            )
        ) {
            Page result = iter.next();
            try {
                assertThat("row must survive with null cell under null_field", result.getPositionCount(), equalTo(1));
                assertTrue("failing cell must be null-filled", result.getBlock(0).isNull(0));
            } finally {
                result.releaseBlocks();
            }
        }
    }

    /**
     * Under {@code error_mode: skip_row}, when a row-position channel is wired
     * ({@code rowPositionInputIndex >= 0}), the row-position block must be filtered alongside
     * the schema blocks so its position count stays consistent with the rest of the page.
     */
    public void testSkipRowWithRowPositionChannelFiltersRowPositionToo() {
        // Schema has one column; the file page carries [tsBlock, rowPosBlock] where rowPos is at index 1.
        List<DatasetField> schema = List.of(attr("ts", DataType.DATE_NANOS));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS });

        long goodMillis = 1_711_800_000_000L;
        long year3000Millis = 32_503_680_000_000L;

        try (LongBlock.Builder tsBuilder = blockFactory.newLongBlockBuilder(3)) {
            tsBuilder.appendLong(goodMillis);
            tsBuilder.appendLong(year3000Millis);
            tsBuilder.appendLong(goodMillis);
            LongBlock tsBlock = tsBuilder.build();

            try (LongBlock.Builder posBuilder = blockFactory.newLongBlockBuilder(3)) {
                posBuilder.appendLong(0L);
                posBuilder.appendLong(1L);
                posBuilder.appendLong(2L);
                LongBlock rowPosBlock = posBuilder.build();

                // rowPositionInputIndex=1: row-position is at slot 1 in the file page
                Page inputPage = new Page(3, new Block[] { tsBlock, rowPosBlock });

                ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, Long.MAX_VALUE, 1.0, false);
                ColumnarRowDropHelper dropHelper = ColumnarRowDropHelper.forPolicy(skipRow, "test.parquet");
                List<String> warnings = new ArrayList<>();

                try (
                    SchemaAdaptingIterator iter = new SchemaAdaptingIterator(
                        singlePageIterator(inputPage),
                        schema,
                        mapping,
                        blockFactory,
                        1,
                        new DataType[] { DataType.DATETIME },
                        warnings::add,
                        dropHelper
                    )
                ) {
                    Page result = iter.next();
                    try {
                        assertThat("one failed row must be dropped", result.getPositionCount(), equalTo(2));
                        // schema block (index 0) — nanosecond values for the two surviving rows
                        assertFalse(result.getBlock(0).isNull(0));
                        assertFalse(result.getBlock(0).isNull(1));
                        // row-position block (index 1) — must also have been filtered to 2 positions
                        assertThat(result.getBlock(1).getPositionCount(), equalTo(2));
                    } finally {
                        result.releaseBlocks();
                    }
                }
            }
        }
    }

    /** A packed element block from a file that has the column is passed through untouched, on the mapped and identity paths. */
    public void testElementColumnPassesItsCompositeBlockThrough() {
        List<DatasetField> schema = List.of(attr("id", DataType.LONG), attr("items", DataType.UNSUPPORTED));
        for (ColumnMapping mapping : List.of(new ColumnMapping(new int[] { 0, 1 }, null), new ColumnMapping(new int[] { 1, 0 }, null))) {
            boolean reordered = mapping.localIndex(0) == 1;
            Block elements = elements(3);
            Block ids = blockFactory.newConstantLongBlockWith(7, 3);
            Page inputPage = new Page(3, reordered ? new Block[] { elements, ids } : new Block[] { ids, elements });
            try (SchemaAdaptingIterator iter = elementIterator(inputPage, schema, mapping, null)) {
                Page result = iter.next();
                assertSame(elements, result.getBlock(1));
                result.releaseBlocks();
            }
        }
    }

    /**
     * A file without the element column gets a null block, which reads as no elements, and no absent-column warning. The
     * column is typed: an untyped column draws no warning whether or not it is an element column.
     */
    public void testElementColumnAbsentFromTheFileIsNullWithoutAWarning() {
        List<DatasetField> schema = List.of(attr("id", DataType.LONG), attr("items", DataType.KEYWORD), attr("gone", DataType.LONG));
        List<String> warnings = new ArrayList<>();
        Page inputPage = new Page(2, new Block[] { blockFactory.newConstantLongBlockWith(1, 2) });
        try (
            SchemaAdaptingIterator iter = elementIterator(
                inputPage,
                schema,
                new ColumnMapping(new int[] { 0, -1, -1 }, null),
                warnings::add
            )
        ) {
            Page result = iter.next();
            assertTrue(result.getBlock(1).areAllValuesNull());
            assertThat(warnings, equalTo(List.of(SkipWarnings.absentColumnMessage("gone"))));
            result.releaseBlocks();
        }
    }

    /** A null block where the file has the column means the reader dropped the request: expanding it would hide the elements. */
    public void testNullBlockForAnElementColumnTheFileHasIsRefused() {
        List<DatasetField> schema = List.of(attr("id", DataType.LONG), attr("items", DataType.UNSUPPORTED));
        for (ColumnMapping mapping : List.of(new ColumnMapping(new int[] { 0, 1 }, null), new ColumnMapping(new int[] { 1, 0 }, null))) {
            Block ids = blockFactory.newConstantLongBlockWith(7, 3);
            Block nulls = blockFactory.newConstantNullBlock(3);
            Page inputPage = new Page(3, mapping.localIndex(0) == 1 ? new Block[] { nulls, ids } : new Block[] { ids, nulls });
            try (SchemaAdaptingIterator iter = elementIterator(inputPage, schema, mapping, null)) {
                IllegalStateException e = expectThrows(IllegalStateException.class, iter::next);
                assertThat(e.getMessage(), containsString("column [items]: reader emitted block of element type [NULL]"));
            }
        }
    }

    /** A batch with no rows may carry a null block in any column. */
    public void testEmptyBatchMayHaveANullElementBlock() {
        List<DatasetField> schema = List.of(attr("id", DataType.LONG), attr("items", DataType.UNSUPPORTED));
        Page inputPage = new Page(0, new Block[] { blockFactory.newConstantNullBlock(0), blockFactory.newConstantNullBlock(0) });
        try (SchemaAdaptingIterator iter = elementIterator(inputPage, schema, new ColumnMapping(new int[] { 1, 0 }, null), null)) {
            Page result = iter.next();
            assertThat(result.getPositionCount(), equalTo(0));
            result.releaseBlocks();
        }
    }

    public void testElementColumnIsNeverCast() {
        List<DatasetField> schema = List.of(attr("items", DataType.KEYWORD));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> elementIterator(new Page(0, new Block[] { blockFactory.newConstantNullBlock(0) }), schema, mapping, null)
        );
        assertThat(e.getMessage(), equalTo("cannot read the elements of [items]: a file holds it as [KEYWORD] values"));
    }

    /** A read without an element request, or whose page has no element column, is not wrapped. */
    public void testCheckingElementBlocksWrapsOnlyAReadOfAnElementColumn() {
        CloseableIterator<Page> pages = singlePageIterator(new Page(0, new Block[] { blockFactory.newConstantNullBlock(0) }));
        try {
            assertSame(pages, SchemaAdaptingIterator.checkingElementBlocks(pages, List.of("items"), Set.of(), null));
            assertSame(pages, SchemaAdaptingIterator.checkingElementBlocks(pages, List.of("id"), Set.of("items"), null));
            assertNotSame(pages, SchemaAdaptingIterator.checkingElementBlocks(pages, List.of("items"), Set.of("items"), null));
        } finally {
            pages.next().releaseBlocks();
        }
    }

    /** Without a pinned schema the file may lack the column, so a null block passes; a block of values never does. */
    public void testCheckingElementBlocksAcceptsANullFillOnlyWhereTheFileMayLackTheColumn() throws IOException {
        List<DatasetField> pinned = List.of(attr("id", DataType.LONG), attr("items", DataType.UNSUPPORTED));
        for (List<DatasetField> fileSchema : Arrays.asList(null, List.of(attr("id", DataType.LONG)), pinned)) {
            Page page = new Page(2, blockFactory.newConstantLongBlockWith(1, 2), blockFactory.newConstantNullBlock(2));
            try (
                CloseableIterator<Page> checked = SchemaAdaptingIterator.checkingElementBlocks(
                    singlePageIterator(page),
                    List.of("id", "items"),
                    Set.of("items"),
                    fileSchema
                )
            ) {
                if (fileSchema == pinned) {
                    IllegalStateException e = expectThrows(IllegalStateException.class, checked::next);
                    assertThat(e.getMessage(), containsString("column [items]: reader emitted block of element type [NULL]"));
                } else {
                    checked.next().releaseBlocks();
                }
            }
        }
        Page values = new Page(2, blockFactory.newConstantLongBlockWith(1, 2), blockFactory.newConstantIntBlockWith(1, 2));
        try (
            CloseableIterator<Page> checked = SchemaAdaptingIterator.checkingElementBlocks(
                singlePageIterator(values),
                List.of("id", "items"),
                Set.of("items"),
                null
            )
        ) {
            IllegalStateException e = expectThrows(IllegalStateException.class, checked::next);
            assertThat(e.getMessage(), containsString("column [items]: reader emitted block of element type [INT]"));
        }
    }

    private SchemaAdaptingIterator elementIterator(
        Page page,
        List<DatasetField> schema,
        ColumnMapping mapping,
        @Nullable Consumer<String> warnings
    ) {
        return new SchemaAdaptingIterator(
            singlePageIterator(page),
            schema,
            mapping,
            blockFactory,
            -1,
            null,
            warnings,
            null,
            Set.of("items")
        );
    }

    /** One element per row, with one {@code int} field. */
    private Block elements(int rows) {
        return NestedElements.pack(
            blockFactory.newConstantIntBlockWith(1, rows),
            new Block[] { blockFactory.newConstantIntBlockWith(5, rows) },
            new Block[] { blockFactory.newConstantNullBlock(rows) }
        );
    }

    @SuppressWarnings("AssertWithSideEffects")
    private static boolean assertionsEnabled() {
        boolean enabled = false;
        assert enabled = true;
        return enabled;
    }

    private static DatasetField attr(String name, DataType type) {
        return datasetColumn(name, type, false);
    }

    private static CloseableIterator<Page> pagesIterator(Page... pages) {
        return new CloseableIterator<>() {
            private int index = 0;

            @Override
            public boolean hasNext() {
                return index < pages.length;
            }

            @Override
            public Page next() {
                if (index >= pages.length) {
                    throw new NoSuchElementException();
                }
                return pages[index++];
            }

            @Override
            public void close() {}
        };
    }

    private static CloseableIterator<Page> singlePageIterator(Page page) {
        return new CloseableIterator<>() {
            private boolean consumed = false;

            @Override
            public boolean hasNext() {
                return consumed == false;
            }

            @Override
            public Page next() {
                if (consumed) {
                    throw new NoSuchElementException();
                }
                consumed = true;
                return page;
            }

            @Override
            public void close() {}
        };
    }
}
