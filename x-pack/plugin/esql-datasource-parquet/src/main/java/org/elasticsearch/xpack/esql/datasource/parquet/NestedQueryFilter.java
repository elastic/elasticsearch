/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.schema.MessageType;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * The rows of one Parquet file that a pushed {@code NESTED_ANY} keeps: those with an element of the list that satisfies
 * every conjunct the reader took, or, where the predicate is negated, those with none.
 * <p>
 * The conjuncts run through {@link ParquetPushedExpressions}, as a pushed filter over ordinary columns does, but over
 * blocks of elements rather than of rows: one evaluation per element, so a conjunction holds only where it holds on a
 * single element. The results are then reduced to rows through the repetition levels, which say which entries start a
 * row. An entry of a null list, of an empty list, and a null element hold no values, so they satisfy nothing.
 * <p>
 * A row group is filtered whole, in {@link #startRowGroup}, before any batch of it is emitted: the elements are columns of
 * their own, read without the page skipping the row columns use, so reading them in step with the row batches would tie
 * the batches to the lists' lengths.
 */
final class NestedQueryFilter implements Releasable {

    private static final String LABEL = "parquet nested filter rows";

    /** Entries evaluated at a time, so one batch of element values is held however long a row group's lists are. */
    private static final int BATCH = 8192;

    private final String path;
    private final List<ParquetNestedQuery> queries;
    private final List<ParquetPushedExpressions> conjuncts;
    @Nullable
    private final ExpansionPlan plan;
    private final List<String> nullReasons;
    private final String fileLocation;
    private final BlockFactory blockFactory;

    private final WordMask elementMask = new WordMask();
    /** One per query: the rows it keeps, before the queries are combined. */
    private final WordMask[] matched;
    private final WordMask kept = new WordMask();
    private boolean[] hasElement = new boolean[0];
    private long rowsInGroup;
    private long charged;

    private NestedQueryFilter(
        List<ParquetNestedQuery> queries,
        ExpansionPlan.Resolved resolved,
        String fileLocation,
        BlockFactory blockFactory
    ) {
        this.path = queries.getFirst().path();
        this.queries = queries;
        this.conjuncts = queries.stream().map(query -> new ParquetPushedExpressions(query.conjuncts())).toList();
        this.matched = new WordMask[queries.size()];
        Arrays.setAll(matched, i -> new WordMask());
        this.plan = resolved.plan();
        this.nullReasons = resolved.nullReasons();
        this.fileLocation = fileLocation;
        this.blockFactory = blockFactory;
    }

    static NestedQueryFilter of(ParquetNestedQuery query, MessageType fileSchema, String fileLocation, BlockFactory blockFactory) {
        return of(List.of(query), fileSchema, fileLocation, blockFactory);
    }

    /**
     * Resolves a list in one file for every query over it. A column chunk has one page reader, so queries over the same list
     * share one pass over its elements, and each keeps its own result: two predicates are two separate existentials, never one
     * conjunction. Each element field is named as the conjuncts name it, {@code <list>.<path>}, so the blocks the evaluator is
     * given are keyed by the name of the attribute each conjunct reads.
     */
    static NestedQueryFilter of(List<ParquetNestedQuery> queries, MessageType fileSchema, String fileLocation, BlockFactory blockFactory) {
        String path = queries.getFirst().path();
        Map<String, DatasetField> fields = new HashMap<>();
        for (ParquetNestedQuery query : queries) {
            assert query.path().equals(path) : "[" + query.path() + "] is not [" + path + "]";
            for (ParquetNestedQuery.Field field : query.fields()) {
                DatasetField value = DatasetField.value(field.path(), field.attribute().dataType(), true);
                fields.put(value.name(), value);
            }
        }
        DatasetField element = DatasetField.struct(DatasetField.ELEMENT_NAME, true, fields);
        ExpansionRequest request = ExpansionRequest.of(DatasetField.list(path, true, element));
        return new NestedQueryFilter(
            List.copyOf(queries),
            ExpansionPlan.resolve(fileSchema, request, fileLocation),
            fileLocation,
            blockFactory
        );
    }

    /** The columns of the element this filter reads, or {@code null} where the file has no such list of structs. */
    @Nullable
    ExpansionPlan plan() {
        return plan;
    }

    /** Why a field of the element reads as null although the file has it. */
    List<String> nullReasons() {
        return nullReasons;
    }

    /**
     * Reads the row group's elements and records which of its rows every query keeps.
     *
     * @param rowsBeforeGroup how many rows the file has before this row group, to name a row in a failure
     */
    void startRowGroup(
        PageReadStore rowGroup,
        int rowGroupOrdinal,
        long rowsInGroup,
        long rowsBeforeGroup,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> warningSink
    ) {
        if (rowsInGroup > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                "Cannot filter ["
                    + path
                    + "] in ["
                    + fileLocation
                    + "]: row group ["
                    + (rowGroupOrdinal + 1)
                    + "] has ["
                    + rowsInGroup
                    + "] rows"
            );
        }
        this.rowsInGroup = rowsInGroup;
        chargeRowMasks(rowsInGroup);
        for (WordMask mask : matched) {
            mask.reset((int) rowsInGroup);
        }
        // Without the list in this file no row has an element, so only a negated query keeps a row.
        if (plan != null) {
            try (
                ListExpander elements = new ListExpander(
                    plan,
                    rowGroup::getPageReader,
                    rowsInGroup,
                    rowsBeforeGroup,
                    rowGroupOrdinal,
                    fileLocation,
                    blockFactory.breaker(),
                    coercionWarnings,
                    warningSink
                )
            ) {
                long rowsSeen = 0;
                while (elements.nextBatch(BATCH)) {
                    rowsSeen = evaluateBatch(elements, rowsSeen);
                }
            }
        }
        kept.setAll((int) rowsInGroup);
        for (int i = 0; i < matched.length; i++) {
            if (queries.get(i).negated()) {
                matched[i].negate();
            }
            kept.and(matched[i]);
        }
    }

    /** The masks hold a bit per row of the row group and are only ever grown, so the charge follows the largest group seen. */
    private void chargeRowMasks(long rows) {
        long needed = (matched.length + 1L) * (((rows + 63) >>> 6) * Long.BYTES);
        if (needed > charged) {
            blockFactory.breaker().addEstimateBytesAndMaybeBreak(needed - charged, LABEL);
            charged = needed;
        }
    }

    /** Evaluates one batch of entries, marks the rows it keeps, and gives back how many rows have started. */
    private long evaluateBatch(ListExpander elements, long rowsSeen) {
        int entries = elements.entryCount();
        if (hasElement.length < entries) {
            hasElement = new boolean[entries];
        }
        for (int entry = 0; entry < entries; entry++) {
            hasElement[entry] = elements.hasElement(entry);
        }
        boolean continuesRow = elements.continuesRow();
        int rows = elements.rows();
        try (ListExpander.Expanded batch = elements.read(blockFactory)) {
            Map<String, Block> blocks = new HashMap<>();
            List<ExpansionPlan.Field> fields = plan.fields();
            for (int slot = 0; slot < fields.size(); slot++) {
                blocks.put(fields.get(slot).name(), batch.children()[slot]);
            }
            // A batch that continues a row holds no start of its own, so every entry of it belongs to the row before.
            long firstRow = continuesRow ? rowsSeen - 1 : rowsSeen;
            int[] rowOf = batch.rows();
            for (int query = 0; query < matched.length; query++) {
                WordMask passed = conjuncts.get(query).evaluateFilter(blocks, entries, elementMask);
                for (int entry = 0; entry < entries; entry++) {
                    if (hasElement[entry] && (passed == null || passed.get(entry))) {
                        matched[query].set((int) (firstRow + rowOf[entry]));
                    }
                }
            }
        }
        return rowsSeen + rows;
    }

    /** Whether every query keeps the {@code row}th row of the row group last started. */
    boolean keeps(int row) {
        assert row >= 0 && row < rowsInGroup : row + " of " + rowsInGroup;
        return kept.get(row);
    }

    @Override
    public void close() {
        blockFactory.breaker().addWithoutBreaking(-charged);
        charged = 0;
    }
}
