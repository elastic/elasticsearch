/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.xcontent.ChunkedToXContentHelper;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.function.Function;

/**
 * Collection of static utility methods for helping transform response data to XContent.
 */
final class ResponseXContentUtils {

    /**
     * Returns the column headings for the given columns.
     */
    static Iterator<? extends ToXContent> allColumns(List<ColumnInfoImpl> columns, String name) {
        return ChunkedToXContentHelper.chunk((builder, params) -> {
            builder.startArray(name);
            for (ColumnInfo col : columns) {
                col.toXContent(builder, params);
            }
            return builder.endArray();
        });
    }

    /**
     * Returns the column headings for the given columns, moving the heading
     * for always-null columns to a {@code null_columns} section.
     */
    static Iterator<? extends ToXContent> nonNullColumns(List<ColumnInfoImpl> columns, boolean[] nullColumns, String name) {
        return ChunkedToXContentHelper.chunk((builder, params) -> {
            builder.startArray(name);
            for (int c = 0; c < columns.size(); c++) {
                if (nullColumns[c] == false) {
                    columns.get(c).toXContent(builder, params);
                }
            }
            return builder.endArray();
        });
    }

    /** Returns the column values for the given pages (described by the column infos). */
    static Iterator<? extends ToXContent> columnValues(
        List<ColumnInfoImpl> columns,
        List<Page> pages,
        boolean columnar,
        boolean[] nullColumns,
        ZoneId zoneId
    ) {
        if (pages.isEmpty()) {
            return Collections.emptyIterator();
        } else if (columnar) {
            return columnarValues(columns, pages, nullColumns, zoneId);
        } else {
            return rowValues(columns, pages, nullColumns, zoneId);
        }
    }

    /** Returns a columnar based representation of the values in the given pages (described by the column infos). */
    static Iterator<? extends ToXContent> columnarValues(
        List<ColumnInfoImpl> columns,
        List<Page> pages,
        boolean[] nullColumns,
        ZoneId zoneId
    ) {
        final BytesRef scratch = new BytesRef();
        return Iterators.flatMap(Iterators.forRange(0, columns.size(), column -> {
            if (nullColumns != null && nullColumns[column]) {
                return Collections.emptyIterator();
            }
            return Iterators.concat(
                Iterators.single(((builder, params) -> builder.startArray())),
                Iterators.flatMap(pages.iterator(), page -> {
                    PositionToXContent toXContent = PositionToXContent.positionToXContent(
                        columns.get(column),
                        page.getBlock(column),
                        zoneId,
                        scratch
                    );
                    return columnFragments(toXContent, page.getPositionCount());
                }),
                ChunkedToXContentHelper.endArray()
            );
        }), Function.identity());
    }

    /** Returns a row based representation of the values in the given pages (described by the column infos). */
    static Iterator<? extends ToXContent> rowValues(List<ColumnInfoImpl> columns, List<Page> pages, boolean[] nullColumns, ZoneId zoneId) {
        final BytesRef scratch = new BytesRef();
        return Iterators.flatMap(pages.iterator(), page -> {
            final int columnCount = columns.size();
            assert page.getBlockCount() == columnCount : page.getBlockCount() + " != " + columnCount;
            final PositionToXContent[] toXContents = new PositionToXContent[columnCount];
            for (int column = 0; column < columnCount; column++) {
                Block block = page.getBlock(column);
                toXContents[column] = PositionToXContent.positionToXContent(columns.get(column), block, zoneId, scratch);
            }
            boolean splits = false;
            for (int column = 0; column < columnCount; column++) {
                splits |= (nullColumns == null || nullColumns[column] == false) && toXContents[column].splits();
            }
            final Iterator<ToXContent> rows;
            if (splits) {
                // A row with a value that may take long to write is written in several fragments, see rowFragments.
                rows = Iterators.flatMap(
                    Iterators.forRange(0, page.getPositionCount(), position -> rowFragments(toXContents, nullColumns, position)),
                    Function.identity()
                );
            } else {
                rows = Iterators.forRange(0, page.getPositionCount(), position -> (ToXContent) (builder, params) -> {
                    builder.startArray();
                    for (int c = 0; c < columnCount; c++) {
                        if (nullColumns == null || nullColumns[c] == false) {
                            toXContents[c].positionToXContent(builder, params, position);
                        }
                    }
                    return builder.endArray();
                });
            }
            return rows;
        });
    }

    /** The values of one column of a page, one fragment each unless the column holds values that may take long to write. */
    private static Iterator<ToXContent> columnFragments(PositionToXContent toXContent, int positionCount) {
        if (toXContent.splits()) {
            return Iterators.flatMap(Iterators.forRange(0, positionCount, toXContent::positionToFragments), Function.identity());
        }
        return Iterators.forRange(
            0,
            positionCount,
            position -> (ToXContent) (builder, params) -> toXContent.positionToXContent(builder, params, position)
        );
    }

    /**
     * One row as fragments. The columns that cannot take long are written together, and each value that can is written in its own
     * fragments, so the row is the same array as when it is written in one piece but no fragment of it is large.
     */
    private static Iterator<ToXContent> rowFragments(PositionToXContent[] toXContents, boolean[] nullColumns, int position) {
        final int columnCount = toXContents.length;
        final List<Iterator<ToXContent>> parts = new ArrayList<>();
        boolean opened = false;
        int runStart = 0;
        for (int c = 0; c < columnCount; c++) {
            if ((nullColumns == null || nullColumns[c] == false) && toXContents[c].splits()) {
                if (opened == false || runStart < c) {
                    parts.add(Iterators.single(columnRun(toXContents, nullColumns, position, runStart, c, opened == false, false)));
                    opened = true;
                }
                parts.add(toXContents[c].positionToFragments(position));
                runStart = c + 1;
            }
        }
        parts.add(Iterators.single(columnRun(toXContents, nullColumns, position, runStart, columnCount, opened == false, true)));
        return Iterators.flatMap(parts.iterator(), Function.identity());
    }

    /** Writes the columns from {@code from} up to {@code to}, none of which can take long, and optionally opens or closes the row. */
    private static ToXContent columnRun(
        PositionToXContent[] toXContents,
        boolean[] nullColumns,
        int position,
        int from,
        int to,
        boolean startRow,
        boolean endRow
    ) {
        return (builder, params) -> {
            if (startRow) {
                builder.startArray();
            }
            for (int c = from; c < to; c++) {
                if (nullColumns == null || nullColumns[c] == false) {
                    toXContents[c].positionToXContent(builder, params, position);
                }
            }
            if (endRow) {
                builder.endArray();
            }
            return builder;
        };
    }
}
