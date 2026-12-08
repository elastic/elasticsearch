/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;

public class UnpackDimsOperator extends AbstractPageMappingOperator {

    public record Factory(int packedChannel, ElementType[] types) implements OperatorFactory {
        @Override
        public Operator get(DriverContext driverContext) {
            return new UnpackDimsOperator(driverContext, packedChannel, types);
        }

        @Override
        public String describe() {
            return "UnpackDimsOperator[packed=" + packedChannel + ", types=" + Arrays.toString(types) + "]";
        }
    }

    private final DriverContext driverContext;
    private final int packedChannel;
    private final ElementType[] types;

    public UnpackDimsOperator(DriverContext driverContext, int packedChannel, ElementType[] types) {
        this.driverContext = driverContext;
        this.packedChannel = packedChannel;
        this.types = types;
    }

    @Override
    protected Page process(Page page) {
        BytesRefBlock packedBlock = page.getBlock(packedChannel);
        BytesRefVector packedVector = packedBlock.asVector();
        if (packedVector == null) {
            throw new IllegalStateException("expected a packed BytesRefVector; got [" + packedBlock + "]");
        }
        OrdinalBytesRefVector ordinals = packedVector.asOrdinals();
        if (ordinals != null && ordinals.isDense()) {
            return page.appendBlocks(unpackDictionary(ordinals));
        }
        if (types.length == 1) {
            return page.appendBlock(DimsPacker.unpackSingleColumn(driverContext, packedVector, types[0]));
        }
        return page.appendBlocks(DimsPacker.unpackMultiColumns(driverContext, packedVector, types));
    }

    /**
     * The packed keys come dictionary encoded: unpack each dictionary entry once and keep the rows' ordinals, so every bytes
     * column (labels and the label container) leaves dictionary encoded too and later functions of them run per entry.
     */
    private Block[] unpackDictionary(OrdinalBytesRefVector packed) {
        BytesRefVector entries = packed.getDictionaryVector();
        IntVector rows = packed.getOrdinalsVector();
        Block[] perEntry = types.length == 1
            ? new Block[] { DimsPacker.unpackSingleColumn(driverContext, entries, types[0]) }
            : DimsPacker.unpackMultiColumns(driverContext, entries, types);
        Block[] out = new Block[perEntry.length];
        try {
            for (int c = 0; c < perEntry.length; c++) {
                out[c] = expand(perEntry[c], rows);
            }
            Block[] result = out;
            out = null;
            return result;
        } finally {
            Releasables.closeExpectNoException(perEntry);
            if (out != null) {
                Releasables.closeExpectNoException(out);
            }
        }
    }

    /** The entries' values on the rows: a dictionary over the same ordinals for single valued bytes, a copy otherwise. */
    private Block expand(Block entries, IntVector rows) {
        if (entries instanceof BytesRefBlock bytes && bytes.mayHaveMultivaluedFields() == false) {
            BytesRefVector vector = bytes.asVector();
            if (vector != null) {
                rows.incRef();
                vector.incRef();
                return new OrdinalBytesRefVector(rows, vector).retain().asBlock();
            }
            // some entries have no value: a dictionary of the others and null ordinals for the rows of these
            int n = bytes.getPositionCount();
            int[] map = new int[n];
            BytesRefVector dictionary;
            BytesRef scratch = new BytesRef();
            try (BytesRefVector.Builder b = driverContext.blockFactory().newBytesRefVectorBuilder(n)) {
                int next = 0;
                for (int e = 0; e < n; e++) {
                    if (bytes.isNull(e)) {
                        map[e] = -1;
                    } else {
                        map[e] = next++;
                        b.appendBytesRef(bytes.getBytesRef(bytes.getFirstValueIndex(e), scratch));
                    }
                }
                dictionary = b.build();
            }
            IntBlock ords = null;
            try (IntBlock.Builder ob = driverContext.blockFactory().newIntBlockBuilder(rows.getPositionCount())) {
                for (int p = 0; p < rows.getPositionCount(); p++) {
                    int m = map[rows.getInt(p)];
                    if (m < 0) {
                        ob.appendNull();
                    } else {
                        ob.appendInt(m);
                    }
                }
                ords = ob.build();
                OrdinalBytesRefBlock result = new OrdinalBytesRefBlock(ords, dictionary).retain();
                ords = null;
                dictionary = null;
                return result;
            } finally {
                Releasables.closeExpectNoException(ords, dictionary);
            }
        }
        int[] positions = new int[rows.getPositionCount()];
        rows.copyTo(0, positions, 0, positions.length);
        return entries.filter(true, positions, 0, positions.length);
    }

    @Override
    public String toString() {
        return "UnpackDimsOperator[packed=" + packedChannel + ", types=" + Arrays.toString(types) + "]";
    }
}
