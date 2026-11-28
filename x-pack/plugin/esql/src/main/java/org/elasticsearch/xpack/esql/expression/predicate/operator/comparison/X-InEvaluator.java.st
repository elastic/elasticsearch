/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.predicate.operator.comparison;

// begin generated imports
$if(BytesRef)$
import org.apache.lucene.util.BytesRef;
$endif$
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.$Type$Block;
$if(!Range)$
import org.elasticsearch.compute.data.$Type$Vector;
import org.elasticsearch.compute.data.BooleanVector;
$endif$
$if(Range)$
import org.elasticsearch.compute.data.$Type$BlockBuilder;
$endif$
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Warnings;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.util.Arrays;
import java.util.BitSet;
// end generated imports

/**
 * {@link ExpressionEvaluator} implementation for {@link In}.
 * This class is generated. Edit {@code X-InEvaluator.java.st} instead.
 */
public class In$Name$Evaluator implements ExpressionEvaluator {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(In$Name$Evaluator.class);

    private final Source source;

    private final ExpressionEvaluator lhs;

    private final ExpressionEvaluator[] rhs;

    private final DriverContext driverContext;

    private Warnings warnings;

    public In$Name$Evaluator(Source source, ExpressionEvaluator lhs, ExpressionEvaluator[] rhs, DriverContext driverContext) {
        this.source = source;
        this.lhs = lhs;
        this.rhs = rhs;
        this.driverContext = driverContext;
    }

    @Override
    public Block eval(Page page) {
        try ($Type$Block lhsBlock = ($Type$Block) lhs.eval(page)) {
            $Type$Block[] rhsBlocks = new $Type$Block[rhs.length];
            try (Releasable rhsRelease = Releasables.wrap(rhsBlocks)) {
                for (int i = 0; i < rhsBlocks.length; i++) {
                    rhsBlocks[i] = ($Type$Block) rhs[i].eval(page);
                }
$if(!Range)$
                $Type$Vector lhsVector = lhsBlock.asVector();
                if (lhsVector == null) {
                    return eval(page.getPositionCount(), lhsBlock, rhsBlocks);
                }
                $Type$Vector[] rhsVectors = new $Type$Vector[rhs.length];
                for (int i = 0; i < rhsBlocks.length; i++) {
                    rhsVectors[i] = rhsBlocks[i].asVector();
                    if (rhsVectors[i] == null) {
                        return eval(page.getPositionCount(), lhsBlock, rhsBlocks);
                    }
                }
                return eval(page.getPositionCount(), lhsVector, rhsVectors);
$else$
                return eval(page.getPositionCount(), lhsBlock, rhsBlocks);
$endif$
            }
        }
    }

    private BooleanBlock eval(int positionCount, $Type$Block lhsBlock, $Type$Block[] rhsBlocks) {
        try (BooleanBlock.Builder result = driverContext.blockFactory().newBooleanBlockBuilder(positionCount)) {
$if(int)$
            int[] rhsValues = new int[rhs.length];
$elseif(long)$
            long[] rhsValues = new long[rhs.length];
$elseif(double)$
            double[] rhsValues = new double[rhs.length];
$elseif(boolean)$
            boolean hasTrue = false;
            boolean hasFalse = false;
$elseif(BytesRef)$
            $Type$[] rhsValues = new $Type$[rhs.length];
            BytesRef lhsScratch = new BytesRef();
            BytesRef[] rhsScratch = new BytesRef[rhs.length];
            for (int i = 0; i < rhs.length; i++) {
                rhsScratch[i] = new BytesRef();
            }
$elseif(Range)$
            $Type$BlockBuilder.$Type$ lhsScratch = new $Type$BlockBuilder.$Type$();
            $Type$BlockBuilder.$Type$[] rhsScratch = new $Type$BlockBuilder.$Type$[rhs.length];
            for (int i = 0; i < rhs.length; i++) {
                rhsScratch[i] = new $Type$BlockBuilder.$Type$();
            }
$endif$
            BitSet nulls = new BitSet(rhs.length);
            BitSet mvs = new BitSet(rhs.length);
            boolean foundMatch;
            for (int p = 0; p < positionCount; p++) {
                if (lhsBlock.isNullOrLoneNullElement(p)) {
                    result.appendNull();
                    continue;
                }
                if (lhsBlock.getValueCount(p) != 1) {
                    if (lhsBlock.getValueCount(p) > 1) {
                        warnings().registerException(new IllegalArgumentException("single-value function encountered multi-value"));
                    }
                    result.appendNull();
                    continue;
                }
                // unpack rhsBlocks into rhsValues
                nulls.clear();
                mvs.clear();
$if(boolean)$
                hasTrue = false;
                hasFalse = false;
$endif$
                for (int i = 0; i < rhsBlocks.length; i++) {
                    if (rhsBlocks[i].isNullOrLoneNullElement(p)) {
                        nulls.set(i);
                        continue;
                    }
                    if (rhsBlocks[i].getValueCount(p) > 1) {
                        mvs.set(i);
                        warnings().registerException(new IllegalArgumentException("single-value function encountered multi-value"));
                        continue;
                    }
$if(boolean)$
                    if (hasTrue && hasFalse) {
                        continue;
                    }
$endif$
                    int o = rhsBlocks[i].getFirstValueIndex(p);
$if(BytesRef)$
                    rhsValues[i] = rhsBlocks[i].getBytesRef(o, rhsScratch[i]);
$elseif(boolean)$
                    if (rhsBlocks[i].getBoolean(o)) {
                        hasTrue = true;
                    } else {
                        hasFalse = true;
                    }
$elseif(Range)$
                    rhsScratch[i] = rhsBlocks[i].get$Type$(o, rhsScratch[i]);
$else$
                    rhsValues[i] = rhsBlocks[i].get$Type$(o);
$endif$
                }
                if (nulls.cardinality() == rhsBlocks.length || mvs.cardinality() == rhsBlocks.length) {
                    result.appendNull();
                    continue;
                }
$if(boolean)$
                foundMatch = lhsBlock.getBoolean(lhsBlock.getFirstValueIndex(p)) ? hasTrue : hasFalse;
$elseif(BytesRef)$
                foundMatch = In.process(nulls, mvs, lhsBlock.getBytesRef(lhsBlock.getFirstValueIndex(p), lhsScratch), rhsValues);
$elseif(NanosMillis)$
                // Even though these are longs, they're in different units and need special handling
                foundMatch = In.processNanosMilils(nulls, mvs, lhsBlock.get$Type$(lhsBlock.getFirstValueIndex(p)), rhsValues);
$elseif(Range)$
                foundMatch = In.process$Type$(
                    //
                    nulls,
                    mvs,
                    lhsBlock.get$Type$(lhsBlock.getFirstValueIndex(p), lhsScratch),
                    rhsScratch
                );
$else$
                foundMatch = In.process(nulls, mvs, lhsBlock.get$Type$(lhsBlock.getFirstValueIndex(p)), rhsValues);
$endif$
                if (foundMatch) {
                    result.appendBoolean(true);
                } else {
                    if (nulls.cardinality() > 0) {
                        result.appendNull();
                    } else {
                        result.appendBoolean(false);
                    }
                }
            }
            return result.build();
        }
    }

$if(!Range)$
    private BooleanBlock eval(int positionCount, $Type$Vector lhsVector, $Type$Vector[] rhsVectors) {
        try (BooleanBlock.Builder result = driverContext.blockFactory().newBooleanBlockBuilder(positionCount)) {
$if(int)$
            int[] rhsValues = new int[rhs.length];
$elseif(long)$
            long[] rhsValues = new long[rhs.length];
$elseif(double)$
            double[] rhsValues = new double[rhs.length];
$elseif(boolean)$
            boolean hasTrue = false;
            boolean hasFalse = false;
$elseif(BytesRef)$
            $Type$[] rhsValues = new $Type$[rhs.length];
            BytesRef lhsScratch = new BytesRef();
            BytesRef[] rhsScratch = new BytesRef[rhs.length];
            for (int i = 0; i < rhs.length; i++) {
                rhsScratch[i] = new BytesRef();
            }
$endif$
            for (int p = 0; p < positionCount; p++) {
                // unpack rhsVectors into rhsValues
$if(boolean)$
                hasTrue = false;
                hasFalse = false;
$endif$
                for (int i = 0; i < rhsVectors.length; i++) {
$if(boolean)$
                    if (hasTrue && hasFalse) {
                        continue;
                    }
$endif$
$if(BytesRef)$
                    rhsValues[i] = rhsVectors[i].getBytesRef(p, rhsScratch[i]);
$elseif(boolean)$
                    if (rhsVectors[i].getBoolean(p)) {
                        hasTrue = true;
                    } else {
                        hasFalse = true;
                    }
$else$
                    rhsValues[i] = rhsVectors[i].get$Type$(p);
$endif$
                }
$if(BytesRef)$
                result.appendBoolean(In.process(null, null, lhsVector.getBytesRef(p, lhsScratch), rhsValues));
$elseif(boolean)$
                result.appendBoolean(lhsVector.getBoolean(p) ? hasTrue : hasFalse);
$elseif(nanosMillis)$
                result.appendBoolean(In.processNanosMillis(null, null, lhsVector.get$Type$(p), rhsValues));
$elseif(millisNanos)$
                result.appendBoolean(In.processMillisNanos(null, null, lhsVector.get$Type$(p), rhsValues));
$else$
                result.appendBoolean(In.process(null, null, lhsVector.get$Type$(p), rhsValues));
$endif$
            }
            return result.build();
        }
    }
$endif$

    @Override
    public String toString() {
        return "In$Name$Evaluator[" + "lhs=" + lhs + ", rhs=" + Arrays.toString(rhs) + "]";
    }

    @Override
    public long baseRamBytesUsed() {
        long baseRamBytesUsed = BASE_RAM_BYTES_USED;
        baseRamBytesUsed += lhs.baseRamBytesUsed();
        for (ExpressionEvaluator r : rhs) {
            baseRamBytesUsed += r.baseRamBytesUsed();
        }
        return baseRamBytesUsed;
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(lhs, () -> Releasables.close(rhs));
    }

    private Warnings warnings() {
        if (warnings == null) {
            this.warnings = driverContext.createWarnings(source);
        }
        return warnings;
    }

    static class Factory implements ExpressionEvaluator.Factory {
        private final Source source;
        private final ExpressionEvaluator.Factory lhs;
        private final ExpressionEvaluator.Factory[] rhs;

        Factory(Source source, ExpressionEvaluator.Factory lhs, ExpressionEvaluator.Factory[] rhs) {
            this.source = source;
            this.lhs = lhs;
            this.rhs = rhs;
        }

        @Override
        public In$Name$Evaluator get(DriverContext context) {
            ExpressionEvaluator[] rhs = Arrays.stream(this.rhs).map(a -> a.get(context)).toArray(ExpressionEvaluator[]::new);
            return new In$Name$Evaluator(source, lhs.get(context), rhs, context);
        }

        @Override
        public String toString() {
            return "In$Name$Evaluator[" + "lhs=" + lhs + ", rhs=" + Arrays.toString(rhs) + "]";
        }
    }
}
