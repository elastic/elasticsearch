/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.multivalue;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.expression.NullFreeEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.scalar.UnaryScalarFunction;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;

import java.io.IOException;

/**
 * Base class for functions that reduce multivalued fields into single valued fields.
 * <p>
 *     We have a guide for writing these in the javadoc for
 *     {@link org.elasticsearch.xpack.esql.expression.function.scalar}.
 * </p>
 */
public abstract class AbstractMultivalueFunction extends UnaryScalarFunction {

    protected AbstractMultivalueFunction(Source source, Expression field) {
        super(source, field);
    }

    protected AbstractMultivalueFunction(StreamInput in) throws IOException {
        this(Source.readFrom((PlanStreamInput) in), in.readNamedWriteable(Expression.class));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(field);
    }

    /**
     * Build the evaluator given the evaluator a multivalued field.
     */
    protected abstract ExpressionEvaluator.Factory evaluator(ExpressionEvaluator.Factory fieldEval);

    @Override
    protected final TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }
        return resolveFieldType();
    }

    protected abstract TypeResolution resolveFieldType();

    @Override
    public final ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        return evaluator(toEvaluator.apply(field()));
    }

    /**
     * Wraps the argument of a function that computes over the non-null values only, as the aggregation it mirrors does
     * over rows (MIN, MAX, SUM, AVG, MEDIAN skip nulls): the function never sees a {@code null} element.
     */
    protected static ExpressionEvaluator.Factory nonNullValues(ExpressionEvaluator.Factory field) {
        return NullFreeEvaluator.wrap(field);
    }

    /**
     * Wraps the argument of a function that reads only the first slot of each position, so that a {@code null} element
     * there gives {@code null}. Blocks without {@code null} elements pass through unchanged; the others are reduced to
     * that one slot per position, so the function's own evaluator only ever sees single values.
     */
    protected static ExpressionEvaluator.Factory firstSlot(ExpressionEvaluator.Factory field) {
        return new SlotFactory(field, false);
    }

    /** As {@link #firstSlot}, for a function that reads only the last slot of each position. */
    protected static ExpressionEvaluator.Factory lastSlot(ExpressionEvaluator.Factory field) {
        return new SlotFactory(field, true);
    }

    private record SlotFactory(ExpressionEvaluator.Factory field, boolean last) implements ExpressionEvaluator.Factory {
        @Override
        public ExpressionEvaluator get(DriverContext context) {
            return new SlotEvaluator(field.get(context), last);
        }

        @Override
        public boolean eagerEvalSafeInLazy() {
            return field.eagerEvalSafeInLazy();
        }

        @Override
        public String toString() {
            return field.toString();
        }
    }

    private record SlotEvaluator(ExpressionEvaluator field, boolean last) implements ExpressionEvaluator {
        private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(SlotEvaluator.class);

        @Override
        public Block eval(Page page) {
            Block block = field.eval(page);
            if (block.mayHaveNullElements() == false) {
                return block;
            }
            try (block) {
                int[] slots = new int[block.getPositionCount()];
                for (int p = 0; p < slots.length; p++) {
                    int first = block.getFirstValueIndex(p);
                    // A null position occupies one slot and reports no values, so its slot is its first.
                    slots[p] = last && block.isNull(p) == false ? first + block.getValueCount(p) - 1 : first;
                }
                // expand() makes every slot a position, turning a null element into a null position.
                try (Block expanded = block.expand()) {
                    return expanded.filter(false, slots);
                }
            }
        }

        @Override
        public long baseRamBytesUsed() {
            return BASE_RAM_BYTES_USED + field.baseRamBytesUsed();
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(field);
        }

        @Override
        public String toString() {
            return field.toString();
        }
    }

    /**
     * Base evaluator that can handle both nulls- and no-nulls-containing blocks.
     */
    public abstract static class AbstractEvaluator extends AbstractNullableEvaluator {
        protected AbstractEvaluator(DriverContext driverContext, ExpressionEvaluator field) {
            super(driverContext, field);
        }

        /**
         * Called when evaluating a {@link Block} that does not contain null values.
         * It’s useful to specialize this from {@link #evalNullable} because it knows
         * that it’s producing an "array vector" because it only ever emits single
         * valued fields and no null values. Building an array vector directly is
         * generally faster than building it via a {@link Block.Builder}.
         *
         * @return the returned Block has its own reference and the caller is responsible for releasing it.
         */
        protected abstract Block evalNotNullable(Block fieldVal);

        /**
         * Called to evaluate single valued fields when the target block does not have null values.
         *
         * @return the returned Block has its own reference and the caller is responsible for releasing it.
         */
        protected Block evalSingleValuedNotNullable(Block fieldRef) {
            fieldRef.incRef();
            return fieldRef;
        }

        @Override
        public final Block eval(Page page) {
            try (Block block = field.eval(page)) {
                if (block.mayHaveMultivaluedFields()) {
                    if (block.mayHaveNulls()) {
                        return evalNullable(block);
                    } else {
                        return evalNotNullable(block);
                    }
                }
                if (block.mayHaveNulls()) {
                    return evalSingleValuedNullable(block);
                } else {
                    return evalSingleValuedNotNullable(block);
                }
            }
        }
    }

    /**
     * Base evaluator that can handle evaluator-checked exceptions; i.e. for expressions that can be evaluated to null.
     */
    public abstract static class AbstractNullableEvaluator implements ExpressionEvaluator {
        protected final DriverContext driverContext;
        protected final ExpressionEvaluator field;

        protected AbstractNullableEvaluator(DriverContext driverContext, ExpressionEvaluator field) {
            this.driverContext = driverContext;
            this.field = field;
        }

        protected abstract String name();

        /**
         * Called when evaluating a {@link Block} that contains null values.
         * @return the returned Block has its own reference and the caller is responsible for releasing it.
         */
        protected abstract Block evalNullable(Block fieldVal);

        /**
         * Called to evaluate single valued fields when the target block has null values.
         * @return the returned Block has its own reference and the caller is responsible for releasing it.
         */
        protected Block evalSingleValuedNullable(Block fieldRef) {
            fieldRef.incRef();
            return fieldRef;
        }

        @Override
        public Block eval(Page page) {
            try (Block block = field.eval(page)) {
                if (block.mayHaveMultivaluedFields()) {
                    return evalNullable(block);
                } else {
                    return evalSingleValuedNullable(block);
                }
            }
        }

        @Override
        public final String toString() {
            return name() + "[field=" + field + "]";
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(field);
        }
    }
}
