// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.xpack.esql.expression.function.scalar.convert;

import java.lang.IllegalArgumentException;
import java.lang.Override;
import java.lang.String;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.FloatVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Vector;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.tree.Source;

/**
 * {@link ExpressionEvaluator} implementation for {@link ToDenseVector}.
 * This class is generated. Edit {@code ConvertEvaluatorImplementer} instead.
 */
public final class ToDenseVectorFromIntEvaluator extends AbstractConvertFunction.AbstractEvaluator {
  private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(ToDenseVectorFromIntEvaluator.class);

  private final ExpressionEvaluator i;

  public ToDenseVectorFromIntEvaluator(Source source, ExpressionEvaluator i,
      DriverContext driverContext) {
    super(driverContext, source);
    this.i = i;
  }

  @Override
  public ExpressionEvaluator next() {
    return i;
  }

  @Override
  public Block evalVector(Vector v) {
    IntVector vector = (IntVector) v;
    int positionCount = v.getPositionCount();
    if (vector.isConstant()) {
      return driverContext.blockFactory().newConstantFloatBlockWith(evalValue(vector, 0), positionCount);
    }
    try (FloatVector.FixedBuilder builder = driverContext.blockFactory().newFloatVectorFixedBuilder(positionCount)) {
      for (int p = 0; p < positionCount; p++) {
        builder.appendFloat(p, evalValue(vector, p));
      }
      return builder.build().asBlock();
    }
  }

  private float evalValue(IntVector container, int index) {
    int value = container.getInt(index);
    return ToDenseVector.fromInt(value);
  }

  @Override
  public Block evalBlock(Block b) {
    IntBlock block = (IntBlock) b;
    int positionCount = block.getPositionCount();
    try (FloatBlock.Builder builder = driverContext.blockFactory().newFloatBlockBuilder(positionCount)) {
      boolean nullElements = block.mayHaveNullElements();
      for (int p = 0; p < positionCount; p++) {
        int valueCount = block.getValueCount(p);
        int start = block.getFirstValueIndex(p);
        int end = start + valueCount;
        boolean positionOpened = false;
        boolean valuesAppended = false;
        if (nullElements && block.nullElementCount(p) > 0) {
          registerException(new IllegalArgumentException("a null element cannot be part of the result value"));
          builder.appendNull();
          continue;
        }
        for (int i = start; i < end; i++) {
          float value = evalValue(block, i);
          if (positionOpened == false && valueCount > 1) {
            builder.beginPositionEntry();
            positionOpened = true;
          }
          builder.appendFloat(value);
          valuesAppended = true;
        }
        if (valuesAppended == false) {
          builder.appendNull();
        } else if (positionOpened) {
          builder.endPositionEntry();
        }
      }
      return builder.build();
    }
  }

  private float evalValue(IntBlock container, int index) {
    int value = container.getInt(index);
    return ToDenseVector.fromInt(value);
  }

  @Override
  public String toString() {
    return "ToDenseVectorFromIntEvaluator[" + "i=" + i + "]";
  }

  @Override
  public void close() {
    Releasables.closeExpectNoException(i);
  }

  @Override
  public long baseRamBytesUsed() {
    long baseRamBytesUsed = BASE_RAM_BYTES_USED;
    baseRamBytesUsed += i.baseRamBytesUsed();
    return baseRamBytesUsed;
  }

  public static class Factory implements ExpressionEvaluator.Factory {
    private final Source source;

    private final ExpressionEvaluator.Factory i;

    public Factory(Source source, ExpressionEvaluator.Factory i) {
      this.source = source;
      this.i = i;
    }

    @Override
    public ToDenseVectorFromIntEvaluator get(DriverContext context) {
      return new ToDenseVectorFromIntEvaluator(source, i.get(context), context);
    }

    @Override
    public String toString() {
      return "ToDenseVectorFromIntEvaluator[" + "i=" + i + "]";
    }
  }
}
