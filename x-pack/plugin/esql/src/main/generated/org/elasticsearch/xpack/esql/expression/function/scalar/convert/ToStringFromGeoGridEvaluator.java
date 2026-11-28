// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.xpack.esql.expression.function.scalar.convert;

import java.lang.Override;
import java.lang.String;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Vector;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

/**
 * {@link ExpressionEvaluator} implementation for {@link ToString}.
 * This class is generated. Edit {@code ConvertEvaluatorImplementer} instead.
 */
public final class ToStringFromGeoGridEvaluator extends AbstractConvertFunction.AbstractEvaluator {
  private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(ToStringFromGeoGridEvaluator.class);

  private final ExpressionEvaluator gridId;

  private final DataType dataType;

  public ToStringFromGeoGridEvaluator(Source source, ExpressionEvaluator gridId, DataType dataType,
      DriverContext driverContext) {
    super(driverContext, source);
    this.gridId = gridId;
    this.dataType = dataType;
  }

  @Override
  public ExpressionEvaluator next() {
    return gridId;
  }

  @Override
  public Block evalVector(Vector v) {
    LongVector vector = (LongVector) v;
    int positionCount = v.getPositionCount();
    if (vector.isConstant()) {
      return driverContext.blockFactory().newConstantBytesRefBlockWith(evalValue(vector, 0), positionCount);
    }
    try (BytesRefBlock.Builder builder = driverContext.blockFactory().newBytesRefBlockBuilder(positionCount)) {
      for (int p = 0; p < positionCount; p++) {
        builder.appendBytesRef(evalValue(vector, p));
      }
      return builder.build();
    }
  }

  private BytesRef evalValue(LongVector container, int index) {
    long value = container.getLong(index);
    return ToString.fromGeoGrid(value, this.dataType);
  }

  @Override
  public Block evalBlock(Block b) {
    LongBlock block = (LongBlock) b;
    int positionCount = block.getPositionCount();
    try (BytesRefBlock.Builder builder = driverContext.blockFactory().newBytesRefBlockBuilder(positionCount)) {
      boolean nullElements = block.mayHaveNullElements();
      for (int p = 0; p < positionCount; p++) {
        int valueCount = block.getValueCount(p);
        int start = block.getFirstValueIndex(p);
        int end = start + valueCount;
        boolean positionOpened = false;
        boolean valuesAppended = false;
        for (int i = start; i < end; i++) {
          if (nullElements && block.isNullElement(i)) {
            if (positionOpened == false) {
              builder.beginPositionEntry();
              positionOpened = true;
            }
            builder.appendNullElement();
            valuesAppended = true;
            continue;
          }
          BytesRef value = evalValue(block, i);
          if (positionOpened == false && valueCount > 1) {
            builder.beginPositionEntry();
            positionOpened = true;
          }
          builder.appendBytesRef(value);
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

  private BytesRef evalValue(LongBlock container, int index) {
    long value = container.getLong(index);
    return ToString.fromGeoGrid(value, this.dataType);
  }

  @Override
  public String toString() {
    return "ToStringFromGeoGridEvaluator[" + "gridId=" + gridId + ", dataType=" + dataType + "]";
  }

  @Override
  public void close() {
    Releasables.closeExpectNoException(gridId);
  }

  @Override
  public long baseRamBytesUsed() {
    long baseRamBytesUsed = BASE_RAM_BYTES_USED;
    baseRamBytesUsed += gridId.baseRamBytesUsed();
    return baseRamBytesUsed;
  }

  public static class Factory implements ExpressionEvaluator.Factory {
    private final Source source;

    private final ExpressionEvaluator.Factory gridId;

    private final DataType dataType;

    public Factory(Source source, ExpressionEvaluator.Factory gridId, DataType dataType) {
      this.source = source;
      this.gridId = gridId;
      this.dataType = dataType;
    }

    @Override
    public ToStringFromGeoGridEvaluator get(DriverContext context) {
      return new ToStringFromGeoGridEvaluator(source, gridId.get(context), dataType, context);
    }

    @Override
    public String toString() {
      return "ToStringFromGeoGridEvaluator[" + "gridId=" + gridId + ", dataType=" + dataType + "]";
    }
  }
}
