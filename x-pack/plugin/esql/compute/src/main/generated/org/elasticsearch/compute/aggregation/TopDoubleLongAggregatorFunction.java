// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.compute.aggregation;

import java.lang.Integer;
import java.lang.Override;
import java.lang.String;
import java.lang.StringBuilder;
import java.util.List;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.ConstantDoubleVector;
import org.elasticsearch.compute.data.DoubleArrayVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.arrow.DoubleArrowBufVector;
import org.elasticsearch.compute.operator.DriverContext;

/**
 * {@link AggregatorFunction} implementation for {@link TopDoubleLongAggregator}.
 * This class is generated. Edit {@code AggregatorImplementer} instead.
 */
public final class TopDoubleLongAggregatorFunction implements AggregatorFunction {
  private static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
      new IntermediateStateDesc("top", ElementType.DOUBLE),
      new IntermediateStateDesc("output", ElementType.LONG)  );

  private final DriverContext driverContext;

  private final TopDoubleLongAggregator.SingleState state;

  private final List<Integer> channels;

  private final int limit;

  private final boolean ascending;

  TopDoubleLongAggregatorFunction(DriverContext driverContext, List<Integer> channels, int limit,
      boolean ascending) {
    this.limit = limit;
    this.ascending = ascending;
    this.driverContext = driverContext;
    this.channels = channels;
    this.state = TopDoubleLongAggregator.initSingle(driverContext.bigArrays(), limit, ascending);
  }

  public static List<IntermediateStateDesc> intermediateStateDesc() {
    return INTERMEDIATE_STATE_DESC;
  }

  @Override
  public int intermediateBlockCount() {
    return INTERMEDIATE_STATE_DESC.size();
  }

  @Override
  public void addRawInput(Page page, BooleanVector mask) {
    if (mask.allFalse()) {
      // Entire page masked away
    } else if (mask.allTrue()) {
      addRawInputNotMasked(page);
    } else {
      addRawInputMasked(page, mask);
    }
  }

  private void addRawInputMasked(Page page, BooleanVector mask) {
    DoubleBlock vBlock = page.getBlock(channels.get(0));
    LongBlock outputValueBlock = page.getBlock(channels.get(1));
    DoubleVector vVector = vBlock.asVector();
    if (vVector == null) {
      if (vBlock.areAllValuesNull()) {
        /*
         * All values are null so we can skip processing this block.
         * NOTE: Microbenchmarks point to long sequences of ConstantNullBlocks
         *       being fast without this. Likely the branch predictor is kicking
         *       in there. But we do this anyway, just so we don't have to trust
         *       it. It's magic. Glorious magic. But it's deep magic. And we won't
         *       always have long sequences of ConstantNullBlock. And this code
         *       shows readers we've thought about this.
         */
        return;
      }
      addRawBlock(vBlock, outputValueBlock, mask);
      return;
    }
    LongVector outputValueVector = outputValueBlock.asVector();
    if (outputValueVector == null) {
      if (outputValueBlock.areAllValuesNull()) {
        /*
         * All values are null so we can skip processing this block.
         * NOTE: Microbenchmarks point to long sequences of ConstantNullBlocks
         *       being fast without this. Likely the branch predictor is kicking
         *       in there. But we do this anyway, just so we don't have to trust
         *       it. It's magic. Glorious magic. But it's deep magic. And we won't
         *       always have long sequences of ConstantNullBlock. And this code
         *       shows readers we've thought about this.
         */
        return;
      }
      addRawBlock(vBlock, outputValueBlock, mask);
      return;
    }
    addRawVector(vVector, outputValueVector, mask);
  }

  private void addRawInputNotMasked(Page page) {
    DoubleBlock vBlock = page.getBlock(channels.get(0));
    LongBlock outputValueBlock = page.getBlock(channels.get(1));
    DoubleVector vVector = vBlock.asVector();
    if (vVector == null) {
      if (vBlock.areAllValuesNull()) {
        /*
         * All values are null so we can skip processing this block.
         * NOTE: Microbenchmarks point to long sequences of ConstantNullBlocks
         *       being fast without this. Likely the branch predictor is kicking
         *       in there. But we do this anyway, just so we don't have to trust
         *       it. It's magic. Glorious magic. But it's deep magic. And we won't
         *       always have long sequences of ConstantNullBlock. And this code
         *       shows readers we've thought about this.
         */
        return;
      }
      addRawBlock(vBlock, outputValueBlock);
      return;
    }
    LongVector outputValueVector = outputValueBlock.asVector();
    if (outputValueVector == null) {
      if (outputValueBlock.areAllValuesNull()) {
        /*
         * All values are null so we can skip processing this block.
         * NOTE: Microbenchmarks point to long sequences of ConstantNullBlocks
         *       being fast without this. Likely the branch predictor is kicking
         *       in there. But we do this anyway, just so we don't have to trust
         *       it. It's magic. Glorious magic. But it's deep magic. And we won't
         *       always have long sequences of ConstantNullBlock. And this code
         *       shows readers we've thought about this.
         */
        return;
      }
      addRawBlock(vBlock, outputValueBlock);
      return;
    }
    addRawVector(vVector, outputValueVector);
  }

  private void addRawVector(DoubleVector vVector, LongVector outputValueVector) {
    if (vVector.getClass() == DoubleArrayVector.class) {
      DoubleArrayVector specialized = (DoubleArrayVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        double vValue = specialized.getDouble(valuesPosition);
        long outputValueValue = outputValueVector.getLong(valuesPosition);
        TopDoubleLongAggregator.combine(state, vValue, outputValueValue);
      }
      return;
    }
    if (vVector.getClass() == DoubleArrowBufVector.class) {
      DoubleArrowBufVector specialized = (DoubleArrowBufVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        double vValue = specialized.getDouble(valuesPosition);
        long outputValueValue = outputValueVector.getLong(valuesPosition);
        TopDoubleLongAggregator.combine(state, vValue, outputValueValue);
      }
      return;
    }
    if (vVector.getClass() == ConstantDoubleVector.class) {
      ConstantDoubleVector specialized = (ConstantDoubleVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        double vValue = specialized.getDouble(valuesPosition);
        long outputValueValue = outputValueVector.getLong(valuesPosition);
        TopDoubleLongAggregator.combine(state, vValue, outputValueValue);
      }
      return;
    }
    for (int valuesPosition = 0; valuesPosition < vVector.getPositionCount(); valuesPosition++) {
      double vValue = vVector.getDouble(valuesPosition);
      long outputValueValue = outputValueVector.getLong(valuesPosition);
      TopDoubleLongAggregator.combine(state, vValue, outputValueValue);
    }
  }

  private void addRawVector(DoubleVector vVector, LongVector outputValueVector,
      BooleanVector mask) {
    if (vVector.getClass() == DoubleArrayVector.class) {
      DoubleArrayVector specialized = (DoubleArrayVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        double vValue = specialized.getDouble(valuesPosition);
        long outputValueValue = outputValueVector.getLong(valuesPosition);
        TopDoubleLongAggregator.combine(state, vValue, outputValueValue);
      }
      return;
    }
    if (vVector.getClass() == DoubleArrowBufVector.class) {
      DoubleArrowBufVector specialized = (DoubleArrowBufVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        double vValue = specialized.getDouble(valuesPosition);
        long outputValueValue = outputValueVector.getLong(valuesPosition);
        TopDoubleLongAggregator.combine(state, vValue, outputValueValue);
      }
      return;
    }
    if (vVector.getClass() == ConstantDoubleVector.class) {
      ConstantDoubleVector specialized = (ConstantDoubleVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        double vValue = specialized.getDouble(valuesPosition);
        long outputValueValue = outputValueVector.getLong(valuesPosition);
        TopDoubleLongAggregator.combine(state, vValue, outputValueValue);
      }
      return;
    }
    for (int valuesPosition = 0; valuesPosition < vVector.getPositionCount(); valuesPosition++) {
      if (mask.getBoolean(valuesPosition) == false) {
        continue;
      }
      double vValue = vVector.getDouble(valuesPosition);
      long outputValueValue = outputValueVector.getLong(valuesPosition);
      TopDoubleLongAggregator.combine(state, vValue, outputValueValue);
    }
  }

  private void addRawBlock(DoubleBlock vBlock, LongBlock outputValueBlock) {
    boolean vNullElements = vBlock.mayHaveNullElements();
    boolean outputValueNullElements = outputValueBlock.mayHaveNullElements();
    for (int p = 0; p < vBlock.getPositionCount(); p++) {
      int vValueCount = vBlock.getValueCount(p);
      if (vValueCount == 0 || (vNullElements && vBlock.nullElementCount(p) == vValueCount)) {
        continue;
      }
      int outputValueValueCount = outputValueBlock.getValueCount(p);
      if (outputValueValueCount == 0 || (outputValueNullElements && outputValueBlock.nullElementCount(p) == outputValueValueCount)) {
        continue;
      }
      int vStart = vBlock.getFirstValueIndex(p);
      int vEnd = vStart + vValueCount;
      for (int vOffset = vStart; vOffset < vEnd; vOffset++) {
        if (vNullElements && vBlock.isNullElement(vOffset)) {
          continue;
        }
        double vValue = vBlock.getDouble(vOffset);
        int outputValueStart = outputValueBlock.getFirstValueIndex(p);
        int outputValueEnd = outputValueStart + outputValueValueCount;
        for (int outputValueOffset = outputValueStart; outputValueOffset < outputValueEnd; outputValueOffset++) {
          if (outputValueNullElements && outputValueBlock.isNullElement(outputValueOffset)) {
            continue;
          }
          long outputValueValue = outputValueBlock.getLong(outputValueOffset);
          TopDoubleLongAggregator.combine(state, vValue, outputValueValue);
        }
      }
    }
  }

  private void addRawBlock(DoubleBlock vBlock, LongBlock outputValueBlock, BooleanVector mask) {
    boolean vNullElements = vBlock.mayHaveNullElements();
    boolean outputValueNullElements = outputValueBlock.mayHaveNullElements();
    for (int p = 0; p < vBlock.getPositionCount(); p++) {
      if (mask.getBoolean(p) == false) {
        continue;
      }
      int vValueCount = vBlock.getValueCount(p);
      if (vValueCount == 0 || (vNullElements && vBlock.nullElementCount(p) == vValueCount)) {
        continue;
      }
      int outputValueValueCount = outputValueBlock.getValueCount(p);
      if (outputValueValueCount == 0 || (outputValueNullElements && outputValueBlock.nullElementCount(p) == outputValueValueCount)) {
        continue;
      }
      int vStart = vBlock.getFirstValueIndex(p);
      int vEnd = vStart + vValueCount;
      for (int vOffset = vStart; vOffset < vEnd; vOffset++) {
        if (vNullElements && vBlock.isNullElement(vOffset)) {
          continue;
        }
        double vValue = vBlock.getDouble(vOffset);
        int outputValueStart = outputValueBlock.getFirstValueIndex(p);
        int outputValueEnd = outputValueStart + outputValueValueCount;
        for (int outputValueOffset = outputValueStart; outputValueOffset < outputValueEnd; outputValueOffset++) {
          if (outputValueNullElements && outputValueBlock.isNullElement(outputValueOffset)) {
            continue;
          }
          long outputValueValue = outputValueBlock.getLong(outputValueOffset);
          TopDoubleLongAggregator.combine(state, vValue, outputValueValue);
        }
      }
    }
  }

  @Override
  public void addIntermediateInput(Page page) {
    assert channels.size() == intermediateBlockCount();
    assert page.getBlockCount() >= channels.get(0) + intermediateStateDesc().size();
    Block topUncast = page.getBlock(channels.get(0));
    if (topUncast.areAllValuesNull()) {
      /*
       * All values are null so we can skip processing this block.
       * NOTE: Microbenchmarks point to long sequences of ConstantNullBlocks
       *       being fast without this. Likely the branch predictor is kicking
       *       in there. But we do this anyway, just so we don't have to trust
       *       it. It's magic. Glorious magic. But it's deep magic. And we won't
       *       always have long sequences of ConstantNullBlock. And this code
       *       shows readers we've thought about this.
       */
      return;
    }
    DoubleBlock top = (DoubleBlock) topUncast;
    assert top.getPositionCount() == 1;
    Block outputUncast = page.getBlock(channels.get(1));
    if (outputUncast.areAllValuesNull()) {
      /*
       * All values are null so we can skip processing this block.
       * NOTE: Microbenchmarks point to long sequences of ConstantNullBlocks
       *       being fast without this. Likely the branch predictor is kicking
       *       in there. But we do this anyway, just so we don't have to trust
       *       it. It's magic. Glorious magic. But it's deep magic. And we won't
       *       always have long sequences of ConstantNullBlock. And this code
       *       shows readers we've thought about this.
       */
      return;
    }
    LongBlock output = (LongBlock) outputUncast;
    assert output.getPositionCount() == 1;
    TopDoubleLongAggregator.combineIntermediate(state, top, output);
  }

  @Override
  public void evaluateIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
    state.toIntermediate(blocks, offset, driverContext);
  }

  @Override
  public void evaluateFinal(Block[] blocks, int offset, DriverContext driverContext) {
    blocks[offset] = TopDoubleLongAggregator.evaluateFinal(state, driverContext);
  }

  @Override
  public String toString() {
    StringBuilder sb = new StringBuilder();
    sb.append(getClass().getSimpleName()).append("[");
    sb.append("channels=").append(channels);
    sb.append("]");
    return sb.toString();
  }

  @Override
  public void close() {
    state.close();
  }
}
