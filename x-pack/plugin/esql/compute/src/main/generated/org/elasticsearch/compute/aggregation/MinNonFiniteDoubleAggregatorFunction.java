// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.compute.aggregation;

import java.lang.Integer;
import java.lang.Override;
import java.lang.String;
import java.lang.StringBuilder;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.List;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.ConstantDoubleVector;
import org.elasticsearch.compute.data.DoubleArrayVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.arrow.DoubleArrowBufVector;
import org.elasticsearch.compute.operator.DriverContext;

/**
 * {@link AggregatorFunction} implementation for {@link MinNonFiniteDoubleAggregator}.
 * This class is generated. Edit {@code AggregatorImplementer} instead.
 */
public final class MinNonFiniteDoubleAggregatorFunction implements AggregatorFunction {
  private static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
      new IntermediateStateDesc("min", ElementType.DOUBLE),
      new IntermediateStateDesc("seen", ElementType.BOOLEAN)  );

  private final DriverContext driverContext;

  private final DoubleState state;

  private final List<Integer> channels;

  MinNonFiniteDoubleAggregatorFunction(DriverContext driverContext, List<Integer> channels) {
    this.driverContext = driverContext;
    this.channels = channels;
    this.state = new DoubleState(MinNonFiniteDoubleAggregator.init());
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
      addRawBlock(vBlock, mask);
      return;
    }
    addRawVector(vVector, mask);
  }

  private void addRawInputNotMasked(Page page) {
    DoubleBlock vBlock = page.getBlock(channels.get(0));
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
      addRawBlock(vBlock);
      return;
    }
    addRawVector(vVector);
  }

  private void addRawVector(DoubleVector vVector) {
    if (vVector.getClass() == DoubleArrayVector.class) {
      DoubleArrayVector specialized = (DoubleArrayVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        double vValue = specialized.getDouble(valuesPosition);
        state.doubleValue(MinNonFiniteDoubleAggregator.combine(state.doubleValue(), vValue));
      }
      return;
    }
    if (vVector.getClass() == DoubleArrowBufVector.class) {
      DoubleArrowBufVector specialized = (DoubleArrowBufVector) vVector;
      MemorySegment bulkSegment = specialized.valuesSegment();
      int bulkCount = specialized.getPositionCount();
      double bulkAcc = state.doubleValue();
      for (int p = 0; p < bulkCount; p++) {
        double vValue = bulkSegment.getAtIndex(ValueLayout.JAVA_DOUBLE_UNALIGNED, p);
        bulkAcc = MinNonFiniteDoubleAggregator.combine(bulkAcc, vValue);
      }
      state.doubleValue(bulkAcc);
      state.seen(true);
      return;
    }
    if (vVector.getClass() == ConstantDoubleVector.class) {
      ConstantDoubleVector specialized = (ConstantDoubleVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        double vValue = specialized.getDouble(valuesPosition);
        state.doubleValue(MinNonFiniteDoubleAggregator.combine(state.doubleValue(), vValue));
      }
      return;
    }
    state.seen(true);
    for (int valuesPosition = 0; valuesPosition < vVector.getPositionCount(); valuesPosition++) {
      double vValue = vVector.getDouble(valuesPosition);
      state.doubleValue(MinNonFiniteDoubleAggregator.combine(state.doubleValue(), vValue));
    }
  }

  private void addRawVector(DoubleVector vVector, BooleanVector mask) {
    if (vVector.getClass() == DoubleArrayVector.class) {
      DoubleArrayVector specialized = (DoubleArrayVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        double vValue = specialized.getDouble(valuesPosition);
        state.doubleValue(MinNonFiniteDoubleAggregator.combine(state.doubleValue(), vValue));
      }
      return;
    }
    if (vVector.getClass() == DoubleArrowBufVector.class) {
      DoubleArrowBufVector specialized = (DoubleArrowBufVector) vVector;
      MemorySegment bulkSegment = specialized.valuesSegment();
      int bulkCount = specialized.getPositionCount();
      double bulkAcc = state.doubleValue();
      for (int p = 0; p < bulkCount; p++) {
        if (mask.getBoolean(p) == false) {
          continue;
        }
        double vValue = bulkSegment.getAtIndex(ValueLayout.JAVA_DOUBLE_UNALIGNED, p);
        bulkAcc = MinNonFiniteDoubleAggregator.combine(bulkAcc, vValue);
      }
      state.doubleValue(bulkAcc);
      state.seen(true);
      return;
    }
    if (vVector.getClass() == ConstantDoubleVector.class) {
      ConstantDoubleVector specialized = (ConstantDoubleVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        double vValue = specialized.getDouble(valuesPosition);
        state.doubleValue(MinNonFiniteDoubleAggregator.combine(state.doubleValue(), vValue));
      }
      return;
    }
    state.seen(true);
    for (int valuesPosition = 0; valuesPosition < vVector.getPositionCount(); valuesPosition++) {
      if (mask.getBoolean(valuesPosition) == false) {
        continue;
      }
      double vValue = vVector.getDouble(valuesPosition);
      state.doubleValue(MinNonFiniteDoubleAggregator.combine(state.doubleValue(), vValue));
    }
  }

  private void addRawBlock(DoubleBlock vBlock) {
    boolean vNullElements = vBlock.mayHaveNullElements();
    for (int p = 0; p < vBlock.getPositionCount(); p++) {
      int vValueCount = vBlock.getValueCount(p);
      if (vValueCount == 0 || (vNullElements && vBlock.nullElementCount(p) == vValueCount)) {
        continue;
      }
      state.seen(true);
      int vStart = vBlock.getFirstValueIndex(p);
      int vEnd = vStart + vValueCount;
      for (int vOffset = vStart; vOffset < vEnd; vOffset++) {
        if (vNullElements && vBlock.isNullElement(vOffset)) {
          continue;
        }
        double vValue = vBlock.getDouble(vOffset);
        state.doubleValue(MinNonFiniteDoubleAggregator.combine(state.doubleValue(), vValue));
      }
    }
  }

  private void addRawBlock(DoubleBlock vBlock, BooleanVector mask) {
    boolean vNullElements = vBlock.mayHaveNullElements();
    for (int p = 0; p < vBlock.getPositionCount(); p++) {
      if (mask.getBoolean(p) == false) {
        continue;
      }
      int vValueCount = vBlock.getValueCount(p);
      if (vValueCount == 0 || (vNullElements && vBlock.nullElementCount(p) == vValueCount)) {
        continue;
      }
      state.seen(true);
      int vStart = vBlock.getFirstValueIndex(p);
      int vEnd = vStart + vValueCount;
      for (int vOffset = vStart; vOffset < vEnd; vOffset++) {
        if (vNullElements && vBlock.isNullElement(vOffset)) {
          continue;
        }
        double vValue = vBlock.getDouble(vOffset);
        state.doubleValue(MinNonFiniteDoubleAggregator.combine(state.doubleValue(), vValue));
      }
    }
  }

  @Override
  public void addIntermediateInput(Page page) {
    assert channels.size() == intermediateBlockCount();
    assert page.getBlockCount() >= channels.get(0) + intermediateStateDesc().size();
    Block minUncast = page.getBlock(channels.get(0));
    if (minUncast.areAllValuesNull()) {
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
    DoubleVector min = ((DoubleBlock) minUncast).asVector();
    assert min.getPositionCount() == 1;
    Block seenUncast = page.getBlock(channels.get(1));
    if (seenUncast.areAllValuesNull()) {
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
    BooleanVector seen = ((BooleanBlock) seenUncast).asVector();
    assert seen.getPositionCount() == 1;
    if (seen.getBoolean(0)) {
      state.doubleValue(MinNonFiniteDoubleAggregator.combine(state.doubleValue(), min.getDouble(0)));
      state.seen(true);
    }
  }

  @Override
  public void evaluateIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
    state.toIntermediate(blocks, offset, driverContext);
  }

  @Override
  public void evaluateFinal(Block[] blocks, int offset, DriverContext driverContext) {
    if (state.seen() == false) {
      blocks[offset] = driverContext.blockFactory().newConstantNullBlock(1);
      return;
    }
    blocks[offset] = driverContext.blockFactory().newConstantDoubleBlockWith(state.doubleValue(), 1);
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
