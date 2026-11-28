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
import org.elasticsearch.compute.data.ConstantFloatVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.FloatArrayVector;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.FloatVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.arrow.FloatArrowBufVector;
import org.elasticsearch.compute.operator.DriverContext;

/**
 * {@link AggregatorFunction} implementation for {@link MinFloatAggregator}.
 * This class is generated. Edit {@code AggregatorImplementer} instead.
 */
public final class MinFloatAggregatorFunction implements AggregatorFunction {
  private static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
      new IntermediateStateDesc("min", ElementType.FLOAT),
      new IntermediateStateDesc("seen", ElementType.BOOLEAN)  );

  private final DriverContext driverContext;

  private final FloatState state;

  private final List<Integer> channels;

  MinFloatAggregatorFunction(DriverContext driverContext, List<Integer> channels) {
    this.driverContext = driverContext;
    this.channels = channels;
    this.state = new FloatState(MinFloatAggregator.init());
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
    FloatBlock vBlock = page.getBlock(channels.get(0));
    FloatVector vVector = vBlock.asVector();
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
    FloatBlock vBlock = page.getBlock(channels.get(0));
    FloatVector vVector = vBlock.asVector();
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

  private void addRawVector(FloatVector vVector) {
    if (vVector.getClass() == FloatArrayVector.class) {
      FloatArrayVector specialized = (FloatArrayVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        float vValue = specialized.getFloat(valuesPosition);
        state.floatValue(MinFloatAggregator.combine(state.floatValue(), vValue));
      }
      return;
    }
    if (vVector.getClass() == FloatArrowBufVector.class) {
      FloatArrowBufVector specialized = (FloatArrowBufVector) vVector;
      MemorySegment bulkSegment = specialized.valuesSegment();
      int bulkCount = specialized.getPositionCount();
      float bulkAcc = state.floatValue();
      for (int p = 0; p < bulkCount; p++) {
        float vValue = bulkSegment.getAtIndex(ValueLayout.JAVA_FLOAT_UNALIGNED, p);
        bulkAcc = MinFloatAggregator.combine(bulkAcc, vValue);
      }
      state.floatValue(bulkAcc);
      state.seen(true);
      return;
    }
    if (vVector.getClass() == ConstantFloatVector.class) {
      ConstantFloatVector specialized = (ConstantFloatVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        float vValue = specialized.getFloat(valuesPosition);
        state.floatValue(MinFloatAggregator.combine(state.floatValue(), vValue));
      }
      return;
    }
    state.seen(true);
    for (int valuesPosition = 0; valuesPosition < vVector.getPositionCount(); valuesPosition++) {
      float vValue = vVector.getFloat(valuesPosition);
      state.floatValue(MinFloatAggregator.combine(state.floatValue(), vValue));
    }
  }

  private void addRawVector(FloatVector vVector, BooleanVector mask) {
    if (vVector.getClass() == FloatArrayVector.class) {
      FloatArrayVector specialized = (FloatArrayVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        float vValue = specialized.getFloat(valuesPosition);
        state.floatValue(MinFloatAggregator.combine(state.floatValue(), vValue));
      }
      return;
    }
    if (vVector.getClass() == FloatArrowBufVector.class) {
      FloatArrowBufVector specialized = (FloatArrowBufVector) vVector;
      MemorySegment bulkSegment = specialized.valuesSegment();
      int bulkCount = specialized.getPositionCount();
      float bulkAcc = state.floatValue();
      for (int p = 0; p < bulkCount; p++) {
        if (mask.getBoolean(p) == false) {
          continue;
        }
        float vValue = bulkSegment.getAtIndex(ValueLayout.JAVA_FLOAT_UNALIGNED, p);
        bulkAcc = MinFloatAggregator.combine(bulkAcc, vValue);
      }
      state.floatValue(bulkAcc);
      state.seen(true);
      return;
    }
    if (vVector.getClass() == ConstantFloatVector.class) {
      ConstantFloatVector specialized = (ConstantFloatVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        float vValue = specialized.getFloat(valuesPosition);
        state.floatValue(MinFloatAggregator.combine(state.floatValue(), vValue));
      }
      return;
    }
    state.seen(true);
    for (int valuesPosition = 0; valuesPosition < vVector.getPositionCount(); valuesPosition++) {
      if (mask.getBoolean(valuesPosition) == false) {
        continue;
      }
      float vValue = vVector.getFloat(valuesPosition);
      state.floatValue(MinFloatAggregator.combine(state.floatValue(), vValue));
    }
  }

  private void addRawBlock(FloatBlock vBlock) {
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
        float vValue = vBlock.getFloat(vOffset);
        state.floatValue(MinFloatAggregator.combine(state.floatValue(), vValue));
      }
    }
  }

  private void addRawBlock(FloatBlock vBlock, BooleanVector mask) {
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
        float vValue = vBlock.getFloat(vOffset);
        state.floatValue(MinFloatAggregator.combine(state.floatValue(), vValue));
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
    FloatVector min = ((FloatBlock) minUncast).asVector();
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
      state.floatValue(MinFloatAggregator.combine(state.floatValue(), min.getFloat(0)));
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
    blocks[offset] = driverContext.blockFactory().newConstantFloatBlockWith(state.floatValue(), 1);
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
