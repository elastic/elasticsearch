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
import org.elasticsearch.compute.data.ConstantIntVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.arrow.Int16ArrowBufVector;
import org.elasticsearch.compute.data.arrow.Int8ArrowBufVector;
import org.elasticsearch.compute.data.arrow.IntArrowBufVector;
import org.elasticsearch.compute.operator.DriverContext;

/**
 * {@link AggregatorFunction} implementation for {@link MaxIntAggregator}.
 * This class is generated. Edit {@code AggregatorImplementer} instead.
 */
public final class MaxIntAggregatorFunction implements AggregatorFunction {
  private static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
      new IntermediateStateDesc("max", ElementType.INT),
      new IntermediateStateDesc("seen", ElementType.BOOLEAN)  );

  private final DriverContext driverContext;

  private final IntState state;

  private final List<Integer> channels;

  MaxIntAggregatorFunction(DriverContext driverContext, List<Integer> channels) {
    this.driverContext = driverContext;
    this.channels = channels;
    this.state = new IntState(MaxIntAggregator.init());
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
    IntBlock vBlock = page.getBlock(channels.get(0));
    IntVector vVector = vBlock.asVector();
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
    IntBlock vBlock = page.getBlock(channels.get(0));
    IntVector vVector = vBlock.asVector();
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

  private void addRawVector(IntVector vVector) {
    if (vVector.getClass() == IntArrayVector.class) {
      IntArrayVector specialized = (IntArrayVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        int vValue = specialized.getInt(valuesPosition);
        state.intValue(MaxIntAggregator.combine(state.intValue(), vValue));
      }
      return;
    }
    if (vVector.getClass() == IntArrowBufVector.class) {
      IntArrowBufVector specialized = (IntArrowBufVector) vVector;
      MemorySegment bulkSegment = specialized.valuesSegment();
      int bulkCount = specialized.getPositionCount();
      int bulkAcc = state.intValue();
      for (int p = 0; p < bulkCount; p++) {
        int vValue = bulkSegment.getAtIndex(ValueLayout.JAVA_INT_UNALIGNED, p);
        bulkAcc = MaxIntAggregator.combine(bulkAcc, vValue);
      }
      state.intValue(bulkAcc);
      state.seen(true);
      return;
    }
    if (vVector.getClass() == Int16ArrowBufVector.class) {
      Int16ArrowBufVector specialized = (Int16ArrowBufVector) vVector;
      MemorySegment bulkSegment = specialized.valuesSegment();
      int bulkCount = specialized.getPositionCount();
      int bulkAcc = state.intValue();
      for (int p = 0; p < bulkCount; p++) {
        int vValue = bulkSegment.getAtIndex(ValueLayout.JAVA_SHORT_UNALIGNED, p);
        bulkAcc = MaxIntAggregator.combine(bulkAcc, vValue);
      }
      state.intValue(bulkAcc);
      state.seen(true);
      return;
    }
    if (vVector.getClass() == Int8ArrowBufVector.class) {
      Int8ArrowBufVector specialized = (Int8ArrowBufVector) vVector;
      MemorySegment bulkSegment = specialized.valuesSegment();
      int bulkCount = specialized.getPositionCount();
      int bulkAcc = state.intValue();
      for (int p = 0; p < bulkCount; p++) {
        int vValue = bulkSegment.get(ValueLayout.JAVA_BYTE, p);
        bulkAcc = MaxIntAggregator.combine(bulkAcc, vValue);
      }
      state.intValue(bulkAcc);
      state.seen(true);
      return;
    }
    if (vVector.getClass() == ConstantIntVector.class) {
      ConstantIntVector specialized = (ConstantIntVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        int vValue = specialized.getInt(valuesPosition);
        state.intValue(MaxIntAggregator.combine(state.intValue(), vValue));
      }
      return;
    }
    state.seen(true);
    for (int valuesPosition = 0; valuesPosition < vVector.getPositionCount(); valuesPosition++) {
      int vValue = vVector.getInt(valuesPosition);
      state.intValue(MaxIntAggregator.combine(state.intValue(), vValue));
    }
  }

  private void addRawVector(IntVector vVector, BooleanVector mask) {
    if (vVector.getClass() == IntArrayVector.class) {
      IntArrayVector specialized = (IntArrayVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        int vValue = specialized.getInt(valuesPosition);
        state.intValue(MaxIntAggregator.combine(state.intValue(), vValue));
      }
      return;
    }
    if (vVector.getClass() == IntArrowBufVector.class) {
      IntArrowBufVector specialized = (IntArrowBufVector) vVector;
      MemorySegment bulkSegment = specialized.valuesSegment();
      int bulkCount = specialized.getPositionCount();
      int bulkAcc = state.intValue();
      for (int p = 0; p < bulkCount; p++) {
        if (mask.getBoolean(p) == false) {
          continue;
        }
        int vValue = bulkSegment.getAtIndex(ValueLayout.JAVA_INT_UNALIGNED, p);
        bulkAcc = MaxIntAggregator.combine(bulkAcc, vValue);
      }
      state.intValue(bulkAcc);
      state.seen(true);
      return;
    }
    if (vVector.getClass() == Int16ArrowBufVector.class) {
      Int16ArrowBufVector specialized = (Int16ArrowBufVector) vVector;
      MemorySegment bulkSegment = specialized.valuesSegment();
      int bulkCount = specialized.getPositionCount();
      int bulkAcc = state.intValue();
      for (int p = 0; p < bulkCount; p++) {
        if (mask.getBoolean(p) == false) {
          continue;
        }
        int vValue = bulkSegment.getAtIndex(ValueLayout.JAVA_SHORT_UNALIGNED, p);
        bulkAcc = MaxIntAggregator.combine(bulkAcc, vValue);
      }
      state.intValue(bulkAcc);
      state.seen(true);
      return;
    }
    if (vVector.getClass() == Int8ArrowBufVector.class) {
      Int8ArrowBufVector specialized = (Int8ArrowBufVector) vVector;
      MemorySegment bulkSegment = specialized.valuesSegment();
      int bulkCount = specialized.getPositionCount();
      int bulkAcc = state.intValue();
      for (int p = 0; p < bulkCount; p++) {
        if (mask.getBoolean(p) == false) {
          continue;
        }
        int vValue = bulkSegment.get(ValueLayout.JAVA_BYTE, p);
        bulkAcc = MaxIntAggregator.combine(bulkAcc, vValue);
      }
      state.intValue(bulkAcc);
      state.seen(true);
      return;
    }
    if (vVector.getClass() == ConstantIntVector.class) {
      ConstantIntVector specialized = (ConstantIntVector) vVector;
      state.seen(true);
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        int vValue = specialized.getInt(valuesPosition);
        state.intValue(MaxIntAggregator.combine(state.intValue(), vValue));
      }
      return;
    }
    state.seen(true);
    for (int valuesPosition = 0; valuesPosition < vVector.getPositionCount(); valuesPosition++) {
      if (mask.getBoolean(valuesPosition) == false) {
        continue;
      }
      int vValue = vVector.getInt(valuesPosition);
      state.intValue(MaxIntAggregator.combine(state.intValue(), vValue));
    }
  }

  private void addRawBlock(IntBlock vBlock) {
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
        int vValue = vBlock.getInt(vOffset);
        state.intValue(MaxIntAggregator.combine(state.intValue(), vValue));
      }
    }
  }

  private void addRawBlock(IntBlock vBlock, BooleanVector mask) {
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
        int vValue = vBlock.getInt(vOffset);
        state.intValue(MaxIntAggregator.combine(state.intValue(), vValue));
      }
    }
  }

  @Override
  public void addIntermediateInput(Page page) {
    assert channels.size() == intermediateBlockCount();
    assert page.getBlockCount() >= channels.get(0) + intermediateStateDesc().size();
    Block maxUncast = page.getBlock(channels.get(0));
    if (maxUncast.areAllValuesNull()) {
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
    IntVector max = ((IntBlock) maxUncast).asVector();
    assert max.getPositionCount() == 1;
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
      state.intValue(MaxIntAggregator.combine(state.intValue(), max.getInt(0)));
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
    blocks[offset] = driverContext.blockFactory().newConstantIntBlockWith(state.intValue(), 1);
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
