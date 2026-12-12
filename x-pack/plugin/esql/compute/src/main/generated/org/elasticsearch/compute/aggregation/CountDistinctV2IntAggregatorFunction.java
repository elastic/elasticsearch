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
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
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
 * {@link AggregatorFunction} implementation for {@link CountDistinctV2IntAggregator}.
 * This class is generated. Edit {@code AggregatorImplementer} instead.
 */
public final class CountDistinctV2IntAggregatorFunction implements AggregatorFunction {
  private static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
      new IntermediateStateDesc("values", ElementType.INT),
      new IntermediateStateDesc("registers", ElementType.BYTES_REF)  );

  private final DriverContext driverContext;

  private final CountDistinctStates.SingleState state;

  private final List<Integer> channels;

  private final int precision;

  CountDistinctV2IntAggregatorFunction(DriverContext driverContext, List<Integer> channels,
      int precision) {
    this.precision = precision;
    this.driverContext = driverContext;
    this.channels = channels;
    this.state = CountDistinctV2IntAggregator.initSingle(driverContext, precision);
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
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        int vValue = specialized.getInt(valuesPosition);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
      return;
    }
    if (vVector.getClass() == IntArrowBufVector.class) {
      IntArrowBufVector specialized = (IntArrowBufVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        int vValue = specialized.getInt(valuesPosition);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
      return;
    }
    if (vVector.getClass() == Int16ArrowBufVector.class) {
      Int16ArrowBufVector specialized = (Int16ArrowBufVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        int vValue = specialized.getInt(valuesPosition);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
      return;
    }
    if (vVector.getClass() == Int8ArrowBufVector.class) {
      Int8ArrowBufVector specialized = (Int8ArrowBufVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        int vValue = specialized.getInt(valuesPosition);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
      return;
    }
    if (vVector.getClass() == ConstantIntVector.class) {
      ConstantIntVector specialized = (ConstantIntVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        int vValue = specialized.getInt(valuesPosition);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
      return;
    }
    for (int valuesPosition = 0; valuesPosition < vVector.getPositionCount(); valuesPosition++) {
      int vValue = vVector.getInt(valuesPosition);
      CountDistinctV2IntAggregator.combine(state, vValue);
    }
  }

  private void addRawVector(IntVector vVector, BooleanVector mask) {
    if (vVector.getClass() == IntArrayVector.class) {
      IntArrayVector specialized = (IntArrayVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        int vValue = specialized.getInt(valuesPosition);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
      return;
    }
    if (vVector.getClass() == IntArrowBufVector.class) {
      IntArrowBufVector specialized = (IntArrowBufVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        int vValue = specialized.getInt(valuesPosition);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
      return;
    }
    if (vVector.getClass() == Int16ArrowBufVector.class) {
      Int16ArrowBufVector specialized = (Int16ArrowBufVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        int vValue = specialized.getInt(valuesPosition);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
      return;
    }
    if (vVector.getClass() == Int8ArrowBufVector.class) {
      Int8ArrowBufVector specialized = (Int8ArrowBufVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        int vValue = specialized.getInt(valuesPosition);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
      return;
    }
    if (vVector.getClass() == ConstantIntVector.class) {
      ConstantIntVector specialized = (ConstantIntVector) vVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        int vValue = specialized.getInt(valuesPosition);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
      return;
    }
    for (int valuesPosition = 0; valuesPosition < vVector.getPositionCount(); valuesPosition++) {
      if (mask.getBoolean(valuesPosition) == false) {
        continue;
      }
      int vValue = vVector.getInt(valuesPosition);
      CountDistinctV2IntAggregator.combine(state, vValue);
    }
  }

  private void addRawBlock(IntBlock vBlock) {
    for (int p = 0; p < vBlock.getPositionCount(); p++) {
      int vValueCount = vBlock.getValueCount(p);
      if (vValueCount == 0) {
        continue;
      }
      int vStart = vBlock.getFirstValueIndex(p);
      int vEnd = vStart + vValueCount;
      for (int vOffset = vStart; vOffset < vEnd; vOffset++) {
        int vValue = vBlock.getInt(vOffset);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
    }
  }

  private void addRawBlock(IntBlock vBlock, BooleanVector mask) {
    for (int p = 0; p < vBlock.getPositionCount(); p++) {
      if (mask.getBoolean(p) == false) {
        continue;
      }
      int vValueCount = vBlock.getValueCount(p);
      if (vValueCount == 0) {
        continue;
      }
      int vStart = vBlock.getFirstValueIndex(p);
      int vEnd = vStart + vValueCount;
      for (int vOffset = vStart; vOffset < vEnd; vOffset++) {
        int vValue = vBlock.getInt(vOffset);
        CountDistinctV2IntAggregator.combine(state, vValue);
      }
    }
  }

  @Override
  public void addIntermediateInput(Page page) {
    assert channels.size() == intermediateBlockCount();
    assert page.getBlockCount() >= channels.get(0) + intermediateStateDesc().size();
    Block valuesUncast = page.getBlock(channels.get(0));
    if (valuesUncast.areAllValuesNull()) {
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
    IntBlock values = (IntBlock) valuesUncast;
    assert values.getPositionCount() == 1;
    Block registersUncast = page.getBlock(channels.get(1));
    if (registersUncast.areAllValuesNull()) {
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
    BytesRefVector registers = ((BytesRefBlock) registersUncast).asVector();
    assert registers.getPositionCount() == 1;
    BytesRef registersScratch = new BytesRef();
    CountDistinctV2IntAggregator.combineIntermediate(state, values, registers.getBytesRef(0, registersScratch));
  }

  @Override
  public void evaluateIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
    state.toIntermediate(blocks, offset, driverContext);
  }

  @Override
  public void evaluateFinal(Block[] blocks, int offset, DriverContext driverContext) {
    blocks[offset] = CountDistinctV2IntAggregator.evaluateFinal(state, driverContext);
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
