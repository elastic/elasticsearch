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
 * {@link AggregatorFunction} implementation for {@link DerivDoubleAggregator}.
 * This class is generated. Edit {@code AggregatorImplementer} instead.
 */
public final class DerivDoubleAggregatorFunction implements AggregatorFunction {
  private static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
      new IntermediateStateDesc("count", ElementType.LONG),
      new IntermediateStateDesc("sumVal", ElementType.DOUBLE),
      new IntermediateStateDesc("sumTs", ElementType.DOUBLE),
      new IntermediateStateDesc("sumTsVal", ElementType.DOUBLE),
      new IntermediateStateDesc("sumTsSq", ElementType.DOUBLE)  );

  private final DriverContext driverContext;

  private final SimpleLinearRegressionWithTimeseries state;

  private final List<Integer> channels;

  private final boolean dateNanos;

  DerivDoubleAggregatorFunction(DriverContext driverContext, List<Integer> channels,
      boolean dateNanos) {
    this.dateNanos = dateNanos;
    this.driverContext = driverContext;
    this.channels = channels;
    this.state = DerivDoubleAggregator.initSingle(driverContext, dateNanos);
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
    DoubleBlock valueBlock = page.getBlock(channels.get(0));
    LongBlock timestampBlock = page.getBlock(channels.get(1));
    DoubleVector valueVector = valueBlock.asVector();
    if (valueVector == null) {
      if (valueBlock.areAllValuesNull()) {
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
      addRawBlock(valueBlock, timestampBlock, mask);
      return;
    }
    LongVector timestampVector = timestampBlock.asVector();
    if (timestampVector == null) {
      if (timestampBlock.areAllValuesNull()) {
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
      addRawBlock(valueBlock, timestampBlock, mask);
      return;
    }
    addRawVector(valueVector, timestampVector, mask);
  }

  private void addRawInputNotMasked(Page page) {
    DoubleBlock valueBlock = page.getBlock(channels.get(0));
    LongBlock timestampBlock = page.getBlock(channels.get(1));
    DoubleVector valueVector = valueBlock.asVector();
    if (valueVector == null) {
      if (valueBlock.areAllValuesNull()) {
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
      addRawBlock(valueBlock, timestampBlock);
      return;
    }
    LongVector timestampVector = timestampBlock.asVector();
    if (timestampVector == null) {
      if (timestampBlock.areAllValuesNull()) {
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
      addRawBlock(valueBlock, timestampBlock);
      return;
    }
    addRawVector(valueVector, timestampVector);
  }

  private void addRawVector(DoubleVector valueVector, LongVector timestampVector) {
    if (valueVector.getClass() == DoubleArrayVector.class) {
      DoubleArrayVector specialized = (DoubleArrayVector) valueVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        double valueValue = specialized.getDouble(valuesPosition);
        long timestampValue = timestampVector.getLong(valuesPosition);
        DerivDoubleAggregator.combine(state, valueValue, timestampValue);
      }
      return;
    }
    if (valueVector.getClass() == DoubleArrowBufVector.class) {
      DoubleArrowBufVector specialized = (DoubleArrowBufVector) valueVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        double valueValue = specialized.getDouble(valuesPosition);
        long timestampValue = timestampVector.getLong(valuesPosition);
        DerivDoubleAggregator.combine(state, valueValue, timestampValue);
      }
      return;
    }
    if (valueVector.getClass() == ConstantDoubleVector.class) {
      ConstantDoubleVector specialized = (ConstantDoubleVector) valueVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        double valueValue = specialized.getDouble(valuesPosition);
        long timestampValue = timestampVector.getLong(valuesPosition);
        DerivDoubleAggregator.combine(state, valueValue, timestampValue);
      }
      return;
    }
    for (int valuesPosition = 0; valuesPosition < valueVector.getPositionCount(); valuesPosition++) {
      double valueValue = valueVector.getDouble(valuesPosition);
      long timestampValue = timestampVector.getLong(valuesPosition);
      DerivDoubleAggregator.combine(state, valueValue, timestampValue);
    }
  }

  private void addRawVector(DoubleVector valueVector, LongVector timestampVector,
      BooleanVector mask) {
    if (valueVector.getClass() == DoubleArrayVector.class) {
      DoubleArrayVector specialized = (DoubleArrayVector) valueVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        double valueValue = specialized.getDouble(valuesPosition);
        long timestampValue = timestampVector.getLong(valuesPosition);
        DerivDoubleAggregator.combine(state, valueValue, timestampValue);
      }
      return;
    }
    if (valueVector.getClass() == DoubleArrowBufVector.class) {
      DoubleArrowBufVector specialized = (DoubleArrowBufVector) valueVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        double valueValue = specialized.getDouble(valuesPosition);
        long timestampValue = timestampVector.getLong(valuesPosition);
        DerivDoubleAggregator.combine(state, valueValue, timestampValue);
      }
      return;
    }
    if (valueVector.getClass() == ConstantDoubleVector.class) {
      ConstantDoubleVector specialized = (ConstantDoubleVector) valueVector;
      for (int valuesPosition = 0; valuesPosition < specialized.getPositionCount(); valuesPosition++) {
        if (mask.getBoolean(valuesPosition) == false) {
          continue;
        }
        double valueValue = specialized.getDouble(valuesPosition);
        long timestampValue = timestampVector.getLong(valuesPosition);
        DerivDoubleAggregator.combine(state, valueValue, timestampValue);
      }
      return;
    }
    for (int valuesPosition = 0; valuesPosition < valueVector.getPositionCount(); valuesPosition++) {
      if (mask.getBoolean(valuesPosition) == false) {
        continue;
      }
      double valueValue = valueVector.getDouble(valuesPosition);
      long timestampValue = timestampVector.getLong(valuesPosition);
      DerivDoubleAggregator.combine(state, valueValue, timestampValue);
    }
  }

  private void addRawBlock(DoubleBlock valueBlock, LongBlock timestampBlock) {
    boolean valueNullElements = valueBlock.mayHaveNullElements();
    boolean timestampNullElements = timestampBlock.mayHaveNullElements();
    for (int p = 0; p < valueBlock.getPositionCount(); p++) {
      int valueValueCount = valueBlock.getValueCount(p);
      if (valueValueCount == 0 || (valueNullElements && valueBlock.nullElementCount(p) == valueValueCount)) {
        continue;
      }
      int timestampValueCount = timestampBlock.getValueCount(p);
      if (timestampValueCount == 0 || (timestampNullElements && timestampBlock.nullElementCount(p) == timestampValueCount)) {
        continue;
      }
      int valueStart = valueBlock.getFirstValueIndex(p);
      int valueEnd = valueStart + valueValueCount;
      for (int valueOffset = valueStart; valueOffset < valueEnd; valueOffset++) {
        if (valueNullElements && valueBlock.isNullElement(valueOffset)) {
          continue;
        }
        double valueValue = valueBlock.getDouble(valueOffset);
        int timestampStart = timestampBlock.getFirstValueIndex(p);
        int timestampEnd = timestampStart + timestampValueCount;
        for (int timestampOffset = timestampStart; timestampOffset < timestampEnd; timestampOffset++) {
          if (timestampNullElements && timestampBlock.isNullElement(timestampOffset)) {
            continue;
          }
          long timestampValue = timestampBlock.getLong(timestampOffset);
          DerivDoubleAggregator.combine(state, valueValue, timestampValue);
        }
      }
    }
  }

  private void addRawBlock(DoubleBlock valueBlock, LongBlock timestampBlock, BooleanVector mask) {
    boolean valueNullElements = valueBlock.mayHaveNullElements();
    boolean timestampNullElements = timestampBlock.mayHaveNullElements();
    for (int p = 0; p < valueBlock.getPositionCount(); p++) {
      if (mask.getBoolean(p) == false) {
        continue;
      }
      int valueValueCount = valueBlock.getValueCount(p);
      if (valueValueCount == 0 || (valueNullElements && valueBlock.nullElementCount(p) == valueValueCount)) {
        continue;
      }
      int timestampValueCount = timestampBlock.getValueCount(p);
      if (timestampValueCount == 0 || (timestampNullElements && timestampBlock.nullElementCount(p) == timestampValueCount)) {
        continue;
      }
      int valueStart = valueBlock.getFirstValueIndex(p);
      int valueEnd = valueStart + valueValueCount;
      for (int valueOffset = valueStart; valueOffset < valueEnd; valueOffset++) {
        if (valueNullElements && valueBlock.isNullElement(valueOffset)) {
          continue;
        }
        double valueValue = valueBlock.getDouble(valueOffset);
        int timestampStart = timestampBlock.getFirstValueIndex(p);
        int timestampEnd = timestampStart + timestampValueCount;
        for (int timestampOffset = timestampStart; timestampOffset < timestampEnd; timestampOffset++) {
          if (timestampNullElements && timestampBlock.isNullElement(timestampOffset)) {
            continue;
          }
          long timestampValue = timestampBlock.getLong(timestampOffset);
          DerivDoubleAggregator.combine(state, valueValue, timestampValue);
        }
      }
    }
  }

  @Override
  public void addIntermediateInput(Page page) {
    assert channels.size() == intermediateBlockCount();
    assert page.getBlockCount() >= channels.get(0) + intermediateStateDesc().size();
    Block countUncast = page.getBlock(channels.get(0));
    if (countUncast.areAllValuesNull()) {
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
    LongVector count = ((LongBlock) countUncast).asVector();
    assert count.getPositionCount() == 1;
    Block sumValUncast = page.getBlock(channels.get(1));
    if (sumValUncast.areAllValuesNull()) {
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
    DoubleVector sumVal = ((DoubleBlock) sumValUncast).asVector();
    assert sumVal.getPositionCount() == 1;
    Block sumTsUncast = page.getBlock(channels.get(2));
    if (sumTsUncast.areAllValuesNull()) {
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
    DoubleVector sumTs = ((DoubleBlock) sumTsUncast).asVector();
    assert sumTs.getPositionCount() == 1;
    Block sumTsValUncast = page.getBlock(channels.get(3));
    if (sumTsValUncast.areAllValuesNull()) {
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
    DoubleVector sumTsVal = ((DoubleBlock) sumTsValUncast).asVector();
    assert sumTsVal.getPositionCount() == 1;
    Block sumTsSqUncast = page.getBlock(channels.get(4));
    if (sumTsSqUncast.areAllValuesNull()) {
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
    DoubleVector sumTsSq = ((DoubleBlock) sumTsSqUncast).asVector();
    assert sumTsSq.getPositionCount() == 1;
    DerivDoubleAggregator.combineIntermediate(state, count.getLong(0), sumVal.getDouble(0), sumTs.getDouble(0), sumTsVal.getDouble(0), sumTsSq.getDouble(0));
  }

  @Override
  public void evaluateIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
    state.toIntermediate(blocks, offset, driverContext);
  }

  @Override
  public void evaluateFinal(Block[] blocks, int offset, DriverContext driverContext) {
    blocks[offset] = DerivDoubleAggregator.evaluateFinal(state, driverContext);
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
