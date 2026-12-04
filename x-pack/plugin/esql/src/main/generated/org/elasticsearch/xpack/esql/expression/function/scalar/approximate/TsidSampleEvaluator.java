// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.xpack.esql.expression.function.scalar.approximate;

import java.lang.IllegalArgumentException;
import java.lang.Override;
import java.lang.String;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Warnings;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.tree.Source;

/**
 * {@link ExpressionEvaluator} implementation for {@link TsidSample}.
 * This class is generated. Edit {@code EvaluatorImplementer} instead.
 */
public final class TsidSampleEvaluator implements ExpressionEvaluator {
  private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(TsidSampleEvaluator.class);

  private final Source source;

  private final ExpressionEvaluator tsid;

  private final ExpressionEvaluator probability;

  private final ExpressionEvaluator seed;

  private final DriverContext driverContext;

  private Warnings warnings;

  public TsidSampleEvaluator(Source source, ExpressionEvaluator tsid,
      ExpressionEvaluator probability, ExpressionEvaluator seed, DriverContext driverContext) {
    this.source = source;
    this.tsid = tsid;
    this.probability = probability;
    this.seed = seed;
    this.driverContext = driverContext;
  }

  @Override
  public Block eval(Page page) {
    try (BytesRefBlock tsidBlock = (BytesRefBlock) tsid.eval(page)) {
      try (DoubleBlock probabilityBlock = (DoubleBlock) probability.eval(page)) {
        try (LongBlock seedBlock = (LongBlock) seed.eval(page)) {
          BytesRefVector tsidVector = tsidBlock.asVector();
          if (tsidVector == null) {
            return eval(page.getPositionCount(), tsidBlock, probabilityBlock, seedBlock);
          }
          DoubleVector probabilityVector = probabilityBlock.asVector();
          if (probabilityVector == null) {
            return eval(page.getPositionCount(), tsidBlock, probabilityBlock, seedBlock);
          }
          LongVector seedVector = seedBlock.asVector();
          if (seedVector == null) {
            return eval(page.getPositionCount(), tsidBlock, probabilityBlock, seedBlock);
          }
          return eval(page.getPositionCount(), tsidVector, probabilityVector, seedVector).asBlock();
        }
      }
    }
  }

  @Override
  public long baseRamBytesUsed() {
    long baseRamBytesUsed = BASE_RAM_BYTES_USED;
    baseRamBytesUsed += tsid.baseRamBytesUsed();
    baseRamBytesUsed += probability.baseRamBytesUsed();
    baseRamBytesUsed += seed.baseRamBytesUsed();
    return baseRamBytesUsed;
  }

  public BooleanBlock eval(int positionCount, BytesRefBlock tsidBlock, DoubleBlock probabilityBlock,
      LongBlock seedBlock) {
    try(BooleanBlock.Builder result = driverContext.blockFactory().newBooleanBlockBuilder(positionCount)) {
      BytesRef tsidScratch = new BytesRef();
      position: for (int p = 0; p < positionCount; p++) {
        if (tsidBlock.isNull(p)) {
          result.appendNull();
          continue position;
        }
        switch (tsidBlock.getValueCount(p)) {
          case 1:
              break;
          default:
              warnings().registerException(new IllegalArgumentException("single-value function encountered multi-value"));
              result.appendNull();
              continue position;
        }
        if (probabilityBlock.isNull(p)) {
          result.appendNull();
          continue position;
        }
        switch (probabilityBlock.getValueCount(p)) {
          case 1:
              break;
          default:
              warnings().registerException(new IllegalArgumentException("single-value function encountered multi-value"));
              result.appendNull();
              continue position;
        }
        if (seedBlock.isNull(p)) {
          result.appendNull();
          continue position;
        }
        switch (seedBlock.getValueCount(p)) {
          case 1:
              break;
          default:
              warnings().registerException(new IllegalArgumentException("single-value function encountered multi-value"));
              result.appendNull();
              continue position;
        }
        BytesRef tsid = tsidBlock.getBytesRef(tsidBlock.getFirstValueIndex(p), tsidScratch);
        double probability = probabilityBlock.getDouble(probabilityBlock.getFirstValueIndex(p));
        long seed = seedBlock.getLong(seedBlock.getFirstValueIndex(p));
        result.appendBoolean(TsidSample.process(tsid, probability, seed));
      }
      return result.build();
    }
  }

  public BooleanVector eval(int positionCount, BytesRefVector tsidVector,
      DoubleVector probabilityVector, LongVector seedVector) {
    try(BooleanVector.FixedBuilder result = driverContext.blockFactory().newBooleanVectorFixedBuilder(positionCount)) {
      BytesRef tsidScratch = new BytesRef();
      position: for (int p = 0; p < positionCount; p++) {
        BytesRef tsid = tsidVector.getBytesRef(p, tsidScratch);
        double probability = probabilityVector.getDouble(p);
        long seed = seedVector.getLong(p);
        result.appendBoolean(p, TsidSample.process(tsid, probability, seed));
      }
      return result.build();
    }
  }

  @Override
  public String toString() {
    return "TsidSampleEvaluator[" + "tsid=" + tsid + ", probability=" + probability + ", seed=" + seed + "]";
  }

  @Override
  public void close() {
    Releasables.closeExpectNoException(tsid, probability, seed);
  }

  private Warnings warnings() {
    if (warnings == null) {
      this.warnings = driverContext.createWarnings(source);
    }
    return warnings;
  }

  static class Factory implements ExpressionEvaluator.Factory {
    private final Source source;

    private final ExpressionEvaluator.Factory tsid;

    private final ExpressionEvaluator.Factory probability;

    private final ExpressionEvaluator.Factory seed;

    public Factory(Source source, ExpressionEvaluator.Factory tsid,
        ExpressionEvaluator.Factory probability, ExpressionEvaluator.Factory seed) {
      this.source = source;
      this.tsid = tsid;
      this.probability = probability;
      this.seed = seed;
    }

    @Override
    public TsidSampleEvaluator get(DriverContext context) {
      return new TsidSampleEvaluator(source, tsid.get(context), probability.get(context), seed.get(context), context);
    }

    @Override
    public String toString() {
      return "TsidSampleEvaluator[" + "tsid=" + tsid + ", probability=" + probability + ", seed=" + seed + "]";
    }
  }
}
