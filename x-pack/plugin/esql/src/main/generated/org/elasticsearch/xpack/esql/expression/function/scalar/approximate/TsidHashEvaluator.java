// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.xpack.esql.expression.function.scalar.approximate;

import java.lang.IllegalArgumentException;
import java.lang.Override;
import java.lang.String;
import java.util.function.Function;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.compute.data.Block;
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
 * {@link ExpressionEvaluator} implementation for {@link TsidHash}.
 * This class is generated. Edit {@code EvaluatorImplementer} instead.
 */
public final class TsidHashEvaluator implements ExpressionEvaluator {
  private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(TsidHashEvaluator.class);

  private final Source source;

  private final ExpressionEvaluator tsid;

  private final ExpressionEvaluator seed;

  private final MurmurHash3.Hash128 scratch;

  private final DriverContext driverContext;

  private Warnings warnings;

  public TsidHashEvaluator(Source source, ExpressionEvaluator tsid, ExpressionEvaluator seed,
      MurmurHash3.Hash128 scratch, DriverContext driverContext) {
    this.source = source;
    this.tsid = tsid;
    this.seed = seed;
    this.scratch = scratch;
    this.driverContext = driverContext;
  }

  @Override
  public Block eval(Page page) {
    try (BytesRefBlock tsidBlock = (BytesRefBlock) tsid.eval(page)) {
      try (LongBlock seedBlock = (LongBlock) seed.eval(page)) {
        BytesRefVector tsidVector = tsidBlock.asVector();
        if (tsidVector == null) {
          return eval(page.getPositionCount(), tsidBlock, seedBlock);
        }
        LongVector seedVector = seedBlock.asVector();
        if (seedVector == null) {
          return eval(page.getPositionCount(), tsidBlock, seedBlock);
        }
        return eval(page.getPositionCount(), tsidVector, seedVector).asBlock();
      }
    }
  }

  @Override
  public long baseRamBytesUsed() {
    long baseRamBytesUsed = BASE_RAM_BYTES_USED;
    baseRamBytesUsed += tsid.baseRamBytesUsed();
    baseRamBytesUsed += seed.baseRamBytesUsed();
    return baseRamBytesUsed;
  }

  public DoubleBlock eval(int positionCount, BytesRefBlock tsidBlock, LongBlock seedBlock) {
    try(DoubleBlock.Builder result = driverContext.blockFactory().newDoubleBlockBuilder(positionCount, true)) {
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
        long seed = seedBlock.getLong(seedBlock.getFirstValueIndex(p));
        result.appendDouble(TsidHash.process(tsid, seed, this.scratch));
      }
      return result.build();
    }
  }

  public DoubleVector eval(int positionCount, BytesRefVector tsidVector, LongVector seedVector) {
    try(DoubleVector.FixedBuilder result = driverContext.blockFactory().newDoubleVectorFixedBuilder(positionCount, true)) {
      BytesRef tsidScratch = new BytesRef();
      position: for (int p = 0; p < positionCount; p++) {
        BytesRef tsid = tsidVector.getBytesRef(p, tsidScratch);
        long seed = seedVector.getLong(p);
        result.appendDouble(p, TsidHash.process(tsid, seed, this.scratch));
      }
      return result.build();
    }
  }

  @Override
  public String toString() {
    return "TsidHashEvaluator[" + "tsid=" + tsid + ", seed=" + seed + "]";
  }

  @Override
  public void close() {
    Releasables.closeExpectNoException(tsid, seed);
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

    private final ExpressionEvaluator.Factory seed;

    private final Function<DriverContext, MurmurHash3.Hash128> scratch;

    public Factory(Source source, ExpressionEvaluator.Factory tsid,
        ExpressionEvaluator.Factory seed, Function<DriverContext, MurmurHash3.Hash128> scratch) {
      this.source = source;
      this.tsid = tsid;
      this.seed = seed;
      this.scratch = scratch;
    }

    @Override
    public TsidHashEvaluator get(DriverContext context) {
      return new TsidHashEvaluator(source, tsid.get(context), seed.get(context), scratch.apply(context), context);
    }

    @Override
    public String toString() {
      return "TsidHashEvaluator[" + "tsid=" + tsid + ", seed=" + seed + "]";
    }
  }
}
