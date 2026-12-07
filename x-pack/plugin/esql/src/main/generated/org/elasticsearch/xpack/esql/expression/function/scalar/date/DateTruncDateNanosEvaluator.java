// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.xpack.esql.expression.function.scalar.date;

import java.lang.IllegalArgumentException;
import java.lang.Override;
import java.lang.String;
import java.util.function.Function;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.Rounding;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Warnings;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.tree.Source;

/**
 * {@link ExpressionEvaluator} implementation for {@link DateTrunc}.
 * This class is generated. Edit {@code EvaluatorImplementer} instead.
 */
public final class DateTruncDateNanosEvaluator implements ExpressionEvaluator {
  private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(DateTruncDateNanosEvaluator.class);

  private final Source source;

  private final ExpressionEvaluator fieldVal;

  private final Rounding.Prepared rounding;

  private final DateTrunc.LastBucket lastBucket;

  private final DriverContext driverContext;

  private Warnings warnings;

  public DateTruncDateNanosEvaluator(Source source, ExpressionEvaluator fieldVal,
      Rounding.Prepared rounding, DateTrunc.LastBucket lastBucket, DriverContext driverContext) {
    this.source = source;
    this.fieldVal = fieldVal;
    this.rounding = rounding;
    this.lastBucket = lastBucket;
    this.driverContext = driverContext;
  }

  @Override
  public Block eval(Page page) {
    try (LongBlock fieldValBlock = (LongBlock) fieldVal.eval(page)) {
      LongVector fieldValVector = fieldValBlock.asVector();
      if (fieldValVector == null) {
        return eval(page.getPositionCount(), fieldValBlock);
      }
      return eval(page.getPositionCount(), fieldValVector);
    }
  }

  @Override
  public long baseRamBytesUsed() {
    long baseRamBytesUsed = BASE_RAM_BYTES_USED;
    baseRamBytesUsed += fieldVal.baseRamBytesUsed();
    return baseRamBytesUsed;
  }

  public LongBlock eval(int positionCount, LongBlock fieldValBlock) {
    try(LongBlock.Builder result = driverContext.blockFactory().newLongBlockBuilder(positionCount, true)) {
      position: for (int p = 0; p < positionCount; p++) {
        if (fieldValBlock.isNull(p)) {
          result.appendNull();
          continue position;
        }
        switch (fieldValBlock.getValueCount(p)) {
          case 1:
              break;
          default:
              warnings().registerException(new IllegalArgumentException("single-value function encountered multi-value"));
              result.appendNull();
              continue position;
        }
        long fieldVal = fieldValBlock.getLong(fieldValBlock.getFirstValueIndex(p));
        try {
          result.appendLong(DateTrunc.processDateNanos(fieldVal, this.rounding, this.lastBucket));
        } catch (IllegalArgumentException e) {
          warnings().registerException(e);
          result.appendNull();
        }
      }
      return result.build();
    }
  }

  public LongBlock eval(int positionCount, LongVector fieldValVector) {
    try(LongBlock.Builder result = driverContext.blockFactory().newLongBlockBuilder(positionCount, true)) {
      position: for (int p = 0; p < positionCount; p++) {
        long fieldVal = fieldValVector.getLong(p);
        try {
          result.appendLong(DateTrunc.processDateNanos(fieldVal, this.rounding, this.lastBucket));
        } catch (IllegalArgumentException e) {
          warnings().registerException(e);
          result.appendNull();
        }
      }
      return result.build();
    }
  }

  @Override
  public String toString() {
    return "DateTruncDateNanosEvaluator[" + "fieldVal=" + fieldVal + ", rounding=" + rounding + "]";
  }

  @Override
  public void close() {
    Releasables.closeExpectNoException(fieldVal);
  }

  private Warnings warnings() {
    if (warnings == null) {
      this.warnings = driverContext.createWarnings(source);
    }
    return warnings;
  }

  static class Factory implements ExpressionEvaluator.Factory {
    private final Source source;

    private final ExpressionEvaluator.Factory fieldVal;

    private final Rounding.Prepared rounding;

    private final Function<DriverContext, DateTrunc.LastBucket> lastBucket;

    public Factory(Source source, ExpressionEvaluator.Factory fieldVal, Rounding.Prepared rounding,
        Function<DriverContext, DateTrunc.LastBucket> lastBucket) {
      this.source = source;
      this.fieldVal = fieldVal;
      this.rounding = rounding;
      this.lastBucket = lastBucket;
    }

    @Override
    public DateTruncDateNanosEvaluator get(DriverContext context) {
      return new DateTruncDateNanosEvaluator(source, fieldVal.get(context), rounding, lastBucket.apply(context), context);
    }

    @Override
    public String toString() {
      return "DateTruncDateNanosEvaluator[" + "fieldVal=" + fieldVal + ", rounding=" + rounding + "]";
    }
  }
}
