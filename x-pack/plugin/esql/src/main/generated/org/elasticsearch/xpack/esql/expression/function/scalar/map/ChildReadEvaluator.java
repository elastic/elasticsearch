// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import java.lang.IllegalArgumentException;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.function.Function;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Warnings;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.tree.Source;

/**
 * {@link ExpressionEvaluator} implementation for {@link ChildRead}.
 * This class is generated. Edit {@code EvaluatorImplementer} instead.
 */
public final class ChildReadEvaluator implements ExpressionEvaluator {
  private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(ChildReadEvaluator.class);

  private final Source source;

  private final ExpressionEvaluator maps;

  private final MapLike.BytesChildReader reader;

  private final BytesRef scratch;

  private final List<BytesRef> children;

  private final DriverContext driverContext;

  private Warnings warnings;

  public ChildReadEvaluator(Source source, ExpressionEvaluator maps,
      MapLike.BytesChildReader reader, BytesRef scratch, List<BytesRef> children,
      DriverContext driverContext) {
    this.source = source;
    this.maps = maps;
    this.reader = reader;
    this.scratch = scratch;
    this.children = children;
    this.driverContext = driverContext;
  }

  @Override
  public Block eval(Page page) {
    try (BytesRefBlock mapsBlock = (BytesRefBlock) maps.eval(page)) {
      return eval(page.getPositionCount(), mapsBlock);
    }
  }

  @Override
  public long baseRamBytesUsed() {
    long baseRamBytesUsed = BASE_RAM_BYTES_USED;
    baseRamBytesUsed += maps.baseRamBytesUsed();
    return baseRamBytesUsed;
  }

  public BytesRefBlock eval(int positionCount, BytesRefBlock mapsBlock) {
    try(BytesRefBlock.Builder result = driverContext.blockFactory().newBytesRefBlockBuilder(positionCount)) {
      position: for (int p = 0; p < positionCount; p++) {
        boolean allBlocksAreNulls = true;
        if (!mapsBlock.isNull(p)) {
          allBlocksAreNulls = false;
        }
        if (allBlocksAreNulls) {
          result.appendNull();
          continue position;
        }
        try {
          ChildRead.process(result, p, mapsBlock, this.reader, this.scratch, this.children);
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
    return "ChildReadEvaluator[" + "maps=" + maps + ", reader=" + reader + "]";
  }

  @Override
  public void close() {
    Releasables.closeExpectNoException(maps);
  }

  private Warnings warnings() {
    if (warnings == null) {
      this.warnings = driverContext.createWarnings(source);
    }
    return warnings;
  }

  static class Factory implements ExpressionEvaluator.Factory {
    private final Source source;

    private final ExpressionEvaluator.Factory maps;

    private final MapLike.BytesChildReader reader;

    private final Function<DriverContext, BytesRef> scratch;

    private final Function<DriverContext, List<BytesRef>> children;

    public Factory(Source source, ExpressionEvaluator.Factory maps, MapLike.BytesChildReader reader,
        Function<DriverContext, BytesRef> scratch,
        Function<DriverContext, List<BytesRef>> children) {
      this.source = source;
      this.maps = maps;
      this.reader = reader;
      this.scratch = scratch;
      this.children = children;
    }

    @Override
    public ChildReadEvaluator get(DriverContext context) {
      return new ChildReadEvaluator(source, maps.get(context), reader, scratch.apply(context), children.apply(context), context);
    }

    @Override
    public String toString() {
      return "ChildReadEvaluator[" + "maps=" + maps + ", reader=" + reader + "]";
    }
  }
}
