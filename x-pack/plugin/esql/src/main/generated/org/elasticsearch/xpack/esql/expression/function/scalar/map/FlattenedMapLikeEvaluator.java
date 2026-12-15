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
 * {@link ExpressionEvaluator} implementation for {@link FlattenedMapLike}.
 * This class is generated. Edit {@code EvaluatorImplementer} instead.
 */
public final class FlattenedMapLikeEvaluator implements ExpressionEvaluator {
  private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(FlattenedMapLikeEvaluator.class);

  private final Source source;

  private final ExpressionEvaluator maps;

  private final String path;

  private final BytesRef scratch;

  private final List<BytesRef> values;

  private final DriverContext driverContext;

  private Warnings warnings;

  public FlattenedMapLikeEvaluator(Source source, ExpressionEvaluator maps, String path,
      BytesRef scratch, List<BytesRef> values, DriverContext driverContext) {
    this.source = source;
    this.maps = maps;
    this.path = path;
    this.scratch = scratch;
    this.values = values;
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
          FlattenedMapLike.process(result, p, mapsBlock, this.path, this.scratch, this.values);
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
    return "FlattenedMapLikeEvaluator[" + "maps=" + maps + ", path=" + path + "]";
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

    private final String path;

    private final Function<DriverContext, BytesRef> scratch;

    private final Function<DriverContext, List<BytesRef>> values;

    public Factory(Source source, ExpressionEvaluator.Factory maps, String path,
        Function<DriverContext, BytesRef> scratch, Function<DriverContext, List<BytesRef>> values) {
      this.source = source;
      this.maps = maps;
      this.path = path;
      this.scratch = scratch;
      this.values = values;
    }

    @Override
    public FlattenedMapLikeEvaluator get(DriverContext context) {
      return new FlattenedMapLikeEvaluator(source, maps.get(context), path, scratch.apply(context), values.apply(context), context);
    }

    @Override
    public String toString() {
      return "FlattenedMapLikeEvaluator[" + "maps=" + maps + ", path=" + path + "]";
    }
  }
}
