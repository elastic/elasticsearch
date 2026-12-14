// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import java.lang.IllegalArgumentException;
import java.lang.Override;
import java.lang.String;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Warnings;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.tree.Source;

/**
 * {@link ExpressionEvaluator} implementation for {@link MapValueRead}.
 * This class is generated. Edit {@code EvaluatorImplementer} instead.
 */
public final class MapValueReadFlattenedEvaluator implements ExpressionEvaluator {
  private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(MapValueReadFlattenedEvaluator.class);

  private final Source source;

  private final ExpressionEvaluator map;

  private final String path;

  private final DriverContext driverContext;

  private Warnings warnings;

  public MapValueReadFlattenedEvaluator(Source source, ExpressionEvaluator map, String path,
      DriverContext driverContext) {
    this.source = source;
    this.map = map;
    this.path = path;
    this.driverContext = driverContext;
  }

  @Override
  public Block eval(Page page) {
    try (BytesRefBlock mapBlock = (BytesRefBlock) map.eval(page)) {
      BytesRefVector mapVector = mapBlock.asVector();
      if (mapVector == null) {
        return eval(page.getPositionCount(), mapBlock);
      }
      return eval(page.getPositionCount(), mapVector);
    }
  }

  @Override
  public long baseRamBytesUsed() {
    long baseRamBytesUsed = BASE_RAM_BYTES_USED;
    baseRamBytesUsed += map.baseRamBytesUsed();
    return baseRamBytesUsed;
  }

  public BytesRefBlock eval(int positionCount, BytesRefBlock mapBlock) {
    try(BytesRefBlock.Builder result = driverContext.blockFactory().newBytesRefBlockBuilder(positionCount)) {
      BytesRef mapScratch = new BytesRef();
      position: for (int p = 0; p < positionCount; p++) {
        if (mapBlock.isNull(p)) {
          result.appendNull();
          continue position;
        }
        switch (mapBlock.getValueCount(p)) {
          case 1:
              break;
          default:
              warnings().registerException(new IllegalArgumentException("single-value function encountered multi-value"));
              result.appendNull();
              continue position;
        }
        BytesRef map = mapBlock.getBytesRef(mapBlock.getFirstValueIndex(p), mapScratch);
        try {
          MapValueRead.processFlattened(result, map, this.path);
        } catch (IllegalArgumentException e) {
          warnings().registerException(e);
          result.appendNull();
        }
      }
      return result.build();
    }
  }

  public BytesRefBlock eval(int positionCount, BytesRefVector mapVector) {
    try(BytesRefBlock.Builder result = driverContext.blockFactory().newBytesRefBlockBuilder(positionCount)) {
      BytesRef mapScratch = new BytesRef();
      position: for (int p = 0; p < positionCount; p++) {
        BytesRef map = mapVector.getBytesRef(p, mapScratch);
        try {
          MapValueRead.processFlattened(result, map, this.path);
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
    return "MapValueReadFlattenedEvaluator[" + "map=" + map + ", path=" + path + "]";
  }

  @Override
  public void close() {
    Releasables.closeExpectNoException(map);
  }

  private Warnings warnings() {
    if (warnings == null) {
      this.warnings = driverContext.createWarnings(source);
    }
    return warnings;
  }

  static class Factory implements ExpressionEvaluator.Factory {
    private final Source source;

    private final ExpressionEvaluator.Factory map;

    private final String path;

    public Factory(Source source, ExpressionEvaluator.Factory map, String path) {
      this.source = source;
      this.map = map;
      this.path = path;
    }

    @Override
    public MapValueReadFlattenedEvaluator get(DriverContext context) {
      return new MapValueReadFlattenedEvaluator(source, map.get(context), path, context);
    }

    @Override
    public String toString() {
      return "MapValueReadFlattenedEvaluator[" + "map=" + map + ", path=" + path + "]";
    }
  }
}
