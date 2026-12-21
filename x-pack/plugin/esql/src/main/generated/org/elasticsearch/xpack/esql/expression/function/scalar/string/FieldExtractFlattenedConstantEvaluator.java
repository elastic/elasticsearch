// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.xpack.esql.expression.function.scalar.string;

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
 * {@link ExpressionEvaluator} implementation for {@link FieldExtractFlattened}.
 * This class is generated. Edit {@code EvaluatorImplementer} instead.
 */
public final class FieldExtractFlattenedConstantEvaluator implements ExpressionEvaluator {
  private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(FieldExtractFlattenedConstantEvaluator.class);

  private final Source source;

  private final ExpressionEvaluator flattenedJson;

  private final String path;

  private final String injectedKey;

  private final DriverContext driverContext;

  private Warnings warnings;

  public FieldExtractFlattenedConstantEvaluator(Source source, ExpressionEvaluator flattenedJson,
      String path, String injectedKey, DriverContext driverContext) {
    this.source = source;
    this.flattenedJson = flattenedJson;
    this.path = path;
    this.injectedKey = injectedKey;
    this.driverContext = driverContext;
  }

  @Override
  public Block eval(Page page) {
    try (BytesRefBlock flattenedJsonBlock = (BytesRefBlock) flattenedJson.eval(page)) {
      BytesRefVector flattenedJsonVector = flattenedJsonBlock.asVector();
      if (flattenedJsonVector == null) {
        return eval(page.getPositionCount(), flattenedJsonBlock);
      }
      return eval(page.getPositionCount(), flattenedJsonVector);
    }
  }

  @Override
  public long baseRamBytesUsed() {
    long baseRamBytesUsed = BASE_RAM_BYTES_USED;
    baseRamBytesUsed += flattenedJson.baseRamBytesUsed();
    return baseRamBytesUsed;
  }

  public BytesRefBlock eval(int positionCount, BytesRefBlock flattenedJsonBlock) {
    try(BytesRefBlock.Builder result = driverContext.blockFactory().newBytesRefBlockBuilder(positionCount)) {
      BytesRef flattenedJsonScratch = new BytesRef();
      position: for (int p = 0; p < positionCount; p++) {
        if (flattenedJsonBlock.isNull(p)) {
          result.appendNull();
          continue position;
        }
        switch (flattenedJsonBlock.getValueCount(p)) {
          case 1:
              break;
          default:
              warnings().registerException(new IllegalArgumentException("single-value function encountered multi-value"));
              result.appendNull();
              continue position;
        }
        BytesRef flattenedJson = flattenedJsonBlock.getBytesRef(flattenedJsonBlock.getFirstValueIndex(p), flattenedJsonScratch);
        try {
          FieldExtractFlattened.process(result, flattenedJson, this.path, this.injectedKey);
        } catch (IllegalArgumentException e) {
          warnings().registerException(e);
          result.appendNull();
        }
      }
      return result.build();
    }
  }

  public BytesRefBlock eval(int positionCount, BytesRefVector flattenedJsonVector) {
    try(BytesRefBlock.Builder result = driverContext.blockFactory().newBytesRefBlockBuilder(positionCount)) {
      BytesRef flattenedJsonScratch = new BytesRef();
      position: for (int p = 0; p < positionCount; p++) {
        BytesRef flattenedJson = flattenedJsonVector.getBytesRef(p, flattenedJsonScratch);
        try {
          FieldExtractFlattened.process(result, flattenedJson, this.path, this.injectedKey);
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
    return "FieldExtractFlattenedConstantEvaluator[" + "flattenedJson=" + flattenedJson + ", path=" + path + ", injectedKey=" + injectedKey + "]";
  }

  @Override
  public void close() {
    Releasables.closeExpectNoException(flattenedJson);
  }

  private Warnings warnings() {
    if (warnings == null) {
      this.warnings = driverContext.createWarnings(source);
    }
    return warnings;
  }

  static class Factory implements ExpressionEvaluator.Factory {
    private final Source source;

    private final ExpressionEvaluator.Factory flattenedJson;

    private final String path;

    private final String injectedKey;

    public Factory(Source source, ExpressionEvaluator.Factory flattenedJson, String path,
        String injectedKey) {
      this.source = source;
      this.flattenedJson = flattenedJson;
      this.path = path;
      this.injectedKey = injectedKey;
    }

    @Override
    public FieldExtractFlattenedConstantEvaluator get(DriverContext context) {
      return new FieldExtractFlattenedConstantEvaluator(source, flattenedJson.get(context), path, injectedKey, context);
    }

    @Override
    public String toString() {
      return "FieldExtractFlattenedConstantEvaluator[" + "flattenedJson=" + flattenedJson + ", path=" + path + ", injectedKey=" + injectedKey + "]";
    }
  }
}
