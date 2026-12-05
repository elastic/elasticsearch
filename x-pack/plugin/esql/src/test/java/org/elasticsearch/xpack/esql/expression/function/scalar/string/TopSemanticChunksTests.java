/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase;
import org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSemanticChunks.ChunkOptions;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * {@code TOP_SEMANTIC_CHUNKS} is never evaluated, so this extends {@link AbstractFunctionTestCase} directly: the scalar-function base
 * class would run fold and evaluator tests that cannot pass. The test cases only supply signatures for the function-info checks.
 */
public class TopSemanticChunksTests extends AbstractFunctionTestCase {

    public TopSemanticChunksTests(@Name("TestCase") Supplier<TestCaseSupplier.TestCase> testCaseSupplier) {
        this.testCase = testCaseSupplier.get();
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        List<TestCaseSupplier> suppliers = new ArrayList<>();
        for (DataType queryType : List.of(DataType.KEYWORD, DataType.TEXT)) {
            suppliers.add(supplier(queryType, false));
            suppliers.add(supplier(queryType, true));
        }
        return parameterSuppliersFromTypedData(suppliers);
    }

    private static TestCaseSupplier supplier(DataType queryType, boolean withOptions) {
        List<DataType> types = withOptions ? List.of(DataType.TEXT, queryType, UNSUPPORTED) : List.of(DataType.TEXT, queryType);
        return new TestCaseSupplier("TopSemanticChunks " + types, types, () -> {
            List<TestCaseSupplier.TypedData> data = new ArrayList<>();
            data.add(new TestCaseSupplier.TypedData(new BytesRef(randomAlphaOfLength(10)), DataType.TEXT, "field"));
            data.add(new TestCaseSupplier.TypedData(new BytesRef(randomAlphaOfLength(5)), queryType, "query").forceLiteral());
            if (withOptions) {
                data.add(new TestCaseSupplier.TypedData(createOptions(3, "none", 10), UNSUPPORTED, "options").forceLiteral());
            }
            return new TestCaseSupplier.TestCase(data, "unused", DataType.KEYWORD, nullValue());
        });
    }

    /**
     * Builds an options map literal. Any argument that is {@code null} is left out.
     */
    public static MapExpression createOptions(Integer numChunks, String order, Integer numWords) {
        List<Expression> entries = new ArrayList<>();
        if (numChunks != null) {
            entries.add(Literal.keyword(Source.EMPTY, TopSemanticChunks.NUM_CHUNKS));
            entries.add(new Literal(Source.EMPTY, numChunks, DataType.INTEGER));
        }
        if (order != null) {
            entries.add(Literal.keyword(Source.EMPTY, TopSemanticChunks.ORDER));
            entries.add(Literal.keyword(Source.EMPTY, order));
        }
        if (numWords != null) {
            entries.add(Literal.keyword(Source.EMPTY, TopSemanticChunks.NUM_WORDS));
            entries.add(new Literal(Source.EMPTY, numWords, DataType.INTEGER));
        }
        return new MapExpression(Source.EMPTY, entries);
    }

    @Override
    protected Expression build(Source source, List<Expression> args) {
        return new TopSemanticChunks(source, args.get(0), args.get(1), args.size() > 2 ? args.get(2) : null);
    }

    @Override
    protected boolean canSerialize() {
        return false;
    }

    /** The function has no {@code @Example} yet, and the Kibana definition requires one. Remove when examples are added. */
    public static boolean skipDocs() {
        return true;
    }

    public void testChunkOptionsDefaults() {
        ChunkOptions options = new TopSemanticChunks(Source.EMPTY, field(), query(), null).chunkOptions();
        assertThat(options, equalTo(new ChunkOptions(5, true, 0)));
    }

    public void testChunkOptionsFromMap() {
        ChunkOptions options = new TopSemanticChunks(Source.EMPTY, field(), query(), createOptions(3, "none", 10)).chunkOptions();
        assertThat(options, equalTo(new ChunkOptions(3, false, 10)));
    }

    public void testChunkOptionsFillsOmittedOptions() {
        ChunkOptions options = new TopSemanticChunks(Source.EMPTY, field(), query(), createOptions(null, "score", null)).chunkOptions();
        assertThat(options, equalTo(new ChunkOptions(5, true, 0)));
    }

    public void testIsNeverFoldable() {
        assertThat(new TopSemanticChunks(Source.EMPTY, field(), query(), null).foldable(), equalTo(false));
    }

    private static Expression field() {
        return Literal.text(Source.EMPTY, "body");
    }

    private static Expression query() {
        return Literal.keyword(Source.EMPTY, "dragons");
    }
}
