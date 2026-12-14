/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.List;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.TEXT;

/**
 * Execution tests for a query string over the columns of an expanded nested field: each row is indexed in a one-document
 * index with a field per column, so a query string means what it means on an index, one row at a time.
 */
public class RuntimeQueryStringEvaluatorTests extends AbstractRuntimeSearchEvaluatorTests {

    private static final ReferenceAttribute NOTE = new ReferenceAttribute(Source.EMPTY, "items.note", TEXT);
    private static final ReferenceAttribute TAG = new ReferenceAttribute(Source.EMPTY, "items.tag", KEYWORD);

    private static RuntimeQueryString qstr(String query, MapExpression options, Attribute... columns) {
        RuntimeQueryString qstr = new RuntimeQueryString(
            Source.EMPTY,
            new Literal(Source.EMPTY, new BytesRef(query), KEYWORD),
            options,
            List.of(columns),
            TEST_CFG
        );
        assertTrue("expected a runtime search, not a pushed-down query", qstr.isRuntimeSearch());
        return qstr;
    }

    private static RuntimeQueryString qstr(String query, Attribute... columns) {
        return qstr(query, null, columns);
    }

    @SafeVarargs
    private Boolean[] run(RuntimeQueryString qstr, Consumer<BytesRefBlock.Builder>... columns) {
        DriverContext context = driverContext();
        Block[] blocks = new Block[columns.length];
        for (int c = 0; c < columns.length; c++) {
            blocks[c] = bytesRefBlock(context.blockFactory(), columns[c]);
        }
        ExpressionEvaluator.Factory factory = qstr.toEvaluator(columnsAtChannels(qstr.columns()));
        try (ExpressionEvaluator evaluator = factory.get(context)) {
            Page page = new Page(blocks);
            try (BooleanBlock result = (BooleanBlock) evaluator.eval(page)) {
                Boolean[] out = new Boolean[result.getPositionCount()];
                for (int p = 0; p < out.length; p++) {
                    out[p] = result.isNull(p) ? null : result.getBoolean(result.getFirstValueIndex(p));
                }
                return out;
            } finally {
                page.releaseBlocks();
            }
        }
    }

    private static EvaluatorMapper.ToEvaluator columnsAtChannels(List<Attribute> columns) {
        return new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                int channel = columns.indexOf(expression);
                assertTrue("not a searched column: " + expression, channel >= 0);
                return context -> new ExpressionEvaluator() {
                    @Override
                    public Block eval(Page page) {
                        Block block = page.getBlock(channel);
                        block.incRef();
                        return block;
                    }

                    @Override
                    public long baseRamBytesUsed() {
                        return 0;
                    }

                    @Override
                    public void close() {}
                };
            }

            @Override
            public FoldContext foldCtx() {
                return FoldContext.small();
            }

            @Override
            public Analyzer getAnalyzer(String name) {
                return PlannerUtils.resolveAnalyzer(name, EsqlTestUtils.TEST_ANALYSIS_REGISTRY);
            }
        };
    }

    private static Consumer<BytesRefBlock.Builder> values(String... values) {
        return builder -> {
            for (String value : values) {
                if (value == null) {
                    builder.appendNull();
                } else {
                    builder.appendBytesRef(new BytesRef(value));
                }
            }
        };
    }

    private static Consumer<BytesRefBlock.Builder> multiValue(String... values) {
        return builder -> {
            builder.beginPositionEntry();
            for (String value : values) {
                builder.appendBytesRef(new BytesRef(value));
            }
            builder.endPositionEntry();
        };
    }

    public void testTermOnATextColumnIsAnalyzed() {
        Boolean[] result = run(qstr("items.note:hello", NOTE), values("Hello world", "say hello", "nothing"));
        assertArrayEquals(new Boolean[] { true, true, false }, result);
    }

    public void testTermOnAKeywordColumnIsExact() {
        Boolean[] result = run(qstr("items.tag:x1", TAG), values("x1", "X1", "x12"));
        assertArrayEquals(new Boolean[] { true, false, false }, result);
    }

    public void testConjunctionHoldsForTheSameRow() {
        Boolean[] result = run(
            qstr("items.note:hello AND items.tag:x1", NOTE, TAG),
            values("hello world", "hello world", "goodbye"),
            values("x1", "y", "x1")
        );
        assertArrayEquals(new Boolean[] { true, false, false }, result);
    }

    public void testDisjunctionAcrossColumns() {
        Boolean[] result = run(
            qstr("items.note:goodbye OR items.tag:x1", NOTE, TAG),
            values("hello world", "goodbye", "nothing"),
            values("x1", "y", "y")
        );
        assertArrayEquals(new Boolean[] { true, true, false }, result);
    }

    public void testNegationMatchesRowsWithoutTheValue() {
        Boolean[] result = run(qstr("NOT items.note:hello", NOTE), values("hello world", "goodbye", null));
        assertArrayEquals(new Boolean[] { false, true, true }, result);
    }

    public void testNullColumnNeverMatchesATerm() {
        Boolean[] result = run(qstr("items.note:hello", NOTE), values((String) null, "hello"));
        assertArrayEquals(new Boolean[] { false, true }, result);
    }

    public void testAnyValueOfAMultivaluedColumnMatches() {
        Boolean[] result = run(qstr("items.note:cat", NOTE), b -> {
            multiValue("brown fox", "white cat").accept(b);
            multiValue("brown fox", "grey dog").accept(b);
        });
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testPhraseDoesNotMatchAcrossValues() {
        Boolean[] result = run(qstr("items.note:\"hello world\"", NOTE), b -> {
            multiValue("hello world").accept(b);
            multiValue("hello", "world").accept(b);
        });
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testFieldPatternSearchesTheColumnsItMatches() {
        Boolean[] result = run(qstr("items.\\*:x1", NOTE, TAG), values("x1 here", "nothing", "nothing"), values("y", "x1", "z"));
        assertArrayEquals(new Boolean[] { true, true, false }, result);
    }

    public void testWithoutAFieldEveryColumnIsSearched() {
        Boolean[] result = run(qstr("goodbye", NOTE, TAG), values("goodbye", "hello", "hello"), values("y", "goodbye", "z"));
        assertArrayEquals(new Boolean[] { true, true, false }, result);
    }

    public void testDefaultFieldOptionNarrowsTheSearch() {
        Boolean[] result = run(
            qstr("goodbye", mapOptions("default_field", "items.tag"), NOTE, TAG),
            values("goodbye", "hello"),
            values("y", "goodbye")
        );
        assertArrayEquals(new Boolean[] { false, true }, result);
    }

    public void testDefaultOperatorOption() {
        RuntimeQueryString any = qstr("hello world", mapOptions("default_field", "items.note"), NOTE);
        RuntimeQueryString all = qstr("hello world", mapOptions("default_field", "items.note", "default_operator", "AND"), NOTE);
        assertArrayEquals(new Boolean[] { true, true }, run(any, values("hello", "hello world")));
        assertArrayEquals(new Boolean[] { false, true }, run(all, values("hello", "hello world")));
    }

    public void testPrefixAndFuzzyTerms() {
        assertArrayEquals(new Boolean[] { true, false }, run(qstr("items.note:hel*", NOTE), values("hello", "yellow")));
        assertArrayEquals(new Boolean[] { true, false }, run(qstr("items.note:helo~", NOTE), values("hello", "yellow")));
    }

    public void testEachColumnIsSearchedWithItsOwnAnalyzer() {
        ReferenceAttribute whitespace = new ReferenceAttribute(
            Source.EMPTY,
            null,
            "items.ws",
            TEXT,
            Nullability.FALSE,
            null,
            false,
            "whitespace"
        );
        Boolean[] result = run(
            qstr("items.ws:Fox AND items.note:fox", whitespace, NOTE),
            values("Fox", "fox", "Fox"),
            values("Fox", "fox", "dog")
        );
        assertArrayEquals(new Boolean[] { true, false, false }, result);
    }

    public void testExistsQueriesMatchRowsThatHoldAValue() {
        for (String query : List.of("_exists_:items.note", "items.note:*")) {
            assertArrayEquals(query, new Boolean[] { true, false, true }, run(qstr(query, NOTE), values("hello", null, "goodbye")));
        }
        assertArrayEquals(new Boolean[] { false, true }, run(qstr("NOT _exists_:items.tag", TAG), values("x1", null)));
    }

    public void testNoRows() {
        assertArrayEquals(new Boolean[] {}, run(qstr("items.note:hello", NOTE), values()));
    }

    public void testMatchEverythingAndNothingQueries() {
        assertArrayEquals(new Boolean[] { true, true }, run(qstr("*", NOTE), values("a", null)));
        assertArrayEquals(new Boolean[] { false, false }, run(qstr("items.note:\"\"", NOTE), values("a", null)));
    }

    public void testRepeatedEvaluationDoesNotCarryRowsOver() {
        RuntimeQueryString qstr = qstr("items.note:hello", NOTE);
        assertArrayEquals(new Boolean[] { true }, run(qstr, values("hello")));
        assertArrayEquals(new Boolean[] { false }, run(qstr, values("goodbye")));
    }
}
