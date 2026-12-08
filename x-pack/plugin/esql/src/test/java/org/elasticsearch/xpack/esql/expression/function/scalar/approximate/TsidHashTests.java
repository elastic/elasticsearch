/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.approximate;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.AbstractScalarFunctionTestCase;
import org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier;

import java.util.List;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.equalTo;

/**
 * Tests {@link TsidHash} as a function. The statistical properties of the hash are tested in
 * {@link TsidHashDistributionTests}.
 */
public class TsidHashTests extends AbstractScalarFunctionTestCase {

    private static final String EVALUATOR_STRING = "TsidHashEvaluator[tsid=Attribute[channel=0], seed=Attribute[channel=1]]";

    private static final List<DataType> SIGNATURE = List.of(DataType.TSID_DATA_TYPE, DataType.LONG);

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        List<TestCaseSupplier> suppliers = List.of(
            testCase("random seed", ESTestCase::randomLong),
            testCase("seed 0", () -> 0L),
            testCase("seed max", () -> Long.MAX_VALUE)
        );
        return parameterSuppliersFromTypedDataWithDefaultChecks(false, suppliers);
    }

    public TsidHashTests(@Name("TestCase") Supplier<TestCaseSupplier.TestCase> testCaseSupplier) {
        this.testCase = testCaseSupplier.get();
    }

    @Override
    protected Expression build(Source source, List<Expression> args) {
        return new TsidHash(source, args.get(0), args.get(1));
    }

    private static TestCaseSupplier testCase(String name, Supplier<Long> seedSupplier) {
        return new TestCaseSupplier(name, SIGNATURE, () -> {
            BytesRef tsid = new BytesRef(randomByteArrayOfLength(randomIntBetween(8, 40)));
            long seed = seedSupplier.get();
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(tsid, DataType.TSID_DATA_TYPE, "tsid"),
                    new TestCaseSupplier.TypedData(seed, DataType.LONG, "seed")
                ),
                EVALUATOR_STRING,
                DataType.DOUBLE,
                equalTo(expectedHash(tsid, seed))
            );
        });
    }

    /**
     * The top 53 bits of the 128-bit MurmurHash3 of the whole {@code _tsid}, as a fraction of 2^53. This restates
     * {@link TsidHash#process} to check that the evaluator applies it to the whole tsid.
     */
    private static double expectedHash(BytesRef tsid, long seed) {
        MurmurHash3.Hash128 hash = MurmurHash3.hash128(tsid.bytes, tsid.offset, tsid.length, seed, new MurmurHash3.Hash128());
        return (hash.h1 >>> 11) / 0x1.0p53;
    }
}
