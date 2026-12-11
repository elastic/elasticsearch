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

import java.util.HexFormat;
import java.util.List;
import java.util.function.BiFunction;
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
            testCase("random seed", TsidHashTests::randomTsid, ESTestCase::randomLong, TsidHashTests::expectedHash),
            testCase("seed 0", TsidHashTests::randomTsid, () -> 0L, TsidHashTests::expectedHash),
            testCase("seed max", TsidHashTests::randomTsid, () -> Long.MAX_VALUE, TsidHashTests::expectedHash),
            // Nodes of different versions must agree on which time series are sampled, so the hash must not change.
            // The tsids are hexspeak: "dead beef, cafe babe, decaf coffee is bad food, babe" and
            // "oddball code is as bad as a decaf coffee of dead beef".
            testCase("pinned 1", () -> tsid("deadbeefcafebabedecafc0ffee15badf00dbabe"), () -> 0L, (tsid, seed) -> 0.8638782502648261),
            testCase("pinned 2", () -> tsid("deadbeefcafebabedecafc0ffee15badf00dbabe"), () -> 42L, (tsid, seed) -> 0.24125468489014734),
            testCase("pinned 3", () -> tsid("0ddba11c0de15a5bada5adecafc0ffee0fdeadbeef"), () -> 0L, (tsid, seed) -> 0.01503377233980041),
            testCase("pinned 4", () -> tsid("0ddba11c0de15a5bada5adecafc0ffee0fdeadbeef"), () -> 42L, (tsid, seed) -> 0.981076968558324)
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

    private static TestCaseSupplier testCase(
        String name,
        Supplier<BytesRef> tsidSupplier,
        Supplier<Long> seedSupplier,
        BiFunction<BytesRef, Long, Double> expectedHash
    ) {
        return new TestCaseSupplier(name, SIGNATURE, () -> {
            BytesRef tsid = tsidSupplier.get();
            long seed = seedSupplier.get();
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(tsid, DataType.TSID_DATA_TYPE, "tsid"),
                    new TestCaseSupplier.TypedData(seed, DataType.LONG, "seed")
                ),
                EVALUATOR_STRING,
                DataType.DOUBLE,
                equalTo(expectedHash.apply(tsid, seed))
            );
        });
    }

    private static BytesRef randomTsid() {
        return new BytesRef(randomByteArrayOfLength(randomIntBetween(20, 40)));
    }

    private static BytesRef tsid(String hex) {
        return new BytesRef(HexFormat.of().parseHex(hex));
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
