/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.lessThan;

public abstract class AbstractUtf8TopNEncoderTests extends AbstractSortableTopNEncoderTests {
    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        List<TestCase<?>> tests = new ArrayList<>();
        tests.addAll(testCases("alpha", () -> randomAlphaOfLengthBetween(0, 100)));
        tests.addAll(testCases("unicode", () -> randomRealisticUnicodeOfCodepointLengthBetween(0, 100)));
        tests.addAll(testCases("unrealistic unicode", () -> randomUnicodeOfLengthBetween(0, 100)));
        return tests.stream().map(t -> new Object[] { t }).toList();
    }

    private static List<TestCase<BytesRef>> testCases(String name, Supplier<String> randomValue) {
        return List.of(
            testCase(name, () -> new BytesRef(randomValue.get())),
            testCase(name + " inside garbage", () -> embedInRandomBytes(new BytesRef(randomValue.get())))
        );
    }

    private static TestCase<BytesRef> testCase(String name, Supplier<BytesRef> randomValue) {
        return new TestCase<>(
            name,
            randomValue,
            BytesRef::compareTo,
            TopNEncoder::encodeBytesRef,
            (encoder, encoded) -> encoder.decodeBytesRef(encoded, new BytesRef())
        );
    }

    protected AbstractUtf8TopNEncoderTests(TestCase<?> testCase) {
        super(testCase);
    }

    /**
     * When a row's buffer is already close to the maximum array size, the encoder's
     * {@code length() + value.length + 1} overflows {@code int}. That must fail with a
     * clear {@link IllegalArgumentException} rather than an {@link ArrayIndexOutOfBoundsException}
     * from writing past the end of the array. We fake a near-full buffer with {@code setLength}
     * so the test doesn't need to allocate 2GB.
     * <p>
     * The value is sized from the gap between the buffer's length and {@link Integer#MAX_VALUE}
     * so that the sum always overflows. A shorter value would request a capacity that is positive
     * but larger than {@link ArrayUtil#MAX_ARRAY_LENGTH}, which {@link ArrayUtil#oversize} has
     * always rejected with an {@link IllegalArgumentException}, so it wouldn't exercise the overflow.
     */
    public void testEncodeOverflowingLengthFailsCleanly() {
        BreakingBytesRefBuilder builder = ExtractorTests.nonBreakingBytesRefBuilder();
        builder.setLength(ArrayUtil.MAX_ARRAY_LENGTH - between(0, 5));
        int gap = Integer.MAX_VALUE - builder.length();
        BytesRef value = new BytesRef(randomAlphaOfLength(between(gap, gap + 100)));
        assertThat(builder.length() + value.length + 1, lessThan(0));
        expectThrows(IllegalArgumentException.class, () -> encoder().encodeBytesRef(value, builder));
    }
}
