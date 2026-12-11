/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.lessThan;

public class ProbeSamplerTests extends ESTestCase {

    public void testEveryPositionOfAGroupIsDrawnAboutEquallyOften() {
        final ProbeSampler sampler = new ProbeSampler(Integer.BYTES);
        final int[] drawn = new int[10];
        for (int group = 0; group < 20_000; group++) {
            drawn[drawnPosition(sampler, drawn.length)]++;
        }
        for (int position = 0; position < drawn.length; position++) {
            assertThat("position " + position, (double) drawn[position], closeTo(2000, 300));
        }
    }

    public void testGroupsOfUnknownAndUnequalLengthAreDrawnFromAllTheirValues() {
        final ProbeSampler sampler = new ProbeSampler(Integer.BYTES);
        final int groups = 5000;
        double positions = 0;
        int first = 0;
        for (int group = 0; group < groups; group++) {
            final int length = randomBoolean() ? between(100, 200) : between(1000, 2000);
            final int position = drawnPosition(sampler, length);
            positions += (position + 0.5) / length;
            first += position == 0 ? 1 : 0;
        }
        assertThat(positions / groups, closeTo(0.5, 0.03));
        assertThat("groups drawn from their first value", first, lessThan(groups / 20));
    }

    public void testAGroupWithNoValueDrawsNothing() {
        final ProbeSampler sampler = new ProbeSampler(8);
        assertNull(sampler.take());
        sampler.offer(new BytesRef("a"));
        assertArrayEquals(new byte[] { 'a' }, sampler.take());
        assertNull(sampler.take());
    }

    public void testADrawnValueIsCopiedAndCutToTheLimit() {
        final ProbeSampler sampler = new ProbeSampler(4);
        final BytesRef value = new BytesRef("..abcdefgh..");
        value.offset = 2;
        value.length = 8;
        sampler.offer(value);
        Arrays.fill(value.bytes, (byte) 'z');
        assertArrayEquals(new byte[] { 'a', 'b', 'c', 'd' }, sampler.take());
    }

    public void testTheSameValuesDrawTheSameProbes() {
        final ProbeSampler one = new ProbeSampler(Integer.BYTES);
        final ProbeSampler other = new ProbeSampler(Integer.BYTES);
        for (int group = 0; group < 100; group++) {
            final int length = between(1, 500);
            assertEquals(drawnPosition(one, length), drawnPosition(other, length));
        }
    }

    private static int drawnPosition(ProbeSampler sampler, int length) {
        final byte[] value = new byte[Integer.BYTES];
        for (int position = 0; position < length; position++) {
            ByteBuffer.wrap(value).putInt(position);
            sampler.offer(new BytesRef(value));
        }
        return ByteBuffer.wrap(sampler.take()).getInt();
    }
}
