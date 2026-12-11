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

public class ProbeSamplerTests extends ESTestCase {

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

    public void testADrawIsOneOfTheValuesOfItsGroupAndAlwaysTheSame() {
        final ProbeSampler one = new ProbeSampler(Integer.BYTES);
        final ProbeSampler other = new ProbeSampler(Integer.BYTES);
        for (int group = 0; group < 100; group++) {
            final int length = between(1, 500);
            final int position = drawnPosition(one, length);
            assertTrue("drew " + position + " of " + length, position >= 0 && position < length);
            assertEquals(position, drawnPosition(other, length));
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
