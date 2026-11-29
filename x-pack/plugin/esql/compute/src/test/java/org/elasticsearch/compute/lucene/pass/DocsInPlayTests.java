/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/** {@link PassRunner#docsInPlay} lists the set bits as ascending doc ids, whatever the length and the density of the set. */
public class DocsInPlayTests extends ESTestCase {
    public void testEveryShapeOfBitSetListsItsSetBitsAsDocIds() {
        for (int attempt = 0; attempt < 200; attempt++) {
            int length = randomFrom(1, 63, 64, 65, 127, 128, 129, between(1, 5000));
            int from = randomFrom(0, 1, 63, between(0, 1_000_000));
            double density = randomFrom(0.0, 0.01, 0.5, 0.99, 1.0);
            FixedBitSet bits = new FixedBitSet(length);
            List<Integer> expected = new ArrayList<>();
            for (int bit = 0; bit < length; bit++) {
                if (random().nextDouble() < density) {
                    bits.set(bit);
                    expected.add(from + bit);
                }
            }

            int[] docs = PassRunner.docsInPlay(bits, from);

            assertThat(toList(docs), equalTo(expected));
        }
    }

    public void testAnEmptySetListsNoDocs() {
        assertThat(PassRunner.docsInPlay(new FixedBitSet(300), 17).length, equalTo(0));
    }

    private static List<Integer> toList(int[] docs) {
        List<Integer> list = new ArrayList<>(docs.length);
        for (int doc : docs) {
            list.add(doc);
        }
        return list;
    }
}
