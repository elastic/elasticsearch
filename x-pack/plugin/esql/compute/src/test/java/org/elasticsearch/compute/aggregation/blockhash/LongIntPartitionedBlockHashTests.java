/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.RandomBlock;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class LongIntPartitionedBlockHashTests extends PartitionedBlockHashTestCase {
    @Override
    protected List<ElementType> keyTypes() {
        return randomBoolean() ? List.of(ElementType.LONG, ElementType.INT) : List.of(ElementType.INT, ElementType.LONG);
    }

    @Override
    protected PartitionedBlockHash newBlockHash(List<BlockHash.GroupSpec> groups, BlockFactory blockFactory, int emitBatchSize) {
        boolean reverseOutput = groups.get(0).elementType() == ElementType.INT;
        return new LongIntBlockHash(groups, blockFactory, emitBatchSize, reverseOutput);
    }

    @Override
    protected List<Page> randomPages(BlockFactory blockFactory, List<BlockHash.GroupSpec> groups) {
        List<Page> pages = new ArrayList<>();
        if (randomBoolean()) {
            pages.addAll(super.randomPages(blockFactory, groups));
        }
        if (pages.isEmpty() || randomBoolean()) {
            pages.addAll(repeatedKeyVectorPages(blockFactory, groups));
        }
        Collections.shuffle(pages, random());
        return pages;
    }

    private List<Page> repeatedKeyVectorPages(BlockFactory blockFactory, List<BlockHash.GroupSpec> groups) {
        int pageCount = between(1, 20);
        List<Page> pages = new ArrayList<>(pageCount);
        for (int i = 0; i < pageCount; i++) {
            Block[] blocks = new Block[groups.size() + 1];
            int positionCount = between(1, 1_000);
            for (int g = 0; g < groups.size(); g++) {
                blocks[g] = switch (groups.get(g).elementType()) {
                    case LONG -> {
                        long[] values = new long[positionCount];
                        for (int p = 0; p < positionCount; p++) {
                            values[p] = randomLongBetween(-50, 50);
                        }
                        yield blockFactory.newLongArrayVector(values, positionCount).asBlock();
                    }
                    case INT -> {
                        int[] values = new int[positionCount];
                        for (int p = 0; p < positionCount; p++) {
                            values[p] = randomIntBetween(-50, 50);
                        }
                        yield blockFactory.newIntArrayVector(values, positionCount).asBlock();
                    }
                    default -> throw new IllegalArgumentException("unsupported key type [" + groups.get(g).elementType() + "]");
                };
            }
            blocks[groups.size()] = RandomBlock.randomBlock(blockFactory, ElementType.INT, positionCount, false, 0, 2, 0, 0).block();
            pages.add(new Page(blocks));
        }
        return pages;
    }
}
