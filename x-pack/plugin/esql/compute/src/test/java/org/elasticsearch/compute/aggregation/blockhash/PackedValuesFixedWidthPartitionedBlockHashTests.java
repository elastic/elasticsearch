/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.compute.data.ElementType;

import java.util.List;

/**
 * The packed hash over keys of a fixed width alone, which it keeps as words rather than as bytes: the partitions of
 * those keys are written, restored and spilled as the packed bytes are.
 */
public class PackedValuesFixedWidthPartitionedBlockHashTests extends PackedValuesPartitionedBlockHashTests {
    @Override
    protected List<ElementType> keyTypes() {
        return randomList(1, 5, () -> randomFrom(ElementType.BOOLEAN, ElementType.INT, ElementType.LONG, ElementType.DOUBLE));
    }
}
