/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.common.collection;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;

/**
 * A typed collection of objects that share one set of fields, stored column by column: the {@link #names} and {@link #types} of
 * the fields, and a {@link #page} with one position per object and one block per field. {@link CollectionContainerCodec} stores
 * a whole collection as a single value, so one position of a column can hold many objects.
 */
public record CollectionContainer(List<String> names, List<DataType> types, Page page) implements Releasable {
    @Override
    public void close() {
        page.releaseBlocks();
    }
}
