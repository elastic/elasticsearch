/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.filter;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;

import java.io.IOException;
import java.util.List;

/**
 * A tree root that also loads columns for the docs that passed a window, so the source can emit them with the doc ids and
 * what the filter already read is not read again for the output.
 */
public interface CarriesColumns {
    /** The element type of each carried column, in the order the blocks of the pages appear after the doc block. */
    List<ElementType> carriedTypes();

    /** One block per carried column for {@code docs}, which are ascending doc ids of the window's leaf. The caller closes them. */
    Block[] carry(DocWindow window, int[] docs) throws IOException;
}
