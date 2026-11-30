/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.pass;

/**
 * The positions {@code [from, to)} a pass works on at once. A source defines what a position is: a doc id of one segment for Lucene,
 * a row of a page for a reader that produces pages. Bit {@code i} of a bit set over a window stands for position {@code from + i}.
 */
public interface Window {
    int from();

    int to();

    default int length() {
        return to() - from();
    }
}
