/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.pass;

import org.elasticsearch.core.Releasable;

import java.io.IOException;

/**
 * A stage of the pass a source runs on each window. A stage is given the {@link Batch} of a window, narrows its {@link Selection} to
 * the positions its predicate keeps, and asks the batch for the columns it reads. A position whose predicate is false or null is
 * rejected, so a stage cannot be negated.
 * <p>
 * Windows arrive in ascending order. A stage works on the positions still in play, so what an earlier stage rejected costs the later
 * ones nothing. A stage may keep state across windows, so one driver uses it and no two threads share it.
 */
public interface PassStage extends Releasable {
    /** Narrows the selection of {@code batch} to the positions this stage keeps. */
    void run(Batch batch) throws IOException;

    @Override
    default void close() {}
}
