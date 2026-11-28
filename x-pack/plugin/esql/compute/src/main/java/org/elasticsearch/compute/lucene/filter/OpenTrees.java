/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.filter;

import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** The trees of one owner that are still open. Closing the owner closes whatever is left. */
final class OpenTrees {
    private final Set<Releasable> open = ConcurrentHashMap.newKeySet();

    void add(Releasable tree) {
        open.add(tree);
    }

    void remove(Releasable tree) {
        open.remove(tree);
    }

    void closeAll() {
        if (open.isEmpty()) {
            return;
        }
        Releasables.closeWhileHandlingException(open.toArray(Releasable[]::new));
    }
}
