/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.List;

/**
 * The trees built for one driver's bulk scorer of a {@link SourcePassQuery}. The weight of a query is shared by every driver
 * reading a shard, but a tree evaluates expressions, which need the {@link DriverContext} of the driver that runs it. The
 * driver calls {@link #bind()} around the code that builds the bulk scorer, and a tree built there takes the scope's context
 * and is owned by the scope. Closing the scope closes the trees built under it that are still open, and no others.
 * <p>
 * A pass that {@link SourcePass#carries() carries columns} hands the scope the columns it loaded for the docs of each window that
 * passed. The source operator takes them with {@link #takeCarried} when it builds the page for those docs. They are kept
 * apart from the trees because the source can replace a bulk scorer, and the tree that goes with it, while it still holds docs
 * that no page has been built for.
 */
public final class SourcePassScope implements Releasable {
    private static final ThreadLocal<SourcePassScope> CURRENT = new ThreadLocal<>();

    private final DriverContext driverContext;
    private final OpenTrees open = new OpenTrees();
    private List<ElementType> carriedTypes = List.of();
    private final List<Block[]> carriedParts = new ArrayList<>();

    public SourcePassScope(DriverContext driverContext) {
        this.driverContext = driverContext;
    }

    public DriverContext driverContext() {
        return driverContext;
    }

    /** Makes this the scope of the calling thread until the returned releasable is closed, then restores the previous one. */
    public Releasable bind() {
        SourcePassScope previous = CURRENT.get();
        CURRENT.set(this);
        return () -> {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        };
    }

    static SourcePassScope current() {
        return CURRENT.get();
    }

    OpenTrees open() {
        return open;
    }

    void carriedTypes(List<ElementType> types) {
        carriedTypes = types;
    }

    /** Keeps the columns a tree loaded for the docs of a window, one block per carried column. Takes ownership of the blocks. */
    void carry(Block[] part) {
        carriedParts.add(part);
    }

    /** How many blocks {@link #takeCarried} returns: the carried columns of the tree built last, none if it carries none. */
    public int carriedCount() {
        return carriedTypes.size();
    }

    /**
     * The carried columns for the first {@code positions} docs collected since the last call, one block per carried column. The
     * parts the windows handed over are joined and cut to {@code positions}, because a limit can stop the source inside a window.
     * The caller closes the blocks.
     */
    public Block[] takeCarried(int positions) {
        if (carriedTypes.isEmpty()) {
            return new Block[0];
        }
        List<Block[]> parts = new ArrayList<>(carriedParts);
        carriedParts.clear();
        try {
            int available = 0;
            for (Block[] part : parts) {
                available += part[0].getPositionCount();
            }
            if (available < positions) {
                throw new IllegalStateException("[" + available + "] carried positions for [" + positions + "] docs");
            }
            if (parts.size() == 1 && available == positions) {
                Block[] only = parts.get(0);
                parts.clear();
                return only;
            }
            return join(parts, positions);
        } finally {
            for (Block[] part : parts) {
                Releasables.closeWhileHandlingException(part);
            }
        }
    }

    private Block[] join(List<Block[]> parts, int positions) {
        Block[] joined = new Block[carriedTypes.size()];
        boolean built = false;
        try {
            for (int column = 0; column < joined.length; column++) {
                try (Block.Builder builder = carriedTypes.get(column).newBlockBuilder(positions, driverContext.blockFactory())) {
                    int remaining = positions;
                    for (Block[] part : parts) {
                        int count = Math.min(part[column].getPositionCount(), remaining);
                        if (count > 0) {
                            builder.copyFrom(part[column], 0, count);
                            remaining -= count;
                        }
                    }
                    joined[column] = builder.build();
                }
            }
            built = true;
            return joined;
        } finally {
            if (built == false) {
                Releasables.closeWhileHandlingException(joined);
            }
        }
    }

    /** Closes the trees built under this scope that are still open. The carried columns stay for the docs still buffered. */
    public void closeTrees() {
        open.closeAll();
    }

    @Override
    public void close() {
        open.closeAll();
        for (Block[] part : carriedParts) {
            Releasables.closeWhileHandlingException(part);
        }
        carriedParts.clear();
    }
}
