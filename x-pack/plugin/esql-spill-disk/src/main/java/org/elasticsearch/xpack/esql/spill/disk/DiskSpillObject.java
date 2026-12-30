/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.spill.disk;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.compute.spill.spi.SpillObject;
import org.elasticsearch.compute.spill.spi.SpillReader;
import org.elasticsearch.core.IOUtils;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A finished file. Readers open channels of their own; a delete closes the channels of the readers still open, removes
 * the file and returns its bytes once it is gone, and fails every read issued afterwards. The channels go first since
 * an open file is not gone: Windows refuses to delete it, which would leave its bytes in the cleanup debt, and other
 * systems keep its space taken, uncounted, until its last channel closes.
 */
final class DiskSpillObject implements SpillObject {

    private final DiskSpillScope scope;
    private final Path path;
    private final long size;
    private volatile boolean deleted;
    // the readers not yet closed, guarded by this; a delete closes their channels
    private final Set<DiskSpillReader> readers = new HashSet<>();

    DiskSpillObject(DiskSpillScope scope, Path path, long size) {
        this.scope = scope;
        this.path = path;
        this.size = size;
    }

    Path path() {
        return path;
    }

    DiskSpillScope scope() {
        return scope;
    }

    boolean deleted() {
        return deleted;
    }

    @Override
    public long sizeInBytes() {
        return size;
    }

    @Override
    public void openRange(long offset, long length, ActionListener<SpillReader> listener) {
        if (offset < 0 || length < 0 || offset > size || length > size - offset) {
            listener.onFailure(
                new IllegalArgumentException("range [" + offset + ", +" + length + ") outside object of " + size + " bytes")
            );
            return;
        }
        if (deleted) {
            listener.onFailure(new IllegalStateException("object is deleted"));
            return;
        }
        scope.io(listener, () -> {
            if (deleted) {
                throw new IllegalStateException("object is deleted");
            }
            FileChannel channel = FileChannel.open(path, StandardOpenOption.READ);
            DiskSpillReader reader = new DiskSpillReader(this, channel, offset, offset + length, scope.breaker());
            synchronized (this) {
                if (deleted == false) {
                    readers.add(reader);
                    return reader;
                }
            }
            // a delete ran since the check above; on Windows the file it could not delete is in the debt
            IOUtils.close(channel);
            throw new IllegalStateException("object is deleted");
        });
    }

    synchronized void readerClosed(DiskSpillReader reader) {
        readers.remove(reader);
    }

    @Override
    public void delete(ActionListener<Void> listener) {
        scope.ioUncancellable(listener, () -> {
            discard();
            return null;
        });
    }

    /**
     * Closes the channels of the open readers and deletes the file, once; runs on the I/O pool. A read in flight on
     * one of those channels fails.
     */
    void discard() {
        List<DiskSpillReader> open;
        synchronized (this) {
            if (deleted) {
                return;
            }
            deleted = true;
            open = new ArrayList<>(readers);
            readers.clear();
        }
        for (DiskSpillReader reader : open) {
            IOUtils.closeWhileHandlingException(reader.channel());
        }
        IOException failure = null;
        try {
            Files.deleteIfExists(path);
        } catch (IOException e) {
            failure = e;
        }
        scope.addBytes(-size);
        scope.store().deleted(path, size, failure);
        scope.objectGone(this);
    }
}
