/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.FileSetFingerprint;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;

import java.util.List;
import java.util.Objects;

/**
 * Package-private forwarding wrapper attaching query-local {@link CanonicalListingProvenance} to an
 * unchanged {@link FileList}. Owns no closeable resources and delegates memory accounting directly to
 * {@link #delegate}; the small wrapper/record/key references are uncharged.
 * <p>
 * Every abstract and default method of {@link FileList} is explicitly forwarded so wrapped lists never
 * lose metadata such as object versions, warnings, fingerprints, or specialized accounting. A wrapped
 * list is equal only to another {@code CanonicalProvenanceFileList} with equal delegate and provenance,
 * never to its unwrapped delegate.
 */
final class CanonicalProvenanceFileList implements FileList {

    private final FileList delegate;
    private final CanonicalListingProvenance provenance;

    CanonicalProvenanceFileList(FileList delegate, CanonicalListingProvenance provenance) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.provenance = Objects.requireNonNull(provenance, "provenance");
    }

    FileList delegate() {
        return delegate;
    }

    @Override
    public int fileCount() {
        return delegate.fileCount();
    }

    @Override
    public StoragePath path(int i) {
        return delegate.path(i);
    }

    @Override
    public long size(int i) {
        return delegate.size(i);
    }

    @Override
    public long totalSizeInBytes() {
        return delegate.totalSizeInBytes();
    }

    @Override
    public long lastModifiedMillis(int i) {
        return delegate.lastModifiedMillis(i);
    }

    @Override
    @Nullable
    public String version(int i) {
        return delegate.version(i);
    }

    @Override
    @Nullable
    public String originalPattern() {
        return delegate.originalPattern();
    }

    @Override
    @Nullable
    public PartitionMetadata partitionMetadata() {
        return delegate.partitionMetadata();
    }

    @Override
    public boolean isResolved() {
        return delegate.isResolved();
    }

    @Override
    public boolean isEmpty() {
        return delegate.isEmpty();
    }

    @Override
    public long estimatedBytes() {
        return delegate.estimatedBytes();
    }

    @Override
    public boolean isTruncated() {
        return delegate.isTruncated();
    }

    @Override
    public boolean isInferenceAnchor() {
        return delegate.isInferenceAnchor();
    }

    @Override
    public long planningBytes() {
        return delegate.planningBytes();
    }

    @Override
    @Nullable
    public FileSetFingerprint fileSetFingerprint() {
        return delegate.fileSetFingerprint();
    }

    @Override
    public List<String> listingWarnings() {
        return delegate.listingWarnings();
    }

    @Override
    public long listingWarningBytes() {
        return delegate.listingWarningBytes();
    }

    @Override
    public CanonicalListingProvenance canonicalListingProvenance() {
        return provenance;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof CanonicalProvenanceFileList other && delegate.equals(other.delegate) && provenance.equals(other.provenance);
    }

    @Override
    public int hashCode() {
        return Objects.hash(delegate, provenance);
    }

    @Override
    public String toString() {
        return delegate.toString();
    }
}
