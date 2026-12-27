/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.membership.Hash64;
import org.elasticsearch.columnar.membership.MembershipFilterBuilder;
import org.elasticsearch.columnar.membership.MembershipProbe;

import java.io.IOException;

/**
 * Reads the region of {@link BloomSkip}. An entry is ruled out when its filter holds none of the values of a term query.
 * Entries are in slot order but say nothing about the order of the values, so a query that is no term rules out none.
 */
final class BloomSkipReader extends SlotDirectoryReader {

    private final long filtersBase;
    private final long filtersLength;
    private final boolean escapes;
    private PlainSkipQuery probedQuery;
    private MembershipProbe probe;

    BloomSkipReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        super(skipper, numValues, skipIndex, 0, BloomSkip.ENTRY_BYTES, "filters");
        this.escapes = skipper.kind() == BloomSkip.ESCAPES_ID;
        this.filtersBase = payloadStart;
        this.filtersLength = payloadLength;
        if (filtersLength < (long) entryCount() * MembershipFilterBuilder.BUCKET_BYTES) {
            throw new CorruptIndexException(
                "plain skip filters at [" + skipper.dataOffset() + "] with [" + entryCount() + "] entries are outside the skip index",
                skipIndex
            );
        }
    }

    @Override
    public boolean excludes(int entry, PlainSkipQuery query) throws IOException {
        checkEntry(entry);
        final MembershipProbe probe = probeOf(query);
        if (probe == null) {
            return false;
        }
        final long start = filterOffset(entry);
        final long end = entry + 1 < entryCount() ? filterOffset(entry + 1) : filtersLength;
        final long bytes = end - start;
        if (start < 0
            || (entry == 0 && start != 0)
            || end > filtersLength
            || bytes <= 0
            || bytes > MembershipFilterBuilder.MAX_FILTER_BYTES
            || bytes % MembershipFilterBuilder.BUCKET_BYTES != 0) {
            throw corrupt(entry, "the filter spans [" + start + ", " + end + ") of [" + filtersLength + "] bytes");
        }
        return probe.mayContainAny(region, filtersBase + start, (int) bytes) == false;
    }

    @Override
    public boolean mayExclude(PlainSkipQuery query) {
        return probeOf(query) != null;
    }

    /**
     * The probe for the terms of {@code query}, or null where the filters cannot help: the query is null, holds no terms, or
     * holds more than they pay for. A probe reads a bucket a term in each entry, and the more terms there are the likelier an
     * entry holds one. Terms that are all held keep about {@code 1 - (1 - 1/e)^n} of {@code e} entries, so the filters pay while the
     * terms are no more than the entries, which measured about even at twice that, and are capped where the probes alone
     * cost too much. The escapes are asked about by interval, not for every entry, so only the cap holds them back.
     */
    private MembershipProbe probeOf(PlainSkipQuery query) {
        if (query != probedQuery) {
            final var terms = query == null ? null : query.terms();
            if (terms == null
                || terms.isEmpty()
                || terms.size() > (escapes ? BloomSkip.ANY_OF_MAX_TERMS : Math.min(entryCount(), BloomSkip.ANY_OF_MAX_TERMS))) {
                probe = null;
            } else {
                final long[] hashes = new long[terms.size()];
                int at = 0;
                for (BytesRef term : terms) {
                    hashes[at++] = Hash64.ofBytes(term);
                }
                probe = MembershipProbe.of(hashes);
            }
            probedQuery = query;
        }
        return probe;
    }

    @Override
    public boolean includes(int entry, PlainSkipQuery query) {
        return false;
    }

    @Override
    public int nextCandidate(int fromEntry, PlainSkipQuery query) throws IOException {
        int entry = Math.max(fromEntry, 0);
        while (entry < entryCount() && excludes(entry, query)) {
            entry++;
        }
        return entry;
    }

    @Override
    public int candidatesEnd(int fromEntry, PlainSkipQuery query) {
        // The entries have no order, so any entry after this one may hold the term.
        return entryCount();
    }

    private long filterOffset(int entry) throws IOException {
        return region.readLong(entryPosition(entry) + BloomSkip.OFFSET_FIELD);
    }

}
