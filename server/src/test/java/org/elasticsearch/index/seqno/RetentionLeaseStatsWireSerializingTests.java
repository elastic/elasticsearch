/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.seqno;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class RetentionLeaseStatsWireSerializingTests extends AbstractWireSerializingTestCase<RetentionLeaseStats> {

    @Override
    protected RetentionLeaseStats createTestInstance() {
        final long primaryTerm = randomNonNegativeLong();
        final long version = randomNonNegativeLong();
        final int length = randomIntBetween(0, 8);
        final List<RetentionLease> leases;
        if (length == 0) {
            leases = Collections.emptyList();
        } else {
            leases = new ArrayList<>(length);
            for (int i = 0; i < length; i++) {
                final String id = randomAlphaOfLength(8);
                final long retainingSequenceNumber = randomLongBetween(SequenceNumbers.NO_OPS_PERFORMED, Long.MAX_VALUE);
                final long timestamp = randomNonNegativeLong();
                final String source = randomAlphaOfLength(8);
                leases.add(new RetentionLease(id, retainingSequenceNumber, timestamp, source));
            }
        }
        return new RetentionLeaseStats(new RetentionLeases(primaryTerm, version, leases));
    }

    @Override
    protected RetentionLeaseStats mutateInstance(RetentionLeaseStats instance) {
        RetentionLeases retentionLeases = instance.retentionLeases();
        long primaryTerm = retentionLeases.primaryTerm();
        long version = retentionLeases.version();
        List<RetentionLease> leases = new ArrayList<>(retentionLeases.leases());
        switch (between(0, 2)) {
            case 0 -> primaryTerm = randomValueOtherThan(primaryTerm, () -> randomLongBetween(1, Long.MAX_VALUE));
            case 1 -> version = randomValueOtherThan(version, () -> randomNonNegativeLong());
            case 2 -> {
                if (leases.isEmpty() || randomBoolean()) {
                    Set<String> ids = leases.stream().map(RetentionLease::id).collect(Collectors.toSet());
                    String id = randomValueOtherThanMany(ids::contains, () -> randomAlphaOfLength(8));
                    leases.add(
                        new RetentionLease(
                            id,
                            randomLongBetween(SequenceNumbers.NO_OPS_PERFORMED, Long.MAX_VALUE),
                            randomNonNegativeLong(),
                            randomAlphaOfLength(8)
                        )
                    );
                } else {
                    leases.remove(between(0, leases.size() - 1));
                }
            }
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new RetentionLeaseStats(new RetentionLeases(primaryTerm, version, leases));
    }

    @Override
    protected Writeable.Reader<RetentionLeaseStats> instanceReader() {
        return RetentionLeaseStats::new;
    }

}
