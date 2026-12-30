/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common;

import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.core.Releasable;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.OptionalInt;
import java.util.Random;

/**
 * {@link UUIDSource} for tests, seeded per suite and per test method by {@link TestUUIDSourceRule}.
 */
public class TestUUIDSource implements UUIDSource {

    private static volatile UUIDSource delegate = new TimeBasedUUIDSource(
        UUIDs.DEFAULT_TIMESTAMP_SUPPLIER,
        UUIDs.DEFAULT_SEQUENCE_ID_SUPPLIER,
        UUIDs.DEFAULT_MAC_ADDRESS_SUPPLIER
    );

    static Releasable withSeed(long seed) {
        final var random = new Random(seed);
        final long timestamp = random.nextLong(1L << 48);
        final byte[] macAddress = new byte[6];
        random.nextBytes(macAddress);
        final var source = new TimeBasedUUIDSource(() -> timestamp, random::nextInt, () -> macAddress);
        final var previous = delegate;
        delegate = source;
        return () -> delegate = previous;
    }

    @Override
    public String base64UUID() {
        // The fixed timestamp makes nearby sequence values produce UUIDs that can differ only in Base64 letter case.
        // Mix the entire UUID so this does not cause frequent collisions on case-insensitive filesystems, while retaining
        // the usual 15-byte / 20-character format. Hashing needs no additional randomness or clock reads.
        final byte[] bytes = delegate.base64UUID().getBytes(StandardCharsets.US_ASCII);
        final var hash = MurmurHash3.hash128(bytes, 0, bytes.length, 0, new MurmurHash3.Hash128());
        return Strings.BASE_64_NO_PADDING_URL_ENCODER.encodeToString(Arrays.copyOf(hash.getBytes(), TimeBasedUUIDGenerator.SIZE_IN_BYTES));
    }

    @Override
    public String base64TimeBasedKOrderedUUIDWithHash(OptionalInt hash) {
        return delegate.base64TimeBasedKOrderedUUIDWithHash(hash);
    }
}
