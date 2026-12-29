/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.enrich;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;

public class EnrichLookupServiceResponseTests extends ESTestCase {
    private final BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();

    /**
     * The thread CPU time of the lookup driver travels with the response, and a node that predates it sends and reads 0.
     */
    public void testCpuNanos() throws IOException {
        long cpuNanos = randomLongBetween(1, Long.MAX_VALUE);
        assertThat(roundTrip(cpuNanos, TransportVersion.current()).cpuNanos(), equalTo(cpuNanos));

        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(DriverCompletionInfo.ESQL_LOOKUP_CPU_NANOS);
        EnrichLookupService.LookupResponse old = roundTrip(cpuNanos, oldVersion);
        assertThat(old.cpuNanos(), equalTo(0L));
        assertThat(old.bytesRead(), equalTo(11L));
        assertThat(old.warnings(), contains("warn"));
    }

    private EnrichLookupService.LookupResponse roundTrip(long cpuNanos, TransportVersion version) throws IOException {
        Page page = new Page(blockFactory.newConstantLongBlockWith(1L, 2));
        EnrichLookupService.LookupResponse original = new EnrichLookupService.LookupResponse(
            page,
            blockFactory,
            11L,
            cpuNanos,
            List.of("warn")
        );
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(version);
            original.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                in.setTransportVersion(version);
                return new EnrichLookupService.LookupResponse(in, blockFactory, new ThreadContext(Settings.EMPTY));
            }
        } finally {
            original.decRef();
        }
    }
}
