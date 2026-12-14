/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.test.AbstractXContentSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;

import static org.elasticsearch.index.query.IntervalsSourceProvider.First;
import static org.hamcrest.Matchers.equalTo;

public class FirstIntervalsSourceProviderTests extends AbstractXContentSerializingTestCase<First> {

    @Override
    protected First createTestInstance() {
        return IntervalQueryBuilderTests.createRandomFirst(0, randomBoolean());
    }

    @Override
    protected First mutateInstance(First instance) {
        if (randomBoolean()) {
            return new First(instance.getIntervals(), instance.getEnd() + randomIntBetween(1, 10));
        }
        return new First(
            randomValueOtherThan(instance.getIntervals(), () -> IntervalQueryBuilderTests.createRandomMatch(0, randomBoolean())),
            instance.getEnd()
        );
    }

    @Override
    protected Writeable.Reader<First> instanceReader() {
        return First::new;
    }

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        return new NamedWriteableRegistry(SearchModule.getIntervalsSourceProviderNamedWritables());
    }

    @Override
    protected First doParseInstance(XContentParser parser) throws IOException {
        if (parser.nextToken() == XContentParser.Token.START_OBJECT) {
            parser.nextToken();
        }
        First first = (First) IntervalsSourceProvider.fromXContent(parser);
        assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
        return first;
    }

    public void testEndMustNotBeNegative() {
        int end = randomIntBetween(Integer.MIN_VALUE, -1);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new First(IntervalQueryBuilderTests.createRandomMatch(0, false), end)
        );
        assertThat(e.getMessage(), equalTo("[end] of the [first] rule must be >= 0, got [" + end + "]"));
    }

    public void testSerializationToOlderNodes() throws IOException {
        First first = createTestInstance();
        TransportVersion version = TransportVersionUtils.randomVersionNotSupporting(First.INTERVALS_FIRST_RULE);
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(version);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> first.writeTo(out));
            assertThat(
                e.getMessage(),
                equalTo("the [first] intervals rule is not supported by all nodes of the cluster, upgrade them to use it")
            );
        }
        assertFalse(first.supportsVersion(version));
        assertTrue(first.supportsVersion(TransportVersion.current()));
    }
}
