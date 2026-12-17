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

import static org.elasticsearch.index.query.IntervalsSourceProvider.Between;
import static org.hamcrest.Matchers.equalTo;

public class BetweenIntervalsSourceProviderTests extends AbstractXContentSerializingTestCase<Between> {

    @Override
    protected Between createTestInstance() {
        return IntervalQueryBuilderTests.createRandomBetween(0, randomBoolean());
    }

    @Override
    protected Between mutateInstance(Between instance) {
        Integer start = instance.getStartPosition();
        Integer end = instance.getEndPosition();
        return switch (randomIntBetween(0, 2)) {
            case 0 -> new Between(
                randomValueOtherThan(instance.getIntervals(), () -> IntervalQueryBuilderTests.createRandomMatch(0, randomBoolean())),
                start,
                end
            );
            // moving the end further keeps end >= start
            case 1 -> {
                int min = start == null ? 0 : start;
                yield new Between(instance.getIntervals(), start, end == null ? randomIntBetween(min, min + 10) : end + 1);
            }
            // a start of 0 is not the same as no start, and the start must stay <= end
            case 2 -> {
                Integer newStart;
                if (start == null) {
                    newStart = 0;
                } else if (end == null || start < end) {
                    newStart = start + 1;
                } else {
                    newStart = null;
                }
                yield new Between(instance.getIntervals(), newStart, end);
            }
            default -> throw new AssertionError();
        };
    }

    @Override
    protected Writeable.Reader<Between> instanceReader() {
        return Between::new;
    }

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        return new NamedWriteableRegistry(SearchModule.getIntervalsSourceProviderNamedWritables());
    }

    @Override
    protected Between doParseInstance(XContentParser parser) throws IOException {
        if (parser.nextToken() == XContentParser.Token.START_OBJECT) {
            parser.nextToken();
        }
        Between between = (Between) IntervalsSourceProvider.fromXContent(parser);
        assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
        return between;
    }

    public void testSerializationToOlderNodes() throws IOException {
        Between between = createTestInstance();
        TransportVersion version = TransportVersionUtils.randomVersionNotSupporting(Between.INTERVALS_BETWEEN_RULE);
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(version);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> between.writeTo(out));
            assertThat(
                e.getMessage(),
                equalTo("the [between] intervals rule is not supported by all nodes of the cluster, upgrade them to use it")
            );
        }
        assertFalse(between.supportsVersion(version));
        assertTrue(between.supportsVersion(TransportVersion.current()));
    }
}
