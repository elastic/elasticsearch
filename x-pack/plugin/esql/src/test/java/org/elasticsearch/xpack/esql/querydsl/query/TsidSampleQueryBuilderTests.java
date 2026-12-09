/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querydsl.query;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import static org.hamcrest.Matchers.equalTo;

public class TsidSampleQueryBuilderTests extends AbstractWireSerializingTestCase<TsidSampleQueryBuilder> {

    @Override
    protected Writeable.Reader<TsidSampleQueryBuilder> instanceReader() {
        return TsidSampleQueryBuilder::new;
    }

    @Override
    protected TsidSampleQueryBuilder createTestInstance() {
        return new TsidSampleQueryBuilder(randomDouble(), randomLong());
    }

    @Override
    protected TsidSampleQueryBuilder mutateInstance(TsidSampleQueryBuilder instance) {
        return randomBoolean()
            ? new TsidSampleQueryBuilder(randomValueOtherThan(instance.probability(), () -> randomDouble()), instance.seed())
            : new TsidSampleQueryBuilder(instance.probability(), randomValueOtherThan(instance.seed(), () -> randomLong()));
    }

    public void testToQuery() {
        double probability = randomDouble();
        long seed = randomLong();
        assertThat(new TsidSampleQueryBuilder(probability, seed).doToQuery(null), equalTo(new TsidSampleQuery(probability, seed)));
    }
}
