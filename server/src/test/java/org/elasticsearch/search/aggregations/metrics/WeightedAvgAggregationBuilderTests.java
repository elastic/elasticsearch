/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.metrics;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.script.Script;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.aggregations.AggregatorFactories;
import org.elasticsearch.search.aggregations.support.MultiValuesSourceFieldConfig;
import org.elasticsearch.search.aggregations.support.ValueType;
import org.elasticsearch.test.AbstractXContentSerializingTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.junit.Before;

import java.io.IOException;
import java.util.Collections;
import java.util.Map;

import static org.hamcrest.Matchers.hasSize;

public class WeightedAvgAggregationBuilderTests extends AbstractXContentSerializingTestCase<WeightedAvgAggregationBuilder> {
    String aggregationName;

    @Before
    public void setupName() {
        aggregationName = randomAlphaOfLength(10);
    }

    @Override
    protected NamedXContentRegistry xContentRegistry() {
        SearchModule searchModule = new SearchModule(Settings.EMPTY, Collections.emptyList());
        return new NamedXContentRegistry(searchModule.getNamedXContents());
    }

    @Override
    protected WeightedAvgAggregationBuilder doParseInstance(XContentParser parser) throws IOException {
        assertSame(XContentParser.Token.START_OBJECT, parser.nextToken());
        AggregatorFactories.Builder parsed = AggregatorFactories.parseAggregators(parser);
        assertThat(parsed.getAggregatorFactories(), hasSize(1));
        assertThat(parsed.getPipelineAggregatorFactories(), hasSize(0));
        WeightedAvgAggregationBuilder agg = (WeightedAvgAggregationBuilder) parsed.getAggregatorFactories().iterator().next();
        assertNull(parser.nextToken());
        assertNotNull(agg);
        return agg;
    }

    @Override
    protected WeightedAvgAggregationBuilder createTestInstance() {
        MultiValuesSourceFieldConfig value = new MultiValuesSourceFieldConfig.Builder().setFieldName(randomAlphaOfLength(10)).build();
        MultiValuesSourceFieldConfig weight = new MultiValuesSourceFieldConfig.Builder().setFieldName(randomAlphaOfLength(10)).build();
        return new WeightedAvgAggregationBuilder(aggregationName).value(value).weight(weight);
    }

    @Override
    protected WeightedAvgAggregationBuilder mutateInstance(WeightedAvgAggregationBuilder instance) {
        WeightedAvgAggregationBuilder mutant = new WeightedAvgAggregationBuilder(
            instance,
            AggregatorFactories.builder(),
            instance.getMetadata()
        );
        if (randomBoolean()) {
            return mutant.value(mutateFieldConfig(instance.value()));
        }
        return mutant.weight(mutateFieldConfig(instance.weight()));
    }

    private static MultiValuesSourceFieldConfig mutateFieldConfig(MultiValuesSourceFieldConfig config) {
        String fieldName = config.getFieldName();
        Object missing = config.getMissing();
        if (config.getScript() == null) {
            fieldName += randomAlphaOfLength(1);
        } else {
            missing = randomValueOtherThan(missing, () -> randomInt());
        }
        return new MultiValuesSourceFieldConfig.Builder().setFieldName(fieldName)
            .setMissing(missing)
            .setScript(config.getScript())
            .setTimeZone(config.getTimeZone())
            .setFilter(config.getFilter())
            .setUserValueTypeHint(config.getUserValueTypeHint())
            .setFormat(config.getFormat())
            .setIncludeExclude(config.getIncludeExclude())
            .build();
    }

    public void testMutationPreservesOtherSettings() throws IOException {
        MultiValuesSourceFieldConfig value = new MultiValuesSourceFieldConfig.Builder().setFieldName("price").setMissing(7).build();
        MultiValuesSourceFieldConfig weight = new MultiValuesSourceFieldConfig.Builder().setScript(new Script("2")).setMissing(3).build();
        WeightedAvgAggregationBuilder instance = new WeightedAvgAggregationBuilder(aggregationName).value(value)
            .weight(weight)
            .format("0.00")
            .userValueTypeHint(ValueType.NUMERIC)
            .setMetadata(Map.of("key", "value"));
        WeightedAvgAggregationBuilder original = copyInstance(instance);

        WeightedAvgAggregationBuilder mutant = mutateInstance(instance);

        assertEquals(original, instance);
        assertNotEquals(original, mutant);
        if (instance.value().equals(mutant.value())) {
            assertNotEquals(instance.weight(), mutant.weight());
            assertEquals(instance.value(), mutant.value());
        } else {
            assertEquals(instance.weight(), mutant.weight());
            assertNotEquals(instance.value(), mutant.value());
        }
    }

    @Override
    protected Writeable.Reader<WeightedAvgAggregationBuilder> instanceReader() {
        return WeightedAvgAggregationBuilder::new;
    }
}
