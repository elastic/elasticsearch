/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.approximation;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class ApproximationColumnsTests extends ApproximationTestCase {

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    /**
     * The column metadata of the columns that {@link ApproximationPlan} adds to the output.
     */
    public void testColumnMetadata() {
        LogicalPlan originalPlan = ApproximationTests.getLogicalPlan("FROM test | STATS count=COUNT(), sum=SUM(emp_no)");
        LogicalPlan approximationPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );

        for (Attribute attr : approximationPlan.output()) {
            Map<String, Object> metadata = ApproximationColumns.createColumnMetadata(attr);
            switch (attr.name()) {
                case "count", "sum":
                    assertThat(attr.synthetic(), equalTo(false));
                    assertThat(metadata, nullValue());
                    break;
                case "_approximation_confidence_interval(count)":
                    assertThat(attr.synthetic(), equalTo(true));
                    assertThat(metadata, equalTo(Map.of("approximation", Map.of("type", "confidence_interval", "column", "count"))));
                    break;
                case "_approximation_certified(count)":
                    assertThat(attr.synthetic(), equalTo(true));
                    assertThat(metadata, equalTo(Map.of("approximation", Map.of("type", "certified", "column", "count"))));
                    break;
                case "_approximation_confidence_interval(sum)":
                    assertThat(attr.synthetic(), equalTo(true));
                    assertThat(metadata, equalTo(Map.of("approximation", Map.of("type", "confidence_interval", "column", "sum"))));
                    break;
                case "_approximation_certified(sum)":
                    assertThat(attr.synthetic(), equalTo(true));
                    assertThat(metadata, equalTo(Map.of("approximation", Map.of("type", "certified", "column", "sum"))));
                    break;
                default:
                    fail("Unexpected attribute: " + attr);
            }
        }
    }
}
