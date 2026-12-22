/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.usage;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESTestCase;

import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class RestOriginTests extends ESTestCase {

    public void testMissingOrBlankHeaderIsNoOrigin() {
        assertThat(RestOrigin.fromHeader(null), is(RestOrigin.NO_ORIGIN));
        assertThat(RestOrigin.fromHeader(""), is(RestOrigin.NO_ORIGIN));
        assertThat(RestOrigin.fromHeader("  "), is(RestOrigin.NO_ORIGIN));
    }

    public void testProducts() {
        assertThat(RestOrigin.fromHeader("kibana"), is(RestOrigin.KIBANA));
        assertThat(RestOrigin.fromHeader("fleet"), is(RestOrigin.FLEET));
        assertThat(RestOrigin.fromHeader("logstash"), is(RestOrigin.LOGSTASH));
        assertThat(RestOrigin.fromHeader("observability"), is(RestOrigin.OBSERVABILITY));
        assertThat(RestOrigin.fromHeader("connectors"), is(RestOrigin.CONNECTORS));
        assertThat(RestOrigin.fromHeader("elastic-synthetics"), is(RestOrigin.ELASTIC_SYNTHETICS));
        assertThat(RestOrigin.fromHeader("cloud"), is(RestOrigin.CLOUD));
    }

    public void testProductFollowedByDashAndSuffix() {
        assertThat(RestOrigin.fromHeader("logstash-output-elasticsearch"), is(RestOrigin.LOGSTASH));
        assertThat(RestOrigin.fromHeader("logstash-filter-elasticsearch"), is(RestOrigin.LOGSTASH));
        assertThat(RestOrigin.fromHeader("logstash-input-elasticsearch"), is(RestOrigin.LOGSTASH));
        assertThat(RestOrigin.fromHeader("logstash-filter-elastic_integration"), is(RestOrigin.LOGSTASH));
    }

    public void testProductFollowedByDashOnly() {
        assertThat(RestOrigin.fromHeader("kibana-"), is(RestOrigin.KIBANA));
    }

    public void testCaseAndWhitespaceAreIgnored() {
        assertThat(RestOrigin.fromHeader("KIBANA"), is(RestOrigin.KIBANA));
        assertThat(RestOrigin.fromHeader("\tkibana\n"), is(RestOrigin.KIBANA));
        assertThat(RestOrigin.fromHeader("Elastic-Synthetics"), is(RestOrigin.ELASTIC_SYNTHETICS));
        assertThat(RestOrigin.fromHeader(" Logstash-Output-Elasticsearch\t"), is(RestOrigin.LOGSTASH));
    }

    public void testOtherValuesAreUnknownOrigin() {
        assertThat(RestOrigin.fromHeader("beats"), is(RestOrigin.UNKNOWN_ORIGIN));
        assertThat(RestOrigin.fromHeader("enterprise-search"), is(RestOrigin.UNKNOWN_ORIGIN));
        assertThat(RestOrigin.fromHeader("endpoint-security"), is(RestOrigin.UNKNOWN_ORIGIN));
        assertThat(RestOrigin.fromHeader("crawler"), is(RestOrigin.UNKNOWN_ORIGIN));
    }

    public void testNonProductsAreUnknownOrigin() {
        assertThat(RestOrigin.fromHeader("kibanafoo"), is(RestOrigin.UNKNOWN_ORIGIN));
        assertThat(RestOrigin.fromHeader("fleet_server"), is(RestOrigin.UNKNOWN_ORIGIN));
        assertThat(RestOrigin.fromHeader("my-app"), is(RestOrigin.UNKNOWN_ORIGIN));
        assertThat(RestOrigin.fromHeader("-"), is(RestOrigin.UNKNOWN_ORIGIN));
    }

    public void testOfReadsTheThreadContextHeader() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        assertThat(RestOrigin.of(threadContext), is(RestOrigin.NO_ORIGIN));

        threadContext.putHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER, "kibana");
        assertThat(RestOrigin.of(threadContext), is(RestOrigin.KIBANA));
    }

    public void testLabels() {
        assertThat(
            Arrays.stream(RestOrigin.values()).map(RestOrigin::toString).toList(),
            equalTo(
                List.of(
                    "kibana",
                    "fleet",
                    "logstash",
                    "observability",
                    "connectors",
                    "elastic_synthetics",
                    "cloud",
                    "no_origin",
                    "unknown_origin"
                )
            )
        );
    }
}
