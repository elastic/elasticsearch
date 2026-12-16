/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.logging.activity;

import org.elasticsearch.common.logging.activity.KibanaExecutionContext.Context;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;

public class KibanaNamesTests extends ESTestCase {

    public void testContexts() {
        assertThat(KibanaNames.contextName("dashboards"), equalTo("dashboards"));
        assertThat(KibanaNames.contextName("lnsXY"), equalTo("lnsXY"));
        assertThat(KibanaNames.contextName("Change point detection"), equalTo("Change point detection"));
        assertThat(KibanaNames.contextName("run alerting:.es-query"), equalTo("run alerting:*"));
        assertThat(KibanaNames.contextName("run fleet:" + randomAlphaOfLength(10)), equalTo("run fleet:*"));
        assertThat(KibanaNames.contextName("run agent-builder:run-agent"), equalTo("run agent-builder:*"));
    }

    public void testLeaves() {
        assertThat(KibanaNames.leafName("lens:lnsXY"), equalTo("lens:lnsXY"));
        assertThat(KibanaNames.leafName("agg_based:metrics"), equalTo("agg_based:metrics"));
        assertThat(KibanaNames.leafName("alert:execute .es-query"), equalTo("alert:execute .es-query"));
        assertThat(KibanaNames.leafName("alert:execute siem.queryRule"), equalTo("alert:execute siem.queryRule"));
        assertThat(KibanaNames.leafName("dashboard:dashboards"), equalTo("dashboard:dashboards"));
        assertThat(KibanaNames.leafName("control:optionsList"), equalTo("control:optionsList"));
        assertThat(KibanaNames.leafName("task manager:run slo:" + randomAlphaOfLength(10)), equalTo("task manager:run slo:*"));
        assertThat(KibanaNames.leafName("security_solution:entity_analytics:home_page"), equalTo("security_solution:entity_analytics:*"));
    }

    public void testOther() {
        assertThat(KibanaNames.contextName(null), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.contextName(randomAlphaOfLength(20)), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.contextName("run " + randomAlphaOfLength(20)), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.leafName(null), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.leafName("lens:" + randomAlphaOfLength(20)), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.leafName("alert:execute " + randomAlphaOfLength(20)), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.leafName("security_solution:" + randomAlphaOfLength(20)), equalTo(KibanaNames.OTHER));
    }

    public void testMissingParts() {
        assertThat(KibanaNames.context(new Context("application", null, "d")), equalTo("application"));
        assertThat(KibanaNames.leaf(new Context("dashboard", null, "d")), equalTo("dashboard"));
        assertThat(KibanaNames.leaf(new Context(null, "lnsXY", "d")), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.leaf(new Context(null, null, "d")), equalTo(KibanaNames.OTHER));
    }
}
