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
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class KibanaNamesTests extends ESTestCase {

    public void testApps() {
        for (String app : new String[] { "dashboards", "discover", "lens", "maps", "ml", "securitySolutionUI" }) {
            assertThat(KibanaNames.context(new Context("application", app, null)), equalTo(app));
        }
    }

    public void testWidgets() {
        for (String type : new String[] { "lens", "control", "alert", "maps", "dashboard", "discover_session" }) {
            assertThat(KibanaNames.leaf(new Context(type, randomAlphaOfLength(8), "id")), equalTo(type));
        }
    }

    /** What Kibana can send that is not a known app or widget, such as a task that runs a rule, is not recorded. */
    public void testOther() {
        assertThat(KibanaNames.context(new Context("task manager", "run alerting:siem.queryRule", "t")), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.context(new Context(null, null, "d")), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.context(new Context("application", randomAlphaOfLength(20), null)), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.leaf(new Context(randomAlphaOfLength(20), "x", null)), equalTo(KibanaNames.OTHER));
        assertThat(KibanaNames.leaf(new Context(null, "lnsXY", null)), equalTo(KibanaNames.OTHER));
    }

    /** Every value a name can take is declared, and the declaration is small. */
    public void testDeclaredValues() {
        assertThat(KibanaNames.contextNames(), hasItem("securitySolutionUI"));
        assertThat(KibanaNames.leafNames(), hasItem("control"));
        assertThat(KibanaNames.contextNames().size() * KibanaNames.leafNames().size(), lessThanOrEqualTo(100));
    }
}
