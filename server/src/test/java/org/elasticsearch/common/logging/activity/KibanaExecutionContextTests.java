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

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

import static org.elasticsearch.common.logging.activity.KibanaExecutionContext.MAX_LENGTH;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class KibanaExecutionContextTests extends ESTestCase {

    public void testNoContext() {
        assertTrue(KibanaExecutionContext.parse(null).isEmpty());
        assertTrue(KibanaExecutionContext.parse("").isEmpty());
        assertTrue(KibanaExecutionContext.parse("2d9b3f2c-1d6e-4b8a-9d58-3b6f0c1a7e21").isEmpty());
        assertTrue(KibanaExecutionContext.parse("my-app;job:42").isEmpty());
        assertTrue(KibanaExecutionContext.parse("req;kibana:").isEmpty());
        assertTrue(KibanaExecutionContext.parse("req;kibana:;;").isEmpty());
        assertTrue(KibanaExecutionContext.parse("req;kibana:;lens:lnsXY:p").isEmpty());
    }

    public void testNeverThrows() {
        for (int i = 0; i < 1000; i++) {
            String opaqueId = randomBoolean() ? randomUnicodeOfLengthBetween(0, 50) : randomKibanaLikeOpaqueId();
            KibanaExecutionContext.parse(opaqueId).ifPresent(kibana -> {
                assertNotNull(kibana.screen());
                kibana.screenName();
                kibana.widgetName();
                if (kibana.object() != null) {
                    assertNotNull(kibana.object().id());
                }
            });
        }
    }

    private static String randomKibanaLikeOpaqueId() {
        StringBuilder sb = new StringBuilder(randomAlphaOfLength(4)).append(";kibana:");
        int length = randomIntBetween(0, MAX_LENGTH + 10);
        for (int i = 0; i < length; i++) {
            sb.append(randomFrom(':', ';', '%', '+', 'a', '2', 'F', 'é'));
        }
        return sb.toString();
    }

    public void testDashboardPanel() {
        KibanaExecutionContext kibana = parse(
            "2d9b3f2c-1d6e-4b8a-9d58-3b6f0c1a7e21;kibana:application:dashboards:7adfa750-4c81-11e8-b3d7-01146121b73d;"
                + "dashboard::7adfa750-4c81-11e8-b3d7-01146121b73d;lens:lnsXY:a1b2c3"
        );
        assertThat(kibana.screen(), equalTo(new Context("application", "dashboards", "7adfa750-4c81-11e8-b3d7-01146121b73d")));
        assertThat(kibana.screenName(), equalTo("dashboards"));
        assertThat(kibana.widget(), equalTo(new Context("lens", "lnsXY", "a1b2c3")));
        assertThat(kibana.widgetName(), equalTo("lens:lnsXY"));
    }

    public void testDashboardPanelFromTheBrowser() {
        // The browser merges the panel's parent, the dashboard, over the app context: its type replaces "application".
        KibanaExecutionContext kibana = parse("req;kibana:dashboard:dashboards:d;lens:lnsXY:p");
        assertThat(kibana.screen(), equalTo(new Context("dashboard", "dashboards", "d")));
        assertThat(kibana.screenName(), equalTo("dashboards"));
        assertThat(kibana.widget(), equalTo(new Context("lens", "lnsXY", "p")));
    }

    public void testControl() {
        // Any type Kibana adds is read the same way, such as a control nested under its dashboard.
        KibanaExecutionContext kibana = parse("req;kibana:dashboard:dashboards:d;control:optionsList:c");
        assertThat(kibana.screenName(), equalTo("dashboards"));
        assertThat(kibana.widgetName(), equalTo("control:optionsList"));
        assertThat(kibana.widget().id(), equalTo("c"));
    }

    public void testScreenOnly() {
        KibanaExecutionContext kibana = parse("req;kibana:application:discover:");
        assertThat(kibana.screen(), equalTo(new Context("application", "discover", null)));
        assertThat(kibana.widget(), nullValue());
        assertThat(kibana.widgetName(), nullValue());
    }

    public void testRepeatedScreen() {
        // Kibana's search route nests the context it received under itself.
        KibanaExecutionContext kibana = parse("req;kibana:application:discover:;application:discover:");
        assertThat(kibana.screen(), equalTo(new Context("application", "discover", null)));
        assertThat(kibana.widget(), nullValue());
        kibana = parse("req;kibana:dashboard:dashboards:d;dashboard:dashboards:d;lens:lnsXY:p");
        assertThat(kibana.widget(), equalTo(new Context("lens", "lnsXY", "p")));
    }

    public void testObject() {
        // A dashboard shown in the browser.
        assertThat(parse("req;kibana:dashboard:dashboards:d;lens:lnsXY:p").object(), equalTo(new Context("dashboard", "dashboards", "d")));
        // An alerting rule run by the task manager.
        assertThat(
            parse("req;kibana:task%20manager:run%20alerting%3A.es-query:t1;alert:execute%20.es-query:r1").object(),
            equalTo(new Context("alert", "execute .es-query", "r1"))
        );
        assertThat(parse("req;kibana:alert:execute%20.es-query:r1").object(), equalTo(new Context("alert", "execute .es-query", "r1")));
        // Contexts that are not objects, or objects without an id.
        assertThat(parse("req;kibana:application:discover:").object(), nullValue());
        assertThat(parse("req;kibana:application:dashboards:d;lens:lnsXY:p").object(), nullValue());
        assertThat(parse("req;kibana:dashboard:dashboards:").object(), nullValue());
        assertThat(parse("req;kibana:dashboards:x:y").object(), nullValue());
        assertThat(parse("req;kibana:application:dashboards:d;::p").object(), nullValue());
    }

    public void testObjectBetweenScreenAndWidget() {
        KibanaExecutionContext kibana = parse("req;kibana:application:dashboards:d;dashboard::d;lens:lnsXY:p");
        assertThat(kibana.object(), equalTo(new Context("dashboard", null, "d")));
        // The innermost object wins.
        kibana = parse("req;kibana:dashboard:dashboards:d1;dashboard:dashboards:d2;lens:lnsXY:p");
        assertThat(kibana.object(), equalTo(new Context("dashboard", "dashboards", "d2")));
    }

    public void testBackgroundTask() {
        // Background work, such as an alerting rule, is its own screen.
        KibanaExecutionContext kibana = parse("unknownId;kibana:alert:execute%20.es-query:r1");
        assertThat(kibana.screen(), equalTo(new Context("alert", "execute .es-query", "r1")));
        assertThat(kibana.widget(), nullValue());
    }

    public void testNames() {
        assertThat(parse("req;kibana:application::d").screenName(), equalTo("application"));
        assertThat(parse("req;kibana:a:b:c;dashboard::d").widgetName(), equalTo("dashboard"));
        assertThat(parse("req;kibana:a:b:c;:lnsXY:d").widgetName(), equalTo("lnsXY"));
        assertThat(parse("req;kibana:a:b:c;::d").widgetName(), nullValue());
    }

    public void testLenient() {
        assertThat(parse("req;kibana:application").screen(), equalTo(new Context("application", null, null)));
        assertThat(parse("req;kibana:application:dashboards").screen(), equalTo(new Context("application", "dashboards", null)));
        assertThat(parse("req;kibana:::").screen(), equalTo(new Context(null, null, null)));
        // An unencoded colon stays in the id.
        assertThat(parse("req;kibana:lens:lnsXY:a:b").screen(), equalTo(new Context("lens", "lnsXY", "a:b")));
        // Trailing and empty contexts are skipped.
        KibanaExecutionContext kibana = parse("req;kibana:application:dashboards:d;;lens:lnsXY:p;;");
        assertThat(kibana.screen(), equalTo(new Context("application", "dashboards", "d")));
        assertThat(kibana.widget(), equalTo(new Context("lens", "lnsXY", "p")));
        assertThat(parse("req;kibana:application:dashboards:d;").widget(), nullValue());
    }

    public void testDecodesEveryPart() {
        // Kibana 8.2 and later encode the type, the name and the id.
        String id = randomAlphaOfLength(3) + ": ;%+/é" + randomAlphaOfLength(3);
        KibanaExecutionContext kibana = parse("req;kibana:" + encode("my type") + ":" + encode("a:b") + ":" + encode(id));
        assertThat(kibana.screen(), equalTo(new Context("my type", "a:b", id)));
    }

    public void testUnencodedTypeAndName() {
        // Kibana before 8.2 only encodes the id.
        KibanaExecutionContext kibana = parse("req;kibana:visualization:TSVB:" + encode("my vis") + ";lens:100%:x");
        assertThat(kibana.screen(), equalTo(new Context("visualization", "TSVB", "my vis")));
        assertThat(kibana.widget(), equalTo(new Context("lens", "100%", "x")));
    }

    public void testRequestIdWithSemicolon() {
        assertThat(parse("my;request;kibana:application:discover:").screen(), equalTo(new Context("application", "discover", null)));
    }

    public void testRequestIdWithContext() {
        // Kibana reuses the opaque id of its caller as its request id, and appends its own context.
        KibanaExecutionContext kibana = parse("caller;kibana:application:other:x;kibana:dashboard:dashboards:d;lens:lnsXY:p");
        assertThat(kibana.screen(), equalTo(new Context("dashboard", "dashboards", "d")));
        assertThat(kibana.widget(), equalTo(new Context("lens", "lnsXY", "p")));
    }

    public void testTruncated() {
        String root = "application:dashboards:d;";
        String leaf = "lens:lnsXY:" + "x".repeat(MAX_LENGTH);
        KibanaExecutionContext kibana = parse("req;kibana:" + (root + leaf).substring(0, MAX_LENGTH));
        assertThat(kibana.screen(), equalTo(new Context("application", "dashboards", "d")));
        assertThat("a cut context leaves the widget unknown", kibana.widget(), nullValue());
    }

    public void testTruncatedScreen() {
        // The screen alone reaches the limit, so its id is partial.
        KibanaExecutionContext kibana = parse("req;kibana:" + ("dashboard:dashboards:" + "x".repeat(MAX_LENGTH)).substring(0, MAX_LENGTH));
        assertThat(kibana.screen(), equalTo(new Context("dashboard", "dashboards", null)));
        assertThat(kibana.widget(), nullValue());
        assertThat(kibana.object(), nullValue());
    }

    public void testTruncatedAfterSeparator() {
        // The cut falls right after a ';', so the last context read is complete.
        String screen = "dashboard:dashboards:" + "d".repeat(MAX_LENGTH - "dashboard:dashboards:".length() - 1);
        KibanaExecutionContext kibana = parse("req;kibana:" + (screen + ";lens:lnsXY:p").substring(0, MAX_LENGTH));
        assertThat(kibana.screen().id(), equalTo("d".repeat(MAX_LENGTH - "dashboard:dashboards:".length() - 1)));
        assertThat(kibana.object(), equalTo(kibana.screen()));
        assertThat(kibana.widget(), nullValue());
    }

    public void testTruncatedObject() {
        // A cut context has a partial id.
        String opaqueId = "req;kibana:"
            + ("application:dashboards:;alert:execute%20.es-query:" + "x".repeat(MAX_LENGTH)).substring(0, MAX_LENGTH);
        assertThat(parse(opaqueId).object(), nullValue());
    }

    public void testShorterThanTheLimitIsNotTruncated() {
        String id = "x".repeat(MAX_LENGTH - 40);
        KibanaExecutionContext kibana = parse("req;kibana:application:dashboards:d;lens:lnsXY:" + id);
        assertThat(kibana.widget(), equalTo(new Context("lens", "lnsXY", id)));
    }

    private static KibanaExecutionContext parse(String opaqueId) {
        Optional<KibanaExecutionContext> kibana = KibanaExecutionContext.parse(opaqueId);
        assertTrue(opaqueId, kibana.isPresent());
        return kibana.get();
    }

    /**
     * Encodes like JavaScript's {@code encodeURIComponent}, which Kibana uses.
     */
    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
