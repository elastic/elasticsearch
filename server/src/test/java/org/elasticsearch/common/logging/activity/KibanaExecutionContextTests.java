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
import java.util.List;
import java.util.Optional;

import static org.elasticsearch.common.logging.activity.KibanaExecutionContext.MAX_LENGTH;
import static org.hamcrest.Matchers.equalTo;

public class KibanaExecutionContextTests extends ESTestCase {

    public void testNoContext() {
        assertTrue(KibanaExecutionContext.parse(null).isEmpty());
        assertTrue(KibanaExecutionContext.parse("").isEmpty());
        assertTrue(KibanaExecutionContext.parse("2d9b3f2c-1d6e-4b8a-9d58-3b6f0c1a7e21").isEmpty());
        assertTrue(KibanaExecutionContext.parse("2d9b3f2c;kibana:").isEmpty());
    }

    public void testOtherClients() {
        assertTrue(KibanaExecutionContext.parse("my-app;job:42").isEmpty());
        assertTrue(KibanaExecutionContext.parse("req;kibana:application").isEmpty());
        assertTrue(KibanaExecutionContext.parse("req;kibana:a:b:c:d").isEmpty());
        assertTrue(KibanaExecutionContext.parse("req;kibana:application:dashboards:d;").isEmpty());
        assertTrue(KibanaExecutionContext.parse("req;kibana:application:dashboards:d;;lens:lnsXY:p").isEmpty());
        assertTrue(KibanaExecutionContext.parse("req;kibana:application:dashboards:d;lens").isEmpty());
    }

    public void testNeverThrows() {
        for (int i = 0; i < 1000; i++) {
            String opaqueId = randomBoolean() ? randomUnicodeOfLengthBetween(0, 50) : randomMalformedKibanaOpaqueId();
            Optional<KibanaExecutionContext> kibana = KibanaExecutionContext.parse(opaqueId);
            kibana.ifPresent(k -> {
                assertFalse(k.contexts().isEmpty());
                assertNotNull(k.screen());
                k.widget().ifPresent(KibanaExecutionContext::widgetName);
            });
        }
    }

    private static String randomMalformedKibanaOpaqueId() {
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
        assertThat(kibana.requestId(), equalTo("2d9b3f2c-1d6e-4b8a-9d58-3b6f0c1a7e21"));
        assertThat(
            kibana.contexts(),
            equalTo(
                List.of(
                    new Context("application", "dashboards", "7adfa750-4c81-11e8-b3d7-01146121b73d"),
                    new Context("dashboard", null, "7adfa750-4c81-11e8-b3d7-01146121b73d"),
                    new Context("lens", "lnsXY", "a1b2c3")
                )
            )
        );
        assertThat(kibana.screen(), equalTo(new Context("application", "dashboards", "7adfa750-4c81-11e8-b3d7-01146121b73d")));
        assertThat(kibana.widget(), equalTo(Optional.of(new Context("lens", "lnsXY", "a1b2c3"))));
        assertThat(KibanaExecutionContext.widgetName(kibana.widget().get()), equalTo("lens:lnsXY"));
        assertFalse(kibana.truncated());
    }

    public void testDashboardPanelFromTheBrowser() {
        // The browser merges the panel's parent, the dashboard, over the app context: its type replaces "application".
        KibanaExecutionContext kibana = parse("req;kibana:dashboard:dashboards:d;lens:lnsXY:p");
        assertThat(kibana.screen(), equalTo(new Context("dashboard", "dashboards", "d")));
        assertThat(kibana.widget(), equalTo(Optional.of(new Context("lens", "lnsXY", "p"))));
    }

    public void testScreenOnly() {
        KibanaExecutionContext kibana = parse("req;kibana:application:discover:");
        assertThat(kibana.screen(), equalTo(new Context("application", "discover", null)));
        assertTrue(kibana.widget().isEmpty());
    }

    public void testBackgroundTask() {
        // Background work, such as an alerting rule, is its own screen.
        KibanaExecutionContext kibana = parse("unknownId;kibana:alert:execute%20.es-query:r1");
        assertThat(kibana.screen(), equalTo(new Context("alert", "execute .es-query", "r1")));
        assertTrue(kibana.widget().isEmpty());
    }

    public void testWidgetName() {
        assertThat(KibanaExecutionContext.widgetName(new Context("control", "optionsList", "c")), equalTo("control:optionsList"));
        assertThat(KibanaExecutionContext.widgetName(new Context("dashboard", null, "d")), equalTo("dashboard"));
        assertThat(KibanaExecutionContext.widgetName(new Context(null, "lnsXY", "d")), equalTo("lnsXY"));
        assertNull(KibanaExecutionContext.widgetName(new Context(null, null, "d")));
    }

    public void testDecodesEveryPart() {
        // Kibana 8.2 and later encode the type, the name and the id.
        String id = randomAlphaOfLength(3) + ": ;%+/é" + randomAlphaOfLength(3);
        KibanaExecutionContext kibana = parse("req;kibana:" + encode("my type") + ":" + encode("a:b") + ":" + encode(id));
        assertThat(kibana.contexts(), equalTo(List.of(new Context("my type", "a:b", id))));
    }

    public void testUnencodedTypeAndName() {
        // Kibana before 8.2 only encodes the id.
        KibanaExecutionContext kibana = parse("req;kibana:visualization:TSVB:" + encode("my vis") + ";lens:100%:x");
        assertThat(kibana.contexts(), equalTo(List.of(new Context("visualization", "TSVB", "my vis"), new Context("lens", "100%", "x"))));
    }

    public void testEmptyParts() {
        assertThat(parse("req;kibana:::").contexts(), equalTo(List.of(new Context(null, null, null))));
    }

    public void testRequestIdWithSemicolon() {
        KibanaExecutionContext kibana = parse("my;request;kibana:application:discover:");
        assertThat(kibana.requestId(), equalTo("my;request"));
        assertThat(kibana.contexts(), equalTo(List.of(new Context("application", "discover", null))));
    }

    public void testTruncated() {
        String root = "application:dashboards:d;";
        String leaf = "lens:lnsXY:" + "x".repeat(MAX_LENGTH);
        KibanaExecutionContext kibana = parse("req;kibana:" + (root + leaf).substring(0, MAX_LENGTH));
        assertThat(kibana.contexts(), equalTo(List.of(new Context("application", "dashboards", "d"))));
        assertTrue(kibana.truncated());
        assertThat(kibana.screen(), equalTo(new Context("application", "dashboards", "d")));
        assertTrue(kibana.widget().isEmpty());

        String middle = "dashboard::d;";
        kibana = parse("req;kibana:" + (root + middle + leaf).substring(0, MAX_LENGTH));
        assertTrue("a cut context leaves the widget unknown", kibana.widget().isEmpty());

        assertTrue(KibanaExecutionContext.parse("req;kibana:" + leaf.substring(0, MAX_LENGTH)).isEmpty());
    }

    public void testShorterThanTheLimitIsNotTruncated() {
        String context = "lens:lnsXY:" + "x".repeat(MAX_LENGTH - 12);
        KibanaExecutionContext kibana = parse("req;kibana:" + context);
        assertThat(kibana.screen().id(), equalTo("x".repeat(MAX_LENGTH - 12)));
        assertFalse(kibana.truncated());
    }

    private static KibanaExecutionContext parse(String opaqueId) {
        return KibanaExecutionContext.parse(opaqueId).orElseThrow();
    }

    /**
     * Encodes like JavaScript's {@code encodeURIComponent}, which Kibana uses.
     */
    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
