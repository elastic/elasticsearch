/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.usage;

import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.xcontent.NamedXContentRegistry;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class DirectClientTests extends ESTestCase {

    private static final Map<String, DirectClient> SAMPLE_USER_AGENTS = Map.ofEntries(
        Map.entry("elasticsearch-py/9.5.0 (Python/3.12.16; elastic-transport/9.4.2)", DirectClient.PYTHON),
        Map.entry("elasticsearch-dsl-py/9.4.1", DirectClient.PYTHON),
        Map.entry("elasticsearch-js/8.19.2 (linux 5.15.0-1089-azure-x64; Node.js 24.22.2; Transport 8.11.0)", DirectClient.JAVASCRIPT),
        Map.entry("go-elasticsearch/8.19.3 (linux amd64; Go 1.27.4)", DirectClient.GO),
        Map.entry("elasticsearch-rs/9.0.0-alpha.1", DirectClient.RUST),
        Map.entry("Grafana/13.3.2 (linux; amd64) elasticsearch/12.9.7", DirectClient.GRAFANA),
        Map.entry("curl/8.7.1", DirectClient.CURL),
        Map.entry("Kibana/9.7.0", DirectClient.OTHER),
        Map.entry("python-requests/2.34.2", DirectClient.PYTHON),
        Map.entry("Python-urllib/3.10", DirectClient.PYTHON),
        Map.entry("python-httpx/0.28.1", DirectClient.PYTHON),
        Map.entry("Go-http-client/1.1", DirectClient.GO),
        Map.entry("Java/21.0.11", DirectClient.JAVA),
        Map.entry("elastic-java/8.17.0 (Java/17.0.19)", DirectClient.JAVA),
        Map.entry("elastic-cli/0.6.0 (darwin arm64; Node.js v26.13.1)", DirectClient.OTHER),
        Map.entry("node", DirectClient.JAVASCRIPT)
    );

    public void testUserAgentsSeenInProductionAreClassified() {
        SAMPLE_USER_AGENTS.forEach((userAgent, expected) -> assertThat(userAgent, DirectClient.fromHeader(userAgent), is(expected)));
    }

    public void testClientNameWithoutVersionIsClassified() {
        Map<String, DirectClient> names = Map.ofEntries(
            Map.entry("elasticsearch-py", DirectClient.PYTHON),
            Map.entry("elasticsearch-dsl-py", DirectClient.PYTHON),
            Map.entry("elasticsearch-js", DirectClient.JAVASCRIPT),
            Map.entry("elasticsearch-java", DirectClient.JAVA),
            Map.entry("go-elasticsearch", DirectClient.GO),
            Map.entry("elasticsearch-net", DirectClient.DOTNET),
            Map.entry("elasticsearch-ruby", DirectClient.RUBY),
            Map.entry("elasticsearch-php", DirectClient.PHP),
            Map.entry("elasticsearch-rs", DirectClient.RUST),
            Map.entry("grafana", DirectClient.GRAFANA),
            Map.entry("curl", DirectClient.CURL),
            Map.entry("python-requests", DirectClient.PYTHON),
            Map.entry("python-urllib", DirectClient.PYTHON),
            Map.entry("python-httpx", DirectClient.PYTHON),
            Map.entry("python-httpx2", DirectClient.PYTHON),
            Map.entry("node", DirectClient.JAVASCRIPT),
            Map.entry("bun", DirectClient.JAVASCRIPT),
            Map.entry("axios", DirectClient.JAVASCRIPT),
            Map.entry("elastic-java", DirectClient.JAVA),
            Map.entry("java", DirectClient.JAVA),
            Map.entry("go-http-client", DirectClient.GO),
            Map.entry("guzzlehttp", DirectClient.PHP)
        );
        names.forEach((name, expected) -> assertThat(name, DirectClient.fromHeader(name), is(expected)));
    }

    public void testMissingOrBlankHeaderIsNone() {
        assertThat(DirectClient.fromHeader(null), is(DirectClient.NONE));
        assertThat(DirectClient.fromHeader(""), is(DirectClient.NONE));
        assertThat(DirectClient.fromHeader("  "), is(DirectClient.NONE));
    }

    public void testCaseAndLeadingWhitespaceAreIgnored() {
        assertThat(DirectClient.fromHeader("curl/8.7.1".toUpperCase(Locale.ROOT)), is(DirectClient.CURL));
        assertThat(DirectClient.fromHeader("  Grafana/13.3.2"), is(DirectClient.GRAFANA));
        assertThat(DirectClient.fromHeader("Python-urllib/3.10".toUpperCase(Locale.ROOT)), is(DirectClient.PYTHON));
    }

    public void testKnownNameFollowedByMoreCharactersIsOther() {
        assertThat(DirectClient.fromHeader("curl-fake-suffix/1.0"), is(DirectClient.OTHER));
        assertThat(DirectClient.fromHeader("elasticsearch-py-fake-suffix/1.0"), is(DirectClient.OTHER));
    }

    public void testKnownNameAfterTheFirstNameIsOther() {
        assertThat(DirectClient.fromHeader("fake-client/1.0 curl/8.7.1"), is(DirectClient.OTHER));
    }

    public void testUnknownNameIsOther() {
        assertThat(DirectClient.fromHeader("fake-client/1.0"), is(DirectClient.OTHER));
    }

    public void testValuesJoinedByCommaAreClassifiedByTheFirstName() {
        assertThat(DirectClient.fromHeader("curl/8.7.1,elasticsearch-py/9.5.0"), is(DirectClient.CURL));
    }

    public void testOfReadsTheUserAgentOfTheRequest() {
        assertThat(DirectClient.of(requestFrom("curl/8.7.1")), is(DirectClient.CURL));
    }

    public void testRequestWithoutUserAgentIsNone() {
        assertThat(DirectClient.of(new FakeRestRequest()), is(DirectClient.NONE));
    }

    public void testLabels() {
        assertThat(
            Arrays.stream(DirectClient.values()).map(DirectClient::toString).toList(),
            equalTo(List.of("python", "javascript", "java", "go", "dotnet", "ruby", "php", "rust", "grafana", "curl", "other", "none"))
        );
    }

    private static RestRequest requestFrom(String userAgent) {
        return new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withHeaders(Map.of("User-Agent", List.of(userAgent))).build();
    }
}
