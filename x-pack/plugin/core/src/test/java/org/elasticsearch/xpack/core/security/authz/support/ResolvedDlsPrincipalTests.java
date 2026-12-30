/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.authz.support;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.security.authz.AuthorizationServiceField;

import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class ResolvedDlsPrincipalTests extends ESTestCase {

    public void testEncodeDecodeRoundTripForKnownValue() {
        final Map<String, Object> value = Map.of(
            ResolvedDlsPrincipal.KNOWN_KEY,
            true,
            "type",
            randomFrom("user", "service_account"),
            "id",
            randomAlphaOfLengthBetween(1, 32) + "\"\\{}" + randomUnicodeOfLengthBetween(0, 8)
        );
        final ResolvedDlsPrincipal principal = new ResolvedDlsPrincipal(value);

        final ResolvedDlsPrincipal decoded = ResolvedDlsPrincipal.decode(principal.encode());

        assertThat(decoded, equalTo(principal));
        assertThat(decoded.value(), equalTo(value));
    }

    public void testEncodeDecodeRoundTripForUnknown() {
        final String encoded = ResolvedDlsPrincipal.UNKNOWN.encode();

        assertThat(encoded, equalTo("{\"known\":false}"));
        assertThat(ResolvedDlsPrincipal.decode(encoded), equalTo(ResolvedDlsPrincipal.UNKNOWN));
        assertThat(ResolvedDlsPrincipal.decode(encoded).value(), equalTo(Map.of(ResolvedDlsPrincipal.KNOWN_KEY, false)));
    }

    public void testReadFromContextReturnsNullWithoutHeader() {
        final ThreadContext threadContext = new ThreadContext(Settings.EMPTY);

        assertThat(ResolvedDlsPrincipal.readFromContext(threadContext), nullValue());
    }

    public void testWriteToContextThenReadFromContext() {
        final ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        final ResolvedDlsPrincipal principal = randomBoolean()
            ? ResolvedDlsPrincipal.UNKNOWN
            : new ResolvedDlsPrincipal(Map.of(ResolvedDlsPrincipal.KNOWN_KEY, true, "type", "user", "id", randomAlphaOfLength(12)));

        principal.writeToContext(threadContext);

        assertThat(threadContext.getHeader(AuthorizationServiceField.DLS_PRINCIPAL_KEY), equalTo(principal.encode()));
        assertThat(ResolvedDlsPrincipal.readFromContext(threadContext), equalTo(principal));
    }
}
