/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement.qa;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.entitlement.qa.EntitlementsTestRule.PolicyBuilder;
import org.elasticsearch.entitlement.qa.test.RestEntitlementsCheckAction;
import org.elasticsearch.entitlement.qa.test.RestEntitlementsCheckAction.ActionInfo;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.hamcrest.Description;
import org.hamcrest.Matcher;
import org.hamcrest.TypeSafeMatcher;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static org.hamcrest.Matchers.equalTo;

public abstract class AbstractEntitlementsIT extends ESRestTestCase {

    static final PolicyBuilder ALLOWED_TEST_ENTITLEMENTS = (builder, tempDir) -> {
        builder.value("create_class_loader");
        builder.value("set_https_connection_properties");
        builder.value("inbound_network");
        builder.value("outbound_network");
        builder.value("load_native_libraries");
        builder.value("private_jdk_access");
        builder.value("manage_threads");
        builder.value(
            Map.of(
                "write_system_properties",
                Map.of("properties", List.of("es.entitlements.checkSetSystemProperty", "es.entitlements.checkClearSystemProperty"))
            )
        );
        builder.value(
            Map.of(
                "files",
                List.of(
                    Map.of("path", tempDir.resolve("read_dir"), "mode", "read"),
                    Map.of("path", tempDir.resolve("read_write_dir"), "mode", "read_write"),
                    Map.of("path", tempDir.resolve("read_file"), "mode", "read"),
                    Map.of("path", tempDir.resolve("read_write_file"), "mode", "read_write"),
                    // Try to grant explicit access to forbidden files (and test this is not possible in any case)
                    Map.of("relative_path", "jvm.options.d", "relative_to", "config", "mode", "read_write"),
                    Map.of("relative_path", "jvm.options", "relative_to", "config", "mode", "read_write"),
                    Map.of("relative_path", "elasticsearch.yml", "relative_to", "config", "mode", "read_write")
                )
            )
        );
    };

    private final String className;
    private final String methodName;
    private final String actionName;
    private final boolean expectAllowed;

    AbstractEntitlementsIT(String className, String methodName, boolean expectAllowed) {
        this.className = className;
        this.methodName = methodName;
        this.actionName = className + "." + methodName;
        this.expectAllowed = expectAllowed;
    }

    /**
     * Makes one test for each method name of each class name.
     */
    static Iterable<Object[]> parameters(Map<String, Set<String>> methodNamesByClass) {
        List<Object[]> parameters = new ArrayList<>();
        methodNamesByClass.forEach(
            (className, methodNames) -> methodNames.forEach(methodName -> parameters.add(new Object[] { className, methodName }))
        );
        return parameters;
    }

    /**
     * Makes one test for each action in the test plugin that matches.
     */
    static Iterable<Object[]> parameters(Predicate<ActionInfo> filter) {
        return RestEntitlementsCheckAction.getCheckActions(filter)
            .stream()
            .map(action -> new Object[] { action.className(), action.methodName() })
            .toList();
    }

    private Response executeCheck() throws IOException {
        var request = new Request("GET", "/_entitlement_check");
        request.addParameter("class", className);
        request.addParameter("method", methodName);
        return client().performRequest(request);
    }

    public void testAction() throws IOException {
        logger.info("Executing Entitlement test for [{}]", actionName);
        if (expectAllowed) {
            Response result = executeCheck();
            assertThat(result.getStatusLine().getStatusCode(), equalTo(200));
            String noOpChanged = result.getHeader("noOpChanged");
            if (noOpChanged != null) {
                assertTrue("Action [" + actionName + "] expected state to change when allowed but it did not", "true".equals(noOpChanged));
            }
        } else {
            try {
                Response result = executeCheck();
                assertThat(result.getStatusLine().getStatusCode(), equalTo(200));
                if (result.getHeader("noOpChanged") != null) {
                    assertFalse(
                        "Action [" + actionName + "] expected no-op when denied but state changed",
                        "true".equals(result.getHeader("noOpChanged"))
                    );
                } else if ("true".equals(result.getHeader("isExpectedDefaultNull"))) {
                    assertTrue(
                        "Action [" + actionName + "] expected null default but got a non-null result",
                        "true".equals(result.getHeader("resultIsNull"))
                    );
                } else if (result.getHeader("expectedDefaultIfDenied") != null) {
                    String actualValue = result.getHeader("resultValue");
                    assertThat(
                        "Action [" + actionName + "] returned unexpected default value",
                        actualValue,
                        equalTo(result.getHeader("expectedDefaultIfDenied"))
                    );
                    String defaultTypeMatch = result.getHeader("defaultTypeMatch");
                    if (defaultTypeMatch != null) {
                        assertTrue(
                            "Action [" + actionName + "] returned result not matching expected default type",
                            "true".equals(defaultTypeMatch)
                        );
                    }
                } else {
                    fail("Action [" + actionName + "] was expected to be denied but succeeded");
                }
            } catch (ResponseException exception) {
                assertThat(exception, statusCodeMatcher(403));
                assertNotEquals(
                    "Action [" + actionName + "] is denied quietly, so it must return and not throw",
                    "true",
                    exception.getResponse().getHeader("deniedQuietly")
                );
            }
        }
    }

    private static Matcher<ResponseException> statusCodeMatcher(int statusCode) {
        return new TypeSafeMatcher<>() {
            String expectedException = null;
            String mismatchDetail = null;

            @Override
            protected boolean matchesSafely(ResponseException item) {
                Response resp = item.getResponse();
                expectedException = resp.getHeader("expectedException");
                if (resp.getStatusLine().getStatusCode() != statusCode || expectedException == null) {
                    return false;
                }
                String actualException = resp.getHeader("actualException");
                if (expectedException.equals(actualException) == false) {
                    mismatchDetail = "expected exception [" + expectedException + "] but got [" + actualException + "]";
                    return false;
                }
                String notEntitledCause = resp.getHeader("notEntitledCause");
                if ("false".equals(notEntitledCause)) {
                    mismatchDetail = "expected NotEntitledException in cause chain but it was absent";
                    return false;
                }
                return true;
            }

            @Override
            public void describeTo(Description description) {
                description.appendValue(statusCode).appendText(" due to ").appendText(expectedException);
            }

            @Override
            protected void describeMismatchSafely(ResponseException item, Description description) {
                description.appendText("was ")
                    .appendValue(item.getResponse().getStatusLine().getStatusCode())
                    .appendText("\n")
                    .appendValue(item.getMessage());
                if (mismatchDetail != null) {
                    description.appendText("\n").appendText(mismatchDetail);
                }
            }
        };
    }
}
