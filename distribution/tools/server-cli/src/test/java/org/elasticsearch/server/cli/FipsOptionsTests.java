/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.server.cli;

import org.elasticsearch.cli.ExitCodes;
import org.elasticsearch.cli.UserException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.junit.Before;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;

public class FipsOptionsTests extends ESTestCase {

    private static final Settings AUTO = Settings.builder().put(FipsOptions.FIPS_MODE_SETTING, FipsOptions.FIPS_MODE_AUTO).build();
    private static final Settings MANUAL = Settings.builder().put(FipsOptions.FIPS_MODE_SETTING, true).build();

    private Path esHome;

    @Before
    public void createHome() throws Exception {
        // a space in the path is the case that broke whitespace-split option strings
        esHome = createTempDir("es home");
        Files.createDirectories(esHome.resolve("lib"));
    }

    private void shipFipsPayload() throws IOException {
        Path fips = FipsOptions.fipsLib(esHome);
        Files.createDirectories(fips);
        Files.writeString(fips.resolve(FipsOptions.JAVA_SECURITY_FILE), "keystore.type=BCFKS\n");
        Files.write(fips.resolve(FipsOptions.CACERTS_FILE), new byte[0]);
        Files.write(fips.resolve("bc-fips-2.0.2.jar"), new byte[0]);
    }

    public void testNotInFipsMode() throws Exception {
        shipFipsPayload();
        assertThat(FipsOptions.systemProperties(Settings.EMPTY, esHome), empty());
        assertThat(FipsOptions.systemProperties(Settings.builder().put(FipsOptions.FIPS_MODE_SETTING, false).build(), esHome), empty());
    }

    /** {@code true} is the manual setup, with or without the operator's jar in lib: the shipped provider stays dormant either way. */
    public void testManualFipsModeGetsNothing() throws Exception {
        shipFipsPayload();
        assertThat(FipsOptions.systemProperties(MANUAL, esHome), empty());
        Files.write(esHome.resolve("lib").resolve("bc-fips-2.0.0.jar"), new byte[0]);
        assertThat(FipsOptions.systemProperties(MANUAL, esHome), empty());
    }

    public void testAutoFipsModeWithShippedProvider() throws Exception {
        shipFipsPayload();
        Path fips = FipsOptions.fipsLib(esHome);
        List<String> properties = FipsOptions.systemProperties(AUTO, esHome);
        assertThat(properties, hasSize(6));
        assertThat(properties, hasItem("-Djava.security.properties==" + fips.resolve(FipsOptions.JAVA_SECURITY_FILE)));
        assertThat(properties, hasItem("-Dorg.bouncycastle.fips.approved_only=true"));
        assertThat(properties, hasItem("-Djavax.net.ssl.keyStoreType=BCFKS"));
        assertThat(properties, hasItem("-Djavax.net.ssl.trustStoreType=BCFKS"));
        assertThat(properties, hasItem("-Djavax.net.ssl.trustStore=" + fips.resolve(FipsOptions.CACERTS_FILE)));
        assertThat(properties, hasItem("-Djavax.net.ssl.trustStorePassword=" + FipsOptions.CACERTS_PASSWORD));
    }

    /** The manual setup copies the provider into lib; asking for the shipped copy as well is a conflict to report, not to resolve. */
    public void testAutoWithOperatorProviderInLibIsAnError() throws Exception {
        shipFipsPayload();
        Path operatorJar = esHome.resolve("lib").resolve("bc-fips-2.0.0.jar");
        Files.write(operatorJar, new byte[0]);
        assertThat(FipsOptions.operatorProvider(esHome), equalTo(Optional.of(operatorJar)));
        UserException e = expectThrows(UserException.class, () -> FipsOptions.systemProperties(AUTO, esHome));
        assertThat(e.exitCode, equalTo(ExitCodes.CONFIG));
        assertThat(e.getMessage(), containsString(FipsOptions.FIPS_MODE_SETTING + " is auto but " + operatorJar));
        assertThat(e.getMessage(), containsString("set the setting to true"));
    }

    public void testOtherJarsInLibAreNotTheProvider() throws Exception {
        shipFipsPayload();
        Files.write(esHome.resolve("lib").resolve("bcpkix-jdk18on-1.78.jar"), new byte[0]);
        Files.write(esHome.resolve("lib").resolve("bc-fips-notes.txt"), new byte[0]);
        assertThat(FipsOptions.operatorProvider(esHome), equalTo(Optional.empty()));
        assertThat(FipsOptions.systemProperties(AUTO, esHome), hasSize(6));
    }

    /** Distributions without the payload, and a lib/fips that lost its configuration, fail closed rather than start without FIPS. */
    public void testAutoFipsModeWithoutShippedProvider() throws Exception {
        UserException e = expectThrows(UserException.class, () -> FipsOptions.systemProperties(AUTO, esHome));
        assertThat(e.exitCode, equalTo(ExitCodes.CONFIG));
        assertThat(e.getMessage(), containsString(FipsOptions.FIPS_MODE_SETTING + " is auto but"));
        assertThat(e.getMessage(), containsString("available in the Linux distributions"));

        Files.createDirectories(FipsOptions.fipsLib(esHome));
        expectThrows(UserException.class, () -> FipsOptions.systemProperties(AUTO, esHome));
    }

    /** Unrelated operator options are none of this class's business. */
    public void testUnrelatedOperatorOptionsAreIgnored() throws Exception {
        shipFipsPayload();
        List<String> operator = List.of("-Xmx1g", "-Djava.security.debug=provider", "-Dsome.trustStore=x");
        assertThat(FipsOptions.systemProperties(AUTO, esHome, FipsOptions.fipsLib(esHome), operator, "jvm.options"), hasSize(6));
    }

    /** The JVM keeps the last -D, so a leftover from a manual setup would win silently; auto refuses it instead. */
    public void testOperatorOwnedOptionIsRefused() throws Exception {
        shipFipsPayload();
        for (String owned : FipsOptions.OWNED_OPTIONS) {
            String option = owned + (owned.endsWith("properties=") ? "=/etc/elasticsearch/my_java.security" : "x");
            List<String> operator = List.of("-Xmx1g", option);
            UserException e = expectThrows(
                UserException.class,
                () -> FipsOptions.systemProperties(AUTO, esHome, FipsOptions.fipsLib(esHome), operator, "jvm.options.d")
            );
            assertThat(e.exitCode, equalTo(ExitCodes.CONFIG));
            assertThat(e.getMessage(), containsString("is auto but jvm.options.d sets " + option + ", which"));
            assertThat(e.getMessage(), containsString("set the setting to true"));
        }
    }

    public void testOperatorOptionsDoNotMatterWhenNotAuto() throws Exception {
        shipFipsPayload();
        List<String> operator = List.of("-Dorg.bouncycastle.fips.approved_only=false");
        assertThat(FipsOptions.systemProperties(MANUAL, esHome, FipsOptions.fipsLib(esHome), operator, "jvm.options"), empty());
        assertThat(FipsOptions.systemProperties(Settings.EMPTY, esHome, FipsOptions.fipsLib(esHome), operator, "jvm.options"), empty());
    }
}
