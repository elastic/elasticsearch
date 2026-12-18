/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.server.cli;

import org.elasticsearch.Build;
import org.elasticsearch.cli.Command;
import org.elasticsearch.cli.CommandTestCase;
import org.elasticsearch.cli.ExitCodes;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

/**
 * The helper that {@code bin/elasticsearch-cli} runs before a tool. Its output is a list of JVM options, one per line, so the
 * tests pin the exact output: nothing unless the setting is {@code auto}, and only option lines when it is.
 */
public class FipsOptionsCommandTests extends CommandTestCase {

    private Build.Type buildType = Build.Type.TAR;

    @Override
    protected Command newCommand() {
        return new FipsOptionsCommand() {
            @Override
            protected Build.Type getBuildType() {
                return buildType;
            }
        };
    }

    private Path shipFipsPayload() throws IOException {
        Path fips = FipsOptions.fipsLib(esHomeDir);
        Files.createDirectories(fips);
        Files.writeString(fips.resolve(FipsOptions.JAVA_SECURITY_FILE), "keystore.type=BCFKS\n");
        return fips;
    }

    private void setInYml(String value) throws IOException {
        Files.writeString(configDir.resolve("elasticsearch.yml"), FipsOptions.FIPS_MODE_SETTING + ": " + value + "\n");
    }

    private void enableInYml() throws IOException {
        setInYml(FipsOptions.FIPS_MODE_AUTO);
    }

    public void testPrintsNothingWhenNotInFipsMode() throws Exception {
        shipFipsPayload();
        assertOkWithOutput(emptyString(), emptyString());
        setInYml("false");
        assertOkWithOutput(emptyString(), emptyString());
    }

    /** {@code true} is the manual setup; the operator's own CLI_JAVA_OPTS carry the provider options and the helper adds none. */
    public void testPrintsNothingForManualFipsMode() throws Exception {
        shipFipsPayload();
        setInYml("true");
        assertOkWithOutput(emptyString(), emptyString());
    }

    public void testPrintsOptionsFromYml() throws Exception {
        Path fips = shipFipsPayload();
        enableInYml();
        String output = execute();
        assertThat(output.lines().count(), equalTo(6L));
        assertThat(output.lines().allMatch(line -> line.startsWith("-D")), is(true));
        // paths are relative to ES_HOME (the working directory), never absolute, so that they survive a whitespace split
        assertThat(output, containsString("-Djava.security.properties==" + Path.of("lib", "fips", FipsOptions.JAVA_SECURITY_FILE) + "\n"));
        assertThat(output, containsString("-Djavax.net.ssl.trustStore=" + Path.of("lib", "fips", FipsOptions.CACERTS_FILE) + "\n"));
        assertThat(output, not(containsString(fips.toString())));
        assertThat(output.lines().anyMatch(line -> line.contains(" ")), is(false));
    }

    public void testPrintsOptionsFromSettingArgument() throws Exception {
        shipFipsPayload();
        String output = execute("-E", FipsOptions.FIPS_MODE_SETTING + "=" + FipsOptions.FIPS_MODE_AUTO);
        assertThat(output.lines().count(), equalTo(6L));
    }

    public void testPrintsOptionsFromDockerEnvironment() throws Exception {
        shipFipsPayload();
        envVars.put("ES_SETTING_XPACK_SECURITY_FIPS__MODE_ENABLED", FipsOptions.FIPS_MODE_AUTO);
        assertOkWithOutput(emptyString(), emptyString());
        buildType = Build.Type.DOCKER;
        assertThat(execute().lines().count(), equalTo(6L));
    }

    /** The caller's CLI_JAVA_OPTS follow the printed options on the command line, so one that contradicts auto is refused here. */
    public void testRefusesContradictingCliJavaOpts() throws Exception {
        shipFipsPayload();
        enableInYml();
        envVars.put("CLI_JAVA_OPTS", "-Xmx64m  -Dorg.bouncycastle.fips.approved_only=false");
        int status = executeMain();
        assertThat(status, equalTo(ExitCodes.CONFIG));
        assertThat(terminal.getOutput(), emptyString());
        assertThat(terminal.getErrorOutput(), containsString("CLI_JAVA_OPTS sets -Dorg.bouncycastle.fips.approved_only=false"));
    }

    public void testFailsWhenTheProviderIsNotShipped() throws Exception {
        enableInYml();
        int status = executeMain();
        assertThat(status, equalTo(ExitCodes.CONFIG));
        assertThat(terminal.getOutput(), emptyString());
        assertThat(terminal.getErrorOutput(), containsString("does not contain the FIPS provider"));
    }
}
