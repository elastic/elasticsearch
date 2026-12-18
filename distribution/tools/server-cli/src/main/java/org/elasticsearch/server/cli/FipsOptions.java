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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * The JVM options that run a JVM on the Bouncy Castle FIPS provider shipped in {@code lib/fips}.
 *
 * <p> The node setting {@code xpack.security.fips_mode.enabled} takes three values. {@code false} is a stock node. {@code true} keeps
 * its original meaning: the node is in FIPS mode on a JVM the operator configured themselves, the documented manual setup with
 * the provider jars copied into {@code lib} and the JVM options carried in {@code jvm.options} and {@code CLI_JAVA_OPTS}. Such a
 * node gets nothing from here, so that an upgrade does not put two copies of the provider on the module path and the operator's
 * own options keep applying. {@code auto} is the one value that activates the shipped provider: {@link ServerCli} adds
 * {@code lib/fips} to the server module path and these properties to the server JVM options, and {@link FipsOptionsCommand} prints
 * the same properties for {@code bin/elasticsearch-cli} to pass to a command line tool and for {@code bin/elasticsearch} to pass
 * to the server CLI itself, so that secure settings and security auto-configuration run on the provider too.
 *
 * <p> The provider ships dormant in {@code lib/fips}, a directory that is neither on the server module path nor matched by the
 * class path wildcard of the command line tools, so a node that does not say {@code auto} never loads it.
 *
 * <p> {@code auto} owns the provider configuration. An operator value in {@code jvm.options}, {@code ES_JAVA_OPTS} or
 * {@code CLI_JAVA_OPTS} for any of the eight keys contradicts it and is refused, since the JVM keeps the last value of a repeated
 * {@code -D} and a leftover from a manual setup would otherwise silently take the node out of approved-only mode. An operator who
 * needs any of them customised sets {@code true} and manages the provider themselves.
 */
final class FipsOptions {

    /** The key and the activating value of {@code XPackSettings.FIPS_MODE_ENABLED}, duplicated because server-cli cannot see x-pack. */
    static final String FIPS_MODE_SETTING = "xpack.security.fips_mode.enabled";

    /** The setting value that activates the shipped provider; {@code true} is a manual setup and gets nothing from here. */
    static final String FIPS_MODE_AUTO = "auto";

    /** The {@code java.security} replacement in {@code lib/fips}, loaded with {@code ==} so that the JDK's providers are dropped. */
    static final String JAVA_SECURITY_FILE = "fips_java.security";

    /** The bundled JDK's CA bundle converted to BCFKS, the only store type an approved-only provider can open. */
    static final String CACERTS_FILE = "cacerts.bcfks";

    /** Protects nothing secret, the store holds public certificates, but the provider wants at least 14 characters. */
    static final String CACERTS_PASSWORD = "passwordcacert";

    /**
     * The TLS 1.3 key exchange groups, most preferred first: the two NIST-curve hybrid ML-KEM groups, served by the BCPQC add-on
     * that {@code fips_java.security} registers, then the groups BCJSSE itself allows in FIPS mode, so that a peer without
     * post-quantum support still connects. BCJSSE reads this as a system property and the list replaces its default, which in
     * FIPS mode contains no hybrid group; X25519MLKEM768 is not allowed there.
     */
    static final String NAMED_GROUPS = "SecP256r1MLKEM768,SecP384r1MLKEM1024,secp256r1,secp384r1,secp521r1,ffdhe2048,ffdhe3072,ffdhe4096";

    /**
     * The key shares a BCJSSE client sends in its ClientHello. Separate from the group list: without this BCJSSE shares secp256r1
     * only (its rule is x25519, else secp256r1, else the first group) and every handshake with a hybrid-capable server takes a
     * HelloRetryRequest to reach the hybrid group. With both shares a hybrid server and a classical server each finish in one
     * round trip, for about 1.2 KB more per ClientHello.
     */
    static final String EARLY_KEY_SHARES = "SecP256r1MLKEM768,secp256r1";

    /** The option prefixes {@code auto} owns, one per emitted property; the {@code java.security.properties} one matches both spellings. */
    static final List<String> OWNED_OPTIONS = List.of(
        "-Djava.security.properties=",
        "-Dorg.bouncycastle.fips.approved_only=",
        "-Djavax.net.ssl.keyStoreType=",
        "-Djavax.net.ssl.trustStoreType=",
        "-Djavax.net.ssl.trustStore=",
        "-Djavax.net.ssl.trustStorePassword=",
        "-Djdk.tls.namedGroups=",
        "-Dorg.bouncycastle.jsse.client.earlyKeyShares="
    );

    private FipsOptions() {}

    /**
     * @return true when the setting asks for the shipped provider. The server validates the setting's value; here the raw string
     *         is compared, because {@code true} and {@code auto} both read as enabled to the server and only this code tells them apart.
     */
    static boolean isAutoFipsMode(Settings settings) {
        return FIPS_MODE_AUTO.equals(settings.get(FIPS_MODE_SETTING));
    }

    static Path fipsLib(Path esHome) {
        return esHome.resolve("lib").resolve("fips");
    }

    /**
     * @return the Bouncy Castle FIPS provider jar the operator installed in {@code lib}, the documented manual setup, if there is one.
     *         Only consulted to report a conflict: the setting, not the file system, decides which provider a JVM runs on.
     */
    static Optional<Path> operatorProvider(Path esHome) throws IOException {
        Path lib = esHome.resolve("lib");
        if (Files.isDirectory(lib) == false) {
            return Optional.empty();
        }
        try (Stream<Path> jars = Files.list(lib)) {
            return jars.filter(p -> {
                String name = p.getFileName().toString();
                return name.startsWith("bc-fips-") && name.endsWith(".jar");
            }).findFirst();
        }
    }

    /**
     * The system properties that put a JVM on the shipped provider, in approved-only mode, with the JDK's own providers replaced,
     * the BCFKS CA bundle as the default trust store and the hybrid post-quantum key exchange groups offered for TLS 1.3.
     *
     * @return the properties, or an empty list when the setting is not {@code auto}
     * @throws UserException when the setting is {@code auto} but the operator also installed their own provider in {@code lib}, or
     *                       this distribution does not ship the provider
     */
    static List<String> systemProperties(Settings settings, Path esHome) throws UserException, IOException {
        return systemProperties(settings, esHome, fipsLib(esHome), List.of(), "");
    }

    /**
     * @param printedLib      the {@code lib/fips} path to name in the properties. Absolute for the server, whose working directory
     *                        is its logs directory. Relative for the command line tools and the server CLI, whose working directory
     *                        is ES_HOME: the server launcher splits {@code CLI_JAVA_OPTS} on whitespace, so the options must never
     *                        contain a space, and an ES_HOME may. The checks still use {@code esHome}, so a wrong working directory
     *                        fails closed here.
     * @param operatorOptions the JVM options the operator set for the same JVM, which go on the command line after these
     * @param operatorSource  where those options came from, for the message
     * @throws UserException as {@link #systemProperties(Settings, Path)}, and when an operator option contradicts {@code auto}
     */
    static List<String> systemProperties(
        Settings settings,
        Path esHome,
        Path printedLib,
        List<String> operatorOptions,
        String operatorSource
    ) throws UserException, IOException {
        if (isAutoFipsMode(settings) == false) {
            return List.of();
        }
        Optional<Path> operatorJar = operatorProvider(esHome);
        if (operatorJar.isPresent()) {
            throw new UserException(
                ExitCodes.CONFIG,
                FIPS_MODE_SETTING
                    + " is "
                    + FIPS_MODE_AUTO
                    + " but "
                    + operatorJar.get()
                    + " is an operator-installed FIPS provider; remove it to use the shipped provider, or set the setting to true"
                    + " to manage the provider yourself"
            );
        }
        Path lib = fipsLib(esHome);
        if (Files.isRegularFile(lib.resolve(JAVA_SECURITY_FILE)) == false) {
            throw new UserException(
                ExitCodes.CONFIG,
                FIPS_MODE_SETTING
                    + " is "
                    + FIPS_MODE_AUTO
                    + " but "
                    + lib
                    + " does not contain the FIPS provider; FIPS 140 mode is available in the Linux distributions"
            );
        }
        checkOperatorOptions(operatorOptions, operatorSource);
        return List.of(
            "-Djava.security.properties==" + printedLib.resolve(JAVA_SECURITY_FILE),
            "-Dorg.bouncycastle.fips.approved_only=true",
            "-Djavax.net.ssl.keyStoreType=BCFKS",
            "-Djavax.net.ssl.trustStoreType=BCFKS",
            "-Djavax.net.ssl.trustStore=" + printedLib.resolve(CACERTS_FILE),
            "-Djavax.net.ssl.trustStorePassword=" + CACERTS_PASSWORD,
            "-Djdk.tls.namedGroups=" + NAMED_GROUPS,
            "-Dorg.bouncycastle.jsse.client.earlyKeyShares=" + EARLY_KEY_SHARES
        );
    }

    /**
     * Refuses operator JVM options that contradict {@code auto}. A leftover {@code -Dorg.bouncycastle.fips.approved_only=false}
     * or {@code -Djava.security.properties=} from a manual setup would win over the shipped values, since the JVM keeps the last
     * {@code -D}, and take the node out of FIPS mode without any message; and an operator {@code java.security.properties} in
     * either spelling replaces the shipped file, because the JVM honours one value and the master file is then the JDK's own.
     *
     * @throws UserException for any of the eight keys, naming the option and the remedy
     */
    static void checkOperatorOptions(List<String> operatorOptions, String operatorSource) throws UserException {
        for (String option : operatorOptions) {
            for (String owned : OWNED_OPTIONS) {
                if (option.startsWith(owned)) {
                    throw new UserException(
                        ExitCodes.CONFIG,
                        FIPS_MODE_SETTING
                            + " is "
                            + FIPS_MODE_AUTO
                            + " but "
                            + operatorSource
                            + " sets "
                            + option
                            + ", which the shipped FIPS configuration owns; remove the option, or set the setting to true to manage"
                            + " the provider yourself"
                    );
                }
            }
        }
    }
}
