/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.cli;

import org.elasticsearch.cli.ExitCodes;
import org.elasticsearch.cli.UserException;
import org.elasticsearch.cli.terminal.Terminal;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.core.ssl.CertParsingUtils;
import org.elasticsearch.xpack.security.cli.HttpCertificateCommand.FileType;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.Provider;
import java.security.Security;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * The keystore format that the security CLI tools write, and expect when the user provides a keystore as input.
 * <p>
 * The format follows from the JCA providers that the JVM is configured with. The tools never register a provider themselves.
 */
final class CliKeyStoreFormat {

    static final CliKeyStoreFormat PKCS12 = new CliKeyStoreFormat("PKCS12", "PKCS#12", ".p12", null, null, true);

    static final String BC_FIPS_PROVIDER_NAME = "BCFIPS";

    /**
     * Why a BCFKS runtime refuses a PKCS#12 or JKS keystore as input. A JVM restricted to FIPS 140 approved algorithms cannot read
     * PKCS#12, so the conversion has to happen in a JVM that is not. By default, keytool preserves the source key password,
     * but both cert and http use the destination keystore password to read the private key.
     */
    private static final String NOT_FIPS_APPROVED_KEYSTORE =
        "PKCS#12 and JKS are not FIPS 140 approved, so certutil rejects them when BCFIPS is registered. "
            + "Provide the CA as PEM files or convert it to BCFKS with keytool -importkeystore and the Bouncy Castle FIPS provider "
            + "in a JVM that allows non-FIPS algorithms. Use the same password for -destkeypass and -deststorepass.";

    private final String type;
    private final String description;
    private final String extension;
    @Nullable
    private final String settingsType;
    @Nullable
    private final Provider provider;
    private final boolean rebuildsChainOnLoad;

    private CliKeyStoreFormat(
        String type,
        String description,
        String extension,
        @Nullable String settingsType,
        @Nullable Provider provider,
        boolean rebuildsChainOnLoad
    ) {
        this.type = type;
        this.description = description;
        this.extension = extension;
        this.settingsType = settingsType;
        this.provider = provider;
        this.rebuildsChainOnLoad = rebuildsChainOnLoad;
    }

    /**
     * The BCFKS format, as implemented by the given provider. The provider does not need to be registered with the JVM.
     */
    static CliKeyStoreFormat bcfks(Provider provider) {
        return new CliKeyStoreFormat("BCFKS", "BCFKS", ".bcfks", "BCFKS", Objects.requireNonNull(provider), false);
    }

    /**
     * The format to use on this JVM: BCFKS if the Bouncy Castle FIPS provider is registered, because PKCS#12 keystores are not FIPS
     * 140 approved, and PKCS#12 otherwise.
     */
    static CliKeyStoreFormat forRuntime() {
        return forProviders(Security::getProvider);
    }

    /**
     * @param providers Returns the registered provider with the given name, or {@code null} if there is none.
     */
    static CliKeyStoreFormat forProviders(Function<String, Provider> providers) {
        final Provider bcFips = providers.apply(BC_FIPS_PROVIDER_NAME);
        return bcFips == null ? PKCS12 : bcfks(bcFips);
    }

    /**
     * The JCA keystore type, e.g. {@code PKCS12}.
     */
    String type() {
        return type;
    }

    /**
     * The name of this format to show to users, e.g. {@code PKCS#12}.
     */
    String description() {
        return description;
    }

    /**
     * The file name extension for keystores of this format, including the leading dot, e.g. {@code .p12}.
     */
    String extension() {
        return extension;
    }

    /**
     * The value for {@code *.keystore.type} and {@code *.truststore.type} settings that point to a keystore of this format, or
     * {@code null} if Elasticsearch infers the type from the {@link #extension()} and the setting can be omitted.
     */
    @Nullable
    String settingsType() {
        return settingsType;
    }

    /**
     * Explains why {@code password} cannot protect a keystore of this format, or returns {@code null} if it can.
     */
    @Nullable
    String passwordError(char[] password) {
        return switch (type) {
            case "PKCS12" -> CertificateTool.isAscii(password) ? null : description + " passwords must be plain ASCII";
            // BC-FIPS enforces a 112 bit minimum for PBKDF2 in approved-only mode, but BCFKS concatenates a fixed purpose string to the
            // password before PBKDF2, so the minimum never rejects a BCFKS password and a short one only logs a warning
            case "BCFKS" -> null;
            default -> throw new IllegalStateException("unexpected keystore type [" + type + "]");
        };
    }

    /**
     * What users should know about where keystores of this format can be used, or {@code null} if they can be used widely.
     */
    @Nullable
    String compatibilityNote() {
        return switch (type) {
            case "PKCS12" -> null;
            case "BCFKS" -> "BCFKS keystores can only be read by Java applications that use the Bouncy Castle FIPS provider.";
            default -> throw new IllegalStateException("unexpected keystore type [" + type + "]");
        };
    }

    /**
     * The certificate chain to store with a private key whose certificate was issued by {@code caCertificate}.
     * <p>
     * PKCS#12 does not store a chain for a key. The JDK rebuilds it on load by following issuer names through the other certificates
     * in the file, so for PKCS#12 only the key's own certificate is written, which keeps the contents of the files unchanged from what
     * these tools have always produced. BCFKS returns the chain exactly as written, so the CA has to be part of it. Node
     * enrollment finds the CA through the chains of the key entries, because trusted certificate entries have no chain.
     *
     * @param caCertificate The issuing CA certificate, or {@code null} if the certificate is self-signed or its CA is not stored.
     */
    Certificate[] keyEntryChain(Certificate certificate, @Nullable Certificate caCertificate) {
        return rebuildsChainOnLoad || caCertificate == null
            ? new Certificate[] { certificate }
            : new Certificate[] { certificate, caCertificate };
    }

    /**
     * The existing keystores that these tools accept as input, for messages to users, e.g. {@code PKCS#12 (.p12), JKS (.jks)}.
     */
    String acceptedInputs() {
        return switch (type) {
            case "PKCS12" -> "PKCS#12 (.p12), JKS (.jks)";
            case "BCFKS" -> "BCFKS (.bcfks)";
            default -> throw new IllegalStateException("unexpected keystore type [" + type + "]");
        };
    }

    /**
     * Whether a keystore of the given kind is accepted as input, e.g. as an existing CA. Kinds that are not keystores are accepted
     * here, because they are not this class's concern.
     */
    boolean accepts(FileType fileType) {
        return rejectionReason(fileType) == null;
    }

    /**
     * Checks the keystore supplied to {@code cert --ca} before prompting for its password, by its extension alone. The contents are
     * not inspected: reading ahead would consume bytes from pipes such as /dev/stdin, and BCFKS cannot be told apart from PKCS#12 by
     * its leading bytes. A file without a recognised extension is loaded as this format.
     */
    void requireAccepted(Path path, Terminal terminal) throws UserException {
        requireAccepted(path, HttpCertificateCommand.fileTypeFromExtension(path), terminal);
    }

    /**
     * Refuses a keystore that this format does not take as input, e.g. an existing CA, before any password is asked for.
     * <p>
     * A BCFKS runtime refuses PKCS#12 and JKS as a matter of policy, not because the JVM could not read them: with the Bouncy Castle
     * FIPS provider registered the tools only work with the container that the provider offers, because PKCS#12 and JKS are not
     * FIPS 140 approved. A PKCS#12 runtime refuses BCFKS because it has no provider that can read it.
     *
     * @param path     the keystore file
     * @param fileType the kind of file inferred from the extension or contents
     * @throws UserException if the keystore is not accepted
     */
    void requireAccepted(Path path, FileType fileType, Terminal terminal) throws UserException {
        final String reason = rejectionReason(fileType);
        if (reason != null) {
            terminal.println(Terminal.Verbosity.SILENT, "The file at " + path + " is a " + fileType + " keystore. " + reason);
            terminal.println("Please try again with a CA in " + acceptedInputs() + " or PEM format");
            throw new UserException(ExitCodes.DATA_ERROR, path + ": Unsupported keystore type (" + fileType + ")");
        }
    }

    @Nullable
    private String rejectionReason(FileType fileType) {
        return switch (type) {
            case "PKCS12" -> switch (fileType) {
                case PKCS12, JKS, PEM_CERT, PEM_KEY, PEM_CERT_CHAIN, UNRECOGNIZED -> null;
                case BCFKS -> "BCFKS keystores can only be read when the Bouncy Castle FIPS provider is registered, and it is not "
                    + "registered in this JVM.";
            };
            case "BCFKS" -> switch (fileType) {
                case BCFKS, PEM_CERT, PEM_KEY, PEM_CERT_CHAIN, UNRECOGNIZED -> null;
                case PKCS12 -> NOT_FIPS_APPROVED_KEYSTORE + " If the file is a BCFKS keystore, give it the .bcfks extension.";
                case JKS -> NOT_FIPS_APPROVED_KEYSTORE;
            };
            default -> throw new IllegalStateException("unexpected keystore type [" + type + "]");
        };
    }

    /**
     * Creates a new, empty, in-memory keystore of this format.
     */
    KeyStore newKeyStore() throws KeyStoreException, IOException, NoSuchAlgorithmException, CertificateException {
        final KeyStore keyStore = getInstance();
        keyStore.load(null);
        return keyStore;
    }

    /**
     * Reads all certificate-key pairs from a keystore file of this format.
     *
     * @param keyPassword Returns the password for the key entry with the given alias.
     */
    Map<Certificate, Key> readKeyPairs(Path path, char[] password, Function<String, char[]> keyPassword) throws GeneralSecurityException,
        IOException {
        final KeyStore keyStore = getInstance();
        try (InputStream in = Files.newInputStream(path)) {
            keyStore.load(in, password);
        }
        return CertParsingUtils.readKeyPairsFromKeystore(keyStore, keyPassword);
    }

    private KeyStore getInstance() throws KeyStoreException {
        return provider == null ? KeyStore.getInstance(type) : KeyStore.getInstance(type, provider);
    }
}
