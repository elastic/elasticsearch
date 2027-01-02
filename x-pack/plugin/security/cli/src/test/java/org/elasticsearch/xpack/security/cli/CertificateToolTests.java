/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.cli;

import joptsimple.NonOptionArgumentSpec;
import joptsimple.OptionSet;
import joptsimple.OptionSpec;

import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;

import org.apache.lucene.tests.mockfile.FilterFileSystemProvider;
import org.bouncycastle.asn1.ASN1ObjectIdentifier;
import org.bouncycastle.asn1.ASN1Sequence;
import org.bouncycastle.asn1.ASN1String;
import org.bouncycastle.asn1.ASN1TaggedObject;
import org.bouncycastle.asn1.DEROctetString;
import org.bouncycastle.asn1.pkcs.Attribute;
import org.bouncycastle.asn1.pkcs.PKCSObjectIdentifiers;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.Extensions;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.X509CertificateHolder;
import org.bouncycastle.openssl.PEMEncryptedKeyPair;
import org.bouncycastle.openssl.PEMKeyPair;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.bc.BcPEMDecryptorProvider;
import org.bouncycastle.pkcs.PKCS10CertificationRequest;
import org.elasticsearch.cli.ExitCodes;
import org.elasticsearch.cli.MockTerminal;
import org.elasticsearch.cli.ProcessInfo;
import org.elasticsearch.cli.UserException;
import org.elasticsearch.cli.terminal.Terminal;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.ssl.KeyStoreUtil;
import org.elasticsearch.common.ssl.PemUtils;
import org.elasticsearch.common.util.ArrayUtils;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.SecuritySettingsSourceField;
import org.elasticsearch.xpack.core.ssl.CertParsingUtils;
import org.elasticsearch.xpack.security.cli.CertificateTool.CAInfo;
import org.elasticsearch.xpack.security.cli.CertificateTool.CertificateAuthorityCommand;
import org.elasticsearch.xpack.security.cli.CertificateTool.CertificateCommand;
import org.elasticsearch.xpack.security.cli.CertificateTool.CertificateInformation;
import org.elasticsearch.xpack.security.cli.CertificateTool.GenerateCertificateCommand;
import org.elasticsearch.xpack.security.cli.CertificateTool.Name;
import org.elasticsearch.xpack.security.cli.bc.CertGenUtils;
import org.junit.After;
import org.junit.BeforeClass;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.Key;
import java.security.KeyPair;
import java.security.KeyStore;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAKey;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.security.auth.x500.X500Principal;

import static org.elasticsearch.common.ssl.KeyStoreUtil.createKeyManager;
import static org.elasticsearch.common.ssl.KeyStoreUtil.createTrustManager;
import static org.elasticsearch.test.FileMatchers.pathExists;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.arrayWithSize;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for the tool used to simplify SSL certificate generation
 */
public class CertificateToolTests extends ESTestCase {

    private FileSystem jimfs;
    private static final String CN_OID = "2.5.4.3";

    private Path initTempDir() throws Exception {
        Configuration conf = Configuration.unix().toBuilder().setAttributeViews("posix").build();
        jimfs = Jimfs.newFileSystem(conf);
        Path tempDir = jimfs.getPath("temp");
        IOUtils.rm(tempDir);
        Files.createDirectories(tempDir);
        return tempDir;
    }

    @BeforeClass
    public static void checkFipsJvm() {
        assumeFalse("Can't run in a FIPS JVM, depends on Non FIPS BouncyCastle", inFipsJvm());
    }

    @After
    public void closeJimfs() throws Exception {
        IOUtils.close(jimfs);
    }

    public void testOutputDirectory() throws Exception {
        Path outputDir = createTempDir();
        Path outputFile = outputDir.resolve("certs.zip");
        MockTerminal terminal = MockTerminal.create();

        // test with a user provided file
        Path resolvedOutputFile = CertificateCommand.resolveOutputPath(terminal, outputFile.toString(), "something");
        assertEquals(outputFile, resolvedOutputFile);
        assertTrue(terminal.getOutput().isEmpty());

        // test without a user provided file, with user input (prompted)
        Path userPromptedOutputFile = outputDir.resolve("csr");
        assertFalse(Files.exists(userPromptedOutputFile));
        terminal.addTextInput(userPromptedOutputFile.toString());
        resolvedOutputFile = CertificateCommand.resolveOutputPath(terminal, (String) null, "default.zip");
        assertEquals(userPromptedOutputFile, resolvedOutputFile);
        assertTrue(terminal.getOutput().isEmpty());

        // test with empty user input
        String defaultFilename = randomAlphaOfLengthBetween(1, 10);
        Path expectedDefaultPath = resolvePath(defaultFilename);
        terminal.addTextInput("");
        resolvedOutputFile = CertificateCommand.resolveOutputPath(terminal, (String) null, defaultFilename);
        assertEquals(expectedDefaultPath, resolvedOutputFile);
        assertTrue(terminal.getOutput().isEmpty());
    }

    public void testPromptingForInstanceInformation() throws Exception {
        final int numberOfInstances = scaledRandomIntBetween(1, 12);
        Map<String, Map<String, String>> instanceInput = Maps.newMapWithExpectedSize(numberOfInstances);
        for (int i = 0; i < numberOfInstances; i++) {
            final String name;
            while (true) {
                String randomName = getValidRandomInstanceName();
                if (instanceInput.containsKey(randomName) == false) {
                    name = randomName;
                    break;
                }
            }
            Map<String, String> instanceInfo = new HashMap<>();
            instanceInput.put(name, instanceInfo);
            instanceInfo.put("ip", randomFrom("127.0.0.1", "::1", "192.168.1.1,::1", ""));
            instanceInfo.put("dns", randomFrom("localhost", "localhost.localdomain", "localhost,myhost", ""));
            logger.info("instance [{}] name [{}] [{}]", i, name, instanceInfo);
        }

        int count = 0;
        MockTerminal terminal = MockTerminal.create();
        for (Entry<String, Map<String, String>> entry : instanceInput.entrySet()) {
            terminal.addTextInput(entry.getKey());
            terminal.addTextInput("");
            terminal.addTextInput(entry.getValue().get("ip"));
            terminal.addTextInput(entry.getValue().get("dns"));
            count++;
            if (count == numberOfInstances) {
                terminal.addTextInput("n");
            } else {
                terminal.addTextInput("y");
            }
        }

        Collection<CertificateInformation> certInfos = CertificateCommand.readMultipleCertificateInformation(terminal);
        logger.info("certificate tool output:\n{}", terminal.getOutput());
        assertEquals(numberOfInstances, certInfos.size());
        for (CertificateInformation certInfo : certInfos) {
            String name = certInfo.name.originalName;
            Map<String, String> instanceInfo = instanceInput.get(name);
            assertNotNull("did not find map for " + name, instanceInfo);
            List<String> expectedIps = Arrays.asList(Strings.commaDelimitedListToStringArray(instanceInfo.get("ip")));
            List<String> expectedDns = Arrays.asList(Strings.commaDelimitedListToStringArray(instanceInfo.get("dns")));
            assertEquals(expectedIps, certInfo.ipAddresses);
            assertEquals(expectedDns, certInfo.dnsNames);
            instanceInput.remove(name);
        }
        assertEquals(0, instanceInput.size());
        final String output = terminal.getOutput();
        assertTrue("Output: " + output, output.isEmpty());
    }

    public void testParsingFile() throws Exception {
        Path tempDir = initTempDir();
        Path instanceFile = writeInstancesTo(tempDir.resolve("instances.yml"));
        Collection<CertificateInformation> certInfos = CertificateTool.parseFile(instanceFile);
        assertEquals(4, certInfos.size());

        Map<String, CertificateInformation> certInfosMap = certInfos.stream()
            .collect(Collectors.toMap((c) -> c.name.originalName, Function.identity()));
        CertificateInformation certInfo = certInfosMap.get("node1");
        assertEquals(Collections.singletonList("127.0.0.1"), certInfo.ipAddresses);
        assertEquals(Collections.singletonList("localhost"), certInfo.dnsNames);
        assertEquals(Collections.emptyList(), certInfo.commonNames);
        assertEquals("node1", certInfo.name.filename);

        certInfo = certInfosMap.get("node2");
        assertEquals(Collections.singletonList("::1"), certInfo.ipAddresses);
        assertEquals(Collections.emptyList(), certInfo.dnsNames);
        assertEquals(Collections.singletonList("node2.elasticsearch"), certInfo.commonNames);
        assertEquals("node2", certInfo.name.filename);

        certInfo = certInfosMap.get("node3");
        assertEquals(Collections.emptyList(), certInfo.ipAddresses);
        assertEquals(Collections.emptyList(), certInfo.dnsNames);
        assertEquals(Collections.emptyList(), certInfo.commonNames);
        assertEquals("node3", certInfo.name.filename);

        certInfo = certInfosMap.get("CN=different value");
        assertEquals(Collections.emptyList(), certInfo.ipAddresses);
        assertEquals(Collections.singletonList("node4.mydomain.com"), certInfo.dnsNames);
        assertEquals(Collections.emptyList(), certInfo.commonNames);
        assertEquals("different file", certInfo.name.filename);
    }

    public void testParsingFileWithInvalidDetails() throws Exception {
        Path tempDir = initTempDir();
        Path instanceFile = writeInvalidInstanceInformation(tempDir.resolve("instances-invalid.yml"));
        final MockTerminal terminal = MockTerminal.create();
        final UserException exception = expectThrows(
            UserException.class,
            () -> CertificateTool.parseAndValidateFile(terminal, instanceFile)
        );
        assertThat(exception.getMessage(), containsString("invalid configuration"));
        assertThat(exception.getMessage(), containsString(instanceFile.toString()));
        assertThat(terminal.getErrorOutput(), containsString("THIS=not a,valid DN"));
        assertThat(terminal.getErrorOutput(), containsString("could not be converted to a valid DN"));
    }

    public void testGeneratingCsrFromInstancesFile() throws Exception {
        Path tempDir = initTempDir();
        Path outputFile = tempDir.resolve("out.zip");
        MockTerminal terminal = MockTerminal.create();
        final List<String> args = new ArrayList<>();

        Path instanceFile = writeInstancesTo(tempDir.resolve("instances.yml"));
        Collection<CertificateInformation> certInfos = CertificateTool.parseFile(instanceFile);
        assertEquals(4, certInfos.size());

        assertFalse(Files.exists(outputFile));
        int keySize = randomFrom(1024, 2048);

        final boolean encrypt = randomBoolean();
        final String password = encrypt ? randomAlphaOfLengthBetween(8, 12) : null;
        if (encrypt) {
            args.add("--pass");
            if (randomBoolean()) {
                args.add(password);
            } else {
                for (var ignore : certInfos) {
                    terminal.addSecretInput(password);
                }
            }
        }

        final CertificateTool.SigningRequestCommand command = new CertificateTool.SigningRequestCommand();
        final OptionSet options = command.getParser().parse(Strings.toStringArray(args));
        command.generateAndWriteCsrs(terminal, options, outputFile, keySize, certInfos);
        assertTrue(Files.exists(outputFile));

        Set<PosixFilePermission> perms = Files.getPosixFilePermissions(outputFile);
        assertTrue(perms.toString(), perms.contains(PosixFilePermission.OWNER_READ));
        assertTrue(perms.toString(), perms.contains(PosixFilePermission.OWNER_WRITE));
        assertEquals(perms.toString(), 2, perms.size());

        final Path zipRoot = getRootPathOfZip(outputFile);

        assertFalse(Files.exists(zipRoot.resolve("ca")));
        for (CertificateInformation certInfo : certInfos) {
            String filename = certInfo.name.filename;
            assertTrue(Files.exists(zipRoot.resolve(filename)));
            final Path csr = zipRoot.resolve(filename + "/" + filename + ".csr");
            assertTrue(Files.exists(csr));
            PKCS10CertificationRequest request = readCertificateRequest(csr);
            assertEquals(certInfo.name.x500Principal.getName(), request.getSubject().toString());
            Attribute[] extensionsReq = request.getAttributes(PKCSObjectIdentifiers.pkcs_9_at_extensionRequest);
            if (certInfo.ipAddresses.size() > 0 || certInfo.dnsNames.size() > 0) {
                assertEquals(1, extensionsReq.length);
                Extensions extensions = Extensions.getInstance(extensionsReq[0].getAttributeValues()[0]);
                GeneralNames subjAltNames = GeneralNames.fromExtensions(extensions, Extension.subjectAlternativeName);
                assertSubjAltNames(subjAltNames, certInfo);
            } else {
                assertEquals(0, extensionsReq.length);
            }

            final Path keyPath = zipRoot.resolve(filename + "/" + filename + ".key");
            assertTrue(Files.exists(keyPath));
            PEMKeyPair key = readPrivateKey(keyPath, password);
            assertNotNull(key);
        }
    }

    public void testGeneratingCsrFromCommandLineParameters() throws Exception {
        Path tempDir = initTempDir();
        Path outputFile = tempDir.resolve("out.zip");
        MockTerminal terminal = MockTerminal.create();
        final List<String> args = new ArrayList<>();

        final int keySize = randomFrom(1024, 2048);
        args.add("--keysize");
        args.add(String.valueOf(keySize));

        final String name = randomAlphaOfLengthBetween(4, 16);
        args.add("--name");
        args.add(name);

        final List<String> dns = randomList(0, 4, () -> randomAlphaOfLengthBetween(4, 8) + "." + randomAlphaOfLengthBetween(2, 5));
        dns.stream().map(s -> "--dns=" + s).forEach(args::add);
        final List<String> ip = randomList(
            0,
            2,
            () -> Stream.generate(() -> randomIntBetween(10, 250)).limit(4).map(String::valueOf).collect(Collectors.joining("."))
        );
        ip.stream().map(s -> "--ip=" + s).forEach(args::add);

        final boolean encrypt = randomBoolean();
        final String password = encrypt ? randomAlphaOfLengthBetween(8, 12) : null;
        if (encrypt) {
            args.add("--pass");
            if (randomBoolean()) {
                args.add(password);
            } else {
                terminal.addSecretInput(password);
            }
        }

        final CertificateTool.SigningRequestCommand command = new CertificateTool.SigningRequestCommand();
        final OptionSet options = command.getParser().parse(Strings.toStringArray(args));
        command.generateAndWriteCsrs(terminal, options, outputFile);
        assertTrue(Files.exists(outputFile));

        Set<PosixFilePermission> perms = Files.getPosixFilePermissions(outputFile);
        assertTrue(perms.toString(), perms.contains(PosixFilePermission.OWNER_READ));
        assertTrue(perms.toString(), perms.contains(PosixFilePermission.OWNER_WRITE));
        assertEquals(perms.toString(), 2, perms.size());

        final Path zipRoot = getRootPathOfZip(outputFile);

        assertFalse(Files.exists(zipRoot.resolve("ca")));
        assertTrue(Files.exists(zipRoot.resolve(name)));
        final Path csr = zipRoot.resolve(name + "/" + name + ".csr");
        assertTrue(Files.exists(csr));

        PKCS10CertificationRequest request = readCertificateRequest(csr);
        assertEquals("CN=" + name, request.getSubject().toString());

        Attribute[] extensionsReq = request.getAttributes(PKCSObjectIdentifiers.pkcs_9_at_extensionRequest);
        if (dns.size() > 0 || ip.size() > 0) {
            assertEquals(1, extensionsReq.length);
            Extensions extensions = Extensions.getInstance(extensionsReq[0].getAttributeValues()[0]);
            GeneralNames subjAltNames = GeneralNames.fromExtensions(extensions, Extension.subjectAlternativeName);
            assertSubjAltNames(subjAltNames, ip, dns);
        } else {
            assertEquals(0, extensionsReq.length);
        }

        final Path keyPath = zipRoot.resolve(name + "/" + name + ".key");
        assertTrue(Files.exists(keyPath));
        PEMKeyPair key = readPrivateKey(keyPath, password);
        assertNotNull(key);
    }

    public void testGeneratingSignedPemCertificates() throws Exception {
        Path tempDir = initTempDir();
        Path outputFile = tempDir.resolve("out.zip");
        Path instanceFile = writeInstancesTo(tempDir.resolve("instances.yml"));
        Collection<CertificateInformation> certInfos = CertificateTool.parseFile(instanceFile);
        assertEquals(4, certInfos.size());

        int keySize = randomFrom(1024, 2048);
        int days = randomIntBetween(1, 1024);

        KeyPair keyPair = CertGenUtils.generateKeyPair(keySize);
        List<String> caKeyUsage = randomBoolean() ? null : CertificateTool.DEFAULT_CA_KEY_USAGE;
        X509Certificate caCert = CertGenUtils.generateCACertificate(
            new X500Principal("CN=test ca"),
            keyPair,
            days,
            CertGenUtils.buildKeyUsage(caKeyUsage)
        );

        final boolean selfSigned = randomBoolean();
        final String keyPassword = randomBoolean() ? SecuritySettingsSourceField.TEST_PASSWORD : null;

        assertFalse(Files.exists(outputFile));
        CAInfo caInfo = selfSigned
            ? null
            : new CAInfo(caCert, keyPair.getPrivate(), false, keyPassword == null ? null : keyPassword.toCharArray());
        final GenerateCertificateCommand command = new GenerateCertificateCommand();
        List<String> args = CollectionUtils.arrayAsArrayList("-keysize", String.valueOf(keySize), "-days", String.valueOf(days), "-pem");
        if (keyPassword != null) {
            args.add("-pass");
            args.add(keyPassword);
        }
        final OptionSet options = command.getParser().parse(Strings.toStringArray(args));

        command.generateAndWriteSignedCertificates(outputFile, true, options, certInfos, caInfo, null);
        assertTrue(Files.exists(outputFile));

        Set<PosixFilePermission> perms = Files.getPosixFilePermissions(outputFile);
        assertTrue(perms.toString(), perms.contains(PosixFilePermission.OWNER_READ));
        assertTrue(perms.toString(), perms.contains(PosixFilePermission.OWNER_WRITE));
        assertEquals(perms.toString(), 2, perms.size());

        final Path zipRoot = getRootPathOfZip(outputFile);

        assertFalse(Files.exists(zipRoot.resolve("ca")));

        for (CertificateInformation certInfo : certInfos) {
            String filename = certInfo.name.filename;
            assertTrue(Files.exists(zipRoot.resolve(filename)));
            final Path cert = zipRoot.resolve(filename + "/" + filename + ".crt");
            assertTrue(Files.exists(cert));
            Path keyFile = zipRoot.resolve(filename + "/" + filename + ".key");
            assertTrue(Files.exists(keyFile));
            if (keyPassword != null) {
                assertTrue(Files.readString(keyFile).contains("DEK-Info: AES-128-CBC"));
            } else {
                assertFalse(Files.readString(keyFile).contains("DEK-Info:"));
            }
            final Path p12 = zipRoot.resolve(filename + "/" + filename + ".p12");
            try (InputStream input = Files.newInputStream(cert)) {
                X509Certificate certificate = readX509Certificate(input);
                assertEquals(certInfo.name.x500Principal.toString(), certificate.getSubjectX500Principal().getName());
                if (selfSigned) {
                    assertEquals(certificate.getSubjectX500Principal(), certificate.getIssuerX500Principal());
                    assertEquals(-1, certificate.getBasicConstraints());
                }
                final int sanCount = certInfo.ipAddresses.size() + certInfo.dnsNames.size() + certInfo.commonNames.size();
                if (sanCount == 0) {
                    assertNull(certificate.getSubjectAlternativeNames());
                } else {
                    X509CertificateHolder x509CertHolder = new X509CertificateHolder(certificate.getEncoded());
                    GeneralNames subjAltNames = GeneralNames.fromExtensions(
                        x509CertHolder.getExtensions(),
                        Extension.subjectAlternativeName
                    );
                    assertSubjAltNames(subjAltNames, certInfo);
                }
                assertThat(p12, not(pathExists()));
            }
        }
    }

    @SuppressWarnings("unchecked")
    public void testErrorMessageOnInvalidKeepCaOption() {
        final CertificateTool certificateTool = new CertificateTool();
        final OptionSet optionSet = mock(OptionSet.class);
        final ProcessInfo processInfo = new ProcessInfo(Map.of(), Map.of(), createTempDir());
        when(optionSet.valuesOf(any(OptionSpec.class))).thenAnswer(invocation -> {
            if (invocation.getArguments()[0] instanceof NonOptionArgumentSpec) {
                return List.of("cert", "--keep-ca-key");
            } else {
                return List.of();
            }
        });
        final UserException e = expectThrows(
            UserException.class,
            () -> certificateTool.execute(MockTerminal.create(), optionSet, processInfo)
        );
        assertThat(e.getMessage(), containsString("Generating certificates without providing a CA is no longer supported"));
    }

    public void testHandleLongPasswords() throws Exception {
        final Path tempDir = initTempDir();

        final MockTerminal terminal = MockTerminal.create();
        Environment env = TestEnvironment.newEnvironment(Settings.builder().put("path.home", tempDir).build());

        final Path caFile = tempDir.resolve("ca.p12");
        final Path pemZipFile = tempDir.resolve("cert.zip").toAbsolutePath();

        final String longPassword = randomAlphaOfLengthBetween(51, 256);

        boolean expectPrompt = randomBoolean();
        final CertificateAuthorityCommand caCommand = new PathAwareCertificateAuthorityCommand(caFile);
        final OptionSet gen1Options = caCommand.getParser()
            .parse("-ca-dn", "CN=Test-Ca", (expectPrompt ? "-pass" : "-pass=" + longPassword), "-out", caFile.toString());
        final ProcessInfo processInfo = new ProcessInfo(Map.of(), Map.of(), createTempDir());

        if (expectPrompt) {
            terminal.addSecretInput(longPassword);
            terminal.addTextInput("y"); // Yes, really use it
        }
        caCommand.execute(terminal, gen1Options, env, processInfo);
        assertThat(terminal.getOutput(), containsString("50 characters"));
        assertThat(terminal.getOutput(), containsString("OpenSSL"));
        assertThat(terminal.getOutput(), containsString("1.1.0"));

        terminal.reset();
        final GenerateCertificateCommand genCommand = new PathAwareGenerateCertificateCommand(caFile, pemZipFile);
        final OptionSet gen2Options = genCommand.getParser()
            .parse(
                "-ca",
                "<ca>",
                "-ca-pass",
                longPassword,
                (expectPrompt ? "-pass" : "-pass=" + longPassword),
                "-out",
                "<node2>",
                "-name",
                "cert",
                "-pem"
            );

        if (expectPrompt) {
            terminal.addSecretInput(longPassword);
            terminal.addTextInput("n"); // No, don't really use it
            terminal.addSecretInput(longPassword);
            terminal.addTextInput("y"); // This time, yes we will use it
        }
        genCommand.execute(terminal, gen2Options, env, processInfo);
        assertThat(terminal.getOutput(), containsString("50 characters"));
        assertThat(terminal.getOutput(), containsString("OpenSSL"));
        assertThat(terminal.getOutput(), containsString("1.1.0"));

        assertThat(pemZipFile, pathExists());

        final KeyStore caKeyStore = KeyStoreUtil.readKeyStore(caFile, "PKCS12", longPassword.toCharArray());
        Certificate caCert = caKeyStore.getCertificate("ca");
        assertThat(caCert, notNullValue());

        final Path zipRoot = getRootPathOfZip(pemZipFile);

        final Path keyPath = zipRoot.resolve("cert/cert.key");
        final PrivateKey key = PemUtils.readPrivateKey(keyPath, () -> longPassword.toCharArray());
        assertThat(key, notNullValue());

        final Path certPath = zipRoot.resolve("cert/cert.crt");
        final List<Certificate> certificates = PemUtils.readCertificates(List.of(certPath));
        assertThat(certificates, hasSize(1));
        assertThat(
            ((X509Certificate) certificates.get(0)).getIssuerX500Principal(),
            equalTo(((X509Certificate) caCert).getSubjectX500Principal())
        );
    }

    public void testGetCAInfo() throws Exception {
        Environment env = TestEnvironment.newEnvironment(Settings.builder().put("path.home", createTempDir()).build());
        Path testNodeCertPath = getDataPath("/org/elasticsearch/xpack/security/cli/testnode.crt");
        Path testNodeKeyPath = getDataPath("/org/elasticsearch/xpack/security/cli/testnode.pem");
        final boolean passwordPrompt = randomBoolean();
        MockTerminal terminal = MockTerminal.create();
        if (passwordPrompt) {
            terminal.addSecretInput("testnode");
        }

        final int keySize = randomFrom(1024, 2048);
        final int days = randomIntBetween(1, 1024);
        String caPassword = passwordPrompt ? null : "testnode";

        List<String> args = CollectionUtils.arrayAsArrayList(
            "-keysize",
            String.valueOf(keySize),
            "-days",
            String.valueOf(days),
            "-pem",
            "-ca-cert",
            testNodeCertPath.toString(),
            "-ca-key",
            testNodeKeyPath.toString()
        );

        args.add("-ca-pass");
        if (caPassword != null) {
            args.add(caPassword);
        }

        final GenerateCertificateCommand command = new GenerateCertificateCommand();

        OptionSet options = command.getParser().parse(Strings.toStringArray(args));
        CAInfo caInfo = command.getCAInfo(terminal, options, env);

        assertTrue(terminal.getOutput().isEmpty());
        CertificateTool.CertificateAndKey caCK = caInfo.certAndKey;
        assertEquals(caCK.cert.getSubjectX500Principal().getName(), "CN=Elasticsearch Test Node,OU=elasticsearch,O=org");
        assertThat(caCK.key.getAlgorithm(), containsString("RSA"));
        assertEquals(2048, ((RSAKey) caCK.key).getModulus().bitLength());
        assertFalse(caInfo.generated);
        long daysBetween = getDurationInDays(caCK.cert);
        assertEquals(1460L, daysBetween);

        // test generation
        args = CollectionUtils.arrayAsArrayList(
            "-keysize",
            String.valueOf(keySize),
            "-days",
            String.valueOf(days),
            "-pem",
            "-ca-dn",
            "CN=foo bar"
        );

        final boolean passwordProtected = randomBoolean();
        if (passwordProtected) {
            args.add("-ca-pass");
            if (passwordPrompt) {
                terminal.addSecretInput("testnode");
            } else {
                args.add(caPassword);
            }
        }

        final OptionSet options2 = command.getParser().parse(Strings.toStringArray(args));
        final UserException e = expectThrows(UserException.class, () -> command.getCAInfo(terminal, options2, env));
        assertThat(e.getMessage(), containsString("Must specify either --ca or --ca-cert/--ca-key or --self-signed"));

        // test self-signed
        args = CollectionUtils.arrayAsArrayList("-self-signed");
        options = command.getParser().parse(Strings.toStringArray(args));
        assertNull(command.getCAInfo(terminal, options, env));
    }

    public void testNameValues() throws Exception {
        // good name
        Name name = Name.fromUserProvidedName("my instance", "my instance");
        assertEquals("my instance", name.originalName);
        assertNull(name.error);
        assertEquals("CN=my instance", name.x500Principal.getName());
        assertEquals("my instance", name.filename);

        // null
        name = Name.fromUserProvidedName(null, "");
        assertEquals("", name.originalName);
        assertThat(name.error, containsString("null"));
        assertNull(name.x500Principal);
        assertNull(name.filename);

        // too long
        String userProvidedName = randomAlphaOfLength(CertificateTool.MAX_FILENAME_LENGTH + 1);
        name = Name.fromUserProvidedName(userProvidedName, userProvidedName);
        assertEquals(userProvidedName, name.originalName);
        assertThat(name.error, containsString("valid filename"));

        // too short
        name = Name.fromUserProvidedName("", "");
        assertEquals("", name.originalName);
        assertThat(name.error, containsString("valid filename"));
        assertEquals("CN=", String.valueOf(name.x500Principal));
        assertNull(name.filename);

        // invalid characters only
        userProvidedName = "<>|<>*|?\"\\";
        name = Name.fromUserProvidedName(userProvidedName, userProvidedName);
        assertEquals(userProvidedName, name.originalName);
        assertThat(name.error, containsString("valid DN"));
        assertNull(name.x500Principal);
        assertNull(name.filename);

        // invalid for file but DN ok
        userProvidedName = "*";
        name = Name.fromUserProvidedName(userProvidedName, userProvidedName);
        assertEquals(userProvidedName, name.originalName);
        assertThat(name.error, containsString("valid filename"));
        assertEquals("CN=" + userProvidedName, name.x500Principal.getName());
        assertNull(name.filename);

        // invalid with valid chars for filename
        userProvidedName = "*.mydomain.com";
        name = Name.fromUserProvidedName(userProvidedName, userProvidedName);
        assertEquals(userProvidedName, name.originalName);
        assertThat(name.error, containsString("valid filename"));
        assertEquals("CN=" + userProvidedName, name.x500Principal.getName());

        // valid but could create hidden file/dir so it is not allowed
        userProvidedName = ".mydomain.com";
        name = Name.fromUserProvidedName(userProvidedName, userProvidedName);
        assertEquals(userProvidedName, name.originalName);
        assertThat(name.error, containsString("valid filename"));
        assertEquals("CN=" + userProvidedName, name.x500Principal.getName());
    }

    /**
     * A multi-stage test that:
     * - Create a new CA
     * - Uses that CA to create 2 node certificates
     * - Creates a 3rd node certificate as a self-signed cert
     * - Checks that the first 2 node certificates trust one another
     * - Checks that the 3rd node certificate is _not_ trusted
     * - Checks that all 3 certificates have the right values based on the command line options provided during generation
     */
    public void testCreateCaAndMultipleInstances() throws Exception {
        final Path tempDir = initTempDir();

        final MockTerminal terminal = MockTerminal.create();
        Environment env = TestEnvironment.newEnvironment(Settings.builder().put("path.home", tempDir).build());

        final Path caFile = tempDir.resolve("ca.p12");
        final Path node1File = tempDir.resolve("node1.p12").toAbsolutePath();
        final Path node2File = tempDir.resolve("node2.p12").toAbsolutePath();
        final Path node3File = tempDir.resolve("node3.p12").toAbsolutePath();

        final int node1KeySize = randomIntBetween(2, 6) * 512;
        final int node2KeySize = randomIntBetween(2, 6) * 512;
        final int node3KeySize = randomIntBetween(1, 4) * 512;

        final int days = randomIntBetween(7, 1500);

        final String node1Password = randomFrom("", randomAlphaOfLengthBetween(4, 16));
        final String node2Password = randomFrom("", randomAlphaOfLengthBetween(4, 16));
        final String node3Password = randomFrom("", randomAlphaOfLengthBetween(4, 16));

        final String node1Ip = "200.181." + randomIntBetween(1, 250) + "." + randomIntBetween(1, 250);
        final String node2Ip = "200.182." + randomIntBetween(1, 250) + "." + randomIntBetween(1, 250);
        final String node3Ip = "200.183." + randomIntBetween(1, 250) + "." + randomIntBetween(1, 250);

        final String caPassword = generateCA(caFile, terminal, env, false);

        final GenerateCertificateCommand gen1Command = new PathAwareGenerateCertificateCommand(caFile, node1File);
        final OptionSet gen1Options = gen1Command.getParser()
            .parse(
                "-ca",
                "<ca>",
                "-ca-pass",
                caPassword,
                "-pass",
                node1Password,
                "-out",
                "<node1>",
                "-keysize",
                String.valueOf(node1KeySize),
                "-days",
                String.valueOf(days),
                "-dns",
                "node01.cluster1.es.internal.corp.net",
                "-ip",
                node1Ip,
                "-name",
                "node01"
            );
        final ProcessInfo processInfo = new ProcessInfo(Map.of(), Map.of(), createTempDir());
        gen1Command.execute(terminal, gen1Options, env, processInfo);

        assertThat(node1File, pathExists());

        final GenerateCertificateCommand gen2Command = new PathAwareGenerateCertificateCommand(caFile, node2File);
        final OptionSet gen2Options = gen2Command.getParser()
            .parse(
                "-ca",
                "<ca>",
                "-ca-pass",
                caPassword,
                "-pass",
                node2Password,
                "-out",
                "<node2>",
                "-keysize",
                String.valueOf(node2KeySize),
                "-days",
                String.valueOf(days),
                "-dns",
                "node02.cluster1.es.internal.corp.net",
                "-ip",
                node2Ip,
                "-name",
                "node02"
            );
        gen2Command.execute(terminal, gen2Options, env, processInfo);

        assertThat(node2File, pathExists());

        // Node 3 uses an auto generated CA or a self-signed cert, and therefore should not be trusted by the other nodes.
        final List<String> gen3Args = CollectionUtils.arrayAsArrayList(
            "-pass",
            node3Password,
            "-out",
            "<node3>",
            "-keysize",
            String.valueOf(node3KeySize),
            "-days",
            String.valueOf(days),
            "-dns",
            "node03.cluster2.es.internal.corp.net",
            "-ip",
            node3Ip
        );
        gen3Args.add("-self-signed");
        final GenerateCertificateCommand gen3Command = new PathAwareGenerateCertificateCommand(Map.of(), node3File);
        final OptionSet gen3Options = gen3Command.getParser().parse(Strings.toStringArray(gen3Args));
        gen3Command.execute(terminal, gen3Options, env, processInfo);

        assertThat(node3File, pathExists());

        final KeyStore node1KeyStore = KeyStoreUtil.readKeyStore(node1File, "PKCS12", node1Password.toCharArray());
        final KeyStore node2KeyStore = KeyStoreUtil.readKeyStore(node2File, "PKCS12", node2Password.toCharArray());
        final KeyStore node3KeyStore = KeyStoreUtil.readKeyStore(node3File, "PKCS12", node3Password.toCharArray());

        checkTrust(node1KeyStore, node1Password.toCharArray(), node1KeyStore, true);
        checkTrust(node1KeyStore, node1Password.toCharArray(), node2KeyStore, true);
        checkTrust(node2KeyStore, node2Password.toCharArray(), node2KeyStore, true);
        checkTrust(node2KeyStore, node2Password.toCharArray(), node1KeyStore, true);
        checkTrust(node1KeyStore, node1Password.toCharArray(), node3KeyStore, false);
        checkTrust(node3KeyStore, node3Password.toCharArray(), node2KeyStore, false);
        checkTrust(node3KeyStore, node3Password.toCharArray(), node3KeyStore, true);

        final Certificate node1Cert = node1KeyStore.getCertificate("node01");
        assertThat(node1Cert, instanceOf(X509Certificate.class));
        assertSubjAltNames(node1Cert, node1Ip, "node01.cluster1.es.internal.corp.net");
        assertThat(getDurationInDays((X509Certificate) node1Cert), equalTo(days));
        final Key node1Key = node1KeyStore.getKey("node01", node1Password.toCharArray());
        assertThat(getKeySize(node1Key), equalTo(node1KeySize));

        final Certificate node2Cert = node2KeyStore.getCertificate("node02");
        assertThat(node2Cert, instanceOf(X509Certificate.class));
        assertSubjAltNames(node2Cert, node2Ip, "node02.cluster1.es.internal.corp.net");
        assertThat(getDurationInDays((X509Certificate) node2Cert), equalTo(days));
        final Key node2Key = node2KeyStore.getKey("node02", node2Password.toCharArray());
        assertThat(getKeySize(node2Key), equalTo(node2KeySize));

        final Certificate node3Cert = node3KeyStore.getCertificate(CertificateTool.DEFAULT_CERT_NAME);
        assertThat(node3Cert, instanceOf(X509Certificate.class));
        assertSubjAltNames(node3Cert, node3Ip, "node03.cluster2.es.internal.corp.net");
        assertThat(getDurationInDays((X509Certificate) node3Cert), equalTo(days));
        final Key node3Key = node3KeyStore.getKey(CertificateTool.DEFAULT_CERT_NAME, node3Password.toCharArray());
        assertThat(getKeySize(node3Key), equalTo(node3KeySize));
        final Certificate[] certificateChain = node3KeyStore.getCertificateChain(CertificateTool.DEFAULT_CERT_NAME);
        final X509Certificate node3x509Certificate = (X509Certificate) certificateChain[0];
        assertEquals(1, certificateChain.length);
        assertEquals(node3x509Certificate.getSubjectX500Principal(), node3x509Certificate.getIssuerX500Principal());
    }

    /**
     * A multi-stage test that:
     * - Creates a ZIP of a PKCS12 cert, with an auto-generated CA
     * - Uses the generate CA to create a PEM certificate
     * - Checks that the PKCS12 certificate and the PEM certificate trust one another
     */
    public void testTrustBetweenPEMandPKCS12() throws Exception {
        final Path tempDir = initTempDir();

        final MockTerminal terminal = MockTerminal.create();
        Environment env = TestEnvironment.newEnvironment(Settings.builder().put("path.home", tempDir).build());

        final Path caFile = tempDir.resolve("ca.p12");
        final String caPassword = generateCA(caFile, terminal, env, false);

        final Path node1Pkcs12 = tempDir.resolve("node1.p12");
        final Path pemZip = tempDir.resolve("pem.zip");

        final int keySize = randomIntBetween(4, 8) * 512;
        final int days = randomIntBetween(500, 1500);

        final String node1Password = randomAlphaOfLengthBetween(4, 16);

        final GenerateCertificateCommand gen1Command = new PathAwareGenerateCertificateCommand(caFile, node1Pkcs12);
        final OptionSet gen1Options = gen1Command.getParser()
            .parse(
                "-ca",
                "<ca>",
                "-ca-pass",
                caPassword,
                "-out",
                "<zip>",
                "-keysize",
                String.valueOf(keySize),
                "-days",
                String.valueOf(days),
                "-dns",
                "node01.cluster1.es.internal.corp.net",
                "-name",
                "node01"
            );
        final ProcessInfo processInfo = new ProcessInfo(Map.of(), Map.of(), createTempDir());

        terminal.addSecretInput(node1Password);
        gen1Command.execute(terminal, gen1Options, env, processInfo);

        assertThat(node1Pkcs12, pathExists());

        final GenerateCertificateCommand gen2Command = new PathAwareGenerateCertificateCommand(caFile, pemZip);
        final OptionSet gen2Options = gen2Command.getParser()
            .parse(
                "-ca",
                "<ca>",
                "-out",
                "<zip>",
                "-keysize",
                String.valueOf(keySize),
                "-days",
                String.valueOf(days),
                "-dns",
                "node02.cluster1.es.internal.corp.net",
                "-name",
                "node02",
                "-pem"
            );

        terminal.addSecretInput(caPassword);
        gen2Command.execute(terminal, gen2Options, env, processInfo);

        assertThat(pemZip, pathExists());

        final Path zip2Root = getRootPathOfZip(pemZip);

        final Path ca2 = zip2Root.resolve("ca/ca.p12");
        assertThat(ca2, not(pathExists()));

        final Path node2Cert = zip2Root.resolve("node02/node02.crt");
        assertThat(node2Cert, pathExists());
        final Path node2Key = zip2Root.resolve("node02/node02.key");
        assertThat(node2Key, pathExists());

        final KeyStore node1KeyStore = KeyStoreUtil.readKeyStore(node1Pkcs12, "PKCS12", node1Password.toCharArray());
        final KeyStore node1TrustStore = node1KeyStore;

        final KeyStore node2KeyStore = CertParsingUtils.getKeyStoreFromPEM(node2Cert, node2Key, new char[0]);
        final KeyStore node2TrustStore = KeyStoreUtil.readKeyStore(caFile, "PKCS12", caPassword.toCharArray());

        checkTrust(node1KeyStore, node1Password.toCharArray(), node2TrustStore, true);
        checkTrust(node2KeyStore, new char[0], node1TrustStore, true);
    }

    /**
     * Creates a CA as a BCFKS keystore, then signs a certificate with that CA, reading it back through {@code --ca}, and writes the
     * certificate to another BCFKS keystore.
     */
    public void testCreateCaAndCertificateWithBcfks() throws Exception {
        final Path tempDir = initTempDir();
        final MockTerminal terminal = MockTerminal.create();
        final Environment env = TestEnvironment.newEnvironment(Settings.builder().put("path.home", tempDir).build());
        final ProcessInfo processInfo = new ProcessInfo(Map.of(), Map.of(), createTempDir());
        final CliKeyStoreFormat format = CliKeyStoreFormatTests.bcfks();

        final Path caFile = tempDir.resolve("ca.bcfks");
        final String caPassword = randomBcfksPassword();
        final CertificateAuthorityCommand caCommand = new PathAwareCertificateAuthorityCommand(caFile, format);
        caCommand.execute(
            terminal,
            caCommand.getParser().parse("-ca-dn", "CN=BCFKS CA", "-pass", caPassword, "-out", "<ca>"),
            env,
            processInfo
        );
        assertThat(caFile, pathExists());
        assertThat(terminal.getOutput(), containsString(format.compatibilityNote()));

        final Path nodeFile = tempDir.resolve("node01.bcfks");
        final String nodePassword = randomBcfksPassword();
        final GenerateCertificateCommand genCommand = new PathAwareGenerateCertificateCommand(Map.of("ca", caFile), nodeFile, format);
        final OptionSet genOptions = genCommand.getParser()
            .parse("-ca", "<ca>", "-ca-pass", caPassword, "-pass", nodePassword, "-out", "<node>", "-name", "node01");
        genCommand.execute(terminal, genOptions, env, processInfo);
        assertThat(nodeFile, pathExists());

        final X509Certificate caCert = (X509Certificate) readKeyStore(format, caFile, caPassword).getCertificate("ca");
        final KeyStore nodeKeyStore = readKeyStore(format, nodeFile, nodePassword);
        final X509Certificate nodeCert = (X509Certificate) nodeKeyStore.getCertificate("node01");
        assertThat(nodeCert.getIssuerX500Principal(), equalTo(caCert.getSubjectX500Principal()));
        nodeCert.verify(caCert.getPublicKey());
        assertThat(nodeKeyStore.getCertificate("ca"), equalTo(caCert));
        assertThat(nodeKeyStore.getCertificateChain("node01"), arrayContaining(nodeCert, caCert));
    }

    public void testPkcs12CaWithoutExtensionIsOpenedOnlyOnce() throws Exception {
        final Path tempDir = createTempDir();
        final Path caFile = Files.copy(getDataPath("ca.p12"), tempDir.resolve("stdin"));
        final CAInfo ca = readCaOpenedOnlyOnce(caFile, CliKeyStoreFormat.PKCS12);
        assertThat(ca.certAndKey.cert, equalTo(CertParsingUtils.readX509Certificate(getDataPath("ca.crt"))));
    }

    /**
     * BCFKS cannot be told apart from PKCS#12 by its leading bytes, so a BCFKS CA without the .bcfks extension is loaded as the
     * runtime's format rather than refused.
     */
    public void testBcfksCaWithoutExtensionIsOpenedOnlyOnce() throws Exception {
        final CliKeyStoreFormat format = CliKeyStoreFormatTests.bcfks();
        final Path tempDir = createTempDir();
        final Path bcfksFile = tempDir.resolve("ca.bcfks");
        final CertificateAuthorityCommand caCommand = new PathAwareCertificateAuthorityCommand(bcfksFile, format);
        caCommand.execute(
            MockTerminal.create(),
            caCommand.getParser().parse("-ca-dn", "CN=Test CA", "-pass", "ca-password", "-out", "<ca>"),
            TestEnvironment.newEnvironment(Settings.builder().put("path.home", tempDir).build()),
            new ProcessInfo(Map.of(), Map.of(), createTempDir())
        );
        final Path caFile = Files.copy(bcfksFile, tempDir.resolve("stdin"));
        final CAInfo ca = readCaOpenedOnlyOnce(caFile, format);
        assertThat(ca.certAndKey.cert.getSubjectX500Principal().getName(), equalTo("CN=Test CA"));
    }

    /**
     * Reads {@code caFile} with {@code cert --ca}, failing if it is opened more than once. A CA supplied via a pipe such as
     * /dev/stdin cannot be reopened to recover bytes consumed by format detection.
     */
    private CAInfo readCaOpenedOnlyOnce(Path caFile, CliKeyStoreFormat format) throws Exception {
        // Enforce a single open without depending on platform-specific pipe support.
        final var provider = new FilterFileSystemProvider("single-open://", caFile.getFileSystem()) {
            private boolean opened;

            @Override
            public InputStream newInputStream(Path path, OpenOption... options) throws IOException {
                assertFalse("CA input was opened twice", opened);
                opened = true;
                return super.newInputStream(path, options);
            }
        };
        final Path tempDir = caFile.getParent();
        final GenerateCertificateCommand command = new PathAwareGenerateCertificateCommand(
            Map.of("ca", provider.wrapPath(caFile)),
            tempDir.resolve("node" + format.extension()),
            format
        );
        final OptionSet options = command.getParser().parse("--ca", "<ca>", "--ca-pass", "ca-password");
        final Environment env = TestEnvironment.newEnvironment(Settings.builder().put("path.home", tempDir).build());
        return command.getCAInfo(MockTerminal.create(), options, env);
    }

    /**
     * With the BCFIPS provider registered only BCFKS is taken as an existing CA, as a matter of policy: PKCS#12 is not FIPS 140
     * approved, even though the JVM running this test can read it.
     */
    public void testBcfksFormatRefusesPkcs12CaBeforePrompting() throws Exception {
        final MockTerminal terminal = assertCaRefusedBeforePrompting(
            CliKeyStoreFormat.PKCS12,
            "ca.p12",
            CliKeyStoreFormatTests.bcfks(),
            "not FIPS 140 approved"
        );
        assertThat(terminal.getOutput(), containsString("same password for -destkeypass and -deststorepass"));
    }

    /**
     * Without the BCFIPS provider there is nothing that can read BCFKS.
     */
    public void testPkcs12FormatRefusesBcfksCaBeforePrompting() throws Exception {
        assertCaRefusedBeforePrompting(
            CliKeyStoreFormatTests.bcfks(),
            "ca.bcfks",
            CliKeyStoreFormat.PKCS12,
            "can only be read when the Bouncy Castle FIPS provider is registered"
        );
    }

    private MockTerminal assertCaRefusedBeforePrompting(
        CliKeyStoreFormat caFormat,
        String caName,
        CliKeyStoreFormat format,
        String expectedReason
    ) throws Exception {
        final Path tempDir = initTempDir();
        final Environment env = TestEnvironment.newEnvironment(Settings.builder().put("path.home", tempDir).build());
        final ProcessInfo processInfo = new ProcessInfo(Map.of(), Map.of(), createTempDir());

        final Path caFile = tempDir.resolve(caName);
        final CertificateAuthorityCommand caCommand = new PathAwareCertificateAuthorityCommand(caFile, caFormat);
        caCommand.execute(
            MockTerminal.create(),
            caCommand.getParser().parse("-ca-dn", "CN=Test CA", "-pass", "ca-password", "-out", "<ca>"),
            env,
            processInfo
        );

        // no secret input is queued, so asking for the CA password would fail with an IllegalStateException instead
        final MockTerminal terminal = MockTerminal.create();
        final Path nodeFile = tempDir.resolve("node" + format.extension());
        final GenerateCertificateCommand genCommand = new PathAwareGenerateCertificateCommand(Map.of("ca", caFile), nodeFile, format);
        final OptionSet genOptions = genCommand.getParser().parse("-ca", "<ca>", "-out", "<node>", "-name", "node01");
        final UserException e = expectThrows(UserException.class, () -> genCommand.execute(terminal, genOptions, env, processInfo));
        assertThat(e.exitCode, is(ExitCodes.DATA_ERROR));
        assertThat(e.getMessage(), containsString("Unsupported keystore type"));
        assertThat(terminal.getOutput(), containsString(expectedReason));
        assertThat(nodeFile, not(pathExists()));
        return terminal;
    }

    /**
     * Unlike PKCS#12, BCFKS accepts blank and non-ASCII passwords.
     */
    private static String randomBcfksPassword() {
        return randomFrom("", "pässwörd", randomAlphaOfLengthBetween(1, 40));
    }

    private static KeyStore readKeyStore(CliKeyStoreFormat format, Path path, String password) throws Exception {
        final KeyStore keyStore = format.newKeyStore();
        try (InputStream in = Files.newInputStream(path)) {
            keyStore.load(in, password.toCharArray());
        }
        return keyStore;
    }

    public void testZipOutputFromCommandLineOptions() throws Exception {
        final Path tempDir = initTempDir();

        final MockTerminal terminal = MockTerminal.create();
        Environment env = TestEnvironment.newEnvironment(Settings.builder().put("path.home", tempDir).build());

        final Path zip = tempDir.resolve("pem.zip");

        final AtomicBoolean isZip = new AtomicBoolean(false);
        final GenerateCertificateCommand genCommand = new PathAwareGenerateCertificateCommand(Map.of(), zip) {
            @Override
            void generateAndWriteSignedCertificates(
                Path output,
                boolean writeZipFile,
                OptionSet options,
                Collection<CertificateInformation> certs,
                CAInfo caInfo,
                Terminal terminal
            ) throws Exception {
                isZip.set(writeZipFile);
                // do nothing, all we care about is the "zip" flag
            }

            @Override
            Collection<CertificateInformation> getCertificateInformationList(Terminal terminal, OptionSet options) throws Exception {
                // Regardless of the commandline options, just work with a single cert
                return Collections.singleton(
                    new CertificateInformation("node", "node", Collections.emptyList(), Collections.emptyList(), Collections.emptyList())
                );
            }
        };

        final String optionThatTriggersZip = randomFrom("-pem", "-multiple", "-in=input.yml");
        final OptionSet genOptions = genCommand.getParser().parse("--self-signed", "-out", "<zip>", optionThatTriggersZip);
        final ProcessInfo processInfo = new ProcessInfo(Map.of(), Map.of(), createTempDir());
        genCommand.execute(terminal, genOptions, env, processInfo);

        assertThat("For command line option " + optionThatTriggersZip, isZip.get(), equalTo(true));
    }

    public void testErrorIfSigningCertificateAndKeyDontMatch() throws Exception {
        final Path tempDir = initTempDir();

        final var terminal = MockTerminal.create();
        final var env = TestEnvironment.newEnvironment(Settings.builder().put("path.home", tempDir).build());
        final var processInfo = new ProcessInfo(Map.of(), Map.of(), createTempDir());

        final Path ca1zip = tempDir.resolve("ca1.zip");
        final String ca1Password = generateCA(ca1zip, terminal, env, true);
        terminal.reset();
        final Path ca2zip = tempDir.resolve("ca2.zip");
        final String ca2Password = generateCA(ca2zip, terminal, env, true);

        var ca1Root = getRootPathOfZip(ca1zip);
        var ca1Cert = ca1Root.resolve("ca/ca.crt");
        var ca1Key = ca1Root.resolve("ca/ca.key");

        var ca2Root = getRootPathOfZip(ca2zip);
        var ca2Key = ca2Root.resolve("ca/ca.key");

        var p12Out = tempDir.resolve("certs.p12");
        var p12Password = randomAlphaOfLength(8);

        final var gen1Command = new PathAwareGenerateCertificateCommand(Map.of("ca-cert", ca1Cert, "ca-key", ca2Key), p12Out);
        final var gen1Options = gen1Command.getParser()
            .parse("--ca-cert", "<ca_crt>", "--ca-key", "<ca_key>", "--ca-pass", ca2Password, "--out", "<p12>", "--pass", p12Password);

        final UserException e = expectThrows(UserException.class, () -> gen1Command.execute(terminal, gen1Options, env, processInfo));
        assertThat(e.exitCode, is(ExitCodes.CONFIG));
        assertThat(e.getMessage(), containsString("Certificate verification failed"));
        assertThat(p12Out, not(pathExists()));

        final var gen2Command = new PathAwareGenerateCertificateCommand(Map.of("ca-cert", ca1Cert, "ca-key", ca1Key), p12Out);
        final var gen2Options = gen2Command.getParser()
            .parse("--ca-cert", "<ca_crt>", "--ca-key", "<ca_key>", "--ca-pass", ca1Password, "--out", "<p12>", "--pass", p12Password);
        gen2Command.execute(terminal, gen2Options, env, processInfo);
        assertThat(p12Out, pathExists());
    }

    private int getKeySize(Key node1Key) {
        assertThat(node1Key, instanceOf(RSAKey.class));
        return ((RSAKey) node1Key).getModulus().bitLength();
    }

    private int getDurationInDays(X509Certificate cert) {
        return (int) ChronoUnit.DAYS.between(cert.getNotBefore().toInstant(), cert.getNotAfter().toInstant());
    }

    /**
     * Checks whether there are keys in {@code keyStore} that are trusted by {@code trustStore}.
     */
    private void checkTrust(KeyStore keyStore, char[] keyPassword, KeyStore trustStore, boolean trust) throws Exception {
        final X509ExtendedKeyManager keyManager = createKeyManager(keyStore, keyPassword, KeyManagerFactory.getDefaultAlgorithm());
        final X509ExtendedTrustManager trustManager = createTrustManager(trustStore, TrustManagerFactory.getDefaultAlgorithm());

        final X509Certificate[] node1CertificateIssuers = trustManager.getAcceptedIssuers();
        final Principal[] trustedPrincipals = new Principal[node1CertificateIssuers.length];
        for (int i = 0; i < node1CertificateIssuers.length; i++) {
            trustedPrincipals[i] = node1CertificateIssuers[i].getIssuerX500Principal();
        }
        final String[] keyAliases = keyManager.getClientAliases("RSA", trustedPrincipals);
        if (trust) {
            assertThat(keyAliases, arrayWithSize(1));
            trustManager.checkClientTrusted(keyManager.getCertificateChain(keyAliases[0]), "RSA");
        } else {
            assertThat(keyAliases, nullValue());
        }
    }

    private PKCS10CertificationRequest readCertificateRequest(Path path) throws Exception {
        try (Reader reader = Files.newBufferedReader(path); PEMParser pemParser = new PEMParser(reader)) {
            Object object = pemParser.readObject();
            assertThat(object, instanceOf(PKCS10CertificationRequest.class));
            return (PKCS10CertificationRequest) object;
        }
    }

    private PEMKeyPair readPrivateKey(Path path, String password) throws Exception {
        try (Reader reader = Files.newBufferedReader(path); PEMParser pemParser = new PEMParser(reader)) {
            Object object = pemParser.readObject();
            if (password == null) {
                assertThat(object, instanceOf(PEMKeyPair.class));
                return (PEMKeyPair) object;
            } else {
                assertThat(object, instanceOf(PEMEncryptedKeyPair.class));
                final PEMEncryptedKeyPair encryptedKeyPair = (PEMEncryptedKeyPair) object;
                assertThat(encryptedKeyPair.getDekAlgName(), is("AES-128-CBC"));
                return encryptedKeyPair.decryptKeyPair(new BcPEMDecryptorProvider(password.toCharArray()));
            }
        }
    }

    private X509Certificate readX509Certificate(InputStream input) throws Exception {
        List<Certificate> list = CertParsingUtils.readCertificates(input);
        assertEquals(1, list.size());
        assertThat(list.get(0), instanceOf(X509Certificate.class));
        return (X509Certificate) list.get(0);
    }

    private void assertSubjAltNames(Certificate certificate, String ip, String dns) throws Exception {
        final X509CertificateHolder holder = new X509CertificateHolder(certificate.getEncoded());
        final GeneralNames names = GeneralNames.fromExtensions(holder.getExtensions(), Extension.subjectAlternativeName);
        assertSubjAltNames(names, Collections.singletonList(ip), Collections.singletonList(dns));
    }

    private void assertSubjAltNames(GeneralNames generalNames, List<String> ip, List<String> dns) throws Exception {
        final CertificateInformation certInfo = new CertificateInformation("n", "n", ip, dns, Collections.emptyList());
        assertSubjAltNames(generalNames, certInfo);
    }

    private void assertSubjAltNames(GeneralNames subjAltNames, CertificateInformation certInfo) throws Exception {
        final int expectedCount = certInfo.ipAddresses.size() + certInfo.dnsNames.size() + certInfo.commonNames.size();
        assertEquals(expectedCount, subjAltNames.getNames().length);
        Collections.sort(certInfo.dnsNames);
        Collections.sort(certInfo.ipAddresses);
        for (GeneralName generalName : subjAltNames.getNames()) {
            if (generalName.getTagNo() == GeneralName.dNSName) {
                String dns = ((ASN1String) generalName.getName()).getString();
                assertTrue(certInfo.dnsNames.stream().anyMatch(dns::equals));
            } else if (generalName.getTagNo() == GeneralName.iPAddress) {
                byte[] ipBytes = DEROctetString.getInstance(generalName.getName()).getOctets();
                String ip = NetworkAddress.format(InetAddress.getByAddress(ipBytes));
                assertTrue(certInfo.ipAddresses.stream().anyMatch(ip::equals));
            } else if (generalName.getTagNo() == GeneralName.otherName) {
                ASN1Sequence seq = ASN1Sequence.getInstance(generalName.getName());
                assertThat(seq.size(), equalTo(2));
                assertThat(seq.getObjectAt(0), instanceOf(ASN1ObjectIdentifier.class));
                assertThat(seq.getObjectAt(0).toString(), equalTo(CN_OID));
                assertThat(seq.getObjectAt(1), instanceOf(ASN1TaggedObject.class));
                ASN1TaggedObject tagged = (ASN1TaggedObject) seq.getObjectAt(1);
                assertThat(tagged.getBaseObject(), instanceOf(ASN1String.class));
                assertThat(tagged.getBaseObject().toString(), is(in(certInfo.commonNames)));
            } else {
                fail("unknown general name with tag " + generalName.getTagNo());
            }
        }
    }

    /**
     * Gets a random name that is valid for certificate generation. There are some cases where the random value could match one of the
     * reserved names like ca, so this method allows us to avoid these issues.
     */
    private String getValidRandomInstanceName() {
        String name;
        boolean valid;
        do {
            name = randomAlphaOfLengthBetween(1, 32);
            valid = Name.fromUserProvidedName(name, name).error == null;
        } while (valid == false);
        return name;
    }

    /**
     * Writes the description of instances to a given {@link Path}
     */
    private Path writeInstancesTo(Path path) throws IOException {
        String instances = """
            instances:
              - name: "node1"
                ip:
                  - "127.0.0.1"
                dns: "localhost"
              - name: "node2"
                filename: "node2"
                ip: "::1"
                cn:
                  - "node2.elasticsearch"
              - name: "node3"
                filename: "node3"
              - name: "CN=different value"
                filename: "different file"
                dns:
                  - "node4.mydomain.com"
            """;
        return Files.writeString(path, instances);
    }

    /**
     * Writes the description of instances to a given {@link Path}
     */
    private Path writeInvalidInstanceInformation(Path path) throws IOException {
        String instances = """
            instances:
              - name: "THIS=not a,valid DN"
                ip: "127.0.0.1"
            """;
        return Files.writeString(path, instances);
    }

    @SuppressForbidden(reason = "resolve paths against CWD for a CLI tool")
    private static Path resolvePath(String path) {
        return PathUtils.get(path).toAbsolutePath();
    }

    private static Path getRootPathOfZip(Path pemZip) throws IOException, URISyntaxException {
        FileSystem zipFS = FileSystems.newFileSystem(new URI("jar:" + pemZip.toUri()), Collections.emptyMap());
        return zipFS.getPath("/");
    }

    private String generateCA(Path caFile, MockTerminal terminal, Environment env, boolean pem) throws Exception {
        final int caKeySize = randomIntBetween(4, 8) * 512;
        final int days = randomIntBetween(7, 1500);
        final String caPassword = randomFrom("", randomAlphaOfLengthBetween(4, 80));
        final String caKeyUsage = randomFrom("", Strings.collectionToCommaDelimitedString(CertificateTool.DEFAULT_CA_KEY_USAGE));

        final CertificateAuthorityCommand caCommand = new PathAwareCertificateAuthorityCommand(caFile);
        String[] args = {
            "-ca-dn",
            "CN=My ElasticSearch Cluster",
            "-pass",
            caPassword,
            "-out",
            caFile.toString(),
            "-keysize",
            String.valueOf(caKeySize),
            "-days",
            String.valueOf(days),
            "-keyusage",
            caKeyUsage };
        if (pem) {
            args = ArrayUtils.append(args, "--pem");
        }
        final OptionSet caOptions = caCommand.getParser().parse(args);
        final ProcessInfo processInfo = new ProcessInfo(Map.of(), Map.of(), createTempDir());
        caCommand.execute(terminal, caOptions, env, processInfo);

        assertThat(terminal.getOutput(), not(containsString("Bouncy Castle FIPS")));

        // Check output for OpenSSL compatibility version
        if (caPassword.length() > 50) {
            assertThat(terminal.getOutput(), containsString("OpenSSL"));
        } else {
            assertThat(terminal.getOutput(), not(containsString("OpenSSL")));
        }

        assertThat(caFile, pathExists());

        return caPassword;
    }

    /**
     * Converting jimfs Paths into strings and back to paths doesn't work with the security manager.
     * This class works around that by sticking with the original path objects
     */
    private class PathAwareCertificateAuthorityCommand extends CertificateAuthorityCommand {
        private final Path caFile;

        private PathAwareCertificateAuthorityCommand(Path caFile) {
            this(caFile, CliKeyStoreFormat.PKCS12);
        }

        private PathAwareCertificateAuthorityCommand(Path caFile, CliKeyStoreFormat keyStoreFormat) {
            super(keyStoreFormat);
            this.caFile = caFile;
        }

        @Override
        Path resolveOutputPath(Terminal terminal, OptionSet options, String defaultFilename) {
            // Needed to work within the security manager
            return caFile;
        }
    }

    /**
     * Converting jimfs Paths into strings and back to paths doesn't work with the security manager.
     * This class works around that by sticking with the original path objects
     */
    private static class PathAwareGenerateCertificateCommand extends GenerateCertificateCommand {
        private final Map<String, Path> inputPaths;
        private final Path outFile;

        PathAwareGenerateCertificateCommand(Path caFile, Path outFile) {
            this(Map.of("ca", caFile), outFile);
        }

        PathAwareGenerateCertificateCommand(Map<String, Path> inputPaths, Path outFile) {
            this(inputPaths, outFile, CliKeyStoreFormat.PKCS12);
        }

        PathAwareGenerateCertificateCommand(Map<String, Path> inputPaths, Path outFile, CliKeyStoreFormat keyStoreFormat) {
            super(keyStoreFormat);
            this.inputPaths = Map.copyOf(inputPaths);
            this.outFile = outFile;
        }

        @Override
        protected Path resolvePath(OptionSet options, OptionSpec<String> spec) {
            return this.inputPaths.entrySet()
                .stream()
                .filter(entry -> spec.options().contains(entry.getKey()))
                .findFirst()
                .map(Entry::getValue)
                .orElseGet(() -> super.resolvePath(options, spec));
        }

        @Override
        Path resolveOutputPath(Terminal terminal, OptionSet options, String defaultFilename) throws IOException {
            return outFile;
        }
    }
}
