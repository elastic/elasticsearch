/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.encryption;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.encryption.ProjectEncryptionKeyMetadata.KeyEntry;
import org.elasticsearch.xpack.encryption.ProjectEncryptionKeyMetadata.PekEncryption.WrappedKey;

import java.io.IOException;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class PasswordPekEncryptionTests extends ESTestCase {

    private static Settings settingsWithPassword(String passwordId, String password) {
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, passwordId);
        secure.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + passwordId, password);
        return Settings.builder().setSecureSettings(secure).build();
    }

    /** Only stateless cluster secrets that carry the active password id make every node's password the same. */
    public void testPasswordsFromClusterSecretsOnlyOnStatelessWhenTheyHoldTheActivePasswordId() throws IOException {
        ClusterState state = ClusterState.builder(new ClusterName("test")).build();
        ClusterState withPassword = EncryptionIntegTestUtils.withClusterSecrets(
            state,
            ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY,
            "v1"
        );
        assertFalse(PasswordPekEncryption.passwordsFromClusterSecrets(state, true));
        assertFalse(
            PasswordPekEncryption.passwordsFromClusterSecrets(
                EncryptionIntegTestUtils.withClusterSecrets(state, "s3.client.default.secret_key", "v1"),
                true
            )
        );
        assertFalse(PasswordPekEncryption.passwordsFromClusterSecrets(withPassword, false));
        assertTrue(PasswordPekEncryption.passwordsFromClusterSecrets(withPassword, true));
    }

    public void testWrapUnwrapRoundTrip() {
        String passwordId = "v1";
        Settings settings = settingsWithPassword(passwordId, "correct-horse-battery-staple");
        PasswordPekEncryption enc = new PasswordPekEncryption(() -> settings);

        byte[] plaintext = new byte[PasswordBasedEncryption.PEK_LENGTH_BYTES];
        random().nextBytes(plaintext);

        WrappedKey wrapped = enc.wrap(plaintext);
        assertEquals(passwordId, wrapped.passwordId());
        byte[] unwrapped = enc.unwrap(wrapped.wrapped(), wrapped.passwordId());

        assertThat(unwrapped, equalTo(plaintext));
    }

    public void testWrappedBytesAreDifferentEachCall() {
        String passwordId = "v1";
        Settings settings = settingsWithPassword(passwordId, "correct-horse-battery-staple");
        PasswordPekEncryption enc = new PasswordPekEncryption(() -> settings);

        byte[] plaintext = new byte[PasswordBasedEncryption.PEK_LENGTH_BYTES];
        random().nextBytes(plaintext);

        WrappedKey wrapped1 = enc.wrap(plaintext);
        WrappedKey wrapped2 = enc.wrap(plaintext);

        assertFalse("each wrap must produce a fresh salt", Arrays.equals(wrapped1.wrapped(), wrapped2.wrapped()));
    }

    public void testWrapThrowsWhenPasswordMissing() {
        // Active id is set but no matching password material → wrap must throw loudly.
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, "v1");
        Settings settings = Settings.builder().setSecureSettings(secure).build();
        PasswordPekEncryption enc = new PasswordPekEncryption(() -> settings);
        byte[] plaintext = new byte[PasswordBasedEncryption.PEK_LENGTH_BYTES];

        ElasticsearchException ex = expectThrows(ElasticsearchException.class, () -> enc.wrap(plaintext));
        assertTrue(ex.getMessage().contains("cannot wrap PEK for disk"));
        assertTrue(ex.getMessage().contains(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v1"));
    }

    public void testWrapThrowsWhenActivePasswordIdMissing() {
        PasswordPekEncryption enc = new PasswordPekEncryption(() -> Settings.EMPTY);
        byte[] plaintext = new byte[PasswordBasedEncryption.PEK_LENGTH_BYTES];

        ElasticsearchException ex = expectThrows(ElasticsearchException.class, () -> enc.wrap(plaintext));
        assertTrue(ex.getMessage().contains("cannot wrap PEK for disk"));
        assertTrue(ex.getMessage().contains(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY));
    }

    public void testUnwrapThrowsWhenPasswordMissing() {
        String passwordId = "v1";
        Settings settings = settingsWithPassword(passwordId, "correct-horse-battery-staple");
        PasswordPekEncryption enc = new PasswordPekEncryption(() -> settings);

        byte[] plaintext = new byte[PasswordBasedEncryption.PEK_LENGTH_BYTES];
        random().nextBytes(plaintext);
        WrappedKey wrapped = enc.wrap(plaintext);

        PasswordPekEncryption encNoPassword = new PasswordPekEncryption(() -> Settings.EMPTY);
        ElasticsearchException ex = expectThrows(
            ElasticsearchException.class,
            () -> encNoPassword.unwrap(wrapped.wrapped(), wrapped.passwordId())
        );
        assertTrue(ex.getMessage().contains("cannot unwrap PEK from disk"));
        assertTrue(ex.getMessage().contains(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + passwordId));
    }

    public void testObservesSettingsReloadViaSupplier() {
        String passwordId = "v1";
        AtomicReference<Settings> settingsRef = new AtomicReference<>(settingsWithPassword(passwordId, "old-password-fips-ok-v1"));
        PasswordPekEncryption enc = new PasswordPekEncryption(settingsRef::get);

        byte[] plaintext = new byte[PasswordBasedEncryption.PEK_LENGTH_BYTES];
        random().nextBytes(plaintext);

        // Wrap under old password, then rotate to new password and re-wrap.
        WrappedKey wrappedOld = enc.wrap(plaintext);

        settingsRef.set(settingsWithPassword(passwordId, "new-password-fips-ok-v1"));
        WrappedKey wrappedNew = enc.wrap(plaintext);

        // Old wrapped bytes can no longer be unwrapped (wrong password) — GCM tag mismatch.
        assertThrows(Exception.class, () -> enc.unwrap(wrappedOld.wrapped(), wrappedOld.passwordId()));
        // New wrapped bytes unwrap correctly.
        assertThat(enc.unwrap(wrappedNew.wrapped(), wrappedNew.passwordId()), equalTo(plaintext));
    }

    public void testKeyPersistFailureOnlyAfterAFailedPersistAndUntilTheSettingsChange() {
        AtomicReference<Settings> settingsRef = new AtomicReference<>(Settings.EMPTY);
        PasswordPekEncryption enc = new PasswordPekEncryption(settingsRef::get);
        assertNull(enc.keyPersistFailure());

        enc.onWrapForGatewayFailed(new ElasticsearchException("test"));
        assertThat(enc.keyPersistFailure(), containsString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY));

        settingsRef.set(activePasswordIdOnly("v1"));
        assertNull(enc.keyPersistFailure());

        enc.onWrapForGatewayFailed(new ElasticsearchException("test"));
        assertThat(enc.keyPersistFailure(), containsString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v1"));

        settingsRef.set(settingsWithPassword("v1", "password-fips-ok-v1"));
        assertNull(enc.keyPersistFailure());
    }

    public void testIgnoresFailureIfSettingsWereFixedSince() {
        PasswordPekEncryption enc = new PasswordPekEncryption(() -> settingsWithPassword("v1", "password-fips-ok-v1"));
        MockLog.assertThatLogger(
            () -> enc.onWrapForGatewayFailed(new ElasticsearchException("failed before a reload")),
            PasswordPekEncryption.class,
            new MockLog.UnseenEventExpectation("no warn", PasswordPekEncryption.class.getCanonicalName(), Level.WARN, "*")
        );
        assertNull(enc.keyPersistFailure());
    }

    public void testWarnsOncePerSettings() {
        AtomicReference<Settings> settingsRef = new AtomicReference<>(Settings.EMPTY);
        PasswordPekEncryption enc = new PasswordPekEncryption(settingsRef::get);
        String logger = PasswordPekEncryption.class.getCanonicalName();

        MockLog.assertThatLogger(
            () -> enc.onWrapForGatewayFailed(new ElasticsearchException("test")),
            PasswordPekEncryption.class,
            new MockLog.SeenEventExpectation(
                "warn",
                logger,
                Level.WARN,
                "*[" + ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY + "] is not configured*"
            )
        );
        MockLog.assertThatLogger(
            () -> enc.onWrapForGatewayFailed(new ElasticsearchException("test")),
            PasswordPekEncryption.class,
            new MockLog.UnseenEventExpectation("no warn with the same settings", logger, Level.WARN, "*")
        );

        settingsRef.set(activePasswordIdOnly("v1"));
        MockLog.assertThatLogger(
            () -> enc.onWrapForGatewayFailed(new ElasticsearchException("test")),
            PasswordPekEncryption.class,
            new MockLog.SeenEventExpectation(
                "warn after the settings change",
                logger,
                Level.WARN,
                "*[" + ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v1] is not configured*"
            )
        );
    }

    private static Settings activePasswordIdOnly(String passwordId) {
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, passwordId);
        return Settings.builder().setSecureSettings(secure).build();
    }

    /** The reload check decrypts this node's copy with the given settings, not the ones in use. */
    public void testCanReadGatewayKeysWithGivenSettings() {
        Settings right = settingsWithPassword("v1", "right-password-fips-ok-v1");
        PasswordPekEncryption enc = new PasswordPekEncryption(() -> right);
        assertFalse("no copy yet", enc.canReadGatewayKeysWith(right));

        byte[] plaintext = new byte[PasswordBasedEncryption.PEK_LENGTH_BYTES];
        random().nextBytes(plaintext);
        new ProjectEncryptionKeyMetadata(Map.of("k1", new KeyEntry(plaintext, 1L)), "k1", "v1", Map.of(), enc).toXContentChunked(
            new ToXContent.MapParams(Map.of(Metadata.CONTEXT_MODE_PARAM, Metadata.CONTEXT_MODE_GATEWAY))
        );

        assertTrue(enc.canReadGatewayKeysWith(right));
        assertFalse(enc.canReadGatewayKeysWith(settingsWithPassword("v1", "wrong-password-fips-ok-v1")));
        assertFalse(enc.canReadGatewayKeysWith(settingsWithPassword("v2", "right-password-fips-ok-v1")));
        assertEquals(true, enc.canReadGatewayKeys());
    }

    /** Removing the copy's password, or changing its value, is rejected; keeping it, or correcting a wrong value, is allowed. */
    public void testValidateReloadKeepsCopyReadable() {
        String v1 = "right-password-fips-ok-v1";
        String v2 = "right-password-fips-ok-v2";
        Settings current = settings("v1", Map.of("v1", v1));
        PasswordPekEncryption enc = new PasswordPekEncryption(() -> current);
        enc.validateReloadKeepsCopyReadable(current, settings("v2", Map.of("v2", v2)));

        byte[] plaintext = new byte[PasswordBasedEncryption.PEK_LENGTH_BYTES];
        random().nextBytes(plaintext);
        new ProjectEncryptionKeyMetadata(Map.of("k1", new KeyEntry(plaintext, 1L)), "k1", "v1", Map.of(), enc).toXContentChunked(
            new ToXContent.MapParams(Map.of(Metadata.CONTEXT_MODE_PARAM, Metadata.CONTEXT_MODE_GATEWAY))
        );

        for (Settings updated : new Settings[] {
            settings("v2", Map.of("v2", v2)),
            settings("v2", Map.of("v1", "another-password-fips-ok-v1", "v2", v2)) }) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> enc.validateReloadKeepsCopyReadable(current, updated)
            );
            assertThat(e.getMessage(), containsString("[" + ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v1]"));
            assertThat(e.getMessage(), containsString("keeping the previous settings"));
        }
        enc.validateReloadKeepsCopyReadable(current, settings("v2", Map.of("v1", v1, "v2", v2)));
        enc.validateReloadKeepsCopyReadable(settings("v1", Map.of("v1", "wrong-password-fips-ok-v1")), current);
    }

    private static Settings settings(String activePasswordId, Map<String, String> passwords) {
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, activePasswordId);
        passwords.forEach((id, password) -> secure.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + id, password));
        return Settings.builder().setSecureSettings(secure).build();
    }
}
