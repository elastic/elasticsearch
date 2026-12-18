/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.encryption;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.common.settings.ClusterSecrets;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.encryption.spi.EncryptedData;

import java.lang.ref.WeakReference;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Password-based {@link ProjectEncryptionKeyMetadata.PekEncryption} implementation. Wraps and unwraps PEK bytes for disk (GATEWAY)
 * serialization using PBKDF2-derived AES-256-GCM (see {@link PasswordBasedEncryption}).
 *
 * <p>The active password id and password material are sourced from a {@link Supplier} so that secure-settings reloads are reflected
 * automatically: the supplier is re-evaluated on every call.
 */
final class PasswordPekEncryption implements ProjectEncryptionKeyMetadata.PekEncryption {

    private static final Logger logger = LogManager.getLogger(PasswordPekEncryption.class);

    private final Supplier<Settings> settingsSupplier;
    private final AtomicReference<WrapFailure> persistFailure = new AtomicReference<>();

    /** Weakly references the settings, since only their identity matters and they may hold passwords. */
    private record WrapFailure(WeakReference<Settings> settings, String reason) {
        boolean isFor(Settings current) {
            return settings.get() == current;
        }
    }

    private final ProjectEncryptionKeyMetadata.GatewayKeys gatewayKeys = new ProjectEncryptionKeyMetadata.GatewayKeys();

    private Settings checkedSettings;
    private String wrapFailure;

    PasswordPekEncryption(Supplier<Settings> settingsSupplier) {
        this.settingsSupplier = settingsSupplier;
    }

    @Override
    public ProjectEncryptionKeyMetadata.GatewayKeys gatewayKeys() {
        return gatewayKeys;
    }

    /**
     * Returns whether a node with {@code roles} persists cluster state, and so must be able to wrap the key. Mirrors
     * {@link org.elasticsearch.gateway.GatewayMetaState}, which gives master-eligible and data nodes an on-disk persisted state. On
     * stateless only the elected master persists it, to the object store, so every master-eligible node must be able to.
     */
    static boolean persistsClusterState(Set<DiscoveryNodeRole> roles, boolean stateless) {
        return roles.contains(DiscoveryNodeRole.MASTER_ROLE)
            || (stateless == false && roles.stream().anyMatch(DiscoveryNodeRole::canContainData));
    }

    /**
     * Returns whether nodes needn't be checked for the password: on stateless with the active password id in {@link ClusterSecrets},
     * every node gets the same password from cluster state. Passwords from keystores are always checked, and so are stateful nodes: a
     * node persists a cluster state before applying it, so it writes the key with the password it had before the cluster secrets in
     * that state reach it.
     */
    static boolean passwordsFromClusterSecrets(ClusterState state, boolean stateless) {
        ClusterSecrets secrets = state.custom(ClusterSecrets.TYPE);
        return stateless
            && secrets != null
            && secrets.getSettings().getSettingNames().contains(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY);
    }

    /** Returns whether this node can wrap the key for its persisted cluster state. */
    boolean canWrapForGateway() {
        return wrapForGatewayFailure() == null;
    }

    /** Computed once per secure settings snapshot, since it derives a key. */
    @Override
    @Nullable
    public synchronized String wrapForGatewayFailure() {
        Settings settings = settingsSupplier.get();
        if (settings != checkedSettings) {
            wrapFailure = ProjectEncryptionKeyPasswordSettings.wrapForGatewayFailure(settings);
            checkedSettings = settings;
        }
        return wrapFailure;
    }

    /** Returns whether this node can decrypt its {@link ProjectEncryptionKeyMetadata.GatewayKeys}, or {@code null} if it holds none. */
    @Nullable
    Boolean canReadGatewayKeys() {
        return canReadGatewayKeys(settingsSupplier.get());
    }

    /** Returns whether the passwords in {@code settings} decrypt this node's {@link ProjectEncryptionKeyMetadata.GatewayKeys}. */
    boolean canReadGatewayKeysWith(Settings settings) {
        return Boolean.TRUE.equals(canReadGatewayKeys(settings));
    }

    /**
     * Rejects a reload whose settings could no longer decrypt this node's copy of the key, which it needs after a restart. Checked by
     * decrypting the copy, so a reload that corrects a wrong password is allowed.
     */
    void validateReloadKeepsCopyReadable(Settings current, Settings updated) {
        if (canReadGatewayKeysWith(current) && canReadGatewayKeysWith(updated) == false) {
            String setting = ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + gatewayKeys.passwordId();
            throw new IllegalArgumentException(
                "cannot reload cluster state encryption settings: this node's on-disk copy of the cluster state encryption key is wrapped"
                    + " with ["
                    + setting
                    + "], which the reloaded secure settings remove or change; keeping the previous settings. Keep ["
                    + setting
                    + "] unchanged until this node has persisted cluster state with the new password"
            );
        }
    }

    @Nullable
    private Boolean canReadGatewayKeys(Settings settings) {
        return gatewayKeys.canRead(settings, (wrappedPek, passwordId) -> unwrap(settings, wrappedPek, passwordId));
    }

    @Override
    public void onWrapForGatewayFailed(Exception e) {
        Settings settings = settingsSupplier.get();
        WrapFailure previous = persistFailure.get();
        if (previous != null && previous.isFor(settings)) {
            return;
        }
        // the settings may have been reloaded since the wrap failed, so record them only if they can't wrap either
        String reason;
        try {
            wrap(settings, new byte[32]);
            return;
        } catch (RuntimeException failure) {
            reason = failure.getMessage();
        }
        persistFailure.set(new WrapFailure(new WeakReference<>(settings), reason));
        logger.warn(
            "this node cannot persist the cluster state encryption key ({}). {}",
            reason,
            ProjectEncryptionKeyPasswordSettings.CHECK_PASSWORD
        );
    }

    /**
     * Returns why this node failed to persist the key, if it did with its current secure settings, or {@code null}.
     */
    @Nullable
    String keyPersistFailure() {
        WrapFailure failure = persistFailure.get();
        if (failure == null || failure.isFor(settingsSupplier.get()) == false) {
            return null;
        }
        return failure.reason();
    }

    @Override
    public String activePasswordId() {
        String id = ProjectEncryptionKeyPasswordSettings.getActivePasswordId(settingsSupplier.get());
        if (id == null) {
            throw new ElasticsearchException(
                "cannot wrap PEK for disk: [" + ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY + "] is not configured"
            );
        }
        return id;
    }

    @Override
    public WrappedKey wrap(byte[] plaintextPek) {
        return wrap(settingsSupplier.get(), plaintextPek);
    }

    private static WrappedKey wrap(Settings s, byte[] plaintextPek) {
        String passwordId = ProjectEncryptionKeyPasswordSettings.getActivePasswordId(s);
        if (passwordId == null) {
            throw new ElasticsearchException(
                "cannot wrap PEK for disk: [" + ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY + "] is not configured"
            );
        }
        try (SecureString password = ProjectEncryptionKeyPasswordSettings.getPassword(s, passwordId)) {
            if (password == null) {
                throw new ElasticsearchException(
                    "cannot wrap PEK for disk: secure setting ["
                        + ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX
                        + passwordId
                        + "] is not configured"
                );
            }
            return new WrappedKey(passwordId, PasswordBasedEncryption.wrap(plaintextPek, passwordId, password.getChars()).payload());
        }
    }

    @Override
    public byte[] unwrap(byte[] wrappedPek, String passwordId) {
        return unwrap(settingsSupplier.get(), wrappedPek, passwordId);
    }

    private static byte[] unwrap(Settings settings, byte[] wrappedPek, String passwordId) {
        try (SecureString password = ProjectEncryptionKeyPasswordSettings.getPassword(settings, passwordId)) {
            if (password == null) {
                throw new ElasticsearchException(
                    "cannot unwrap PEK from disk: secure setting ["
                        + ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX
                        + passwordId
                        + "] is not configured"
                );
            }
            return PasswordBasedEncryption.unwrap(new EncryptedData(passwordId, wrappedPek), password.getChars());
        }
    }
}
