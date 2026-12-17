/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.docker;

import java.util.List;

/**
 * Settings of the GraalVM {@code native-image} build of the native server launcher.
 * <p>
 * They live here rather than in the server-launcher build script so that REST test tasks can fingerprint them: the
 * binary itself is not reproducible and therefore excluded from REST test inputs, so these settings stand in for it.
 */
public final class ServerLauncherNativeImage {

    /** A relatively recent GraalVM LTS release. */
    public static final String IMAGE_TAG = "ghcr.io/graalvm/native-image-community:25-ol8";

    public static final String MAIN_CLASS = "org.elasticsearch.server.launcher.ServerLauncher";

    /**
     * Extra {@code native-image} arguments for every target platform.
     * <ul>
     *     <li>{@code -march=compatibility} uses the baseline ISA so the binary runs on any CPU of the target architecture:
     *     GraalVM 25 defaults to x86-64-v3 (requires AVX2) and to ARMv8.1 (requires LSE atomics) otherwise.</li>
     *     <li>{@code -H:DeadlockWatchdogInterval=0} disables the GraalVM deadlock watchdog: on slow or emulated CI agents
     *     (notably aarch64 under QEMU) class loading can stall long enough to trip its default inactivity interval,
     *     which aborts the build with exit 30.</li>
     * </ul>
     */
    public static final List<String> EXTRA_ARGS = List.of("-march=compatibility", "-H:DeadlockWatchdogInterval=0");

    private ServerLauncherNativeImage() {}

    /**
     * A stable description of how the native launcher is built, used in place of the non-reproducible binary content.
     */
    public static String settings() {
        return IMAGE_TAG + " " + MAIN_CLASS + " " + String.join(" ", EXTRA_ARGS);
    }
}
