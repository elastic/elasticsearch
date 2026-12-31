/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.server.cli;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.UpdateForV10;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

final class SystemJvmOptions {

    static List<String> systemJvmOptions(Settings nodeSettings, final Map<String, String> sysprops) {
        Path esHome = Path.of(sysprops.get("es.path.home"));
        String distroType = sysprops.get("es.distribution.type");
        String javaType = sysprops.get("es.java.type");
        boolean isHotspot = sysprops.getOrDefault("sun.management.compiler", "").contains("HotSpot");

        return Stream.of(
            Stream.of(
                /*
                 * Cache ttl in seconds for positive DNS lookups noting that this overrides the JDK security property
                 * networkaddress.cache.ttl can be set to -1 to cache forever.
                 */
                "-Des.networkaddress.cache.ttl=60",
                /*
                 * Cache ttl in seconds for negative DNS lookups noting that this overrides the JDK security property
                 * networkaddress.cache.negative ttl; set to -1 to cache forever.
                 */
                "-Des.networkaddress.cache.negative.ttl=10",
                // pre-touch JVM emory pages during initialization
                "-XX:+AlwaysPreTouch",
                // explicitly set the stack size
                "-Xss1m",
                // set to headless, just in case,
                "-Djava.awt.headless=true",
                // ensure UTF-8 encoding by default (e.g., filenames)
                "-Dfile.encoding=UTF-8",
                // use our provided JNA always versus the system one
                "-Djna.nosys=true",
                /*
                 * Turn off a JDK optimization that throws away stack traces for common exceptions because stack traces are important for
                 * debugging.
                 */
                "-XX:-OmitStackTraceInFastThrow",
                // flags to configure Netty
                "-Dio.netty.noUnsafe=true",
                "-Dio.netty.noKeySetOptimization=true",
                "-Dio.netty.recycler.maxCapacityPerThread=0",
                // Needed to get access to raw vectors from Lucene scorers
                "--add-opens=org.apache.lucene.core/org.apache.lucene.codecs.lucene99=org.elasticsearch.server",
                "--add-opens=org.apache.lucene.core/org.apache.lucene.codecs.hnsw=org.elasticsearch.server",
                "--add-opens=org.apache.lucene.core/org.apache.lucene.internal.vectorization=org.elasticsearch.server",
                // log4j 2
                "-Dlog4j.shutdownHookEnabled=false",
                "-Dlog4j2.disable.jmx=true",
                "-Dlog4j2.formatMsgNoLookups=true",
                "-Djava.locale.providers=CLDR",
                // Enable vectorization for whatever version we are running. This ensures we use vectorization even when running EA builds.
                "-Dorg.apache.lucene.vectorization.upperJavaFeatureVersion=" + Runtime.version().feature(),
                // Pass through some properties
                "-Des.path.home=" + esHome,
                "-Des.distribution.type=" + distroType,
                "-Des.java.type=" + javaType
            ),
            enableNativeAccess(),
            maybeOverrideDockerCgroup(distroType),
            maybeSetActiveProcessorCount(nodeSettings),
            maybeSetReplayFile(distroType, isHotspot),
            maybeWorkaroundG1Bug(),
            maybeAddJitCompilerOptions(isHotspot),
            maybeAddNotInlinedOptions(isHotspot, ServerProcessUtils.isX64(sysprops)),
            maybeTrimNativeHeap(ServerProcessUtils.isLinux(sysprops), isHotspot, Runtime.version()),
            attachEntitlementAgent(esHome)
        ).flatMap(s -> s).toList();
    }

    /*
     * The virtual file /proc/self/cgroup should list the current cgroup
     * membership. For each hierarchy, you can follow the cgroup path from
     * this file to the cgroup filesystem (usually /sys/fs/cgroup/) and
     * introspect the statistics for the cgroup for the given
     * hierarchy. Alas, Docker breaks this by mounting the container
     * statistics at the root while leaving the cgroup paths as the actual
     * paths. Therefore, Elasticsearch provides a mechanism to override
     * reading the cgroup path from /proc/self/cgroup and instead uses the
     * cgroup path defined the JVM system property
     * es.cgroups.hierarchy.override. Therefore, we set this value here so
     * that cgroup statistics are available for the container this process
     * will run in.
     */
    private static Stream<String> maybeOverrideDockerCgroup(String distroType) {
        if ("docker".equals(distroType)) {
            return Stream.of("-Des.cgroups.hierarchy.override=/");
        }
        return Stream.empty();
    }

    private static Stream<String> maybeSetReplayFile(String distroType, boolean isHotspot) {
        if (isHotspot == false) {
            // the replay file option is only guaranteed for hotspot vms
            return Stream.empty();
        }
        String replayDir = "logs";
        if ("rpm".equals(distroType) || "deb".equals(distroType)) {
            replayDir = "/var/log/elasticsearch";
        }
        return Stream.of("-XX:ReplayDataFile=" + replayDir + "/replay_pid%p.log");
    }

    /*
     * node.processors determines thread pool sizes for Elasticsearch. When it
     * is set, we need to also tell the JVM to respect a different value
     */
    private static Stream<String> maybeSetActiveProcessorCount(Settings nodeSettings) {
        if (EsExecutors.NODE_PROCESSORS_SETTING.exists(nodeSettings)) {
            int allocated = EsExecutors.allocatedProcessors(nodeSettings);
            return Stream.of("-XX:ActiveProcessorCount=" + allocated);
        }
        return Stream.empty();
    }

    private static Stream<String> enableNativeAccess() {
        var enableNativeAccessOptions = new ArrayList<String>();
        enableNativeAccessOptions.add(
            "--enable-native-access="
                + "org.apache.lucene.core,"
                + "org.elasticsearch.foreign,"
                + "org.elasticsearch.nativeaccess,"
                + "org.elasticsearch.simdjson,"
                + "org.elasticsearch.simdvec"
        );
        enableNativeAccessOptions.add("--enable-native-access=ALL-UNNAMED");

        @UpdateForV10(owner = UpdateForV10.Owner.CORE_INFRA) // This will always be true when min JDK version = 25
        boolean hasNativeAccessCheck = Runtime.version().feature() >= 24;
        if (hasNativeAccessCheck) {
            enableNativeAccessOptions.add("--illegal-native-access=deny");
        }
        return enableNativeAccessOptions.stream();
    }

    /*
     * Only affects 22 and 22.0.1, see https://bugs.openjdk.org/browse/JDK-8329528
     */
    @UpdateForV10(owner = UpdateForV10.Owner.CORE_INFRA) // This could be removed when min JDK version = 25
    private static Stream<String> maybeWorkaroundG1Bug() {
        Runtime.Version v = Runtime.version();
        if (v.feature() == 22 && v.update() <= 1) {
            return Stream.of("-XX:+UnlockDiagnosticVMOptions", "-XX:G1NumCollectionsKeepPinned=10000000");
        }
        return Stream.of();
    }

    /*
     * Additional JIT compiler options. These are only applied when running on HotSpot.
     */
    static Stream<String> maybeAddJitCompilerOptions(boolean isHotspot) {
        if (isHotspot == false) {
            return Stream.empty();
        }
        return Stream.of(
            // keep the JVM from echoing each compile command to stdout at startup
            "-XX:CompileCommand=quiet",
            "-XX:CompileCommand=dontinline,java.nio.*::putArray",
            "-XX:CompileCommand=dontinline,java.nio.*::putBuffer",
            "-XX:CompileCommand=dontinline,java.nio.*::getArray"
        );
    }

    /*
     * Keeps the JVM from inlining the methods that Painless scripts call in place of some allowlisted methods, and the methods
     * that the code Painless generates calls to store into arrays. These are only applied when running on HotSpot on x86-64.
     */
    static Stream<String> maybeAddNotInlinedOptions(boolean isHotspot, boolean isX64) {
        if (isHotspot == false || isX64 == false) {
            return Stream.empty();
        }
        return Stream.of(
            "-XX:CompileCommand=dontinline,org.elasticsearch.painless.api.NotInlinedMethods::*",
            "-XX:CompileCommand=dontinline,org.elasticsearch.painless.NotInlinedArrayAccess::*"
        );
    }

    /*
     * Trim the native heap hourly: the JVM calls glibc's malloc_trim, which returns the whole free pages in glibc's free lists to the OS.
     * HotSpot supports this only on Linux, and warns on other platforms. The option
     * is in JDK 22, and was backported to 21.0.1 (JDK-8314107); an older JDK refuses to start with it.
     * The option is experimental in JDK 21.0.1, 21.0.2 and 22.0.0 (JDK-8325496 made it a product option in 21.0.3, 22.0.1 and 23), so we
     * unlock experimental options before it on those releases only, to avoid unlocking unrelated experimental options elsewhere.
     */
    @UpdateForV10(owner = UpdateForV10.Owner.CORE_INFRA) // The version check can be removed when min JDK version >= 22
    static Stream<String> maybeTrimNativeHeap(boolean isLinux, boolean isHotspot, Runtime.Version version) {
        boolean hasOption = version.feature() > 21 || (version.feature() == 21 && version.update() >= 1);
        if (isLinux && isHotspot && hasOption) {
            String trimOption = "-XX:TrimNativeHeapInterval=" + TimeUnit.HOURS.toMillis(1);
            boolean isExperimental = (version.feature() == 21 && version.update() < 3) || (version.feature() == 22 && version.update() < 1);
            return isExperimental ? Stream.of("-XX:+UnlockExperimentalVMOptions", trimOption) : Stream.of(trimOption);
        }
        return Stream.empty();
    }

    private static Stream<String> attachEntitlementAgent(Path esHome) {
        Path dir = esHome.resolve("lib/entitlement-bridge");
        if (Files.exists(dir) == false) {
            throw new IllegalStateException("Directory for entitlement bridge jar does not exist: " + dir);
        }
        String bridgeJar;
        try (var s = Files.list(dir)) {
            var candidates = s.limit(2).toList();
            if (candidates.size() != 1) {
                throw new IllegalStateException("Expected one jar in " + dir + "; found " + candidates.size());
            }
            bridgeJar = candidates.get(0).toString();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to list entitlement jars in: " + dir, e);
        }

        // We instrument classes in these modules to call the bridge. Because the bridge gets patched
        // into java.base, we must export the bridge from java.base to these modules, as a comma-separated list
        String modulesContainingEntitlementInstrumentation =
            "java.logging,java.net.http,java.naming,jdk.net,jdk.zipfs,jdk.management.agent";
        return Stream.of(
            "-XX:+EnableDynamicAgentLoading",
            "-Djdk.attach.allowAttachSelf=true",
            "--patch-module=java.base=" + bridgeJar,
            "--add-exports=java.base/org.elasticsearch.entitlement.bridge=org.elasticsearch.entitlement,"
                + modulesContainingEntitlementInstrumentation
        );
    }
}
