/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.test.cluster.stateless.local;

import com.carrotsearch.randomizedtesting.RandomizedContext;
import com.carrotsearch.randomizedtesting.generators.RandomPicks;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.indices.recovery.DataNodeRecoveryThrottlingSettings;
import org.elasticsearch.test.cluster.local.DefaultSettingsProvider;
import org.elasticsearch.test.cluster.local.LocalClusterSpec;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

public class DefaultStatelessSettingsProvider extends DefaultSettingsProvider {
    private static final Logger LOGGER = LogManager.getLogger(DefaultStatelessSettingsProvider.class);

    private static final List<String> EXCLUDED_SETTINGS = List.of("cluster.deprecation_indexing.enabled");

    /// Data node recovery throttling (DNRT) settings that leave throttling to the master.
    private static final Map<String, String> UNBOUNDED_DATA_NODE_RECOVERY_SETTINGS = Map.of(
        "indices.recovery.max_concurrent_incoming_recoveries",
        String.valueOf(Integer.MAX_VALUE),
        "indices.recovery.max_non_critical_incoming_recoveries_proportion",
        "100%",
        "indices.recovery.max_concurrent_outgoing_recoveries",
        String.valueOf(Integer.MAX_VALUE),
        "indices.recovery.enable_direct_cancellations",
        "false"
    );

    /// Master-side recovery throttling settings that leave throttling to the data nodes.
    ///
    /// The master-side limits are capped at [DataNodeRecoveryThrottlingSettings#MAX_MASTER_SIDE_RECOVERY_LIMIT] rather than
    /// unbounded, like in production (see [DataNodeRecoveryThrottlingSettings#validateMasterSideRecoveryLimits]). That is high
    /// enough to leave throttling to the data nodes in test clusters.
    private static final Map<String, String> UNTHROTTLED_MASTER_RECOVERY_SETTINGS = Map.of(
        "cluster.routing.allocation.node_concurrent_recoveries",
        String.valueOf(DataNodeRecoveryThrottlingSettings.MAX_MASTER_SIDE_RECOVERY_LIMIT),
        "cluster.routing.allocation.node_initial_primaries_recoveries",
        String.valueOf(DataNodeRecoveryThrottlingSettings.MAX_MASTER_SIDE_RECOVERY_LIMIT),
        "cluster.routing.allocation.min_heap_required_for_concurrent_primary_recoveries",
        "0b",
        "cluster.routing.allocation.concurrent_primary_recoveries_per_heap_gb",
        "1000000",
        "cluster.routing.allocation.cluster_concurrent_rebalance",
        String.valueOf(DataNodeRecoveryThrottlingSettings.MAX_MASTER_SIDE_RECOVERY_LIMIT)
    );

    @Override
    public Map<String, String> get(LocalClusterSpec.LocalNodeSpec nodeSpec) {
        Map<String, String> defaultSettings = super.get(nodeSpec);
        initRandomizedSettings(defaultSettings);
        EXCLUDED_SETTINGS.forEach(defaultSettings::remove);
        return defaultSettings;
    }

    private boolean initialized;
    private int uploadMaxCommits;
    /// Data node recovery throttling (DNRT) settings applied to every node.
    private Map<String, String> dataNodeRecoveryThrottlingSettings;

    /// Draws all the randomized settings once per cluster, in a fixed order, and applies the same values to every node.
    ///
    /// The nodes resolve their settings on parallel worker threads, and each new thread gets its own random stream, seeded
    /// identically from the test seed. Drawing everything at once, on whichever thread comes first, keeps the values reproducible
    /// from the seed. Initializing the settings separately could draw them from different threads' streams.
    private synchronized void initRandomizedSettings(Map<String, String> settings) {
        if (initialized == false) {
            final Random random = RandomizedContext.current().getRandom();
            initialized = true;
            uploadMaxCommits = random.nextBoolean() ? random.nextInt(1, 10) : 100;
            dataNodeRecoveryThrottlingSettings = randomDataNodeRecoveryThrottlingSettings(random);
        }
        settings.put("stateless.upload.max_commits", String.valueOf(uploadMaxCommits));
        settings.putAll(dataNodeRecoveryThrottlingSettings);
    }

    /// How recoveries are throttled in the test cluster.
    ///
    /// - `MASTER`: master only, with its pre-DNRT default limits, and randomized heap-based primary recovery limits.
    /// - `DNRT`: DNRT with random limits, the master does not throttle.
    // Visible for testing
    enum RecoveryThrottlingMode {
        MASTER,
        DNRT
    }

    private static Map<String, String> randomDataNodeRecoveryThrottlingSettings(Random random) {
        final RecoveryThrottlingMode mode = RandomPicks.randomFrom(random, RecoveryThrottlingMode.values());
        final Map<String, String> settings = dataNodeRecoveryThrottlingSettings(mode, random);
        LOGGER.info("Using data node recovery throttling mode [{}] with settings {}", mode, settings);
        return settings;
    }

    // Visible for testing
    static Map<String, String> dataNodeRecoveryThrottlingSettings(RecoveryThrottlingMode mode, Random random) {
        final Map<String, String> settings = new HashMap<>();
        switch (mode) {
            case MASTER -> {
                // Keep the pre-DNRT serverless default master-side throttling and leave DNRT unbounded
                settings.put("cluster.routing.allocation.node_concurrent_recoveries", "32");
                settings.put("cluster.routing.allocation.node_initial_primaries_recoveries", "6");
                settings.putAll(heapBasedPrimaryRecoverySettings(random));
                settings.put("cluster.routing.allocation.cluster_concurrent_rebalance", "2");
                settings.putAll(UNBOUNDED_DATA_NODE_RECOVERY_SETTINGS);
            }
            case DNRT -> {
                settings.putAll(UNTHROTTLED_MASTER_RECOVERY_SETTINGS);
                settings.put("indices.recovery.max_concurrent_incoming_recoveries", String.valueOf(random.nextInt(1, 17)));
                settings.put("indices.recovery.max_non_critical_incoming_recoveries_proportion", random.nextInt(50, 101) + "%");
                settings.put("indices.recovery.max_concurrent_outgoing_recoveries", String.valueOf(random.nextInt(1, 17)));
                settings.put("indices.recovery.enable_direct_cancellations", String.valueOf(random.nextBoolean()));
            }
        }
        settings.put("indices.recovery.gates.enabled", "false");
        return Map.copyOf(settings);
    }

    /// Randomized heap-based primary recovery limits matching effective limits for production nodes.
    ///
    /// The master limits concurrent primary recoveries per node based on the node's heap, and production nodes have
    /// far more heap than test nodes. The production limit of a node with a random heap is expressed per GB of the actual
    /// test node heap, so that a test node gets a similar range of limits as what we would actually see in production.
    /// The minimum heap for concurrent primary recoveries is disabled.
    private static Map<String, String> heapBasedPrimaryRecoverySettings(Random random) {
        final int simulatedHeapGb = random.nextInt(1, 32);
        final long simulatedConcurrentRecoveries = Math.round(1.5 * simulatedHeapGb);
        LOGGER.info(
            "Simulating production node heap [{}gb] with a heap-based limit of [{}] concurrent primary recoveries, "
                + "before the node_concurrent_recoveries cap",
            simulatedHeapGb,
            simulatedConcurrentRecoveries
        );

        // The decider rounds heap * rate, so derive the rate from the whole recovery count to avoid landing near a rounding cutoff
        final double testNodeHeapGb = ByteSizeValue.ofBytes(testNodeHeapBytes()).getGbFrac();
        return Map.of(
            "cluster.routing.allocation.min_heap_required_for_concurrent_primary_recoveries",
            "0b",
            "cluster.routing.allocation.concurrent_primary_recoveries_per_heap_gb",
            String.valueOf(simulatedConcurrentRecoveries / testNodeHeapGb)
        );
    }

    /// The heap of the test nodes, resolved like the cluster launcher does: `tests.heap.size`, unless an `-Xmx` or
    /// `-XX:MaxHeapSize=` in `tests.jvm.argline` overrides it, in which case the last one wins.
    // Visible for testing
    static long testNodeHeapBytes() {
        long heapBytes = parseJvmMemorySize(System.getProperty("tests.heap.size", "512m"));
        for (String jvmArg : System.getProperty("tests.jvm.argline", "").split("\\s+")) {
            if (jvmArg.startsWith("-Xmx")) {
                heapBytes = parseJvmMemorySize(jvmArg.substring("-Xmx".length()));
            } else if (jvmArg.startsWith("-XX:MaxHeapSize=")) {
                heapBytes = parseJvmMemorySize(jvmArg.substring("-XX:MaxHeapSize=".length()));
            }
        }
        return heapBytes;
    }

    private static long parseJvmMemorySize(String size) {
        final String sizeWithUnit = size.chars().allMatch(Character::isDigit) ? size + "b" : size;
        return ByteSizeValue.parseBytesSizeValue(sizeWithUnit, "JVM heap size").getBytes();
    }
}
