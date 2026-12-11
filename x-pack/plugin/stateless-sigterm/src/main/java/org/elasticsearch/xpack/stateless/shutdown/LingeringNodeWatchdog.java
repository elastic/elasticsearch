/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.shutdown;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.common.ReferenceDocs;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.monitor.jvm.HotThreads;
import org.elasticsearch.node.ShutdownPrepareService;
import org.elasticsearch.xpack.shutdown.SingleNodeShutdownStatus;

import java.util.Map;
import java.util.Timer;
import java.util.TimerTask;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

/**
 * Logs a warning when a node is still running a set time after its shard migration for shutdown completed.
 */
class LingeringNodeWatchdog {
    private static final Logger logger = LogManager.getLogger(LingeringNodeWatchdog.class);

    /**
     * How long a node may keep running after its shard migration completed before it logs a warning. Once the shard migration is
     * complete we would expect the node to shutdown soon, so each such warning needs investigating. The default must be larger than
     * {@link ShutdownPrepareService#MAXIMUM_REINDEXING_TIMEOUT_SETTING}, because the reindex shutdown hook can keep a node up for that
     * long.
     */
    static final Setting<TimeValue> WARN_THRESHOLD_SETTING = Setting.timeSetting(
        "stateless.sigterm.lingering_node_warn_threshold",
        TimeValue.timeValueMinutes(15),
        TimeValue.timeValueMinutes(1),
        Setting.Property.NodeScope
    );

    private final TimeValue warnThreshold;
    private final BiConsumer<Runnable, TimeValue> scheduler;

    /**
     * @param scheduler runs a command once, after the given delay. It must outlive the node thread pool, because the node shuts down its
     *                  thread pool before the process stops, and the shutdown may hang after that
     */
    LingeringNodeWatchdog(TimeValue warnThreshold, BiConsumer<Runnable, TimeValue> scheduler) {
        this.warnThreshold = warnThreshold;
        this.scheduler = scheduler;
    }

    static LingeringNodeWatchdog create(Settings settings) {
        final var threadName = EsExecutors.threadName(settings, "sigterm_lingering_node_watchdog");
        return new LingeringNodeWatchdog(
            WARN_THRESHOLD_SETTING.get(settings),
            (command, delay) -> scheduleOnDaemonTimer(threadName, command, delay)
        );
    }

    /**
     * Once the shard migration is complete we would expect the node to shutdown soon. If it is still running after the warn threshold,
     * something is holding it up and each such case needs investigating. The task is not cancelled when the shutdown handler returns,
     * since the hang may be in the rest of the shutdown, including after the node thread pool has shut down. So it runs on the scheduler
     * and not on the node thread pool. It cannot delay the process exit: the scheduler thread is a daemon, and the warning only samples
     * threads for a bounded time.
     */
    void start(String nodeId, Supplier<SingleNodeShutdownStatus> lastStatus) {
        scheduler.accept(() -> {
            logger.warn(
                new ESLogMessage(
                    "node [{}] is still running [{}] after its shard migration for shutdown completed, last polled shutdown status [{}]",
                    nodeId,
                    warnThreshold,
                    lastStatus.get()
                ).withFields(Map.of("elasticsearch.shutdown.lingering", true))
            );
            HotThreads.logLocalHotThreads(
                logger,
                Level.WARN,
                "hot threads of node still running after shutdown shard migration completed",
                ReferenceDocs.LOGGING
            );
        }, warnThreshold);
    }

    /**
     * Runs {@code command} once after {@code delay} on a new daemon {@link Timer} thread. The timer is not tied to the node lifecycle,
     * so it still runs after the node thread pool and the plugins have closed. A daemon thread does not block the process exit, and the
     * timer stops its thread once the command has run.
     */
    static void scheduleOnDaemonTimer(String threadName, Runnable command, TimeValue delay) {
        final var timer = new Timer(threadName, true);
        timer.schedule(new TimerTask() {
            @Override
            public void run() {
                try {
                    command.run();
                } finally {
                    timer.cancel();
                }
            }
        }, delay.millis());
    }
}
