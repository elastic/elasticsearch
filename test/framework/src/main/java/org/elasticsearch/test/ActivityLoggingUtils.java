/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.common.logging.AccumulatingMockAppender;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.common.settings.Settings;

import java.util.Map;
import java.util.stream.Collectors;

import static org.elasticsearch.common.logging.activity.ActivityLogProducer.EVENT_ACTION_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.EVENT_DURATION_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.EVENT_OUTCOME_FIELD;
import static org.elasticsearch.common.logging.activity.QueryLogger.QUERY_LOGGER_ENABLED;
import static org.elasticsearch.common.logging.activity.QueryLogger.QUERY_LOGGER_LOG_SYSTEM;
import static org.elasticsearch.common.logging.activity.QueryLogging.ES_QUERY_FIELDS_PREFIX;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_QUERY;
import static org.elasticsearch.test.ESIntegTestCase.updateClusterSettings;
import static org.elasticsearch.test.ESTestCase.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.Assert.assertNotNull;

public class ActivityLoggingUtils {

    public static void enableLoggers() {
        updateClusterSettings(Settings.builder().put(QUERY_LOGGER_ENABLED.getKey(), true));
    }

    public static void disableLoggers() {
        updateClusterSettings(Settings.builder().put(QUERY_LOGGER_ENABLED.getKey(), (String) null));
    }

    public static void enableLoggingSystem() {
        var builder = Settings.builder();
        builder.put(QUERY_LOGGER_LOG_SYSTEM.getKey(), true);
        updateClusterSettings(builder);
    }

    public static void disableLoggingSystem() {
        var builder = Settings.builder();
        builder.put(QUERY_LOGGER_LOG_SYSTEM.getKey(), (String) null);
        updateClusterSettings(builder);
    }

    /**
     * Runs {@code query} with the query log on, and returns the fields of the last query it logged.
     */
    public static Map<String, String> lastQueryLog(Runnable query) throws IllegalAccessException {
        Logger queryLog = LogManager.getLogger(QueryLogging.QUERY_LOGGER_NAME);
        Level level = queryLog.getLevel();
        AccumulatingMockAppender appender = new AccumulatingMockAppender("last_query_log");
        appender.start();
        Loggers.addAppender(queryLog, appender);
        Loggers.setLevel(queryLog, Level.TRACE);
        enableLoggers();
        try {
            query.run();
            return getMessageData(appender.getLastEventAndReset());
        } finally {
            disableLoggers();
            Loggers.removeAppender(queryLog, appender);
            Loggers.setLevel(queryLog, level);
            appender.stop();
        }
    }

    private static String stringify(Object t) {
        if (t instanceof String[]) return String.join(",", (String[]) t);
        return t.toString();
    }

    public static Map<String, String> getMessageData(LogEvent event) {
        assertNotNull(event);
        assertThat(event.getMessage(), instanceOf(ESLogMessage.class));
        ESLogMessage message = (ESLogMessage) event.getMessage();

        return message.getData().entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> stringify(e.getValue())));
    }

    public static Object getMessageField(LogEvent event, String key) {
        assertNotNull(event);
        assertThat(event.getMessage(), instanceOf(ESLogMessage.class));
        ESLogMessage message = (ESLogMessage) event.getMessage();
        return message.getData().get(key);
    }

    public static void assertMessageSuccess(Map<String, String> message, String type, String query) {
        assertThat(message.get(EVENT_OUTCOME_FIELD), equalTo("success"));
        assertThat(message.get(ES_QUERY_FIELDS_PREFIX + "type"), equalTo(type));
        assertThat(message.get(EVENT_ACTION_FIELD), equalTo(type + "-query"));
        assertThat(Long.valueOf(message.get(ES_QUERY_FIELDS_PREFIX + "took")), greaterThan(0L));
        assertThat(Long.valueOf(message.get(ES_QUERY_FIELDS_PREFIX + "took_millis")), greaterThanOrEqualTo(0L));
        assertThat(message.get(QUERY_FIELD_QUERY), containsString(query));
        assertThat(Long.valueOf(message.get(EVENT_DURATION_FIELD)), equalTo(Long.valueOf(message.get(ES_QUERY_FIELDS_PREFIX + "took"))));
    }

    public static void assertMessageFailure(
        Map<String, String> message,
        String type,
        String query,
        Class<? extends Throwable> exception,
        String errorMessage
    ) {
        assertThat(message.get(EVENT_OUTCOME_FIELD), equalTo("failure"));
        assertThat(message.get(ES_QUERY_FIELDS_PREFIX + "type"), equalTo(type));
        assertThat(message.get(EVENT_ACTION_FIELD), equalTo(type + "-query"));
        assertThat(Long.valueOf(message.get(ES_QUERY_FIELDS_PREFIX + "took")), greaterThan(0L));
        assertThat(Long.valueOf(message.get(ES_QUERY_FIELDS_PREFIX + "took_millis")), greaterThanOrEqualTo(0L));
        assertThat(message.get(QUERY_FIELD_QUERY), containsString(query));
        assertThat(Long.valueOf(message.get(EVENT_DURATION_FIELD)), equalTo(Long.valueOf(message.get(ES_QUERY_FIELDS_PREFIX + "took"))));
        if (errorMessage != null) {
            assertThat(message.get("error.message"), containsString(errorMessage));
        }
        if (exception != null) {
            assertThat(message.get("error.type"), equalTo(exception.getName()));
        }
    }
}
