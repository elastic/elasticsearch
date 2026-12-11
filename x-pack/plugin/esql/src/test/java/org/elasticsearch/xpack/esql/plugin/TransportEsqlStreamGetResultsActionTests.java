/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.test.ESTestCase;

import static org.elasticsearch.xpack.esql.plugin.TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_BYTES_SETTING;
import static org.elasticsearch.xpack.esql.plugin.TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_ROWS_SETTING;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * The settings that bound one batch of pages read from a stored result. That a read honors them is covered by
 * {@code TransportEsqlStreamGetResultsActionIT}.
 */
public class TransportEsqlStreamGetResultsActionTests extends ESTestCase {

    public void testBatchLimitDefaults() {
        assertThat(STREAM_MAX_BATCH_ROWS_SETTING.getDefault(Settings.EMPTY), equalTo(1000));
        assertThat(STREAM_MAX_BATCH_BYTES_SETTING.getDefault(Settings.EMPTY), equalTo(ByteSizeValue.ofMb(1)));
    }

    public void testBatchSettingsExistOnlyWhereResultsAreStored() {
        assertThat(
            TransportEsqlStreamGetResultsAction.settings(true),
            contains(STREAM_MAX_BATCH_ROWS_SETTING, STREAM_MAX_BATCH_BYTES_SETTING)
        );
        assertThat(TransportEsqlStreamGetResultsAction.settings(false), empty());
    }

    public void testBatchLimitsAreBounded() {
        String rowsKey = STREAM_MAX_BATCH_ROWS_SETTING.getKey();
        String bytesKey = STREAM_MAX_BATCH_BYTES_SETTING.getKey();
        for (String rows : new String[] { "-1", "0", "10001", "2.5", "many" }) {
            expectThrows(
                IllegalArgumentException.class,
                containsString(rowsKey),
                () -> STREAM_MAX_BATCH_ROWS_SETTING.get(Settings.builder().put(rowsKey, rows).build())
            );
        }
        for (String bytes : new String[] { "0b", "17mb", "1024", "big" }) {
            expectThrows(
                IllegalArgumentException.class,
                containsString(bytesKey),
                () -> STREAM_MAX_BATCH_BYTES_SETTING.get(Settings.builder().put(bytesKey, bytes).build())
            );
        }
        assertThat(STREAM_MAX_BATCH_ROWS_SETTING.get(Settings.builder().put(rowsKey, 10_000).build()), equalTo(10_000));
        assertThat(STREAM_MAX_BATCH_BYTES_SETTING.get(Settings.builder().put(bytesKey, "16mb").build()), equalTo(ByteSizeValue.ofMb(16)));
    }
}
