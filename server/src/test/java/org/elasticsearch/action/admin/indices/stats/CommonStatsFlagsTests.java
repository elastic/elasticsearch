/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.indices.stats;

import org.elasticsearch.action.admin.indices.stats.CommonStatsFlags.Flag;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class CommonStatsFlagsTests extends ESTestCase {

    /**
     * The coordination load of the indices is only returned when asked for, so no way of asking for all stats includes it.
     */
    public void testCoordinatorLoadIsOnlyReturnedWhenAskedFor() {
        for (CommonStatsFlags flags : new CommonStatsFlags[] {
            new CommonStatsFlags(),
            new CommonStatsFlags().all(),
            CommonStatsFlags.ALL,
            CommonStatsFlags.SHARD_LEVEL }) {
            assertThat(flags.isSet(Flag.CoordinatorLoad), equalTo(false));
            assertThat(flags.isSet(Flag.Search), equalTo(true));
        }
        assertThat(new CommonStatsFlags(Flag.CoordinatorLoad).isSet(Flag.CoordinatorLoad), equalTo(true));
    }

    public void testCoordinatorLoadSurvivesTheWire() throws Exception {
        CommonStatsFlags flags = new CommonStatsFlags(Flag.Search, Flag.CoordinatorLoad);
        CommonStatsFlags read = copyWriteable(flags, writableRegistry(), CommonStatsFlags::new);
        assertThat(read.isSet(Flag.CoordinatorLoad), equalTo(true));
        assertThat(read.isSet(Flag.Search), equalTo(true));
        assertThat(read.isSet(Flag.Store), equalTo(false));
    }

    public void testCoordinatorLoadHasNoRestName() {
        assertThat(Flag.CoordinatorLoad.getRestName(), nullValue());
    }
}
