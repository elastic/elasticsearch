/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.test.index.IndexVersionUtils;

import java.util.Arrays;
import java.util.List;

/**
 * Pins the rule of {@link ColumnarNullPolicy} for every index mode, on both sides of
 * {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG}, with the feature flag as the build has it.
 */
public class ColumnarNullPolicyTests extends ESTestCase {

    private static final IndexVersion LEGACY = IndexVersionUtils.getPreviousVersion(
        IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG
    );
    private static final List<IndexVersion> DROPPING_VERSIONS = List.of(
        IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG,
        IndexVersion.current()
    );

    private static List<IndexMode> strictColumnarModes() {
        return Arrays.stream(IndexMode.values()).filter(IndexMode::isStrictColumnar).toList();
    }

    public void testOtherModesKeepEveryNull() {
        for (IndexMode mode : IndexMode.values()) {
            if (mode.isStrictColumnar()) {
                continue;
            }
            for (IndexVersion version : List.of(LEGACY, DROPPING_VERSIONS.get(0), DROPPING_VERSIONS.get(1))) {
                String context = mode + " " + version;
                assertFalse(context, ColumnarNullPolicy.dropsNulls(mode, version));
                assertTrue(context, ColumnarNullPolicy.keepsNullSlot(mode, version, true));
                assertTrue(context, ColumnarNullPolicy.keepsNullSlot(mode, version, false));
            }
        }
    }

    public void testStrictColumnarBeforeTheVersionKeepsOnlyArrayElements() {
        for (IndexMode mode : strictColumnarModes()) {
            assertFalse(mode.toString(), ColumnarNullPolicy.dropsNulls(mode, LEGACY));
            assertTrue(mode.toString(), ColumnarNullPolicy.keepsNullSlot(mode, LEGACY, true));
            assertFalse(mode.toString(), ColumnarNullPolicy.keepsNullSlot(mode, LEGACY, false));
        }
    }

    public void testStrictColumnarFromTheVersionDropsNullsWhenTheFlagIsOn() {
        boolean flag = ColumnarNullPolicy.FEATURE_FLAG.isEnabled();
        for (IndexMode mode : strictColumnarModes()) {
            for (IndexVersion version : DROPPING_VERSIONS) {
                String context = mode + " " + version + " flag=" + flag;
                assertEquals(context, flag, ColumnarNullPolicy.dropsNulls(mode, version));
                assertEquals(context, flag == false, ColumnarNullPolicy.keepsNullSlot(mode, version, true));
                assertFalse(context, ColumnarNullPolicy.keepsNullSlot(mode, version, false));
            }
        }
    }

    public void testIndexSettingsGiveTheSameAnswer() {
        for (IndexMode mode : List.of(IndexMode.STANDARD, IndexMode.COLUMNAR)) {
            for (IndexVersion version : List.of(LEGACY, IndexVersion.current())) {
                IndexSettings settings = IndexSettingsModule.newIndexSettings(
                    "index",
                    Settings.builder()
                        .put(IndexSettings.MODE.getKey(), mode.getName())
                        .put(IndexMetadata.SETTING_VERSION_CREATED, version)
                        .build()
                );
                String context = mode + " " + version;
                assertEquals(context, ColumnarNullPolicy.dropsNulls(mode, version), ColumnarNullPolicy.dropsNulls(settings));
                for (boolean elementOfFieldArray : new boolean[] { true, false }) {
                    assertEquals(
                        context,
                        ColumnarNullPolicy.keepsNullSlot(mode, version, elementOfFieldArray),
                        ColumnarNullPolicy.keepsNullSlot(settings, elementOfFieldArray)
                    );
                }
            }
        }
    }
}
