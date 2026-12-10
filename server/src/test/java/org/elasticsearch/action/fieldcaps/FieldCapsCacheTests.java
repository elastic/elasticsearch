/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.fieldcaps;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;

import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class FieldCapsCacheTests extends ESTestCase {

    public void testKey() {
        FieldCapsCache cache = new FieldCapsCache();
        FieldCapsCache.Key key = new FieldCapsCache.Key("uuid", 2, 3, new String[] { "_index" }, new String[] { "-nested" }, true);
        FieldCapabilitiesIndexResponse response = response(2, 3);
        cache.put(key, response);

        assertSame(response, cache.get(key));
        assertNull(cache.get(new FieldCapsCache.Key("other", 2, 3, key.fields(), key.filters(), true)));
        assertNull(cache.get(new FieldCapsCache.Key("uuid", 1, 3, key.fields(), key.filters(), true)));
        assertNull(cache.get(new FieldCapsCache.Key("uuid", 2, 4, key.fields(), key.filters(), true)));
        assertNull(cache.get(new FieldCapsCache.Key("uuid", 2, 3, new String[] { "other" }, key.filters(), true)));
        assertNull(cache.get(new FieldCapsCache.Key("uuid", 2, 3, key.fields(), new String[0], true)));
        assertNull(cache.get(new FieldCapsCache.Key("uuid", 2, 3, key.fields(), key.filters(), false)));
    }

    public void testUsesResponseVersions() {
        FieldCapsCache cache = new FieldCapsCache();
        FieldCapsCache.Key key = new FieldCapsCache.Key("uuid", 1, 1, new String[] { "_index" }, new String[0], true);
        FieldCapabilitiesIndexResponse response = response(2, 3);
        cache.put(key, response);

        assertNull(cache.get(key));
        assertSame(response, cache.get(new FieldCapsCache.Key("uuid", 2, 3, key.fields(), key.filters(), true)));
    }

    public void testNewerVersionReplacesStaleEntry() {
        FieldCapsCache cache = new FieldCapsCache();
        String[] fields = new String[] { "_index", "message" };
        String[] filters = new String[] { "-nested" };
        FieldCapsCache.Key oldKey = new FieldCapsCache.Key("uuid", 1, 1, fields, filters, true);
        FieldCapabilitiesIndexResponse oldResponse = response(1, 1);
        cache.put(oldKey, oldResponse);
        assertSame(oldResponse, cache.get(oldKey));

        long newSettingsVersion = randomBoolean() ? 1 : 2;
        long newMappingVersion = newSettingsVersion == 1 ? 2 : randomIntBetween(1, 2);
        FieldCapsCache.Key newKey = new FieldCapsCache.Key("uuid", newSettingsVersion, newMappingVersion, fields, filters, true);
        assertThat(newKey.slot(), equalTo(oldKey.slot()));
        FieldCapabilitiesIndexResponse newResponse = response(newSettingsVersion, newMappingVersion);
        cache.put(newKey, newResponse);

        assertSame(newResponse, cache.get(newKey));
        assertNull(cache.get(oldKey));
    }

    public void testUsesResponseNestedRuntimeFieldsDecision() {
        FieldCapsCache cache = new FieldCapsCache();
        boolean keyDecision = randomBoolean();
        FieldCapsCache.Key key = new FieldCapsCache.Key(
            "uuid",
            2,
            3,
            new String[] { "items.calc" },
            new String[] { "-nested" },
            keyDecision
        );
        FieldCapabilitiesIndexResponse response = response(mappingHash(keyDecision == false), 2, 3);
        cache.put(key, response);

        assertNull(cache.get(key));
        assertSame(response, cache.get(new FieldCapsCache.Key("uuid", 2, 3, key.fields(), key.filters(), keyDecision == false)));
    }

    public void testKeepsKeyNestedRuntimeFieldsDecisionWhenResponseAgrees() {
        FieldCapsCache cache = new FieldCapsCache();
        boolean decision = randomBoolean();
        FieldCapsCache.Key key = new FieldCapsCache.Key("uuid", 2, 3, new String[] { "items.calc" }, new String[] { "-nested" }, decision);
        FieldCapabilitiesIndexResponse response = response(mappingHash(decision), 2, 3);
        cache.put(key, response);

        assertSame(response, cache.get(key));
        assertNull(cache.get(new FieldCapsCache.Key("uuid", 2, 3, key.fields(), key.filters(), decision == false)));
    }

    private static String mappingHash(boolean keepsNestedRuntimeFields) {
        return "sha" + (keepsNestedRuntimeFields ? FieldCapabilitiesFetcher.NESTED_RUNTIME_FIELDS_HASH_SUFFIX : "");
    }

    private static FieldCapabilitiesIndexResponse response(long settingsVersion, long mappingVersion) {
        return response(null, settingsVersion, mappingVersion);
    }

    private static FieldCapabilitiesIndexResponse response(String indexMappingHash, long settingsVersion, long mappingVersion) {
        return new FieldCapabilitiesIndexResponse(
            "index",
            indexMappingHash,
            Map.of(),
            true,
            IndexMode.STANDARD,
            1,
            0,
            settingsVersion,
            mappingVersion,
            null
        );
    }
}
