/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement.qa.test;

import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.entitlement.qa.entitled.EntitledPlugin;

import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

import static org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess.ALWAYS_ALLOWED;
import static org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess.ES_MODULES_ONLY;
import static org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess.PLUGINS;

/**
 * Actions that read and write single system properties.
 * They are in their own class so that a test suite can ask for just these.
 */
@SuppressForbidden(reason = "testing entitlements")
@SuppressWarnings({ "unused" /* called via reflection */ })
class SystemPropertiesActions {

    @EntitlementTest(expectedAccess = PLUGINS, isExpectedNoOp = true)
    static boolean setSystemProperty() {
        return setThenClearSystemProperty("es.entitlements.checkSetSystemProperty");
    }

    /**
     * Sets a property that no test policy lists, so only the entitlement to write all system properties allows it.
     * Only modules can have that entitlement.
     */
    @EntitlementTest(expectedAccess = ES_MODULES_ONLY, isExpectedNoOp = true)
    static boolean setUnlistedSystemProperty() {
        return setThenClearSystemProperty("es.entitlements.checkSetUnlistedSystemProperty");
    }

    /**
     * Returns whether the property was set.
     */
    private static boolean setThenClearSystemProperty(String name) {
        System.setProperty(name, "true");
        boolean changed = System.getProperty(name) != null;
        if (changed) {
            System.clearProperty(name);
        }
        return changed;
    }

    @EntitlementTest(expectedAccess = PLUGINS, isExpectedDefaultNull = true)
    static String clearSystemProperty() {
        EntitledPlugin.selfTest(); // TODO: find a better home
        return System.clearProperty("es.entitlements.checkClearSystemProperty");
    }

    @EntitlementTest(expectedAccess = ALWAYS_ALLOWED)
    static void readThroughSystemProperties() {
        String name = "java.version";
        if (Objects.equals(System.getProperties().getProperty(name), System.getProperty(name)) == false) {
            throw new IllegalStateException("System.getProperties() does not show the real system properties");
        }
    }

    /**
     * Only the entitlement to write all system properties allows a write through {@link System#getProperties()}.
     * Only modules can have that entitlement.
     */
    @EntitlementTest(expectedAccess = ES_MODULES_ONLY, isExpectedNoOp = true)
    static boolean writeThroughSystemProperties() {
        String name = "es.entitlements.checkWriteThroughSystemProperties";
        Properties properties = System.getProperties();
        properties.setProperty(name, "true");
        boolean written = System.getProperty(name) != null;
        properties.remove(name);
        return written;
    }

    @EntitlementTest(expectedAccess = ES_MODULES_ONLY, isExpectedNoOp = true)
    static boolean writeThroughSystemPropertiesCollections() {
        // this must be a property that already exists, because code that is denied cannot add one
        String name = "java.vendor.url";
        String original = System.getProperty(name);
        Properties properties = System.getProperties();
        boolean changed = false;

        for (Map.Entry<Object, Object> entry : properties.entrySet()) {
            if (name.equals(entry.getKey())) {
                entry.setValue("changed");
            }
        }
        changed |= restoreSystemProperty(properties, name, original);

        properties.keySet().remove(name);
        changed |= restoreSystemProperty(properties, name, original);

        properties.values().remove(original);
        changed |= restoreSystemProperty(properties, name, original);

        Iterator<Object> keys = properties.keySet().iterator();
        while (keys.hasNext()) {
            if (name.equals(keys.next())) {
                keys.remove();
            }
        }
        changed |= restoreSystemProperty(properties, name, original);

        return changed;
    }

    /**
     * Puts the property back if it was changed, and returns whether it was changed.
     */
    private static boolean restoreSystemProperty(Properties properties, String name, String original) {
        if (original.equals(System.getProperty(name))) {
            return false;
        }
        properties.setProperty(name, original);
        return true;
    }
}
