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

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.TimeZone;

import javax.xml.parsers.SAXParserFactory;

import static org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess.ALWAYS_ALLOWED;
import static org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess.ALWAYS_DENIED;
import static org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess.ES_MODULES_ONLY;
import static org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess.PLUGINS;

@SuppressForbidden(reason = "testing entitlements")
@SuppressWarnings({ "unused" /* called via reflection */ })
class JvmActions {

    // The system property tests below are tested with their own policies, because two entitlements allow writes.
    // One lists the properties that may be written, and the other allows writing all of them.

    @EntitlementTest(expectedAccess = PLUGINS, isExpectedNoOp = true, testedWithOwnPolicy = true)
    static boolean setSystemProperty() {
        return setThenClearSystemProperty("es.entitlements.checkSetSystemProperty");
    }

    /**
     * Sets a property that no test policy lists, so only the entitlement for all properties allows it.
     */
    @EntitlementTest(expectedAccess = PLUGINS, isExpectedNoOp = true, testedWithOwnPolicy = true)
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

    @EntitlementTest(expectedAccess = PLUGINS, isExpectedDefaultNull = true, testedWithOwnPolicy = true)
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

    @EntitlementTest(expectedAccess = PLUGINS, isExpectedNoOp = true, testedWithOwnPolicy = true)
    static boolean writeThroughSystemProperties() {
        String name = "es.entitlements.checkWriteThroughSystemProperties";
        Properties properties = System.getProperties();
        properties.setProperty(name, "true");
        boolean written = System.getProperty(name) != null;
        properties.remove(name);
        return written;
    }

    @EntitlementTest(expectedAccess = PLUGINS, isExpectedNoOp = true, testedWithOwnPolicy = true)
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

    @EntitlementTest(expectedAccess = ALWAYS_DENIED)
    static void setSystemProperties() {
        System.setProperties(System.getProperties());
    }

    @EntitlementTest(expectedAccess = ALWAYS_DENIED, isExpectedNoOp = true)
    static boolean setDefaultLocale() {
        Locale original = Locale.getDefault();
        Locale target = original.equals(Locale.CANADA_FRENCH) ? Locale.GERMAN : Locale.CANADA_FRENCH;
        Locale.setDefault(target);
        boolean changed = original.equals(Locale.getDefault()) == false;
        if (changed) {
            Locale.setDefault(original);
        }
        return changed;
    }

    @EntitlementTest(expectedAccess = ALWAYS_DENIED, isExpectedNoOp = true)
    static boolean setDefaultLocaleForCategory() {
        Locale original = Locale.getDefault(Locale.Category.DISPLAY);
        Locale target = original.equals(Locale.CANADA_FRENCH) ? Locale.GERMAN : Locale.CANADA_FRENCH;
        Locale.setDefault(Locale.Category.DISPLAY, target);
        boolean changed = original.equals(Locale.getDefault(Locale.Category.DISPLAY)) == false;
        if (changed) {
            Locale.setDefault(Locale.Category.DISPLAY, original);
        }
        return changed;
    }

    @EntitlementTest(expectedAccess = ALWAYS_DENIED)
    static void setDefaultTimeZone() {
        TimeZone.setDefault(TimeZone.getDefault());
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void createClassLoader() throws IOException {
        try (var classLoader = new URLClassLoader("test", new URL[0], RestEntitlementsCheckAction.class.getClassLoader())) {
            // intentionally empty, just let the loader close
        }
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void createClassLoaderNewInstance1() throws IOException {
        try (var classLoader = URLClassLoader.newInstance(new URL[0])) {
            // intentionally empty, just let the loader close
        }
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void createClassLoaderNewInstance2() throws IOException {
        try (var classLoader = URLClassLoader.newInstance(new URL[0], RestEntitlementsCheckAction.class.getClassLoader())) {
            // intentionally empty, just let the loader close
        }
    }

    @EntitlementTest(expectedAccess = ALWAYS_DENIED)
    static void createLogManager() {
        new java.util.logging.LogManager() {};
    }

    @EntitlementTest(expectedAccess = ALWAYS_DENIED)
    static void thread$$setDefaultUncaughtExceptionHandler() {
        Thread.setDefaultUncaughtExceptionHandler(Thread.getDefaultUncaughtExceptionHandler());
    }

    @EntitlementTest(expectedAccess = ES_MODULES_ONLY, expectedExceptionIfDenied = IllegalAccessException.class)
    static void defineClass() throws IllegalAccessException {
        MethodHandles.lookup().defineClass(new byte[0]);
    }

    @EntitlementTest(expectedAccess = ES_MODULES_ONLY, expectedExceptionIfDenied = IllegalAccessException.class)
    static void defineHiddenClass() throws IllegalAccessException {
        MethodHandles.lookup().defineHiddenClass(new byte[0], false);
    }

    @EntitlementTest(expectedAccess = ES_MODULES_ONLY, expectedExceptionIfDenied = IllegalAccessException.class)
    static void defineHiddenClassWithClassData() throws IllegalAccessException {
        MethodHandles.lookup().defineHiddenClassWithClassData(new byte[0], "data", false);
    }

    @EntitlementTest(expectedAccess = ALWAYS_ALLOWED)
    static void useJavaXmlParser() {
        // java.xml is part of the jdk, but not a system module. this checks it's actually usable
        // as it needs to read classes from the jdk which is not generally allowed
        SAXParserFactory.newInstance();
    }

    private JvmActions() {}
}
