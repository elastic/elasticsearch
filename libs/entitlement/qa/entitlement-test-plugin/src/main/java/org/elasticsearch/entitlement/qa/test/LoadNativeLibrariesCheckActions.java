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

import java.lang.invoke.MethodHandles;
import java.lang.reflect.AccessibleObject;
import java.lang.reflect.InaccessibleObjectException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

import static org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess.PLUGINS;

@SuppressWarnings({ "unused" /* called via reflection */ })
class LoadNativeLibrariesCheckActions {

    @EntitlementTest(expectedAccess = PLUGINS)
    @SuppressForbidden(reason = "tests the entitlement check on Runtime.load")
    static void runtimeLoad() {
        try {
            Runtime.getRuntime().load(FileCheckActions.readDir().resolve("libSomeLibFile.so").toString());
        } catch (UnsatisfiedLinkError ignored) {
            // The library does not exist, so we expect to fail loading it
        }
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    @SuppressForbidden(reason = "tests the entitlement check on System.load")
    static void systemLoad() {
        try {
            System.load(FileCheckActions.readDir().resolve("libSomeLibFile.so").toString());
        } catch (UnsatisfiedLinkError ignored) {
            // The library does not exist, so we expect to fail loading it
        }
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    @SuppressForbidden(reason = "tests the entitlement check on Runtime.loadLibrary")
    static void runtimeLoadLibrary() {
        try {
            Runtime.getRuntime().loadLibrary("SomeLib");
        } catch (UnsatisfiedLinkError ignored) {
            // The library does not exist, so we expect to fail loading it
        }
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    @SuppressForbidden(reason = "tests the entitlement check on System.loadLibrary")
    static void systemLoadLibrary() {
        try {
            System.loadLibrary("SomeLib");
        } catch (UnsatisfiedLinkError ignored) {
            // The library does not exist, so we expect to fail loading it
        }
    }

    // sun.misc.Unsafe gives the same power as native code, so private access to it needs the same entitlement.

    @EntitlementTest(expectedAccess = PLUGINS)
    @SuppressForbidden(reason = "tests the entitlement check on private access to Unsafe")
    static void unsafeFieldSetAccessible() throws Exception {
        unsafeClass().getDeclaredField("theUnsafe").setAccessible(true);
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    @SuppressForbidden(reason = "tests the entitlement check on private access to Unsafe")
    static void unsafeFieldTrySetAccessible() throws Exception {
        unsafeClass().getDeclaredField("theUnsafe").trySetAccessible();
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    @SuppressForbidden(reason = "tests the entitlement check on private access to Unsafe")
    static void unsafeConstructorSetAccessible() throws Exception {
        unsafeClass().getDeclaredConstructor().setAccessible(true);
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    @SuppressForbidden(reason = "tests the entitlement check on private access to Unsafe")
    static void unsafeArraySetAccessible() throws Exception {
        AccessibleObject.setAccessible(new AccessibleObject[] { unsafeClass().getDeclaredField("theUnsafe") }, true);
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void unsafePrivateLookupIn() throws Exception {
        // privateLookupIn needs the caller's module to read the target's module
        LoadNativeLibrariesCheckActions.class.getModule().addReads(unsafeClass().getModule());
        MethodHandles.privateLookupIn(unsafeClass(), MethodHandles.lookup());
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void unsafeConstructorForSerialization() throws Exception {
        Class<?> factoryClass = Class.forName("sun.reflect.ReflectionFactory");
        Object factory = factoryClass.getMethod("getReflectionFactory").invoke(null);
        try {
            factoryClass.getMethod("newConstructorForSerialization", Class.class).invoke(factory, unsafeClass());
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof Exception cause) {
                throw cause;
            }
            throw e;
        }
    }

    // jdk.internal.misc is only open to non-modular code. In a modular plugin the entitlement
    // check still runs first, and when it passes the module system refuses the access.

    @EntitlementTest(expectedAccess = PLUGINS)
    @SuppressForbidden(reason = "tests the entitlement check on private access to Unsafe")
    static void internalUnsafeFieldSetAccessible() throws Exception {
        try {
            Class.forName("jdk.internal.misc.Unsafe").getDeclaredField("theUnsafe").setAccessible(true);
        } catch (InaccessibleObjectException ignored) {
            // Entitled, but refused by the module system
        }
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void internalUnsafeGetUnsafe() throws Exception {
        Method getUnsafe = Class.forName("jdk.internal.misc.Unsafe").getMethod("getUnsafe");
        try {
            getUnsafe.invoke(null);
        } catch (IllegalAccessException e) {
            // A modular plugin cannot reach the method at all, so check the field there
            internalUnsafeFieldSetAccessible();
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof Exception cause) {
                throw cause;
            }
            throw e;
        }
    }

    private static Class<?> unsafeClass() throws ClassNotFoundException {
        return Class.forName("sun.misc.Unsafe");
    }

    private LoadNativeLibrariesCheckActions() {}
}
