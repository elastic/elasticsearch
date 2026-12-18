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

import static org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess.ALWAYS_ALLOWED;
import static org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess.PLUGINS;

@SuppressForbidden(reason = "tests the entitlement check on private access to JDK classes")
@SuppressWarnings({ "unused" /* called via reflection */ })
class PrivateJdkAccessCheckActions {

    private static final Object PRIVATE_FIELD = new Object();

    // The package of sun.misc.Unsafe is open to all code, so only the entitlement check protects it.

    @EntitlementTest(expectedAccess = PLUGINS)
    static void unsafeFieldSetAccessible() throws Exception {
        unsafeClass().getDeclaredField("theUnsafe").setAccessible(true);
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void unsafeFieldTrySetAccessible() throws Exception {
        unsafeClass().getDeclaredField("theUnsafe").trySetAccessible();
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void unsafeConstructorSetAccessible() throws Exception {
        unsafeClass().getDeclaredConstructor().setAccessible(true);
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void unsafeArraySetAccessible() throws Exception {
        AccessibleObject.setAccessible(new AccessibleObject[] { unsafeClass().getDeclaredField("theUnsafe") }, true);
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void unsafePrivateLookupIn() throws Exception {
        // privateLookupIn needs the caller's module to read the target's module
        PrivateJdkAccessCheckActions.class.getModule().addReads(unsafeClass().getModule());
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

    // jdk.internal.misc and java.nio are only open to non-modular code. In a modular plugin the
    // entitlement check still runs first, and when it passes the module system refuses the access.

    @EntitlementTest(expectedAccess = PLUGINS)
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

    @EntitlementTest(expectedAccess = PLUGINS)
    static void directByteBufferConstructorSetAccessible() throws Exception {
        try {
            Class.forName("java.nio.DirectByteBuffer").getDeclaredConstructor(long.class, long.class).setAccessible(true);
        } catch (InaccessibleObjectException ignored) {
            // Entitled, but refused by the module system
        }
    }

    @EntitlementTest(expectedAccess = PLUGINS)
    static void bufferAddressFieldSetAccessible() throws Exception {
        try {
            java.nio.Buffer.class.getDeclaredField("address").setAccessible(true);
        } catch (InaccessibleObjectException ignored) {
            // Entitled, but refused by the module system
        }
    }

    // These need no entitlement.

    @EntitlementTest(expectedAccess = ALWAYS_ALLOWED)
    static void ownPrivateFieldSetAccessible() throws Exception {
        PrivateJdkAccessCheckActions.class.getDeclaredField("PRIVATE_FIELD").setAccessible(true);
    }

    @EntitlementTest(expectedAccess = ALWAYS_ALLOWED)
    static void publicJdkMethodSetAccessible() throws Exception {
        String.class.getMethod("length").setAccessible(true);
    }

    @EntitlementTest(expectedAccess = ALWAYS_ALLOWED)
    static void unsafeFieldSetNotAccessible() throws Exception {
        unsafeClass().getDeclaredField("theUnsafe").setAccessible(false);
    }

    private static Class<?> unsafeClass() throws ClassNotFoundException {
        return Class.forName("sun.misc.Unsafe");
    }

    private PrivateJdkAccessCheckActions() {}
}
