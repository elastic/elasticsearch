/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement;

import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.entitlement.bridge.SystemPropertiesView;
import org.elasticsearch.entitlement.bridge.Util;
import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.io.StringReader;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Supplier;

import static org.elasticsearch.entitlement.BridgeUtilTests.MockSensitiveClass.mockSensitiveMethod;

/**
 * Note: this is not in the bridge package because that is a uniquely bad one to use for tests.
 * Since:
 * <ol>
 *     <li>
 *         we must patch the bridge module into {@code java.base} for it to be reachable
 *         from JDK methods,
 *     </li>
 *     <li>
 *         the bridge module exports {@code org.elasticsearch.entitlement.bridge}, and
 *     </li>
 *     <li>
 *         Java forbids split packages
 *     </li>
 * </ol>
 *
 * ...therefore, we'll be unable to load any tests in the {@code org.elasticsearch.entitlement.bridge}
 * package from the classpath.
 * <p>
 * Hence, we put this test in another package. It's still accessible during testing, though,
 * because we export the bridge to `ALL-UNNAMED` anyway.
 */
public class BridgeUtilTests extends ESTestCase {

    public void testCallerClass() {
        assertEquals(BridgeUtilTests.class, mockSensitiveMethod());
    }

    /**
     * The view must override every public method of {@link Properties}.
     * A method that is not overridden would use the empty state of the view, not the real properties.
     * This fails when a new JDK adds a method, which is the reminder to override it.
     */
    public void testSystemPropertiesViewOverridesEveryMethod() throws NoSuchMethodException {
        Set<String> objectMethodsToOverride = Set.of("equals", "hashCode", "toString");
        List<String> missing = new ArrayList<>();
        for (Method method : Properties.class.getMethods()) {
            int modifiers = method.getModifiers();
            if (Modifier.isStatic(modifiers) || Modifier.isFinal(modifiers)) {
                continue;
            }
            if (method.getDeclaringClass() == Object.class && objectMethodsToOverride.contains(method.getName()) == false) {
                continue;
            }
            // the lookup on the view finds the view's own method only if the view overrides it
            Method onView = SystemPropertiesView.class.getMethod(method.getName(), method.getParameterTypes());
            if (onView.getDeclaringClass() != SystemPropertiesView.class) {
                missing.add(method.toString());
            }
        }
        assertEquals("methods of Properties that the view does not override", List.of(), missing);
    }

    /**
     * Reads through the view must show the real properties, and writes through it must change nothing.
     */
    public void testSystemPropertiesViewReadsAndIgnoresWrites() throws Exception {
        Properties real = new Properties();
        real.setProperty("existing", "value");
        Properties view = new SystemPropertiesView(() -> real);

        assertEquals("value", view.getProperty("existing"));
        assertEquals(Set.of("existing"), view.stringPropertyNames());

        // for a key that is set, these only read on a real Properties object, so they must return the value
        assertEquals("value", view.putIfAbsent("existing", "other"));
        assertEquals("value", view.computeIfAbsent("existing", key -> "other"));
        assertNull(view.putIfAbsent("missing", "other"));
        assertNull(view.computeIfAbsent("missing", key -> "other"));

        assertNull(view.setProperty("existing", "other"));
        assertNull(view.put("added", "other"));
        assertNull(view.remove("existing"));
        view.putAll(Map.of("added", "other"));
        view.clear();
        view.replaceAll((key, value) -> "other");
        view.load(new StringReader("added=other"));
        assertFalse(view.keySet().remove("existing"));
        assertFalse(view.values().remove("value"));
        view.entrySet().clear();
        for (Map.Entry<Object, Object> entry : view.entrySet()) {
            assertEquals("value", entry.setValue("other"));
        }

        Properties expected = new Properties();
        expected.setProperty("existing", "value");
        assertEquals(expected, real);
    }

    /**
     * Serializing the view must not show the supplier of the real properties to the stream,
     * and what is read back must be a plain copy.
     */
    @SuppressForbidden(reason = "tests what Java serialization does with the view")
    public void testSystemPropertiesViewSerializesAsCopy() throws Exception {
        Properties real = new Properties();
        real.setProperty("existing", "value");
        Properties view = new SystemPropertiesView(() -> real);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (SupplierRecordingStream out = new SupplierRecordingStream(bytes)) {
            out.writeObject(view);
            assertEquals(List.of(), out.suppliersSeen);
        }

        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            Object copy = in.readObject();
            assertEquals(Properties.class, copy.getClass());
            assertEquals(real, copy);
            assertNotSame(real, copy);
        }
    }

    /**
     * An object stream that records every {@link Supplier} it is asked to write.
     * Code can use a stream like this to get hold of objects inside the object being written.
     */
    @SuppressForbidden(reason = "tests what Java serialization does with the view")
    private static class SupplierRecordingStream extends ObjectOutputStream {
        final List<Object> suppliersSeen = new ArrayList<>();

        SupplierRecordingStream(OutputStream out) throws IOException {
            super(out);
            enableReplaceObject(true);
        }

        @Override
        protected Object replaceObject(Object obj) {
            if (obj instanceof Supplier<?>) {
                suppliersSeen.add(obj);
            }
            return obj;
        }
    }

    /**
     * A separate class so the stack walk can discern the sensitive method's own class
     * from that of its caller.
     */
    static class MockSensitiveClass {
        public static Class<?> mockSensitiveMethod() {
            return Util.getCallerClass();
        }
    }

}
