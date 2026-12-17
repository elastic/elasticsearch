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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Tests for {@link SystemPropertiesView}.
 * <p>
 * This is not in the bridge package, for the reason given in {@link BridgeUtilTests}.
 */
public class SystemPropertiesViewTests extends ESTestCase {

    /**
     * The view must override every public method of {@link Properties}.
     * A method that is not overridden would use the empty state of the view, not the real properties.
     * This fails when a new JDK adds a method, which is the reminder to override it.
     */
    public void testOverridesEveryMethod() throws NoSuchMethodException {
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

    public void testReadsShowTheRealProperties() {
        Properties real = realProperties();
        Properties view = new SystemPropertiesView(() -> real);

        assertEquals("value", view.getProperty("existing"));
        assertEquals(Set.of("existing"), view.stringPropertyNames());
        assertEquals(Set.of("existing"), view.keySet());
        assertTrue(view.values().contains("value"));
        assertEquals(real.entrySet(), view.entrySet());

        // a later change to the real properties must show through the view
        real.setProperty("later", "value");
        assertEquals("value", view.getProperty("later"));
        assertEquals(2, view.size());
    }

    /**
     * For a key that is set, these methods only read on a real {@link Properties} object,
     * so the view must return the value. For a key that is not set they would write, so they must not.
     */
    public void testPutIfAbsentAndComputeIfAbsentReturnTheValue() {
        Properties real = realProperties();
        Properties view = new SystemPropertiesView(() -> real);

        assertEquals("value", view.putIfAbsent("existing", "other"));
        assertEquals("value", view.computeIfAbsent("existing", key -> "other"));
        assertNull(view.putIfAbsent("missing", "other"));
        assertNull(view.computeIfAbsent("missing", key -> "other"));

        assertEquals(realProperties(), real);
    }

    public void testWritesAreIgnored() throws Exception {
        Properties real = realProperties();
        Properties view = new SystemPropertiesView(() -> real);

        assertNull(view.setProperty("existing", "other"));
        assertNull(view.put("added", "other"));
        assertNull(view.remove("existing"));
        assertFalse(view.remove("existing", "value"));
        assertFalse(view.replace("existing", "value", "other"));
        assertNull(view.replace("existing", "other"));
        assertNull(view.compute("existing", (key, value) -> "other"));
        assertNull(view.computeIfPresent("existing", (key, value) -> "other"));
        assertNull(view.merge("existing", "other", (oldValue, newValue) -> "other"));
        view.putAll(Map.of("added", "other"));
        view.clear();
        view.replaceAll((key, value) -> "other");
        view.load(new StringReader("added=other"));

        assertEquals(realProperties(), real);
    }

    /**
     * A remove through the key set, the values or the entry set must change nothing and must not throw.
     */
    public void testWritesThroughCollectionsAreIgnored() {
        Properties real = realProperties();
        Properties view = new SystemPropertiesView(() -> real);

        for (var collection : List.of(view.keySet(), view.values(), view.entrySet())) {
            assertFalse(collection.removeAll(List.copyOf(collection)));
            assertFalse(collection.retainAll(List.of()));
            assertFalse(collection.removeIf(element -> true));
            collection.clear();
            Iterator<?> iterator = collection.iterator();
            iterator.next();
            iterator.remove();
        }
        assertFalse(view.keySet().remove("existing"));
        assertFalse(view.values().remove("value"));
        assertFalse(view.entrySet().remove(Map.entry("existing", "value")));
        for (Map.Entry<Object, Object> entry : view.entrySet()) {
            assertEquals("value", entry.setValue("other"));
        }

        assertEquals(realProperties(), real);
    }

    /**
     * An add to these collections throws on a real {@link Properties} object, so it throws on the view too.
     */
    public void testAddsToCollectionsThrow() {
        Properties real = realProperties();
        Properties view = new SystemPropertiesView(() -> real);

        expectThrows(UnsupportedOperationException.class, () -> real.keySet().add("added"));
        expectThrows(UnsupportedOperationException.class, () -> view.keySet().add("added"));
        expectThrows(UnsupportedOperationException.class, () -> view.values().add("added"));
        expectThrows(UnsupportedOperationException.class, () -> view.entrySet().add(Map.entry("added", "other")));

        assertEquals(realProperties(), real);
    }

    /**
     * Serializing the view must not show the supplier of the real properties to the stream,
     * and what is read back must be a plain copy.
     */
    @SuppressForbidden(reason = "tests what Java serialization does with the view")
    public void testSerializesAsCopy() throws Exception {
        Properties real = realProperties();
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

    private static Properties realProperties() {
        Properties properties = new Properties();
        properties.setProperty("existing", "value");
        return properties;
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
}
