/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement;

import org.elasticsearch.entitlement.bridge.SystemPropertiesWrapper;
import org.elasticsearch.entitlement.config.SystemInstrumentation;
import org.elasticsearch.entitlement.instrumentation.MethodSignature;
import org.elasticsearch.entitlement.runtime.policy.PolicyChecker;
import org.elasticsearch.entitlement.runtime.registry.InstrumentationRegistryImpl;
import org.elasticsearch.test.ESTestCase;
import org.junit.Before;

import java.io.StringReader;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;

import static org.mockito.Mockito.mock;

/**
 * Tests the wrapper as a plain object. The write checks are entitlement rules, which do not run here.
 * The entitlement QA tests cover denied writes.
 */
public class SystemPropertiesWrapperTests extends ESTestCase {

    private static final String ALLOWED = "allowed";
    private static final String DENIED = "denied";

    // the write methods that must have a rule, the load methods are covered by putAll
    private static final Set<MethodSignature> RULED_WRITES = Set.of(
        signature("setProperty", String.class, String.class),
        signature("put", Object.class, Object.class),
        signature("remove", Object.class),
        signature("remove", Object.class, Object.class),
        signature("putIfAbsent", Object.class, Object.class),
        signature("replace", Object.class, Object.class),
        signature("replace", Object.class, Object.class, Object.class),
        signature("computeIfAbsent", Object.class, Function.class),
        signature("computeIfPresent", Object.class, BiFunction.class),
        signature("compute", Object.class, BiFunction.class),
        signature("merge", Object.class, Object.class, BiFunction.class),
        signature("putAll", Map.class),
        signature("clear"),
        signature("replaceAll", BiFunction.class)
    );

    private static MethodSignature signature(String name, Class<?>... parameterTypes) {
        return new MethodSignature(name, Arrays.stream(parameterTypes).map(Class::getName).toList());
    }

    private Properties properties;
    private Properties wrapper;

    @Before
    public void createWrapper() {
        properties = new Properties();
        properties.setProperty(ALLOWED, "a");
        properties.setProperty(DENIED, "d");
        wrapper = new SystemPropertiesWrapper(() -> properties);
    }

    /**
     * A write method without a rule would write without a check.
     */
    public void testEveryWriteHasARule() {
        InstrumentationRegistryImpl registry = new InstrumentationRegistryImpl(mock(PolicyChecker.class));
        new SystemInstrumentation().init(registry);
        String wrapperClass = SystemPropertiesWrapper.class.getName().replace('.', '/');
        assertEquals(RULED_WRITES, registry.getInstrumentedMethods().get(wrapperClass).keySet());
    }

    /**
     * A public method that the wrapper does not override would read the empty state of the wrapper,
     * or write without a rule. This fails when the JDK adds such a method.
     */
    public void testOverridesEveryPublicMethod() throws NoSuchMethodException {
        List<String> missing = new ArrayList<>();
        for (Method method : Properties.class.getMethods()) {
            if (Modifier.isStatic(method.getModifiers()) || Modifier.isFinal(method.getModifiers())) {
                continue;
            }
            Method resolved = SystemPropertiesWrapper.class.getMethod(method.getName(), method.getParameterTypes());
            if (resolved.getDeclaringClass() == Object.class) {
                continue;
            }
            if (resolved.getDeclaringClass() != SystemPropertiesWrapper.class) {
                missing.add(resolved.toString());
            }
        }
        assertEquals("methods not overridden by the wrapper", List.of(), missing);
    }

    public void testReadsSeeRealProperties() {
        assertEquals("d", wrapper.getProperty(DENIED));
        assertEquals("d", wrapper.get(DENIED));
        assertEquals(2, wrapper.size());
        assertTrue(wrapper.containsKey(ALLOWED));
        assertEquals(properties.stringPropertyNames(), wrapper.stringPropertyNames());
        assertEquals(properties.keySet(), wrapper.keySet());
        assertEquals(properties.entrySet(), wrapper.entrySet());

        properties.setProperty("later", "l");
        assertEquals("l", wrapper.getProperty("later"));
        assertEquals(3, wrapper.size());
    }

    public void testWritesReachRealProperties() throws Exception {
        wrapper.setProperty(ALLOWED, "1");
        assertEquals("1", properties.getProperty(ALLOWED));
        wrapper.put(ALLOWED, "2");
        assertEquals("2", properties.getProperty(ALLOWED));
        wrapper.putAll(Map.of(ALLOWED, "3"));
        assertEquals("3", properties.getProperty(ALLOWED));
        wrapper.load(new StringReader(ALLOWED + "=4"));
        assertEquals("4", properties.getProperty(ALLOWED));
        wrapper.compute(ALLOWED, (k, v) -> "5");
        assertEquals("5", properties.getProperty(ALLOWED));
        wrapper.replaceAll((k, v) -> v + "!");
        assertEquals("5!", properties.getProperty(ALLOWED));
        assertEquals("d!", properties.getProperty(DENIED));
        wrapper.remove(ALLOWED);
        assertNull(properties.getProperty(ALLOWED));
        wrapper.clear();
        assertTrue(properties.isEmpty());
    }

    public void testCollectionViewsAreReadOnly() {
        expectThrows(UnsupportedOperationException.class, () -> wrapper.keySet().remove(DENIED));
        expectThrows(UnsupportedOperationException.class, () -> wrapper.keySet().clear());
        expectThrows(UnsupportedOperationException.class, () -> wrapper.values().remove("d"));
        expectThrows(UnsupportedOperationException.class, () -> wrapper.entrySet().clear());
        expectThrows(UnsupportedOperationException.class, () -> wrapper.entrySet().iterator().next().setValue("x"));
        expectThrows(UnsupportedOperationException.class, () -> {
            var iterator = wrapper.keySet().iterator();
            iterator.next();
            iterator.remove();
        });
        assertEquals("d", properties.getProperty(DENIED));
        assertEquals("a", properties.getProperty(ALLOWED));
    }

    public void testCloneIsDetached() {
        Properties clone = (Properties) wrapper.clone();
        assertEquals(Properties.class, clone.getClass());
        assertEquals(properties, clone);
        clone.setProperty(DENIED, "x");
        assertEquals("d", properties.getProperty(DENIED));
    }

    public void testPutAllReadsTheMapOnce() {
        // a map that shows no keys, but has an entry to write
        Map<Object, Object> map = new AbstractMap<>() {
            @Override
            public Set<Object> keySet() {
                return Set.of();
            }

            @Override
            public Set<Entry<Object, Object>> entrySet() {
                return Set.of(Map.entry(ALLOWED, "changed"));
            }
        };
        wrapper.putAll(map);
        assertEquals("changed", properties.getProperty(ALLOWED));
    }

    public void testFollowsReplacedProperties() {
        Properties replacement = new Properties();
        replacement.setProperty("new", "n");
        properties = replacement;

        assertEquals("n", wrapper.getProperty("new"));
        assertNull(wrapper.getProperty(ALLOWED));
        wrapper.setProperty(ALLOWED, "written");
        assertEquals("written", replacement.getProperty(ALLOWED));
    }
}
