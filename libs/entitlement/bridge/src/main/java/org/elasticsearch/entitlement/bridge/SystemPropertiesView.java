/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement.bridge;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.Reader;
import java.io.Serial;
import java.io.Writer;
import java.nio.charset.Charset;
import java.util.AbstractCollection;
import java.util.Collection;
import java.util.Enumeration;
import java.util.Iterator;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * A read-only view of the system properties.
 * <p>
 * Code that may not write all system properties gets this object from {@link System#getProperties()}.
 * Reads go to the real system properties. Every write does nothing and does not throw.
 * This is the same as {@link System#setProperty(String, String)}, which returns null when it is not allowed.
 * <p>
 * Every public method of {@link Properties} must be overridden here. A method that is not
 * overridden would use the empty state of this object.
 */
@SuppressWarnings("serial")
public final class SystemPropertiesView extends Properties {

    // transient so that serializing this object cannot hand the supplier to other code
    private final transient Supplier<Properties> properties;

    /**
     * @param properties returns the real system properties, asked on every call because they can be replaced
     */
    public SystemPropertiesView(Supplier<Properties> properties) {
        this.properties = properties;
    }

    private Properties properties() {
        return properties.get();
    }

    // writes change nothing, and return what a call that changed nothing would return

    @Override
    public Object setProperty(String key, String value) {
        return null;
    }

    @Override
    public Object put(Object key, Object value) {
        return null;
    }

    @Override
    public Object remove(Object key) {
        return null;
    }

    @Override
    public boolean remove(Object key, Object value) {
        return false;
    }

    /**
     * Returns the current value, as the real method does for a key that is already set. Never writes.
     */
    @Override
    public Object putIfAbsent(Object key, Object value) {
        return properties().get(key);
    }

    @Override
    public boolean replace(Object key, Object oldValue, Object newValue) {
        return false;
    }

    @Override
    public Object replace(Object key, Object value) {
        return null;
    }

    /**
     * Returns the current value, as the real method does for a key that is already set. Never writes.
     */
    @Override
    public Object computeIfAbsent(Object key, Function<? super Object, ?> mappingFunction) {
        return properties().get(key);
    }

    @Override
    public Object computeIfPresent(Object key, BiFunction<? super Object, ? super Object, ?> remappingFunction) {
        return null;
    }

    @Override
    public Object compute(Object key, BiFunction<? super Object, ? super Object, ?> remappingFunction) {
        return null;
    }

    @Override
    public Object merge(Object key, Object value, BiFunction<? super Object, ? super Object, ?> remappingFunction) {
        return null;
    }

    @Override
    public void putAll(Map<?, ?> t) {
        // does nothing
    }

    @Override
    public void clear() {
        // does nothing
    }

    @Override
    public void replaceAll(BiFunction<? super Object, ? super Object, ?> function) {
        // does nothing
    }

    @Override
    public void load(Reader reader) throws IOException {
        // does nothing
    }

    @Override
    public void load(InputStream inStream) throws IOException {
        // does nothing
    }

    @Override
    public void loadFromXML(InputStream in) throws IOException {
        // does nothing
    }

    // collection views, where a write also changes nothing

    @Override
    public Set<Object> keySet() {
        return new QuietSet<>(properties().keySet(), UnaryOperator.identity());
    }

    @Override
    public Collection<Object> values() {
        return new QuietCollection<>(properties().values(), UnaryOperator.identity());
    }

    @Override
    public Set<Map.Entry<Object, Object>> entrySet() {
        return new QuietSet<>(properties().entrySet(), QuietEntry::new);
    }

    /**
     * A collection of the system properties where a remove does nothing and does not throw.
     * An add throws, the same as on the real system properties.
     */
    private static class QuietCollection<E> extends AbstractCollection<E> {

        final Collection<E> real;
        private final UnaryOperator<E> quietElement;

        /**
         * @param quietElement turns a real element into one that cannot be used to write
         */
        QuietCollection(Collection<E> real, UnaryOperator<E> quietElement) {
            this.real = real;
            this.quietElement = quietElement;
        }

        @Override
        public Iterator<E> iterator() {
            Iterator<E> iterator = real.iterator();
            return new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return iterator.hasNext();
                }

                @Override
                public E next() {
                    return quietElement.apply(iterator.next());
                }

                @Override
                public void remove() {
                    // does nothing
                }
            };
        }

        @Override
        public int size() {
            return real.size();
        }

        @Override
        public boolean contains(Object o) {
            return real.contains(o);
        }

        @Override
        public boolean containsAll(Collection<?> c) {
            return real.containsAll(c);
        }

        // the removes below must be overridden, or they would report a change that did not happen

        @Override
        public boolean remove(Object o) {
            return false;
        }

        @Override
        public boolean removeAll(Collection<?> c) {
            return false;
        }

        @Override
        public boolean retainAll(Collection<?> c) {
            return false;
        }

        @Override
        public boolean removeIf(Predicate<? super E> filter) {
            return false;
        }

        @Override
        public void clear() {
            // does nothing
        }
    }

    private static class QuietSet<E> extends QuietCollection<E> implements Set<E> {

        QuietSet(Set<E> real, UnaryOperator<E> quietElement) {
            super(real, quietElement);
        }

        @Override
        public boolean equals(Object o) {
            return real.equals(o);
        }

        @Override
        public int hashCode() {
            return real.hashCode();
        }
    }

    /**
     * One system property where setting the value does nothing and does not throw.
     */
    private record QuietEntry(Map.Entry<Object, Object> real) implements Map.Entry<Object, Object> {

        @Override
        public Object getKey() {
            return real.getKey();
        }

        @Override
        public Object getValue() {
            return real.getValue();
        }

        /**
         * Returns the value, which stays as it was.
         */
        @Override
        public Object setValue(Object value) {
            return real.getValue();
        }

        @Override
        public boolean equals(Object o) {
            return real.equals(o);
        }

        @Override
        public int hashCode() {
            return real.hashCode();
        }

        @Override
        public String toString() {
            return real.toString();
        }
    }

    // reads

    @Override
    public String getProperty(String key) {
        return properties().getProperty(key);
    }

    @Override
    public String getProperty(String key, String defaultValue) {
        return properties().getProperty(key, defaultValue);
    }

    @Override
    public Enumeration<?> propertyNames() {
        return properties().propertyNames();
    }

    @Override
    public Set<String> stringPropertyNames() {
        return properties().stringPropertyNames();
    }

    @Override
    public int size() {
        return properties().size();
    }

    @Override
    public boolean isEmpty() {
        return properties().isEmpty();
    }

    @Override
    public Enumeration<Object> keys() {
        return properties().keys();
    }

    @Override
    public Enumeration<Object> elements() {
        return properties().elements();
    }

    @Override
    public boolean contains(Object value) {
        return properties().contains(value);
    }

    @Override
    public boolean containsValue(Object value) {
        return properties().containsValue(value);
    }

    @Override
    public boolean containsKey(Object key) {
        return properties().containsKey(key);
    }

    @Override
    public Object get(Object key) {
        return properties().get(key);
    }

    @Override
    public Object getOrDefault(Object key, Object defaultValue) {
        return properties().getOrDefault(key, defaultValue);
    }

    @Override
    public void forEach(BiConsumer<? super Object, ? super Object> action) {
        properties().forEach(action);
    }

    @Override
    public String toString() {
        return properties().toString();
    }

    @Override
    public boolean equals(Object o) {
        return properties().equals(o);
    }

    @Override
    public int hashCode() {
        return properties().hashCode();
    }

    /**
     * Returns a plain copy. Writes to the copy do not reach the system properties.
     */
    @Override
    public Object clone() {
        return properties().clone();
    }

    /**
     * Serializes a plain copy in place of this object, so the copy is what gets read back.
     */
    @Serial
    private Object writeReplace() {
        return clone();
    }

    // output

    @Override
    @SuppressWarnings("deprecation")
    public void save(OutputStream out, String comments) {
        properties().save(out, comments);
    }

    @Override
    public void store(Writer writer, String comments) throws IOException {
        properties().store(writer, comments);
    }

    @Override
    public void store(OutputStream out, String comments) throws IOException {
        properties().store(out, comments);
    }

    @Override
    public void storeToXML(OutputStream os, String comment) throws IOException {
        properties().storeToXML(os, comment);
    }

    @Override
    public void storeToXML(OutputStream os, String comment, String encoding) throws IOException {
        properties().storeToXML(os, comment, encoding);
    }

    @Override
    public void storeToXML(OutputStream os, String comment, Charset charset) throws IOException {
        properties().storeToXML(os, comment, charset);
    }

    @Override
    public void list(PrintStream out) {
        properties().list(out);
    }

    @Override
    public void list(PrintWriter out) {
        properties().list(out);
    }
}
