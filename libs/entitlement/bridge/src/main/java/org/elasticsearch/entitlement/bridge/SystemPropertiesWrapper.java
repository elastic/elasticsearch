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
import java.io.Writer;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * A wrapper around the system properties. It only passes calls on and checks nothing itself.
 * <p>
 * The write checks are entitlement rules on the write methods of this class.
 * A method that writes many keys has a rule that checks all of them before anything is written.
 * It then calls the methods that write one key, so each key is checked again as it is written.
 * The key set, value collection and entry set are read-only.
 * <p>
 * Every public method of {@link Properties} must be overridden here. A method that is not
 * overridden would use the empty state of this object.
 */
@SuppressWarnings("serial")
public final class SystemPropertiesWrapper extends Properties {

    private final Supplier<Properties> properties;

    /**
     * @param properties returns the real system properties, asked on every call because they can be replaced
     */
    public SystemPropertiesWrapper(Supplier<Properties> properties) {
        this.properties = properties;
    }

    private Properties properties() {
        return properties.get();
    }

    // writes to one key

    @Override
    public Object setProperty(String key, String value) {
        return properties().setProperty(key, value);
    }

    @Override
    public Object put(Object key, Object value) {
        return properties().put(key, value);
    }

    @Override
    public Object remove(Object key) {
        return properties().remove(key);
    }

    @Override
    public boolean remove(Object key, Object value) {
        return properties().remove(key, value);
    }

    @Override
    public Object putIfAbsent(Object key, Object value) {
        return properties().putIfAbsent(key, value);
    }

    @Override
    public boolean replace(Object key, Object oldValue, Object newValue) {
        return properties().replace(key, oldValue, newValue);
    }

    @Override
    public Object replace(Object key, Object value) {
        return properties().replace(key, value);
    }

    @Override
    public Object computeIfAbsent(Object key, Function<? super Object, ?> mappingFunction) {
        return properties().computeIfAbsent(key, mappingFunction);
    }

    @Override
    public Object computeIfPresent(Object key, BiFunction<? super Object, ? super Object, ?> remappingFunction) {
        return properties().computeIfPresent(key, remappingFunction);
    }

    @Override
    public Object compute(Object key, BiFunction<? super Object, ? super Object, ?> remappingFunction) {
        return properties().compute(key, remappingFunction);
    }

    @Override
    public Object merge(Object key, Object value, BiFunction<? super Object, ? super Object, ?> remappingFunction) {
        return properties().merge(key, value, remappingFunction);
    }

    // writes to many keys, these go through the methods above so that a key that was not checked up front is still checked

    @Override
    public void putAll(Map<?, ?> t) {
        // the caller owns the map, so read it once
        for (Map.Entry<?, ?> entry : new ArrayList<>(t.entrySet())) {
            put(entry.getKey(), entry.getValue());
        }
    }

    @Override
    public void clear() {
        for (Object key : new ArrayList<>(properties().keySet())) {
            remove(key);
        }
    }

    @Override
    public void replaceAll(BiFunction<? super Object, ? super Object, ?> function) {
        Objects.requireNonNull(function);
        for (Object key : new ArrayList<>(properties().keySet())) {
            computeIfPresent(key, (k, v) -> Objects.requireNonNull(function.apply(k, v)));
        }
    }

    // loads read into a separate object first

    @Override
    public void load(Reader reader) throws IOException {
        Properties loaded = new Properties();
        loaded.load(reader);
        putAll(loaded);
    }

    @Override
    public void load(InputStream inStream) throws IOException {
        Properties loaded = new Properties();
        loaded.load(inStream);
        putAll(loaded);
    }

    @Override
    public void loadFromXML(InputStream in) throws IOException {
        Properties loaded = new Properties();
        loaded.loadFromXML(in);
        putAll(loaded);
    }

    // read-only collection views

    @Override
    public Set<Object> keySet() {
        return Collections.unmodifiableSet(properties().keySet());
    }

    @Override
    public Collection<Object> values() {
        return Collections.unmodifiableCollection(properties().values());
    }

    @Override
    public Set<Map.Entry<Object, Object>> entrySet() {
        // the map wrapper also stops writes through the entries
        return Collections.unmodifiableMap(properties()).entrySet();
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
     * Returns a plain copy. Writes to the copy do not reach the system properties().
     */
    @Override
    public Object clone() {
        return properties().clone();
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
