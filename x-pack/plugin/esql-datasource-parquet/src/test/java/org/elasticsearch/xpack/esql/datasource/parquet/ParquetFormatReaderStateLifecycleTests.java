/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.filter2.compat.FilterCompat;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Lifecycle gate over {@link ParquetFormatReader}'s mutable state. Counters are now passed via
 * {@code FormatReadContext} rather than carried as reader fields, so all ordinary withers are stateless copies.
 * <p>
 * The behavioural pins in {@link ParquetReaderStatusTests} guard each known wither. This class guards the ENUMERATION:
 * a new wither or instance field added without deciding its lifecycle fails here rather than depending on someone
 * remembering to add a pin.
 */
@SuppressForbidden(reason = "reflection over declared fields and withers is the point: an undeclared one must not slip past the gate")
public class ParquetFormatReaderStateLifecycleTests extends ESTestCase {

    private static final BlockFactory BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    /**
     * Instance fields that carry no cross-instance mutable state. {@code codecFactory} qualifies because every copy
     * creates its own instance via the field initializer; it is stateless across files and never reconfigured after
     * construction.
     */
    private static final Set<String> IMMUTABLE_OR_CONFIG_FIELDS = Set.of(
        "parsedFooters",
        "splitRanges",
        "footerBytes",
        "maxFooterReadBytes",
        "schemaMaxFields",
        "externalIoThreads",
        "ioWatermark",
        "blockFactory",
        "pushedFilter",
        "pushedExpressions",
        "pruningExpressions",
        "forceBaselinePath",
        "skipFilterLevelUsefulness",
        "optimizedReader",
        "dynamicThreshold",
        "declaredDateFormats",
        "declaredTypeColumns",
        "elementReads",
        "codecFactory",
        "heapBufferPool"
    );

    /** Internally mutable fields written during reads. Counters are now passed via context, not stored as fields. */
    private static final Set<String> SHARED_MUTABLE_FIELDS = Set.of();

    private enum WitherLifecycle {
        /**
         * Copies the reader's configuration and returns a new instance; all ordinary withers declare this.
         * Counters are no longer carried as reader fields (they are passed via {@code FormatReadContext}),
         * so this only verifies that the wither actually produces a distinct copy.
         */
        CREATES_COPY,
        /** SPI default that returns {@code this}: no copy, so no state decision needed. */
        IDENTITY_NO_COPY
    }

    private static final Map<String, WitherLifecycle> WITHER_LIFECYCLE = Map.ofEntries(
        Map.entry("withPushedFilter", WitherLifecycle.CREATES_COPY),
        Map.entry("withPruningConditions", WitherLifecycle.CREATES_COPY),
        Map.entry("withDynamicThreshold", WitherLifecycle.CREATES_COPY),
        Map.entry("withDeclaredDateFormats", WitherLifecycle.CREATES_COPY),
        Map.entry("withDeclaredTypeColumns", WitherLifecycle.CREATES_COPY),
        Map.entry("withConfigTrackingConsumedKeys", WitherLifecycle.CREATES_COPY),
        Map.entry("withConfig", WitherLifecycle.CREATES_COPY),
        Map.entry("withSchema", WitherLifecycle.IDENTITY_NO_COPY),
        Map.entry("withDeclaredProvenanceBinding", WitherLifecycle.CREATES_COPY),
        Map.entry("withHeaderBindingByProvenance", WitherLifecycle.IDENTITY_NO_COPY),
        Map.entry("withReadConfig", WitherLifecycle.IDENTITY_NO_COPY),
        Map.entry("withBlockFactory", WitherLifecycle.CREATES_COPY),
        Map.entry("withSchemaSampleShare", WitherLifecycle.IDENTITY_NO_COPY),
        Map.entry("withElementReads", WitherLifecycle.CREATES_COPY)
    );

    public void testEveryInstanceFieldIsClassified() {
        Set<String> unclassified = new TreeSet<>();
        Set<String> stale = new TreeSet<>();
        Set<String> seen = new TreeSet<>();
        for (Field f : ParquetFormatReader.class.getDeclaredFields()) {
            if (Modifier.isStatic(f.getModifiers()) || f.isSynthetic()) {
                continue;
            }
            seen.add(f.getName());
            boolean immutable = IMMUTABLE_OR_CONFIG_FIELDS.contains(f.getName());
            boolean mutable = SHARED_MUTABLE_FIELDS.contains(f.getName());
            if (immutable == false && mutable == false) {
                unclassified.add(f.getName());
            }
            assertFalse("field [" + f.getName() + "] cannot be both immutable and shared-mutable", immutable && mutable);
        }
        assertTrue(
            "unclassified instance field(s) "
                + unclassified
                + ": decide the lifecycle — add to IMMUTABLE_OR_CONFIG_FIELDS if the field is never written after "
                + "construction, or to SHARED_MUTABLE_FIELDS (and declare every wither's behaviour for it) if a "
                + "wither's copy could share it across queries",
            unclassified.isEmpty()
        );
        for (String declared : IMMUTABLE_OR_CONFIG_FIELDS) {
            if (seen.contains(declared) == false) {
                stale.add(declared);
            }
        }
        for (String declared : SHARED_MUTABLE_FIELDS) {
            if (seen.contains(declared) == false) {
                stale.add(declared);
            }
        }
        assertTrue("stale classified field(s) " + stale + ": the reader no longer declares them", stale.isEmpty());
    }

    public void testEveryWitherDeclaresALifecycle() {
        Set<String> undeclared = new TreeSet<>();
        Set<String> found = new TreeSet<>();
        for (Method m : witherMethods()) {
            found.add(m.getName());
            if (WITHER_LIFECYCLE.containsKey(m.getName()) == false) {
                undeclared.add(m.getName());
            }
        }
        assertTrue(
            "wither(s) "
                + undeclared
                + " with no declared lifecycle: decide how it treats state — CREATES_COPY (all ordinary withers)"
                + " or IDENTITY_NO_COPY (returns this) — add it to WITHER_LIFECYCLE and to sampleArgsFor(), and"
                + " add a pin to the status-snapshot suite",
            undeclared.isEmpty()
        );
        Set<String> stale = new TreeSet<>(WITHER_LIFECYCLE.keySet());
        stale.removeAll(found);
        assertTrue("stale WITHER_LIFECYCLE entr(ies) " + stale + ": no such wither on the reader any more", stale.isEmpty());
    }

    public void testWitherCopiesHonourTheDeclaredLifecycle() throws Exception {
        ParquetFormatReader receiver = new ParquetFormatReader(BLOCK_FACTORY);
        for (Method m : witherMethods()) {
            WitherLifecycle lifecycle = WITHER_LIFECYCLE.get(m.getName());
            assertNotNull("undeclared wither [" + m.getName() + "] — testEveryWitherDeclaresALifecycle reports these", lifecycle);
            Object product = unwrap(m.invoke(receiver, sampleArgsFor(m.getName())));
            switch (lifecycle) {
                case IDENTITY_NO_COPY -> assertSame(
                    "wither ["
                        + m.getName()
                        + "] is declared IDENTITY_NO_COPY but returned a copy: it now has state, so decide its"
                        + " lifecycle — reclassify it CREATES_COPY",
                    receiver,
                    product
                );
                case CREATES_COPY -> {
                    assertNotSame(
                        "sample args for [" + m.getName() + "] hit a no-op shortcut; use args that force a copy",
                        receiver,
                        product
                    );
                    for (String field : SHARED_MUTABLE_FIELDS) {
                        assertSame(
                            "wither [" + m.getName() + "] must share [" + field + "] with its parent",
                            fieldOf(receiver, field),
                            fieldOf(product, field)
                        );
                    }
                    if (m.getName().equals("withBlockFactory")) {
                        assertNotSame(
                            "withBlockFactory must copy onto the distinct factory, not keep the node's",
                            fieldOf(receiver, "blockFactory"),
                            fieldOf(product, "blockFactory")
                        );
                        assertSame(
                            "footer byte cache stays the node instance",
                            fieldOf(receiver, "footerBytes"),
                            fieldOf(product, "footerBytes")
                        );
                        assertSame(
                            "parsed footer cache stays the node instance",
                            fieldOf(receiver, "parsedFooters"),
                            fieldOf(product, "parsedFooters")
                        );
                        assertSame(
                            "split range cache stays the node instance",
                            fieldOf(receiver, "splitRanges"),
                            fieldOf(product, "splitRanges")
                        );
                        assertSame(
                            "I/O watermark stays the node instance",
                            fieldOf(receiver, "ioWatermark"),
                            fieldOf(product, "ioWatermark")
                        );
                        assertSame(
                            "heap buffer pool stays the node instance",
                            fieldOf(receiver, "heapBufferPool"),
                            fieldOf(product, "heapBufferPool")
                        );
                    }
                }
            }
        }
    }

    /**
     * {@code withElementReads} is declared CREATES_COPY above, and that check passes one request. This pins the rest of
     * the override: an empty request returns the reader itself, a request is carried by the copy while the node-wide
     * caches stay the receiver's instances, and two reads of one column are refused.
     */
    public void testElementReadsCopyCarriesTheRequest() throws Exception {
        ParquetFormatReader receiver = new ParquetFormatReader(BLOCK_FACTORY);
        assertSame(receiver, receiver.withElementReads(List.of()));

        DatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of()));
        ParquetFormatReader copy = receiver.withElementReads(List.of(items));
        assertNotSame(receiver, copy);
        assertTrue(copy.readsElementsOf("items"));
        assertFalse(receiver.readsElementsOf("items"));
        for (String field : List.of("footerBytes", "parsedFooters", "splitRanges", "ioWatermark", "heapBufferPool")) {
            assertSame("[" + field + "] stays the node instance", fieldOf(receiver, field), fieldOf(copy, field));
        }

        List<DatasetField> twice = List.of(items, items);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> receiver.withElementReads(twice));
        assertTrue(e.getMessage(), e.getMessage().contains("[items]"));
    }

    private static List<Method> witherMethods() {
        List<Method> methods = new ArrayList<>();
        for (Method m : ParquetFormatReader.class.getMethods()) {
            if (m.isBridge() || m.isSynthetic()) {
                continue;
            }
            if (m.getName().startsWith("with") == false) {
                continue;
            }
            boolean returnsReader = FormatReader.class.isAssignableFrom(m.getReturnType());
            boolean returnsConfigured = m.getReturnType() == Configured.class;
            if (returnsReader || returnsConfigured) {
                methods.add(m);
            }
        }
        assertFalse("no withers found — the reflection filter is broken", methods.isEmpty());
        return methods;
    }

    private static Object unwrap(Object result) {
        return result instanceof Configured<?> configured ? configured.value() : result;
    }

    private static Object fieldOf(Object instance, String name) throws Exception {
        Field f = instance.getClass().getDeclaredField(name);
        f.setAccessible(true);
        return f.get(instance);
    }

    private static Object[] sampleArgsFor(String wither) {
        return switch (wither) {
            // FilterCompat.NOOP is a FilterCompat.Filter instance; passes the instanceof branch and always creates a copy.
            case "withPushedFilter" -> new Object[] { FilterCompat.NOOP };
            case "withPruningConditions" -> new Object[] {
                List.of(
                    new Equals(
                        Source.EMPTY,
                        new ReferenceAttribute(Source.EMPTY, "x", DataType.INTEGER),
                        new Literal(Source.EMPTY, 1, DataType.INTEGER)
                    )
                ) };
            // null is accepted by withDynamicThreshold and always produces a copy (no identity shortcut).
            case "withDynamicThreshold" -> new Object[] { null };
            case "withDeclaredDateFormats" -> new Object[] { Map.of("x", "yyyy-MM-dd") };
            case "withDeclaredTypeColumns" -> new Object[] { Set.of("x") };
            // An empty config takes the identity shortcut; a cap that differs from the default forces the copy.
            case "withConfigTrackingConsumedKeys", "withConfig" -> new Object[] { Map.of("schema_max_fields", 7) };
            case "withSchema" -> new Object[] { List.of() };
            case "withDeclaredProvenanceBinding" -> new Object[] { true };
            case "withHeaderBindingByProvenance" -> new Object[] { false };
            case "withReadConfig" -> new Object[] { "" };
            case "withBlockFactory" -> new Object[] {
                BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build() };
            case "withSchemaSampleShare" -> new Object[] { 8 };
            // An empty request takes the identity shortcut; one read forces the copy.
            case "withElementReads" -> new Object[] { List.of(DatasetField.list("items", true, DatasetField.struct("e", true, Map.of()))) };
            default -> throw new AssertionError("update sampleArgsFor() for new wither: " + wither);
        };
    }
}
