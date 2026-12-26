/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.compiler;

import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.SubstringView;

import java.util.function.ToIntFunction;

/**
 * A compiled sub-token bitmask generator that can also describe itself as data. The compiled schema is exported as data (see
 * {@link CompiledSchemaExporter}) so that a port of the parser to another language loads exactly the tables this one runs, and
 * an opaque function object could not be exported without reflection.
 *
 * <p>Each implementation writes an object with a kind {@code "k"} and the fields that kind needs:
 * <ul>
 *     <li>{@code map}: {@code "m"}, an object from exact substring to bitmask (absent substrings give 0)</li>
 *     <li>{@code chain}: {@code "map"} (a map as above, or null), {@code "chain"} (generators), {@code "any"} (a bitmask);
 *     the result is the OR of all three</li>
 *     <li>{@code eq} / {@code neq}: {@code "target"} and {@code "bm"}: the bitmask when the substring equals (does not equal)
 *     the target, else 0</li>
 *     <li>{@code len}: {@code "n"} and {@code "bm"}: the bitmask when the substring has exactly n characters, else 0</li>
 *     <li>{@code and}: {@code "a"} and {@code "b"}: the AND of both generators</li>
 *     <li>{@code any}: {@code "bm"}: always that bitmask</li>
 * </ul>
 */
public interface BitmaskGenerator extends ToIntFunction<SubstringView>, ToXContentObject {}
