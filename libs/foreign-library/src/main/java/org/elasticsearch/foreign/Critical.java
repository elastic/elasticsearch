/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.foreign;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a {@link Function @Function} binding as <em>critical</em>, asking the FFM linker to use the
 * critical calling convention. Critical calls avoid the safepoint transition that wraps normal native
 * calls, which is faster for short, leaf-style functions but forbids upcalls back into Java and
 * pins any on-heap {@link java.lang.foreign.MemorySegment} arguments for the duration of the call.
 *
 * <p>Only bind a function this way if it is critical in the sense of the JDK's
 * {@code Linker.Option.critical(boolean)}: it has "an extremely short running time in all cases (similar
 * to calling an empty function)" and never calls back into Java. Linking any other function as critical
 * "is likely to have adverse effects, such as loss of performance or JVM crashes". A function whose cost
 * does not depend on its arguments qualifies, such as libc's {@code fmax} (illustrative only: Java has
 * {@code Math.max}):
 *
 * <pre>{@code
 * @Function("fmax")
 * @Critical
 * double fmax(double x, double y);
 * }</pre>
 *
 * <p>The processor wires the generated downcall with {@code Linker.Option.critical(true)} so the
 * linker accepts heap-backed {@link java.lang.foreign.MemorySegment} arguments directly.
 *
 * <p>So can a function whose cost grows with an argument, if that argument is bounded by something the
 * caller cannot exceed. The pairwise float32 dot product of {@code SimdVecLibrary} touches two vectors, and
 * Elasticsearch limits dense vectors to 4096 dimensions
 * ({@code DenseVectorFieldMapper.MAX_DIMS_COUNT}); the binding itself does not enforce that limit, the
 * index mapping does. A function with no such bound, such as {@code memcmp} or {@code strlen} on arbitrary
 * input, does not qualify, and one that can block or run long, such as {@code fread}, never does.
 *
 * <p>A critical call also has a cost outside its own thread. A thread inside a critical call cannot
 * respond to the JVM-wide handshake that closing a shared {@link java.lang.foreign.Arena} requires, so
 * every such close elsewhere in the process waits until the call returns
 * (see <a href="https://github.com/elastic/elasticsearch/issues/160667">#160667</a>). Prefer passing
 * off-heap segments to a binding without {@code @Critical}. Add a {@code @Critical} overload that takes
 * heap segments only when copying the data off-heap is measurably too expensive, and keep it next to an
 * off-heap twin that has no {@code @Critical}.
 */
@Retention(RetentionPolicy.SOURCE)
@Target(ElementType.METHOD)
public @interface Critical {
}
