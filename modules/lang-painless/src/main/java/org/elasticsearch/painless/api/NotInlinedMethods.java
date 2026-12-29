/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless.api;

/**
 * An augmentation class whose methods replace allowlisted static methods.
 *
 * <p>Each method has the name, parameter types and return type of the static method it replaces, and calls it.
 * Each method replaces exactly one allowlisted static method.
 *
 * <p>{@code SystemJvmOptions} tells the JVM not to inline any method of this class.
 */
public final class NotInlinedMethods {

    private NotInlinedMethods() {}

    /** Replaces {@link System#arraycopy(Object, int, Object, int, int)}. */
    public static void arraycopy(Object source, int sourcePosition, Object destination, int destinationPosition, int length) {
        System.arraycopy(source, sourcePosition, destination, destinationPosition, length);
    }
}
