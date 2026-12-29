/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

import org.elasticsearch.core.Nullable;

/**
 * A field of the object that a field type writes its values as, such as the latitude of a point. A field type declares its
 * fields once, as constants, and writes them to an {@link ObjectFieldSink}.
 *
 * @param name the name of the field in the object
 * @param id the index of the field among those of its field type, from 0 and without gaps, so that a sink can keep what
 *     it holds for each field in an array and does not have to look the field up by name for every value. The fields of an
 *     object within the object count too, so that two of them with the same name, each in its own object, have two ids.
 * @param parent the field that is the object which holds this field, or {@code null} for a field of the object itself. With
 *     it a sink knows where a field goes from the field alone, whatever was written before it
 */
public record ObjectField(String name, int id, @Nullable ObjectField parent) {
    public ObjectField {
        if (id < 0) {
            throw new IllegalArgumentException("negative id [" + id + "] for field [" + name + "]");
        }
    }

    /** A field of the object itself, and not of an object within it. */
    public ObjectField(String name, int id) {
        this(name, id, null);
    }
}
