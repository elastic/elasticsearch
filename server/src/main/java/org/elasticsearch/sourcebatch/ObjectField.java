/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

/**
 * A field of the object that a field type writes its values as, such as the latitude of a point. A field type declares its
 * fields once, as constants, and writes them to an {@link ObjectFieldSink}.
 *
 * @param name the name of the field in the object
 * @param id the index of the field among those of its field type, from 0 and without gaps, so that a sink can keep what
 *     it holds for each field in an array and does not have to look the field up by name for every value. The fields of an
 *     object within the object count too, so that two of them with the same name, each in its own object, have two ids.
 */
public record ObjectField(String name, int id) {
    public ObjectField {
        if (id < 0) {
            throw new IllegalArgumentException("negative id [" + id + "] for field [" + name + "]");
        }
    }
}
