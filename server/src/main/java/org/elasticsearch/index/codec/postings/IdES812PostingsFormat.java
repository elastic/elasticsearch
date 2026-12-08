/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.postings;

/// [IdPostingsFormat] for the `_id` field of indices whose `_id` uses [ES812PostingsFormat].
public final class IdES812PostingsFormat extends IdPostingsFormat {
    public static final String NAME = "IdES812Postings";

    public IdES812PostingsFormat() {
        super(NAME, new ES812PostingsFormat());
    }
}
