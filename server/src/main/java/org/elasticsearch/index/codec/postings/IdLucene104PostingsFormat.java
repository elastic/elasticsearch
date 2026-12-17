/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.postings;

import org.apache.lucene.codecs.lucene104.Lucene104PostingsFormat;

/// [IdPostingsFormat] for the `_id` field of indices whose `_id` uses [Lucene104PostingsFormat].
public final class IdLucene104PostingsFormat extends IdPostingsFormat {
    public static final String NAME = "IdLucene104";

    public IdLucene104PostingsFormat() {
        super(NAME, new Lucene104PostingsFormat());
    }
}
