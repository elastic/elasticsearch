/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

/**
 * Implemented by a query builder that can read its input from another document, fetched while the query is rewritten on the
 * coordinating node.
 * <p>
 * Such a query only works where that fetch step runs. A document-level security role query is built on the shard without it,
 * so a role query that uses a lookup is rejected when the role is validated. This lets a query that lives in a module or plugin
 * be rejected there without the validator knowing its class.
 */
public interface DocumentLookupQueryBuilder {

    /**
     * Whether this query reads its input from another document, and so needs the fetch step during rewrite.
     */
    boolean usesDocumentLookup();
}
