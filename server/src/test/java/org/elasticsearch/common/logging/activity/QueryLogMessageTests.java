/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.logging.activity;

import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.logging.activity.ActivityLogProducer.Namespace;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;

/**
 * A plain name goes under the producer's namespace, the root is reached only through a root field, and a field that moved under a
 * namespace is also written at the root name it shipped with.
 */
public class QueryLogMessageTests extends ESTestCase {

    public void testPlainNameGoesUnderTheProducersNamespace() {
        ESLogMessage message = new ESLogMessage();
        new QueryLogMessage(message, Namespace.ESQL).field("datasets", "ds");
        assertThat(message.get("elasticsearch.querylog.esql.datasets"), equalTo("ds"));
        assertNull(message.get("elasticsearch.querylog.datasets"));
    }

    public void testRootFieldGoesToTheRoot() {
        ESLogMessage message = new ESLogMessage();
        new QueryLogMessage(message, Namespace.ESQL).field(QueryLogging.QUERY, "FROM idx");
        assertThat(message.get("elasticsearch.querylog.query"), equalTo("FROM idx"));
        assertNull(message.get("elasticsearch.querylog.esql.query"));
    }

    public void testSubFieldOfARootField() {
        ESLogMessage message = new ESLogMessage();
        new QueryLogMessage(message, Namespace.DSL).field(QueryLogging.SHARDS.sub("failed"), 2);
        assertThat(message.get("elasticsearch.querylog.shards.failed"), equalTo("2"));
    }

    public void testShippedRootNameIsWrittenBesideTheNamespacedOne() {
        ESLogMessage message = new ESLogMessage();
        new QueryLogMessage(message, Namespace.DSL).field("is_remote", Namespace.ROOT.field("is_remote"), true);
        assertThat(message.get("elasticsearch.querylog.dsl.is_remote"), equalTo("true"));
        assertThat(message.get("elasticsearch.querylog.is_remote"), equalTo("true"));
    }

    public void testNullIsNotWritten() {
        ESLogMessage message = new ESLogMessage();
        new QueryLogMessage(message, Namespace.DSL).field("is_remote", Namespace.ROOT.field("is_remote"), null);
        assertNull(message.get("elasticsearch.querylog.dsl.is_remote"));
        assertNull(message.get("elasticsearch.querylog.is_remote"));
    }
}
