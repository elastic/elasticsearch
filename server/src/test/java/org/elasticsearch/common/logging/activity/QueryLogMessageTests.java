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
import org.elasticsearch.common.logging.activity.QueryLogging.QueryLanguage;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * A producer can write only the shared fields at the root of the query log, and only its own language's fields under a namespace.
 */
public class QueryLogMessageTests extends ESTestCase {

    public void testWritesSharedFieldsAndItsOwnLanguagesFields() {
        ESLogMessage message = new ESLogMessage();
        new QueryLogMessage(message, QueryLanguage.ESQL).field(QueryLogging.QUERY_FIELD_QUERY, "FROM idx")
            .field(QueryLogging.QUERY_FIELD_REMOTE_STATUS + "skipped", 1)
            .field(QueryLanguage.ESQL.field("datasets"), "ds");
        assertThat(message.get(QueryLogging.QUERY_FIELD_QUERY), equalTo("FROM idx"));
        assertThat(message.get(QueryLogging.QUERY_FIELD_REMOTE_STATUS + "skipped"), equalTo("1"));
        assertThat(message.get(QueryLanguage.ESQL.field("datasets")), equalTo("ds"));
    }

    public void testRejectsAFieldAtTheRootThatIsNotShared() {
        QueryLogMessage message = new QueryLogMessage(new ESLogMessage(), QueryLanguage.ESQL);
        AssertionError e = expectThrows(AssertionError.class, () -> message.field(QueryLogging.ES_QUERY_FIELDS_PREFIX + "datasets", "ds"));
        assertThat(e.getMessage(), containsString("[elasticsearch.querylog.datasets] is neither a shared query log field"));
    }

    public void testRejectsAnotherLanguagesField() {
        QueryLogMessage message = new QueryLogMessage(new ESLogMessage(), QueryLanguage.SQL);
        expectThrows(AssertionError.class, () -> message.field(QueryLanguage.DSL.field("total_count"), 1));
    }

    public void testRejectsAGroupWithoutAField() {
        QueryLogMessage message = new QueryLogMessage(new ESLogMessage(), QueryLanguage.DSL);
        expectThrows(AssertionError.class, () -> message.field(QueryLogging.QUERY_FIELD_RESOURCES, 1));
        expectThrows(AssertionError.class, () -> message.field(QueryLanguage.DSL.field(""), 1));
        expectThrows(AssertionError.class, () -> message.field(QueryLanguage.DSL.field("group."), 1));
        expectThrows(AssertionError.class, () -> message.field(QueryLogging.QUERY_FIELD_RESOURCES + "group.", 1));
    }
}
