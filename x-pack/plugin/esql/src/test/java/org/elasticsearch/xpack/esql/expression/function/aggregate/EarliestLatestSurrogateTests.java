/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.aggregate;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.time.Duration;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@code EARLIEST} and {@code LATEST} are replaced with {@link First} and {@link Last}, which must keep the filter and the window.
 */
public class EarliestLatestSurrogateTests extends ESTestCase {
    private final Expression field = getFieldAttribute("f", DataType.KEYWORD);
    private final Expression timestamp = getFieldAttribute("@timestamp", DataType.DATETIME);
    private final Expression filter = getFieldAttribute("cond", DataType.BOOLEAN);
    private final Expression window = Literal.timeDuration(EMPTY, Duration.ofMinutes(5));

    public void testEarliestKeepsFilterAndWindow() {
        Earliest earliest = (Earliest) new Earliest(EMPTY, field, timestamp).replaceChildren(List.of(field, timestamp, filter, window));
        assertThat(earliest.surrogate(), instanceOf(First.class));
        First first = (First) earliest.surrogate();
        assertThat(first.field(), sameInstance(field));
        assertThat(first.filter(), sameInstance(filter));
        assertThat(first.window(), sameInstance(window));
    }

    public void testLatestKeepsFilterAndWindow() {
        Latest latest = (Latest) new Latest(EMPTY, field, timestamp).replaceChildren(List.of(field, timestamp, filter, window));
        assertThat(latest.surrogate(), instanceOf(Last.class));
        Last last = (Last) latest.surrogate();
        assertThat(last.field(), sameInstance(field));
        assertThat(last.filter(), sameInstance(filter));
        assertThat(last.window(), sameInstance(window));
    }
}
