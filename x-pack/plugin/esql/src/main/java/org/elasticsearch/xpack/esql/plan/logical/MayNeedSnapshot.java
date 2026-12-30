/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.xpack.esql.plugin.QuerySnapshots;

/**
 * Marks parsed commands whose plan may read its indices in more than one execution, and so through a snapshot. A query with such a
 * command asks for the names its snapshot can open on when it resolves its indices, which is before its plan is known, see
 * {@link QuerySnapshots#mayBeNeeded}.
 * <p>
 * Mark a command also if only some of its plans need a snapshot. A query that asks for the names in vain only pays for them. One
 * that needs a snapshot and didn't ask is denied to a user who may read an index only through an alias.
 * {@link QuerySnapshots#needed} decides from the optimized plan whether the query takes a snapshot.
 */
public interface MayNeedSnapshot {}
