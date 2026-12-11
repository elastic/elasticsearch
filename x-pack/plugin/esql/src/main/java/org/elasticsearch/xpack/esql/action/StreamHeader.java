/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.streaming.StreamId;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

public record StreamHeader(
    List<ColumnInfoImpl> columns,
    @Nullable boolean[] nullColumns,
    ZoneId zoneId,
    @Nullable StreamId streamId,
    @Nullable LongSupplier tookMillis,
    BooleanSupplier isPartial,
    Supplier<Set<String>> completedWarnings,
    Map<String, String> originHeaders
) {}
