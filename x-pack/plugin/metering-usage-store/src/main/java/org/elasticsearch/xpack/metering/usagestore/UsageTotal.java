/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import java.time.LocalDate;
import java.util.Objects;

/**
 * The usage of one type in one instance group.
 *
 * @param total      the sum of all quantities
 * @param firstUsage the UTC day of the earliest usage, not the day recording started. A day and nothing finer, as for the range.
 */
public record UsageTotal(long total, LocalDate firstUsage) {

    public UsageTotal {
        Objects.requireNonNull(firstUsage, "firstUsage");
    }
}
