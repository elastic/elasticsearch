/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore;

import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;

import java.util.Map;

/**
 * Two data sources share cached state (footer cache, listing cache) only when they reach the same store through the
 * same client settings. For a blob-store data source those are exactly the repository settings it produces, so they
 * are the identity. The map must not carry secrets.
 */
public record ConfigIdentity(String type, Map<String, String> settings) implements StorageIdentity {
    public ConfigIdentity {
        settings = Map.copyOf(settings);
    }
}
