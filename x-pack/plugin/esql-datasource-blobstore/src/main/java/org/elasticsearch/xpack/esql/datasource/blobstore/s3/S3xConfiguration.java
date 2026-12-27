/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore.s3;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfigDefinition;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfiguration;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidationUtils;

import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfigDefinition.plaintext;

/**
 * Settings of an {@code s3x} data source. There are no credential fields: credentials belong to the node's
 * {@code s3.client.<client>} settings (keystore, or the SDK's default chain such as an EC2 instance profile), the
 * same place snapshot repositories take them from. The blob store has no secure per-repository credential setting
 * today, so this is the honest set.
 */
public final class S3xConfiguration extends DataSourceConfiguration {

    static final DataSourceConfigDefinition CLIENT = plaintext("client");
    static final DataSourceConfigDefinition ENDPOINT = plaintext("endpoint");
    static final DataSourceConfigDefinition REGION = plaintext("region");
    static final DataSourceConfigDefinition ADDRESSING_STYLE = plaintext("addressing_style").asCaseInsensitive();

    private static final Map<String, DataSourceConfigDefinition> FIELDS = DataSourceConfigDefinition.mapOf(
        CLIENT,
        ENDPOINT,
        REGION,
        ADDRESSING_STYLE
    );

    private S3xConfiguration(Map<String, Object> raw) {
        super(raw, FIELDS);
    }

    /** A data source that sets nothing: the node's {@code default} client with its own endpoint and region. */
    static S3xConfiguration defaults() {
        return new S3xConfiguration(Map.of());
    }

    @Override
    protected void validate(ValidationException errors) {
        String style = addressingStyle();
        if (style != null && Set.of("auto", "path", "virtual_hosted").contains(style) == false) {
            errors.addValidationError("Unsupported addressing_style value [" + style + "]; supported values: [auto, path, virtual_hosted]");
        }
        DataSourceValidationUtils.validateHttpUrl(endpoint(), ENDPOINT.name(), errors);
    }

    public static S3xConfiguration fromMap(Map<String, Object> raw) {
        return raw == null || raw.isEmpty() ? null : new S3xConfiguration(raw);
    }

    public static S3xConfiguration fromMap(Map<String, Object> raw, Set<String> preexistingSecretKeys) {
        return fromMap(raw);
    }

    public static Configured<S3xConfiguration> fromQueryConfig(Map<String, Object> raw) {
        return filterAndConstruct(raw, FIELDS, S3xConfiguration::new);
    }

    public String client() {
        String client = get(CLIENT.name());
        return client == null ? "default" : client;
    }

    public String endpoint() {
        return get(ENDPOINT.name());
    }

    public String region() {
        return get(REGION.name());
    }

    public String addressingStyle() {
        return get(ADDRESSING_STYLE.name());
    }
}
