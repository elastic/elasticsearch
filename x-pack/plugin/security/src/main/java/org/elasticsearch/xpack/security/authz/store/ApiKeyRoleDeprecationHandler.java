/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.security.authz.store;

import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.xcontent.DeprecationHandler;
import org.elasticsearch.xcontent.XContentLocation;
import org.elasticsearch.xpack.security.authc.ApiKeyService;

import java.util.function.Consumer;
import java.util.function.Supplier;

/** Attributes field deprecations in stored role descriptors to the API key they came from. */
public final class ApiKeyRoleDeprecationHandler implements DeprecationHandler {
    // Preserve the logger name for API key field deprecations.
    private static final DeprecationLogger logger = DeprecationLogger.getLogger(ApiKeyService.class);

    private final String apiKeyId;
    private final Consumer<Runnable> emit;

    /** Logs field deprecations in the context that parses the descriptors. */
    public static DeprecationHandler logging(String apiKeyId) {
        return new ApiKeyRoleDeprecationHandler(apiKeyId, Runnable::run);
    }

    ApiKeyRoleDeprecationHandler(String apiKeyId, Consumer<Runnable> emit) {
        this.apiKeyId = apiKeyId;
        this.emit = emit;
    }

    @Override
    public void logRenamedField(String parserName, Supplier<XContentLocation> location, String oldName, String currentName) {
        warn(
            "{}Deprecated field [{}] used in api key [{}], expected [{}] instead",
            prefix(parserName, location),
            oldName,
            apiKeyId,
            currentName
        );
    }

    @Override
    public void logReplacedField(String parserName, Supplier<XContentLocation> location, String oldName, String replacedName) {
        warn(
            "{}Deprecated field [{}] used in api key [{}], replaced by [{}]",
            prefix(parserName, location),
            oldName,
            apiKeyId,
            replacedName
        );
    }

    @Override
    public void logRemovedField(String parserName, Supplier<XContentLocation> location, String removedName) {
        warn(
            "{}Deprecated field [{}] used in api key [{}], which is unused and will be removed entirely",
            prefix(parserName, location),
            removedName,
            apiKeyId
        );
    }

    private static String prefix(String parserName, Supplier<XContentLocation> location) {
        return parserName == null ? "" : "[" + parserName + "][" + location.get() + "] ";
    }

    private void warn(String message, Object... parameters) {
        emit.accept(() -> logger.warn(DeprecationCategory.API, "api_key_field", message, parameters));
    }
}
