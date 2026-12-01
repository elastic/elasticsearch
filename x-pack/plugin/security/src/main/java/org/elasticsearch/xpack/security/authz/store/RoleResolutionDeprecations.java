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

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

/** Reports deprecations discovered while resolving role descriptors. */
interface RoleResolutionDeprecations {

    RoleResolutionDeprecations LOG_IMMEDIATELY = new Immediate();

    /** Reports a deprecated named role and the reason for its deprecation. */
    void deprecatedRole(String name, String reason);

    /** Creates a parser handler that attributes deprecated descriptor fields to the given API key. */
    DeprecationHandler apiKeyFields(String apiKeyId);

    /** Emits warnings as they are reported when descriptors are read directly. */
    final class Immediate implements RoleResolutionDeprecations {
        // Keep the logger name used for named-role deprecations.
        private static final DeprecationLogger logger = DeprecationLogger.getLogger(RoleDescriptorStore.class);

        private Immediate() {}

        @Override
        public void deprecatedRole(String name, String reason) {
            logger.critical(
                DeprecationCategory.SECURITY,
                "deprecated_role-" + name,
                "The role [{}] is deprecated and will be removed in a future version of Elasticsearch. {}",
                name,
                reason
            );
        }

        @Override
        public DeprecationHandler apiKeyFields(String apiKeyId) {
            return ApiKeyRoleDeprecationHandler.logging(apiKeyId);
        }
    }

    /** Retains deprecations from role references that can finish on different threads. */
    final class Collector implements RoleResolutionDeprecations {
        private final Queue<Runnable> pending = new ConcurrentLinkedQueue<>();

        @Override
        public void deprecatedRole(String name, String reason) {
            pending.add(() -> LOG_IMMEDIATELY.deprecatedRole(name, reason));
        }

        @Override
        public DeprecationHandler apiKeyFields(String apiKeyId) {
            return new ApiKeyRoleDeprecationHandler(apiKeyId, pending::add);
        }

        /** Emits the collected deprecations after all role references finish, in the initiating request's context. */
        void emit() {
            pending.forEach(Runnable::run);
        }
    }
}
