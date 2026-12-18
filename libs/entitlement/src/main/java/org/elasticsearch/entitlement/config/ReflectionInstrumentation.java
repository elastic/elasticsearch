/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement.config;

import org.elasticsearch.entitlement.instrumentation.MethodKey;
import org.elasticsearch.entitlement.rules.DeniedEntitlementStrategy;
import org.elasticsearch.entitlement.rules.EntitlementRule;
import org.elasticsearch.entitlement.rules.EntitlementRulesBuilder;
import org.elasticsearch.entitlement.rules.Policies;
import org.elasticsearch.entitlement.rules.TypeToken;
import org.elasticsearch.entitlement.runtime.registry.InternalInstrumentationRegistry;

import java.lang.invoke.MethodHandles;
import java.lang.reflect.AccessibleObject;
import java.util.List;

/**
 * Rules for the ways to get private access to a class.
 * They only act when the target is a JDK class. See {@link Policies#privateAccess(Class)}.
 */
public class ReflectionInstrumentation implements InstrumentationConfig {

    // Named by string. We do not compile against the jdk.unsupported module.
    private static final String REFLECTION_FACTORY = "sun/reflect/ReflectionFactory";
    // Named by string. The package is not exported at compile time.
    private static final String INTERNAL_UNSAFE = "jdk/internal/misc/Unsafe";

    @Override
    public void init(InternalInstrumentationRegistry registry) {
        EntitlementRulesBuilder builder = new EntitlementRulesBuilder(registry);

        // Also covers Field, Method and Constructor, which override setAccessible.
        builder.on(AccessibleObject.class, rule -> {
            rule.callingVoid(AccessibleObject::setAccessible, Boolean.class)
                .enforce((target, flag) -> flag ? Policies.privateAccess(target) : Policies.empty())
                .elseThrowNotEntitled();
            rule.calling(AccessibleObject::trySetAccessible).enforce(Policies::privateAccess).elseThrowNotEntitled();
            rule.callingVoidStatic(AccessibleObject::setAccessible, AccessibleObject[].class, Boolean.class)
                .enforce((targets, flag) -> flag ? Policies.privateAccess(targets) : Policies.empty())
                .elseThrowNotEntitled();
        });

        builder.on(MethodHandles.class, rule -> {
            rule.callingStatic(MethodHandles::privateLookupIn, new TypeToken<Class<?>>() {}, TypeToken.of(MethodHandles.Lookup.class))
                .enforce((target, _) -> Policies.privateAccess(target))
                .elseThrowNotEntitled();
        });

        // Public, but only reachable by code that the package is opened to.
        registry.registerRule(
            new EntitlementRule(
                new MethodKey(INTERNAL_UNSAFE, "getUnsafe", List.of()),
                _ -> Policies.privateJdkAccess(),
                new DeniedEntitlementStrategy.NotEntitledDeniedEntitlementStrategy()
            )
        );

        // Makes a constructor that skips the constructors of the target class.
        registry.registerRule(
            new EntitlementRule(
                new MethodKey(REFLECTION_FACTORY, "newConstructorForSerialization", List.of("java.lang.Class")),
                args -> Policies.privateAccess((Class<?>) args[1]),
                new DeniedEntitlementStrategy.NotEntitledDeniedEntitlementStrategy()
            )
        );
        registry.registerRule(
            new EntitlementRule(
                new MethodKey(
                    REFLECTION_FACTORY,
                    "newConstructorForSerialization",
                    List.of("java.lang.Class", "java.lang.reflect.Constructor")
                ),
                args -> Policies.privateAccess((Class<?>) args[1]),
                new DeniedEntitlementStrategy.NotEntitledDeniedEntitlementStrategy()
            )
        );
    }
}
