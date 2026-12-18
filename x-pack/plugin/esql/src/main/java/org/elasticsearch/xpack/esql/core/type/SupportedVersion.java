/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.util.FeatureFlag;

import java.util.function.Supplier;

public interface SupportedVersion {
    boolean supportedOn(TransportVersion version, boolean currentBuildIsSnapshot);

    default boolean supportedLocally() {
        return supportedOn(TransportVersion.current(), Build.current().isSnapshot());
    }

    default boolean underConstruction() {
        return false;
    }

    SupportedVersion SUPPORTED_ON_ALL_NODES = new SupportedVersion() {
        @Override
        public boolean supportedOn(TransportVersion version, boolean currentBuildIsSnapshot) {
            return true;
        }

        @Override
        public String toString() {
            return "SupportedOnAllVersions";
        }
    };

    /**
     * Types that are actively being built. These types are
     * <ul>
     *     <li>Not returned from Elasticsearch on release builds.</li>
     *     <li>Not included in generated documentation</li>
     *     <li>
     *         Not tested by {@code ErrorsForCasesWithoutExamplesTestCase} subclasses.
     *         When a function supports a type it includes a test case in its subclass
     *         of {@code AbstractFunctionTestCase}. If a function does not support
     *         them like {@code TO_STRING} then the tests won't notice. See class javadoc
     *         for instructions on adding new types, but that usually involves adding support
     *         for that type to a handful of functions. Once you've done that you should be
     *         able to turn your new type from under construction into released and update
     *         a few error messages.
     *     </li>
     * </ul>
     * <p>
     *     Snapshot builds treat these as supported starting from the version they were created on,
     *     so that we can write tests before actually turning on the support for the type.
     *     Mixed/multi cluster tests with older nodes should be skipped based on SNAPSHOT-only
     *     capabilites, as always.
     */
    // To turn an in-development type on in release builds, use underFeatureFlag. It only decides
    // where the type is usable on the wire and in a plan; such a type is still under construction,
    // so the other checks on DataType.UNDER_CONSTRUCTION (such as the types listed in function
    // docs and the types tests randomize over) keep leaving it out.
    static SupportedVersion underConstruction(TransportVersion createdVersion) {
        return new SupportedVersion() {
            @Override
            public boolean supportedOn(TransportVersion version, boolean currentBuildIsSnapshot) {
                return currentBuildIsSnapshot && version.supports(createdVersion);
            }

            @Override
            public String toString() {
                return "UnderConstruction";
            }

            @Override
            public boolean underConstruction() {
                return true;
            }
        };
    }

    /**
     * Types that are {@link #underConstruction} but usable wherever {@code flag} is on, in a release build as in a snapshot
     * build, from the version they were created on. {@code flag} is read only when support is checked.
     */
    static SupportedVersion underFeatureFlag(Supplier<FeatureFlag> flag, TransportVersion createdVersion) {
        return new SupportedVersion() {
            @Override
            public boolean supportedOn(TransportVersion version, boolean currentBuildIsSnapshot) {
                return flag.get().isEnabled() && version.supports(createdVersion);
            }

            @Override
            public String toString() {
                return "UnderFeatureFlag[" + flag.get() + "]";
            }

            @Override
            public boolean underConstruction() {
                return true;
            }
        };
    }

    /**
     * Types that are supported starting with the given version.
     * <p>
     * Snapshot builds treat these as supported from their created version onward, so that any existing tests
     * using them should continue to work.
     */
    static SupportedVersion supportedSince(TransportVersion createdVersion, TransportVersion supportedVersion) {
        assert supportedVersion.supports(createdVersion) : "support for a type cannot be enabled before its initial creation";
        return new SupportedVersion() {
            @Override
            public boolean supportedOn(TransportVersion version, boolean currentBuildIsSnapshot) {
                return currentBuildIsSnapshot ? version.supports(createdVersion) : version.supports(supportedVersion);
            }

            @Override
            public String toString() {
                return "SupportedOn[" + supportedVersion + "]";
            }
        };
    }
}
