/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec.internal.vectorization;

import org.apache.lucene.util.Constants;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class ESVectorizationProviderTests extends BaseVectorizationTests {

    /**
     * The Panama provider must be selected on any supported Hotspot runtime, including the bundled JDK, so that a bundled
     * JDK upgrade cannot silently fall back to the scalar implementation.
     */
    public void testPanamaProviderSelected() {
        assumeTrue("Panama provider requires Java 21+", Runtime.version().feature() >= 21);
        assumeTrue("Panama provider requires a Hotspot VM", Constants.IS_HOTSPOT_VM);
        assertThat(maybePanamaProvider(), not(instanceOf(DefaultESVectorizationProvider.class)));
    }
}
