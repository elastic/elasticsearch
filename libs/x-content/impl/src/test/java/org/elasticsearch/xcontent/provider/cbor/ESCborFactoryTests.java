/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.xcontent.provider.cbor;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.dataformat.cbor.CBORFactory;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.provider.XContentImplUtils;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

/** The CBOR factory takes the settings of its builder, as the factories of the other formats do. */
public class ESCborFactoryTests extends ESTestCase {

    public void testTheSettingsOfTheBuilderAreApplied() {
        ESCborFactoryBuilder builder = ESCborFactory.builder();
        builder.disable(JsonFactory.Feature.INTERN_FIELD_NAMES);
        builder.streamReadConstraints(StreamReadConstraints.builder().maxStringLength(12_345).build());
        CBORFactory factory = builder.build();

        assertThat(factory, is(org.hamcrest.Matchers.instanceOf(ESCborFactory.class)));
        assertThat(factory.isEnabled(JsonFactory.Feature.INTERN_FIELD_NAMES), is(false));
        assertThat(factory.streamReadConstraints().getMaxStringLength(), equalTo(12_345));
    }

    /** The control: a setting that the builder does not change keeps its default, so the test above is not satisfied by a constant. */
    public void testADefaultBuilderKeepsTheDefaults() {
        CBORFactory factory = ESCborFactory.builder().build();

        assertThat(factory.isEnabled(JsonFactory.Feature.INTERN_FIELD_NAMES), is(true));
        assertThat(factory.streamReadConstraints().getMaxStringLength(), equalTo(StreamReadConstraints.DEFAULT_MAX_STRING_LEN));
    }

    public void testTheCommonConfigurationIsAppliedToCbor() {
        CBORFactory factory = XContentImplUtils.configure(ESCborFactory.builder());

        assertThat(factory.isEnabled(JsonFactory.Feature.INTERN_FIELD_NAMES), is(false));
        assertThat(factory.streamReadConstraints().getMaxStringLength(), equalTo(Integer.MAX_VALUE));
        assertThat(factory.streamReadConstraints().getMaxNameLength(), equalTo(Integer.MAX_VALUE));
    }
}
