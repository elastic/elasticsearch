/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndex;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexTests;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

public class ListAiIndicesActionTests extends AbstractBWCWireSerializationTestCase<ListAiIndicesAction.Response> {

    @Override
    protected Writeable.Reader<ListAiIndicesAction.Response> instanceReader() {
        return ListAiIndicesAction.Response::new;
    }

    @Override
    protected ListAiIndicesAction.Response createTestInstance() {
        return new ListAiIndicesAction.Response(randomList(0, 3, AiIndexTests::randomAiIndex));
    }

    @Override
    protected ListAiIndicesAction.Response mutateInstance(ListAiIndicesAction.Response instance) {
        List<AiIndex> results = new ArrayList<>(instance.results());
        results.add(AiIndexTests.randomAiIndex());
        return new ListAiIndicesAction.Response(results);
    }

    @Override
    protected ListAiIndicesAction.Response mutateInstanceForVersion(ListAiIndicesAction.Response instance, TransportVersion version) {
        return instance;
    }

    @SuppressWarnings("unchecked")
    public void testToXContent() {
        ListAiIndicesAction.Response response = new ListAiIndicesAction.Response(
            List.of(AiIndexTests.randomAiIndex(), AiIndexTests.randomAiIndex())
        );
        Map<String, Object> map = XContentHelper.convertToMap(XContentType.JSON.xContent(), Strings.toString(response), false);
        assertThat(map.get("count"), equalTo(2));
        assertThat((List<Object>) map.get("results"), hasSize(2));
    }

    public void testRequestValidate() {
        assertThat(new ListAiIndicesAction.Request("default").validate(), nullValue());
        assertThat(new ListAiIndicesAction.Request((String) null).validate().validationErrors(), contains("[space] is required"));
    }
}
