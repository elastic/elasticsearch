/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.termsenum;

import org.apache.lucene.index.IndexWriter;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.ArrayUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.IndicesModule;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.test.AbstractXContentSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.termsenum.action.AllowPartialNotSupportedException;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumAction;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumRequest;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

public class TermsEnumRequestTests extends AbstractXContentSerializingTestCase<TermsEnumRequest> {
    private NamedXContentRegistry xContentRegistry;
    private NamedWriteableRegistry namedWriteableRegistry;

    @Before
    public void initRegistries() throws Exception {
        SearchModule searchModule = new SearchModule(Settings.EMPTY, Collections.emptyList());
        List<NamedWriteableRegistry.Entry> entries = new ArrayList<>();
        entries.addAll(IndicesModule.getNamedWriteables());
        entries.addAll(searchModule.getNamedWriteables());
        namedWriteableRegistry = new NamedWriteableRegistry(entries);
        xContentRegistry = new NamedXContentRegistry(searchModule.getNamedXContents());
    }

    @Override
    protected TermsEnumRequest createTestInstance() {
        TermsEnumRequest request = new TermsEnumRequest();
        request.size(randomIntBetween(1, 20));
        request.field(randomAlphaOfLengthBetween(3, 10));
        request.caseInsensitive(randomBoolean());
        request.allowPartial(randomBoolean());
        if (randomBoolean()) {
            request.indexFilter(QueryBuilders.termQuery("field", randomAlphaOfLength(5)));
        }
        String[] randomIndices = new String[randomIntBetween(1, 5)];
        for (int i = 0; i < randomIndices.length; i++) {
            randomIndices[i] = randomAlphaOfLengthBetween(5, 10);
        }
        request.indices(randomIndices);
        if (randomBoolean()) {
            request.indicesOptions(randomBoolean() ? IndicesOptions.strictExpand() : IndicesOptions.lenientExpandOpen());
        }
        request.includeResolvedTo(randomBoolean());
        return request;
    }

    @Override
    protected TermsEnumRequest createXContextTestInstance(XContentType xContentType) {
        return createTestInstance()
            // these options are outside of the xcontent
            .indices("test")
            .indicesOptions(TermsEnumRequest.DEFAULT_INDICES_OPTIONS);
    }

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        return namedWriteableRegistry;
    }

    @Override
    protected NamedXContentRegistry xContentRegistry() {
        return xContentRegistry;
    }

    @Override
    protected Writeable.Reader<TermsEnumRequest> instanceReader() {
        return TermsEnumRequest::new;
    }

    @Override
    protected TermsEnumRequest doParseInstance(XContentParser parser) throws IOException {
        return TermsEnumAction.fromXContent(parser, "test");
    }

    @Override
    protected TermsEnumRequest mutateInstance(TermsEnumRequest instance) throws IOException {
        List<Consumer<TermsEnumRequest>> mutators = new ArrayList<>();
        mutators.add(request -> { request.field(randomValueOtherThan(request.field(), () -> randomAlphaOfLengthBetween(3, 10))); });
        mutators.add(request -> {
            String[] indices = ArrayUtils.concat(instance.indices(), generateRandomStringArray(5, 10, false, false));
            request.indices(indices);
        });
        mutators.add(request -> {
            IndicesOptions indicesOptions = randomValueOtherThan(
                request.indicesOptions(),
                () -> IndicesOptions.fromOptions(randomBoolean(), randomBoolean(), randomBoolean(), randomBoolean())
            );
            request.indicesOptions(indicesOptions);
        });
        mutators.add(request -> request.allowPartial(request.allowPartial() == false));
        mutators.add(
            request -> request.indexFilter(request.indexFilter() != null ? request.indexFilter().boost(2) : QueryBuilders.matchAllQuery())
        );
        TermsEnumRequest mutatedInstance = copyInstance(instance);
        Consumer<TermsEnumRequest> mutator = randomFrom(mutators);
        mutator.accept(mutatedInstance);
        return mutatedInstance;
    }

    public void testAllowsCrossProject() {
        TermsEnumRequest request = new TermsEnumRequest();
        assertTrue(request.allowsCrossProject());
    }

    public void testProjectRoutingValidation() {
        TermsEnumRequest request = new TermsEnumRequest();
        request.field("field");
        request.projectRouting("some-project");
        ActionRequestValidationException validationException = request.validate();
        assertNotNull(validationException);
        assertEquals(1, validationException.validationErrors().size());
        assertThat(validationException.validationErrors().get(0), org.hamcrest.Matchers.containsString("project_routing"));

        // project_routing is valid when CPS IndicesOptions are set
        TermsEnumRequest cpsRequest = new TermsEnumRequest();
        cpsRequest.field("field");
        cpsRequest.indicesOptions(
            IndicesOptions.builder(TermsEnumRequest.DEFAULT_INDICES_OPTIONS)
                .crossProjectModeOptions(new IndicesOptions.CrossProjectModeOptions(true))
                .build()
        );
        cpsRequest.projectRouting("some-project");
        assertNull(cpsRequest.validate());
    }

    public void testValidation() {
        TermsEnumRequest request = new TermsEnumRequest();
        ActionRequestValidationException validationException = request.validate();
        assertEquals(1, validationException.validationErrors().size());
        assertEquals("field cannot be null", validationException.validationErrors().get(0));

        request.field("field");
        validationException = request.validate();
        assertNull(validationException);

        request.timeout(null);
        validationException = request.validate();
        assertEquals(1, validationException.validationErrors().size());
        assertEquals("Timeout cannot be null", validationException.validationErrors().get(0));

        request.timeout(TimeValue.timeValueSeconds(61));
        validationException = request.validate();
        assertEquals(1, validationException.validationErrors().size());
        assertEquals("Timeout cannot be > 1 minute", validationException.validationErrors().get(0));

        request.timeout(TimeValue.timeValueSeconds(10));
        request.string(randomAlphaOfLengthBetween(1, IndexWriter.MAX_TERM_LENGTH));
        validationException = request.validate();
        assertNull(validationException);

        request.string(randomAlphaOfLengthBetween(IndexWriter.MAX_TERM_LENGTH + 1, IndexWriter.MAX_TERM_LENGTH + 100));
        validationException = request.validate();
        assertEquals(1, validationException.validationErrors().size());
        assertEquals(
            "prefix string larger than 32766 characters, which is the maximum allowed term length for keyword fields.",
            validationException.validationErrors().get(0)
        );
    }

    /**
     * A node that predates {@code allow_partial} would silently ignore it and fail on the very fields it is meant to rescue, so
     * sending the flag to one must fail rather than drop it.
     */
    public void testAllowPartialIsRejectedByNodesThatDoNotKnowIt() throws IOException {
        TransportVersion older = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("terms_enum_allow_partial"));
        TermsEnumRequest withoutFlag = createTestInstance().allowPartial(false);
        assertEquals(withoutFlag, copyInstance(withoutFlag, older));
        TermsEnumRequest withFlag = createTestInstance().allowPartial(true);
        expectThrows(AllowPartialNotSupportedException.class, () -> copyInstance(withFlag, older));
    }
}
