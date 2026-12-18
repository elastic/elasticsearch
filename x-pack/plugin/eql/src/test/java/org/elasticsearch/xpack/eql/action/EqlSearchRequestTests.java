/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.eql.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.fetch.subphase.FieldAndFormat;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.async.AsyncTask;
import org.elasticsearch.xpack.eql.AbstractBWCSerializationTestCase;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.elasticsearch.index.query.AbstractQueryBuilder.parseTopLevelQuery;
import static org.elasticsearch.xpack.eql.EqlTestUtils.pitId;
import static org.elasticsearch.xpack.ql.TestUtils.randomRuntimeMappings;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.startsWith;

public class EqlSearchRequestTests extends AbstractBWCSerializationTestCase<EqlSearchRequest> {

    // TODO: possibly add mutations
    static String defaultTestFilter = """
        {
           "match" : {
               "foo": "bar"
           }}""";

    static String defaultTestIndex = "endgame-*";
    boolean ccsMinimizeRoundtrips;

    @Before
    public void setup() {}

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        SearchModule searchModule = new SearchModule(Settings.EMPTY, Collections.emptyList());
        return new NamedWriteableRegistry(searchModule.getNamedWriteables());
    }

    @Override
    protected NamedXContentRegistry xContentRegistry() {
        SearchModule searchModule = new SearchModule(Settings.EMPTY, Collections.emptyList());
        return new NamedXContentRegistry(searchModule.getNamedXContents());
    }

    @Override
    protected EqlSearchRequest createTestInstance() {
        try {
            List<FieldAndFormat> randomFetchFields = new ArrayList<>();
            int fetchFieldsCount = randomIntBetween(0, 5);
            for (int j = 0; j < fetchFieldsCount; j++) {
                randomFetchFields.add(new FieldAndFormat(randomAlphaOfLength(10), randomAlphaOfLength(10)));
            }
            if (randomFetchFields.isEmpty()) {
                randomFetchFields = null;
            }
            QueryBuilder filter = parseFilter(defaultTestFilter);
            ccsMinimizeRoundtrips = randomBoolean();
            return new EqlSearchRequest().indices(defaultTestIndex)
                .filter(filter)
                .timestampField(randomAlphaOfLength(10))
                .eventCategoryField(randomAlphaOfLength(10))
                .fetchSize(randomIntBetween(1, 50))
                .size(randomInt(50))
                .query(randomAlphaOfLength(10))
                .ccsMinimizeRoundtrips(ccsMinimizeRoundtrips)
                .waitForCompletionTimeout(randomTimeValue())
                .keepAlive(randomBoolean() ? randomTimeValue() : null)
                .keepOnCompletion(randomBoolean())
                .allowPartialSearchResults(randomBoolean())
                .allowPartialSequenceResults(randomBoolean())
                .projectRouting(randomAlphaOfLength(10))
                .fetchFields(randomFetchFields)
                .runtimeMappings(randomRuntimeMappings())
                .resultPosition(randomFrom("tail", "head"))
                .maxSamplesPerKey(randomIntBetween(1, 1000));
        } catch (IOException ex) {
            assertNotNull("unexpected IOException " + ex.getCause().getMessage(), ex);
        }
        return null;
    }

    @Override
    protected EqlSearchRequest mutateInstance(EqlSearchRequest instance) {
        return null;// TODO implement https://github.com/elastic/elasticsearch/issues/25929
    }

    protected QueryBuilder parseFilter(String filter) throws IOException {
        XContentParser parser = createParser(JsonXContent.jsonXContent, filter);
        return parseFilter(parser);
    }

    protected QueryBuilder parseFilter(XContentParser parser) throws IOException {
        QueryBuilder parseInnerQueryBuilder = parseTopLevelQuery(parser);
        assertNull(parser.nextToken());
        return parseInnerQueryBuilder;
    }

    public void testOriginalPatternSurvivesALaterRewriteAndTheWireCopyKeepsWhatItReceived() throws IOException {
        EqlSearchRequest request = createTestInstance();
        String[] pattern = request.originalIndices();
        request.indices("logs-0001");
        assertArrayEquals(new String[] { "logs-0001" }, request.indices());
        assertArrayEquals(pattern, request.originalIndices());

        EqlSearchRequest received = copyWriteable(request, getNamedWriteableRegistry(), EqlSearchRequest::new);
        assertArrayEquals(new String[] { "logs-0001" }, received.indices());
        assertArrayEquals(new String[] { "logs-0001" }, received.originalIndices());
        received.indices("logs-0001", "logs-0002");
        assertArrayEquals(new String[] { "logs-0001" }, received.originalIndices());
    }

    public void testExternalPointInTimeIsNeverSerialized() {
        EqlSearchRequest request = createTestInstance().externalPointInTime(new ExternalPointInTime(pitId("logs"), id -> {}));
        AssertionError e = expectThrows(
            AssertionError.class,
            () -> copyWriteable(request, getNamedWriteableRegistry(), EqlSearchRequest::new)
        );
        assertThat(e.getMessage(), containsString("an external point in time is coordinator-local"));
    }

    public void testAnExternalPointInTimeAcceptsOnlyLocalSynchronousSearches() {
        ExternalPointInTime external = new ExternalPointInTime(pitId("logs"), id -> {});
        assertNull(new EqlSearchRequest().indices("logs", "-logs-old").query("any where true").externalPointInTime(external).validate());
        assertNull(new EqlSearchRequest().indices("remote1:logs").query("any where true").validate());

        ActionRequestValidationException remote = new EqlSearchRequest().indices("logs", "remote1:logs", "remote2:logs")
            .query("any where true")
            .externalPointInTime(external)
            .validate();
        assertThat(
            remote.validationErrors(),
            equalTo(List.of("remote index [remote1:logs] is not supported with an external point in time"))
        );

        ActionRequestValidationException crossProject = new EqlSearchRequest().indices("logs")
            .query("any where true")
            .projectRouting("_alias:linked")
            .externalPointInTime(external)
            .validate();
        assertThat(
            crossProject.validationErrors(),
            equalTo(List.of("cross-project search is not supported with an external point in time"))
        );

        ActionRequestValidationException async = new EqlSearchRequest().indices("logs")
            .query("any where true")
            .waitForCompletionTimeout(TimeValue.timeValueSeconds(1))
            .externalPointInTime(external)
            .validate();
        assertThat(
            async.validationErrors(),
            equalTo(List.of("[wait_for_completion_timeout] is not supported with an external point in time"))
        );
    }

    public void testAnExternalPointInTimeWithARemoteContextIsRejected() {
        ExternalPointInTime external = new ExternalPointInTime(pitId("logs", "remote1:logs"), id -> {});
        ActionRequestValidationException e = new EqlSearchRequest().indices("logs")
            .query("any where true")
            .externalPointInTime(external)
            .validate();
        assertThat(
            e.validationErrors(),
            equalTo(List.of("the external point in time holds remote index [remote1:logs], which is not supported"))
        );
    }

    public void testAnUndecodableExternalPointInTimeIsRejected() {
        BytesArray garbage = new BytesArray(randomByteArrayOfLength(between(0, 64)));
        ActionRequestValidationException e = new EqlSearchRequest().indices("logs")
            .query("any where true")
            .externalPointInTime(new ExternalPointInTime(garbage, id -> {}))
            .validate();
        assertThat(e.validationErrors(), contains(startsWith("invalid external point in time id: ")));
    }

    public void testTurningOffTheSourceIsCoordinatorLocal() throws IOException {
        EqlSearchRequest request = createTestInstance();
        assertTrue(request.fetchSource());
        assertTrue(copyInstance(request).fetchSource());
        request.fetchSource(false);
        expectThrows(AssertionError.class, () -> copyInstance(request));
    }

    public void testKeepingTheFetchChargeIsCoordinatorLocal() throws IOException {
        EqlSearchRequest request = createTestInstance();
        assertFalse(request.keepFetchCharge());
        assertFalse(copyInstance(request).keepFetchCharge());
        request.keepFetchCharge(true);
        expectThrows(AssertionError.class, () -> copyInstance(request));
    }

    @Override
    protected Writeable.Reader<EqlSearchRequest> instanceReader() {
        return EqlSearchRequest::new;
    }

    @Override
    protected EqlSearchRequest doParseInstance(XContentParser parser) {
        return EqlSearchRequest.fromXContent(parser).indices(defaultTestIndex).ccsMinimizeRoundtrips(ccsMinimizeRoundtrips);
    }

    @Override
    protected EqlSearchRequest mutateInstanceForVersion(EqlSearchRequest instance, TransportVersion version) {
        EqlSearchRequest mutatedInstance = new EqlSearchRequest();
        mutatedInstance.indices(instance.indices());
        mutatedInstance.indicesOptions(instance.indicesOptions());
        mutatedInstance.filter(instance.filter());
        mutatedInstance.timestampField(instance.timestampField());
        mutatedInstance.tiebreakerField(instance.tiebreakerField());
        mutatedInstance.eventCategoryField(instance.eventCategoryField());
        mutatedInstance.size(instance.size());
        mutatedInstance.fetchSize(instance.fetchSize());
        mutatedInstance.query(instance.query());
        mutatedInstance.ccsMinimizeRoundtrips(instance.ccsMinimizeRoundtrips());
        mutatedInstance.waitForCompletionTimeout(instance.waitForCompletionTimeout());
        if (version.supports(AsyncTask.ASYNC_DEFAULT_KEEP_ALIVE_SETTING) == false) {
            // old wire format cannot represent null; a null keepAlive is written as DEFAULT_KEEP_ALIVE
            mutatedInstance.keepAlive(instance.keepAlive() != null ? instance.keepAlive() : EqlSearchRequest.LEGACY_DEFAULT_KEEP_ALIVE);
        } else {
            mutatedInstance.keepAlive(instance.keepAlive());
        }
        mutatedInstance.keepOnCompletion(instance.keepOnCompletion());
        mutatedInstance.fetchFields(instance.fetchFields());
        mutatedInstance.runtimeMappings(instance.runtimeMappings());
        mutatedInstance.resultPosition(instance.resultPosition());
        mutatedInstance.maxSamplesPerKey(instance.maxSamplesPerKey());
        mutatedInstance.allowPartialSearchResults(instance.allowPartialSearchResults());
        mutatedInstance.allowPartialSequenceResults(instance.allowPartialSequenceResults());
        mutatedInstance.projectRouting(instance.getProjectRouting());

        return mutatedInstance;
    }
}
