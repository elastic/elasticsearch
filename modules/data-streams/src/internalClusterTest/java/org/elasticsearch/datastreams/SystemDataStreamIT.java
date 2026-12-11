/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.datastreams;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.snapshots.features.ResetFeatureStateResponse.ResetFeatureStateStatus;
import org.elasticsearch.action.datastreams.DeleteDataStreamAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate.DataStreamTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamFailureStore;
import org.elasticsearch.cluster.metadata.DataStreamOptions;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.network.NetworkModule;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
import org.elasticsearch.indices.ExecutorNames;
import org.elasticsearch.indices.SystemDataStreamDescriptor;
import org.elasticsearch.indices.SystemDataStreamDescriptor.Type;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.transport.netty4.Netty4Plugin;
import org.elasticsearch.xcontent.ObjectPath;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

import static org.elasticsearch.cluster.metadata.MetadataIndexTemplateService.DEFAULT_TIMESTAMP_FIELD;
import static org.elasticsearch.test.rest.ESRestTestCase.entityAsMap;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;

public class SystemDataStreamIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(DataStreamsPlugin.class);
        plugins.add(TestSystemDataStreamPlugin.class);
        plugins.add(MapperExtrasPlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(NetworkModule.HTTP_TYPE_KEY, Netty4Plugin.NETTY_HTTP_TRANSPORT_NAME)
            .build();
    }

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    @SuppressWarnings("unchecked")
    public void testSystemDataStreamCRUD() throws Exception {
        try (RestClient restClient = createRestClient()) {
            Request putRequest = new Request("PUT", "/_data_stream/.test-data-stream");

            // no product header
            ResponseException re = expectThrows(ResponseException.class, () -> restClient.performRequest(putRequest));
            assertThat(re.getMessage(), containsString("reserved for system"));

            // wrong header
            putRequest.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "wrong").build());
            re = expectThrows(ResponseException.class, () -> restClient.performRequest(putRequest));
            assertThat(re.getMessage(), containsString("accessed by product"));

            // correct
            putRequest.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "product").build());
            Response putResponse = restClient.performRequest(putRequest);
            assertThat(putResponse.getStatusLine().getStatusCode(), is(200));

            // system data streams are hidden
            Request listAllVisibleRequest = new Request("GET", "/_data_stream");
            Response listAllVisibleResponse = restClient.performRequest(listAllVisibleRequest);
            assertThat(listAllVisibleResponse.getStatusLine().getStatusCode(), is(200));
            Map<String, Object> visibleResponseMap = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(listAllVisibleResponse.getEntity()),
                false
            );
            List<Object> visibleDataStreams = (List<Object>) visibleResponseMap.get("data_streams");
            assertThat(visibleDataStreams.size(), is(0));

            // list - no header needed
            Request listAllRequest = new Request("GET", "/_data_stream");
            listAllRequest.addParameter("expand_wildcards", "open,hidden");
            Response listAllResponse = restClient.performRequest(listAllRequest);
            assertThat(listAllResponse.getStatusLine().getStatusCode(), is(200));
            Map<String, Object> responseMap = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(listAllResponse.getEntity()),
                false
            );
            List<Object> dataStreams = (List<Object>) responseMap.get("data_streams");
            assertThat(dataStreams.size(), is(1));

            Request listRequest = new Request("GET", "/_data_stream/.test-data-stream");
            Response listResponse = restClient.performRequest(listRequest);
            assertThat(listResponse.getStatusLine().getStatusCode(), is(200));
            responseMap = XContentHelper.convertToMap(XContentType.JSON.xContent(), EntityUtils.toString(listResponse.getEntity()), false);
            dataStreams = (List<Object>) responseMap.get("data_streams");
            assertThat(dataStreams.size(), is(1));

            // delete
            Request deleteRequest = new Request("DELETE", "/_data_stream/.test-data-stream");

            // no header
            re = expectThrows(ResponseException.class, () -> restClient.performRequest(deleteRequest));
            assertThat(re.getMessage(), containsString("reserved for system"));

            // incorrect header
            deleteRequest.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "wrong").build());
            re = expectThrows(ResponseException.class, () -> restClient.performRequest(deleteRequest));
            assertThat(re.getMessage(), containsString("accessed by product"));

            // correct
            deleteRequest.setOptions(putRequest.getOptions());
            Response deleteResponse = restClient.performRequest(deleteRequest);
            assertThat(deleteResponse.getStatusLine().getStatusCode(), is(200));
        }
    }

    public void testDataStreamStats() throws Exception {
        try (RestClient restClient = createRestClient()) {
            Request putRequest = new Request("PUT", "/_data_stream/.test-data-stream");
            putRequest.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "product").build());
            Response putResponse = restClient.performRequest(putRequest);
            assertThat(putResponse.getStatusLine().getStatusCode(), is(200));

            Request statsRequest = new Request("GET", "/_data_stream/_stats");
            statsRequest.addParameter("expand_wildcards", "open,hidden");
            Response response = restClient.performRequest(statsRequest);
            assertThat(response.getStatusLine().getStatusCode(), is(200));

            Map<String, Object> map = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(response.getEntity()),
                false
            );
            assertThat(map.get("data_stream_count"), equalTo(1));
        }
    }

    public void testSystemDataStreamWithFailureStore() throws Exception {
        String dataStreamName = ".test-failure-store";
        RequestOptions productHeader = RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "product").build();
        try (RestClient restClient = createRestClient()) {
            Request indexRequest = new Request("POST", "/" + dataStreamName + "/_doc");
            indexRequest.setOptions(productHeader);
            String value = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(System.currentTimeMillis());
            indexRequest.setJsonEntity(
                String.format(Locale.ROOT, "{\"%s\":\"%s\",\"count\":\"not-a-number\"}", DEFAULT_TIMESTAMP_FIELD, value)
            );

            Response indexResponse = restClient.performRequest(indexRequest);
            assertThat(indexResponse.getStatusLine().getStatusCode(), is(201));
            Map<String, Object> responseMap = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(indexResponse.getEntity()),
                false
            );
            assertThat(responseMap.get("result"), equalTo("created"));
            assertThat((String) responseMap.get("_index"), startsWith(DataStream.FAILURE_STORE_PREFIX));
            assertThat(responseMap.get("failure_store"), equalTo("used"));

            // Rollover
            Request rolloverRequest = new Request("POST", "/" + dataStreamName + "::failures/_rollover");
            rolloverRequest.setOptions(productHeader);
            Response rolloverResponse = restClient.performRequest(rolloverRequest);
            assertThat(rolloverResponse.getStatusLine().getStatusCode(), is(200));
            responseMap = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(rolloverResponse.getEntity()),
                false
            );
            assertThat(responseMap.get("acknowledged"), equalTo(true));
            assertThat(responseMap.get("rolled_over"), equalTo(true));
            assertThat((String) responseMap.get("new_index"), startsWith(DataStream.FAILURE_STORE_PREFIX));

            // Edit data stream options
            Request editOptionsRequest = new Request("PUT", "/_data_stream/" + dataStreamName + "/_options");
            editOptionsRequest.setJsonEntity("{\"failure_store\":{\"enabled\":\"false\"}}");
            editOptionsRequest.setOptions(productHeader);
            Response editOptionsResponse = restClient.performRequest(editOptionsRequest);
            assertThat(editOptionsResponse.getStatusLine().getStatusCode(), is(200));
            responseMap = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(editOptionsResponse.getEntity()),
                false
            );
            assertThat(responseMap.get("acknowledged"), equalTo(true));

            // delete
            Request deleteRequest = new Request("DELETE", "/_data_stream/" + dataStreamName);
            deleteRequest.setOptions(productHeader);
            Response deleteResponse = restClient.performRequest(deleteRequest);
            assertThat(deleteResponse.getStatusLine().getStatusCode(), is(200));
        }
    }

    @SuppressWarnings("unchecked")
    public void testSystemDataStreamReadWrite() throws Exception {
        try (RestClient restClient = createRestClient()) {
            Request putRequest = new Request("PUT", "/_data_stream/.test-data-stream");
            putRequest.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "product").build());
            Response putResponse = restClient.performRequest(putRequest);
            assertThat(putResponse.getStatusLine().getStatusCode(), is(200));

            // write
            Request index = new Request("POST", "/.test-data-stream/_doc");
            index.setJsonEntity("{ \"@timestamp\": \"2099-03-08T11:06:07.000Z\", \"name\": \"my-name\" }");
            index.addParameter("refresh", "true");

            // no product specified
            ResponseException re = expectThrows(ResponseException.class, () -> restClient.performRequest(index));
            assertThat(re.getMessage(), containsString("reserved for system"));

            // wrong header
            index.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "wrong").build());
            re = expectThrows(ResponseException.class, () -> restClient.performRequest(index));
            assertThat(re.getMessage(), containsString("accessed by product"));

            // correct
            index.setOptions(putRequest.getOptions());
            Response response = restClient.performRequest(index);
            assertEquals(201, response.getStatusLine().getStatusCode());

            Map<String, Object> responseMap = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(response.getEntity()),
                false
            );
            String indexName = (String) responseMap.get("_index");
            String id = (String) responseMap.get("_id");

            // get
            Request get = new Request("GET", "/" + indexName + "/_doc/" + id);

            // no product specified
            re = expectThrows(ResponseException.class, () -> restClient.performRequest(get));
            assertThat(re.getMessage(), containsString("reserved for system"));

            // wrong product
            get.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "wrong").build());
            re = expectThrows(ResponseException.class, () -> restClient.performRequest(get));
            assertThat(re.getMessage(), containsString("accessed by product"));

            // correct
            get.setOptions(putRequest.getOptions());
            Response getResponse = restClient.performRequest(get);
            assertThat(getResponse.getStatusLine().getStatusCode(), is(200));

            // search all
            Request search = new Request("GET", "/_search");
            search.addParameter("expand_wildcards", "open,hidden");
            search.setJsonEntity("{ \"query\": { \"match_all\": {} } }");

            // no header
            Response searchResponse = restClient.performRequest(search);
            assertThat(searchResponse.getStatusLine().getStatusCode(), is(200));
            responseMap = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(searchResponse.getEntity()),
                false
            );
            Map<String, Object> hits = (Map<String, Object>) responseMap.get("hits");
            List<Object> hitsHits = (List<Object>) hits.get("hits");
            assertThat(hitsHits.size(), is(0));

            // wrong header
            search.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "wrong").build());
            searchResponse = restClient.performRequest(search);
            assertThat(searchResponse.getStatusLine().getStatusCode(), is(200));
            responseMap = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(searchResponse.getEntity()),
                false
            );
            hits = (Map<String, Object>) responseMap.get("hits");
            hitsHits = (List<Object>) hits.get("hits");
            assertThat(hitsHits.size(), is(0));

            // correct
            search.setOptions(putRequest.getOptions());
            searchResponse = restClient.performRequest(search);
            assertThat(searchResponse.getStatusLine().getStatusCode(), is(200));
            responseMap = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(searchResponse.getEntity()),
                false
            );
            hits = (Map<String, Object>) responseMap.get("hits");
            hitsHits = (List<Object>) hits.get("hits");
            assertThat(hitsHits.size(), is(1));

            // search the datastream
            Request searchIdx = new Request("GET", "/.test-data-stream/_search");
            searchIdx.setJsonEntity("{ \"query\": { \"match_all\": {} } }");

            // no header
            re = expectThrows(ResponseException.class, () -> restClient.performRequest(searchIdx));
            assertThat(re.getMessage(), containsString("reserved for system"));

            // incorrect header
            searchIdx.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "wrong").build());
            re = expectThrows(ResponseException.class, () -> restClient.performRequest(searchIdx));
            assertThat(re.getMessage(), containsString("accessed by product"));

            // correct
            searchIdx.setOptions(putRequest.getOptions());
            searchResponse = restClient.performRequest(searchIdx);
            assertThat(searchResponse.getStatusLine().getStatusCode(), is(200));
            responseMap = XContentHelper.convertToMap(
                XContentType.JSON.xContent(),
                EntityUtils.toString(searchResponse.getEntity()),
                false
            );
            hits = (Map<String, Object>) responseMap.get("hits");
            hitsHits = (List<Object>) hits.get("hits");
            assertThat(hitsHits.size(), is(1));
        }
    }

    public void testUnmanagedSystemDataStreamUsesTemplateForItsName() throws Exception {
        String dataStreamName = ".test-unmanaged";
        RequestOptions productHeader = RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "product").build();
        try (RestClient restClient = createRestClient()) {
            // A broader template with a higher priority doesn't apply, so it can't take the data stream over
            Request broaderTemplate = new Request("PUT", "/_index_template/test-broader");
            broaderTemplate.setJsonEntity("""
                {"index_patterns":[".test-*"],"priority":500,"data_stream":{},"template":{"settings":{"index.refresh_interval":"5s"},
                "mappings":{"properties":{"broader":{"type":"keyword"}}}}}""");
            restClient.performRequest(broaderTemplate);
            Request indexRequest = new Request("POST", "/" + dataStreamName + "/_doc");
            indexRequest.setOptions(productHeader);
            indexRequest.setJsonEntity("{\"@timestamp\":\"2099-03-08T11:06:07.000Z\"}");
            ResponseException re = expectThrows(ResponseException.class, () -> restClient.performRequest(indexRequest));
            assertThat(re.getMessage(), containsString("no matching index template found for data stream [" + dataStreamName + "]"));

            restClient.performRequest(putTemplateRequest("test-unmanaged", dataStreamName, "first"));
            restClient.performRequest(indexRequest);

            restClient.performRequest(putTemplateRequest("test-unmanaged", dataStreamName, "second"));
            Request rolloverRequest = new Request("POST", "/" + dataStreamName + "/_rollover");
            rolloverRequest.setOptions(productHeader);
            restClient.performRequest(rolloverRequest);

            var project = internalCluster().clusterService().state().metadata().getProject();
            var writeIndex = project.index(project.dataStreams().get(dataStreamName).getWriteIndex());
            assertThat(writeIndex.isSystem(), is(true));
            Map<String, Object> writeIndexMapping = writeIndex.mapping().sourceAsMap();
            assertThat(ObjectPath.eval("properties.second.type", writeIndexMapping), equalTo("keyword"));
            assertThat(ObjectPath.eval("properties.broader", writeIndexMapping), nullValue());

            // The APIs that report the template of the data stream use the same template
            Map<String, Object> getResponse = entityAsMap(restClient.performRequest(new Request("GET", "/_data_stream/" + dataStreamName)));
            assertThat(ObjectPath.eval("data_streams.0.template", getResponse), equalTo("test-unmanaged"));
            Request getMappings = new Request("GET", "/_data_stream/" + dataStreamName + "/_mappings");
            getMappings.setOptions(productHeader);
            Map<String, Object> mappings = entityAsMap(restClient.performRequest(getMappings));
            assertThat(ObjectPath.eval("data_streams.0.effective_mappings.properties.second.type", mappings), equalTo("keyword"));
            assertThat(ObjectPath.eval("data_streams.0.effective_mappings.properties.broader", mappings), nullValue());
            Request getSettings = new Request("GET", "/_data_stream/" + dataStreamName + "/_settings");
            getSettings.setOptions(productHeader);
            Map<String, Object> settings = entityAsMap(restClient.performRequest(getSettings));
            assertThat(ObjectPath.eval("data_streams.0.name", settings), equalTo(dataStreamName));
            assertThat(ObjectPath.eval("data_streams.0.effective_settings.index.refresh_interval", settings), nullValue());
            Map<String, Object> simulated = entityAsMap(
                restClient.performRequest(new Request("POST", "/_index_template/_simulate_index/" + dataStreamName))
            );
            assertThat(ObjectPath.eval("template.mappings.properties.second.type", simulated), equalTo("keyword"));
            assertThat(ObjectPath.eval("template.mappings.properties.broader", simulated), nullValue());

            // The template of the data stream can't be removed or stop matching it, even though the broader template matches it
            re = expectThrows(
                ResponseException.class,
                () -> restClient.performRequest(new Request("DELETE", "/_index_template/test-unmanaged"))
            );
            assertThat(re.getMessage(), containsString("as they are in use by a data streams [" + dataStreamName + "]"));
            re = expectThrows(
                ResponseException.class,
                () -> restClient.performRequest(putTemplateRequest("test-unmanaged", ".test-other", "second"))
            );
            assertThat(re.getMessage(), containsString("would cause data streams [" + dataStreamName + "] to no longer match"));
        }
    }

    public void testUpdateSettingsAndMappingsOfUnmanagedSystemDataStream() throws Exception {
        String dataStreamName = ".test-unmanaged";
        RequestOptions productHeader = RequestOptions.DEFAULT.toBuilder().addHeader("X-elastic-product-origin", "product").build();
        try (RestClient restClient = createRestClient()) {
            Request putTemplate = new Request("PUT", "/_index_template/test-unmanaged");
            putTemplate.setJsonEntity(unmanagedTemplate(dataStreamName, "first"));
            restClient.performRequest(putTemplate);
            for (String name : List.of(dataStreamName, ".test-data-stream")) {
                Request createDataStream = new Request("PUT", "/_data_stream/" + name);
                createDataStream.setOptions(productHeader);
                restClient.performRequest(createDataStream);
            }

            Map<String, String> updates = Map.of(
                "_mappings",
                "{\"properties\":{\"second\":{\"type\":\"keyword\"}}}",
                "_settings",
                "{\"index.refresh_interval\":\"7s\"}"
            );
            for (Map.Entry<String, String> update : updates.entrySet()) {
                Request unmanagedUpdate = new Request("PUT", "/_data_stream/" + dataStreamName + "/" + update.getKey());
                unmanagedUpdate.setJsonEntity(update.getValue());
                Map<String, Object> response = entityAsMap(restClient.performRequest(unmanagedUpdate));
                assertThat(ObjectPath.eval("data_streams.0.applied_to_data_stream", response), is(false));
                assertThat(ObjectPath.eval("data_streams.0.error", response), containsString("reserved for system"));
                unmanagedUpdate.setOptions(productHeader);
                response = entityAsMap(restClient.performRequest(unmanagedUpdate));
                assertThat(ObjectPath.eval("data_streams.0.applied_to_data_stream", response), is(true));

                Request managedUpdate = new Request("PUT", "/_data_stream/.test-data-stream/" + update.getKey());
                managedUpdate.setJsonEntity(update.getValue());
                response = entityAsMap(restClient.performRequest(managedUpdate));
                assertThat(ObjectPath.eval("data_streams.0.error", response), equalTo("Cannot update a system data stream"));
            }

            Request rolloverRequest = new Request("POST", "/" + dataStreamName + "/_rollover");
            rolloverRequest.setOptions(productHeader);
            restClient.performRequest(rolloverRequest);

            var project = internalCluster().clusterService().state().metadata().getProject();
            var writeIndex = project.index(project.dataStreams().get(dataStreamName).getWriteIndex());
            assertThat(ObjectPath.eval("properties.second.type", writeIndex.mapping().sourceAsMap()), equalTo("keyword"));
            assertThat(writeIndex.getSettings().get("index.refresh_interval"), equalTo("7s"));
        }
    }

    private static String unmanagedTemplate(String indexPattern, String keywordField) {
        return Strings.format(
            "{\"index_patterns\":[\"%s\"],\"data_stream\":{},\"template\":{\"mappings\":{\"properties\":{\"%s\":{\"type\":\"keyword\"}}}}}",
            indexPattern,
            keywordField
        );
    }

    private static Request putTemplateRequest(String name, String indexPattern, String keywordField) {
        Request request = new Request("PUT", "/_index_template/" + name);
        request.setJsonEntity(Strings.format("""
            {"index_patterns":["%s"],"data_stream":{},"template":{"mappings":{"properties":{"%s":{"type":"keyword"}}}}}
            """, indexPattern, keywordField));
        return request;
    }

    @After
    public void cleanup() {
        try {
            PlainActionFuture<ResetFeatureStateStatus> stateStatusPlainActionFuture = new PlainActionFuture<>();
            new TestSystemDataStreamPlugin().cleanUpFeature(
                internalCluster().clusterService(),
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                internalCluster().client(),
                TEST_REQUEST_TIMEOUT,
                stateStatusPlainActionFuture
            );
            stateStatusPlainActionFuture.actionGet();
        } catch (ResourceNotFoundException e) {
            // ignore
        }
    }

    public static final class TestSystemDataStreamPlugin extends Plugin implements SystemIndexPlugin {

        @Override
        public Collection<SystemDataStreamDescriptor> getSystemDataStreamDescriptors() {
            try {
                CompressedXContent mappings = new CompressedXContent("{\"properties\":{\"name\":{\"type\":\"keyword\"}}}");
                return List.of(
                    new SystemDataStreamDescriptor(
                        ".test-data-stream",
                        "system data stream test",
                        Type.EXTERNAL,
                        ComposableIndexTemplate.builder()
                            .indexPatterns(List.of(".test-data-stream"))
                            .template(new Template(Settings.EMPTY, mappings, null))
                            .dataStreamTemplate(new DataStreamTemplate())
                            .build(),
                        Map.of(),
                        List.of("product"),
                        "product",
                        ExecutorNames.DEFAULT_SYSTEM_DATA_STREAM_THREAD_POOLS
                    ),
                    new SystemDataStreamDescriptor(
                        ".test-failure-store",
                        "system data stream test with failure store",
                        Type.EXTERNAL,
                        ComposableIndexTemplate.builder()
                            .indexPatterns(List.of(".test-failure-store"))
                            .template(
                                Template.builder()
                                    .mappings(new CompressedXContent("""
                                        {
                                            "properties": {
                                              "@timestamp" : {
                                                "type": "date"
                                              },
                                              "count": {
                                                "type": "long"
                                              }
                                            }
                                        }"""))
                                    .dataStreamOptions(
                                        new DataStreamOptions.Template(DataStreamFailureStore.builder().enabled(true).buildTemplate())
                                    )
                            )
                            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                            .build(),
                        Map.of(),
                        List.of("product"),
                        "product",
                        ExecutorNames.DEFAULT_SYSTEM_DATA_STREAM_THREAD_POOLS
                    ),
                    new SystemDataStreamDescriptor(
                        ".test-unmanaged",
                        "unmanaged system data stream test",
                        Type.EXTERNAL_UNMANAGED,
                        null,
                        Map.of(),
                        List.of("product"),
                        "product",
                        ExecutorNames.DEFAULT_SYSTEM_DATA_STREAM_THREAD_POOLS
                    )
                );
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public String getFeatureName() {
            return SystemDataStreamIT.class.getSimpleName();
        }

        @Override
        public String getFeatureDescription() {
            return "Integration testing of system data streams";
        }

        @Override
        public void cleanUpFeature(
            ClusterService clusterService,
            ProjectResolver projectResolver,
            Client client,
            TimeValue masterNodeTimeout,
            ActionListener<ResetFeatureStateStatus> listener
        ) {
            Collection<SystemDataStreamDescriptor> dataStreamDescriptors = getSystemDataStreamDescriptors();
            final DeleteDataStreamAction.Request request = new DeleteDataStreamAction.Request(
                TEST_REQUEST_TIMEOUT,
                dataStreamDescriptors.stream()
                    .map(SystemDataStreamDescriptor::getDataStreamName)
                    .collect(Collectors.toList())
                    .toArray(Strings.EMPTY_ARRAY)
            );
            request.indicesOptions(
                IndicesOptions.builder(request.indicesOptions())
                    .concreteTargetOptions(IndicesOptions.ConcreteTargetOptions.ALLOW_UNAVAILABLE_TARGETS)
                    .build()
            );
            try {
                client.execute(
                    DeleteDataStreamAction.INSTANCE,
                    request,
                    ActionListener.wrap(
                        response -> SystemIndexPlugin.super.cleanUpFeature(
                            clusterService,
                            projectResolver,
                            client,
                            masterNodeTimeout,
                            listener
                        ),
                        e -> {
                            Throwable unwrapped = ExceptionsHelper.unwrapCause(e);
                            if (unwrapped instanceof ResourceNotFoundException) {
                                SystemIndexPlugin.super.cleanUpFeature(
                                    clusterService,
                                    projectResolver,
                                    client,
                                    masterNodeTimeout,
                                    listener
                                );
                            } else {
                                listener.onFailure(e);
                            }
                        }
                    )
                );
            } catch (Exception e) {
                Throwable unwrapped = ExceptionsHelper.unwrapCause(e);
                if (unwrapped instanceof ResourceNotFoundException) {
                    SystemIndexPlugin.super.cleanUpFeature(clusterService, projectResolver, client, masterNodeTimeout, listener);
                } else {
                    listener.onFailure(e);
                }
            }
        }
    }
}
