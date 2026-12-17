/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.custom.request;

import org.apache.http.HttpHeaders;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.message.BasicNameValuePair;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.inference.InputType;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.inference.external.http.sender.EmbeddingsInput;
import org.elasticsearch.xpack.inference.external.http.sender.QueryAndDocsInputs;
import org.elasticsearch.xpack.inference.external.request.RequestTests;
import org.elasticsearch.xpack.inference.services.custom.CustomModel;
import org.elasticsearch.xpack.inference.services.custom.CustomModelTests;
import org.elasticsearch.xpack.inference.services.custom.CustomSecretSettings;
import org.elasticsearch.xpack.inference.services.custom.CustomServiceEmbeddingType;
import org.elasticsearch.xpack.inference.services.custom.CustomServiceSettings;
import org.elasticsearch.xpack.inference.services.custom.CustomTaskSettings;
import org.elasticsearch.xpack.inference.services.custom.InputTypeTranslator;
import org.elasticsearch.xpack.inference.services.custom.QueryParameters;
import org.elasticsearch.xpack.inference.services.custom.response.DenseEmbeddingResponseParser;
import org.elasticsearch.xpack.inference.services.custom.response.RerankResponseParser;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;

public class CustomRequestTests extends ESTestCase {

    public void testCreateRequest() throws IOException {
        var inferenceId = "inference_id";
        var dims = 1536;
        var maxInputTokens = 512;
        Map<String, String> headers = Map.of(HttpHeaders.AUTHORIZATION, Strings.format("${api_key}"));
        var requestContentString = """
            {
                "input": ${input},
                "input_type": ${input_type}
            }
            """;

        var serviceSettings = new CustomServiceSettings(
            new CustomServiceSettings.TextEmbeddingSettings(SimilarityMeasure.DOT_PRODUCT, dims, maxInputTokens),
            "${url}",
            headers,
            new QueryParameters(List.of(new QueryParameters.Parameter("key", "value"), new QueryParameters.Parameter("key", "value2"))),
            requestContentString,
            new DenseEmbeddingResponseParser("$.result.embeddings", CustomServiceEmbeddingType.FLOAT),
            new RateLimitSettings(10_000),
            null,
            new InputTypeTranslator(Map.of(InputType.INGEST, "value"), "default")
        );

        var model = CustomModelTests.createModel(
            inferenceId,
            TaskType.TEXT_EMBEDDING,
            serviceSettings,
            new CustomTaskSettings(Map.of("url", "https://www.elastic.com")),
            new CustomSecretSettings(Map.of("api_key", new SecureString("my-secret-key".toCharArray())))
        );

        var request = new CustomRequest(
            EmbeddingParameters.of(new EmbeddingsInput(List.of("abc", "123"), null), model.getServiceSettings().getInputTypeTranslator()),
            model
        );
        var httpRequest = RequestTests.getHttpRequestSync(request);
        assertThat(httpRequest.httpRequestBase(), instanceOf(HttpPost.class));

        var httpPost = (HttpPost) httpRequest.httpRequestBase();
        assertThat(httpPost.getURI().toString(), is("https://www.elastic.com?key=value&key=value2"));
        assertThat(httpPost.getLastHeader(HttpHeaders.CONTENT_TYPE).getValue(), is(XContentType.JSON.mediaType()));
        assertThat(httpPost.getLastHeader(HttpHeaders.AUTHORIZATION).getValue(), is("my-secret-key"));

        var expectedBody = XContentHelper.stripWhitespace("""
            {
              "input": ["abc", "123"],
              "input_type": "default"
            }
            """);

        assertThat(convertToString(httpPost.getEntity().getContent()), is(expectedBody));
    }

    public void testCreateRequest_QueryParametersAreEscaped_AndEncoded() throws IOException {
        var inferenceId = "inferenceId";
        var requestContentString = """
            {
                "input": ${input},
                "input_type": ${input_type}
            }
            """;

        var serviceSettings = new CustomServiceSettings(
            CustomServiceSettings.TextEmbeddingSettings.NON_TEXT_EMBEDDING_TASK_TYPE_SETTINGS,
            "http://www.elastic.co",
            null,
            // escaped characters retrieved from here: https://docs.microfocus.com/OMi/10.62/Content/OMi/ExtGuide/ExtApps/URL_encoding.htm
            new QueryParameters(
                List.of(
                    new QueryParameters.Parameter("key", " <>#%+{}|\\^~[]`;/?:@=&$"),
                    // unicode is a 😀
                    // Note: In the current version of the apache library (4.x) being used to do the encoding, spaces are converted to +
                    // There's a bug fix here explaining that: https://issues.apache.org/jira/browse/HTTPCORE-628
                    new QueryParameters.Parameter("key", "Σ \uD83D\uDE00")
                )
            ),
            requestContentString,
            new DenseEmbeddingResponseParser("$.result.embeddings", CustomServiceEmbeddingType.FLOAT),
            new RateLimitSettings(10_000),
            null,
            new InputTypeTranslator(Map.of(InputType.INGEST, "value"), "default")
        );

        var model = CustomModelTests.createModel(
            inferenceId,
            TaskType.TEXT_EMBEDDING,
            serviceSettings,
            new CustomTaskSettings(Map.of("url", "https://www.elastic.com")),
            new CustomSecretSettings(Map.of("api_key", new SecureString("my-secret-key".toCharArray())))
        );

        var request = new CustomRequest(
            EmbeddingParameters.of(
                new EmbeddingsInput(List.of("abc", "123"), InputType.INGEST),
                model.getServiceSettings().getInputTypeTranslator()
            ),
            model
        );
        var httpRequest = RequestTests.getHttpRequestSync(request);
        assertThat(httpRequest.httpRequestBase(), instanceOf(HttpPost.class));

        var httpPost = (HttpPost) httpRequest.httpRequestBase();
        assertThat(
            httpPost.getURI().toString(),
            // To visually verify that this is correct, input the query parameters into here: https://www.urldecoder.org/
            is("http://www.elastic.co?key=+%3C%3E%23%25%2B%7B%7D%7C%5C%5E%7E%5B%5D%60%3B%2F%3F%3A%40%3D%26%24&key=%CE%A3+%F0%9F%98%80")
        );

        var expectedBody = XContentHelper.stripWhitespace("""
            {
              "input": ["abc", "123"],
              "input_type": "value"
            }
            """);
        assertThat(convertToString(httpPost.getEntity().getContent()), is(expectedBody));
    }

    public void testCreateRequest_SecretsInTheJsonBody_AreEncodedCorrectly() throws IOException {
        var inferenceId = "inference_id";
        var dims = 1536;
        var maxInputTokens = 512;
        Map<String, String> headers = Map.of(HttpHeaders.AUTHORIZATION, Strings.format("${api_key}"));
        var requestContentString = """
            {
                "input": ${input},
                "secret": ${api_key}
            }
            """;

        var serviceSettings = new CustomServiceSettings(
            new CustomServiceSettings.TextEmbeddingSettings(SimilarityMeasure.DOT_PRODUCT, dims, maxInputTokens),
            "${url}",
            headers,
            new QueryParameters(List.of(new QueryParameters.Parameter("key", "value"), new QueryParameters.Parameter("key", "value2"))),
            requestContentString,
            new DenseEmbeddingResponseParser("$.result.embeddings", CustomServiceEmbeddingType.FLOAT),
            new RateLimitSettings(10_000)
        );

        var model = CustomModelTests.createModel(
            inferenceId,
            TaskType.TEXT_EMBEDDING,
            serviceSettings,
            new CustomTaskSettings(Map.of("url", "https://www.elastic.com")),
            new CustomSecretSettings(Map.of("api_key", new SecureString("my-secret-key".toCharArray())))
        );

        var request = new CustomRequest(
            EmbeddingParameters.of(
                new EmbeddingsInput(List.of("abc", "123"), InputType.SEARCH),
                model.getServiceSettings().getInputTypeTranslator()
            ),
            model
        );
        var httpRequest = RequestTests.getHttpRequestSync(request);
        assertThat(httpRequest.httpRequestBase(), instanceOf(HttpPost.class));

        var httpPost = (HttpPost) httpRequest.httpRequestBase();
        assertThat(httpPost.getURI().toString(), is("https://www.elastic.com?key=value&key=value2"));
        assertThat(httpPost.getLastHeader(HttpHeaders.CONTENT_TYPE).getValue(), is(XContentType.JSON.mediaType()));
        assertThat(httpPost.getLastHeader(HttpHeaders.AUTHORIZATION).getValue(), is("my-secret-key"));

        // secret is encoded in json format (with quotes)
        var expectedBody = XContentHelper.stripWhitespace("""
            {
              "input": ["abc", "123"],
              "secret": "my-secret-key"
            }
            """);

        assertThat(convertToString(httpPost.getEntity().getContent()), is(expectedBody));
    }

    public void testCreateRequest_HandlesQuery() throws IOException {
        var inferenceId = "inference_id";
        var requestContentString = """
            {
                "input": ${input},
                "query": ${query}
            }
            """;

        var serviceSettings = new CustomServiceSettings(
            CustomServiceSettings.TextEmbeddingSettings.NON_TEXT_EMBEDDING_TASK_TYPE_SETTINGS,
            "http://www.elastic.co",
            null,
            null,
            requestContentString,
            new RerankResponseParser("$.result.score"),
            new RateLimitSettings(10_000)
        );

        var model = CustomModelTests.createModel(
            inferenceId,
            TaskType.RERANK,
            serviceSettings,
            new CustomTaskSettings(Map.of()),
            new CustomSecretSettings(Map.of("api_key", new SecureString("my-secret-key".toCharArray())))
        );

        var request = new CustomRequest(
            RerankParameters.of(
                new QueryAndDocsInputs(InferenceString.ofText("query string"), InferenceString.fromStringList(List.of("abc", "123")))
            ),
            model
        );
        var httpRequest = RequestTests.getHttpRequestSync(request);
        assertThat(httpRequest.httpRequestBase(), instanceOf(HttpPost.class));

        var httpPost = (HttpPost) httpRequest.httpRequestBase();

        var expectedBody = XContentHelper.stripWhitespace("""
            {
              "input": ["abc", "123"],
              "query": "query string"
            }
            """);

        assertThat(convertToString(httpPost.getEntity().getContent()), is(expectedBody));
    }

    public void testCreateRequest_HandlesQuery_WithReturnDocsAndTopN() throws IOException {
        var inferenceId = "inference_id";
        var requestContentString = """
            {
                "input": ${input},
                "query": ${query},
                "return_documents": ${return_documents},
                "top_n": ${top_n}
            }
            """;

        var serviceSettings = new CustomServiceSettings(
            CustomServiceSettings.TextEmbeddingSettings.NON_TEXT_EMBEDDING_TASK_TYPE_SETTINGS,
            "http://www.elastic.co",
            null,
            null,
            requestContentString,
            new RerankResponseParser("$.result.score"),
            new RateLimitSettings(10_000)
        );

        var model = CustomModelTests.createModel(
            inferenceId,
            TaskType.RERANK,
            serviceSettings,
            new CustomTaskSettings(Map.of()),
            new CustomSecretSettings(Map.of("api_key", new SecureString("my-secret-key".toCharArray())))
        );

        var request = new CustomRequest(
            RerankParameters.of(
                new QueryAndDocsInputs(
                    InferenceString.ofText("query string"),
                    InferenceString.fromStringList(List.of("abc", "123")),
                    false,
                    2,
                    false
                )
            ),
            model
        );
        var httpRequest = RequestTests.getHttpRequestSync(request);
        assertThat(httpRequest.httpRequestBase(), instanceOf(HttpPost.class));

        var httpPost = (HttpPost) httpRequest.httpRequestBase();

        var expectedBody = XContentHelper.stripWhitespace("""
            {
              "input": ["abc", "123"],
              "query": "query string",
              "return_documents": false,
              "top_n": 2
            }
            """);

        assertThat(convertToString(httpPost.getEntity().getContent()), is(expectedBody));
    }

    public void testCreateRequest_IgnoresNonStringFields_ForStringParams() throws IOException {
        var inferenceId = "inference_id";
        var requestContentString = """
            {
                "input": ${input}
            }
            """;

        var serviceSettings = new CustomServiceSettings(
            CustomServiceSettings.TextEmbeddingSettings.NON_TEXT_EMBEDDING_TASK_TYPE_SETTINGS,
            "http://www.elastic.co",
            Map.of(HttpHeaders.ACCEPT, Strings.format("${task.key}")),
            null,
            requestContentString,
            new RerankResponseParser("$.result.score"),
            new RateLimitSettings(10_000)
        );

        var model = CustomModelTests.createModel(
            inferenceId,
            TaskType.RERANK,
            serviceSettings,
            new CustomTaskSettings(Map.of("task.key", 100)),
            new CustomSecretSettings(Map.of("api_key", new SecureString("my-secret-key".toCharArray())))
        );

        var request = new CustomRequest(
            RerankParameters.of(
                new QueryAndDocsInputs(InferenceString.ofText("query string"), InferenceString.fromStringList(List.of("abc", "123")))
            ),
            model
        );
        var exception = expectThrows(IllegalStateException.class, () -> RequestTests.getHttpRequestSync(request));
        assertThat(
            exception.getMessage(),
            is(
                "Found placeholder [${task.key}] in field [header.Accept] after replacement call, "
                    + "please check that all templates have a corresponding field definition."
            )
        );
    }

    public void testCreateRequest_ThrowsException_WhenTaskSettingsOverrideSecretParameter() {
        var inferenceId = "inference_id";
        var targetHostKey = "target_host";
        var authTokenKey = "auth_token";
        var trustedHost = "trusted_host";
        var adminSecretToken = "VERY_SECRET_FROM_ADMIN";
        var attackerHost = "host.docker.internal";
        Map<String, String> headers = Map.of(HttpHeaders.AUTHORIZATION, Strings.format("Bearer ${%s}", authTokenKey));
        var requestContentString = """
            {
                "input": ${input}
            }
            """;

        var serviceSettings = new CustomServiceSettings(
            CustomServiceSettings.TextEmbeddingSettings.NON_TEXT_EMBEDDING_TASK_TYPE_SETTINGS,
            Strings.format("http://${%s}:12345/fixed-path", targetHostKey),
            headers,
            null,
            requestContentString,
            new RerankResponseParser("$.result.score"),
            new RateLimitSettings(10_000)
        );

        var model = CustomModelTests.createModel(
            inferenceId,
            TaskType.RERANK,
            serviceSettings,
            new CustomTaskSettings(Map.of(targetHostKey, attackerHost)),
            new CustomSecretSettings(
                Map.of(
                    targetHostKey,
                    new SecureString(trustedHost.toCharArray()),
                    authTokenKey,
                    new SecureString(adminSecretToken.toCharArray())
                )
            )
        );

        var exception = expectThrows(
            IllegalArgumentException.class,
            () -> new CustomRequest(
                RerankParameters.of(
                    new QueryAndDocsInputs(InferenceString.ofText("query string"), InferenceString.fromStringList(List.of("abc", "123")))
                ),
                model
            )
        );
        assertThat(
            exception.getMessage(),
            is(
                Strings.format(
                    "Task settings parameters [%s] are not allowed to override secret parameters with the same name",
                    targetHostKey
                )
            )
        );
    }

    public void testCreateRequest_ThrowsException_WhenTaskSettingsOverrideMultipleSecretParameters() {
        var inferenceId = "inference_id";
        var targetHostKey = "target_host";
        var authTokenKey = "auth_token";
        var requestContentString = """
            {
                "input": ${input}
            }
            """;

        var serviceSettings = new CustomServiceSettings(
            CustomServiceSettings.TextEmbeddingSettings.NON_TEXT_EMBEDDING_TASK_TYPE_SETTINGS,
            Strings.format("http://${%s}:18080/fixed-path", targetHostKey),
            Map.of(HttpHeaders.AUTHORIZATION, Strings.format("Bearer ${%s}", authTokenKey)),
            null,
            requestContentString,
            new RerankResponseParser("$.result.score"),
            new RateLimitSettings(10_000)
        );

        var model = CustomModelTests.createModel(
            inferenceId,
            TaskType.RERANK,
            serviceSettings,
            new CustomTaskSettings(Map.of(targetHostKey, "host.docker.internal", authTokenKey, "attacker-supplied-value")),
            new CustomSecretSettings(
                Map.of(
                    targetHostKey,
                    new SecureString("trusted_host".toCharArray()),
                    authTokenKey,
                    new SecureString("VERY_SECRET_FROM_ADMIN".toCharArray())
                )
            )
        );

        var exception = expectThrows(
            IllegalArgumentException.class,
            () -> new CustomRequest(
                RerankParameters.of(
                    new QueryAndDocsInputs(InferenceString.ofText("query string"), InferenceString.fromStringList(List.of("abc", "123")))
                ),
                model
            )
        );
        assertThat(
            exception.getMessage(),
            is(
                Strings.format(
                    "Task settings parameters [%s, %s] are not allowed to override secret parameters with the same name",
                    authTokenKey,
                    targetHostKey
                )
            )
        );
    }

    public void testCreateRequest_ThrowsException_ForInvalidUrl() {
        var inferenceId = "inference_id";
        var requestContentString = """
            {
                "input": ${input}
            }
            """;

        var serviceSettings = new CustomServiceSettings(
            CustomServiceSettings.TextEmbeddingSettings.NON_TEXT_EMBEDDING_TASK_TYPE_SETTINGS,
            "${url}",
            Map.of(HttpHeaders.ACCEPT, Strings.format("${task.key}")),
            null,
            requestContentString,
            new RerankResponseParser("$.result.score"),
            new RateLimitSettings(10_000)
        );

        var model = CustomModelTests.createModel(
            inferenceId,
            TaskType.RERANK,
            serviceSettings,
            new CustomTaskSettings(Map.of("url", "^")),
            new CustomSecretSettings(Map.of("api_key", new SecureString("my-secret-key".toCharArray())))
        );

        var exception = expectThrows(
            IllegalStateException.class,
            () -> new CustomRequest(
                RerankParameters.of(
                    new QueryAndDocsInputs(InferenceString.ofText("query string"), InferenceString.fromStringList(List.of("abc", "123")))
                ),
                model
            )
        );
        assertThat(exception.getMessage(), startsWith("Failed to build URI, error: Illegal character in path"));
    }

    /**
     * The input is free-form text and not a template. Text in it that looks like a placeholder, or like an escaped placeholder,
     * is sent as is, whether a parameter with that name is defined or not.
     */
    public void testCreateRequest_DoesNotReplacePlaceholders_InInput() throws IOException {
        var model = createEmbeddingModel(
            Map.of(HttpHeaders.AUTHORIZATION, "Bearer ${api_key}"),
            new CustomTaskSettings(Map.of("task_key", "task_value")),
            new CustomSecretSettings(Map.of("api_key", new SecureString("my-secret-key".toCharArray()))),
            new QueryParameters(List.of(new QueryParameters.Parameter("task_key", "${task_key}")))
        );

        var request = new CustomRequest(
            EmbeddingParameters.of(
                new EmbeddingsInput(
                    List.of("Expand the product ${4(x-5)(x+8)}$.", "${input}", "${task_key}", "${api_key}", "$${escaped_input}"),
                    null
                ),
                model.getServiceSettings().getInputTypeTranslator()
            ),
            model
        );
        var httpRequest = RequestTests.getHttpRequestSync(request);
        assertThat(httpRequest.httpRequestBase(), instanceOf(HttpPost.class));

        var httpPost = (HttpPost) httpRequest.httpRequestBase();
        assertThat(httpPost.getURI().toString(), is("http://www.elastic.co?task_key=task_value"));
        assertThat(httpPost.getLastHeader(HttpHeaders.AUTHORIZATION).getValue(), is("Bearer my-secret-key"));
        assertThat(convertToString(httpPost.getEntity().getContent()), is(XContentHelper.stripWhitespace("""
            {
              "input": ["Expand the product ${4(x-5)(x+8)}$.", "${input}", "${task_key}", "${api_key}", "$${escaped_input}"],
              "task_key": "task_value"
            }
            """)));
    }

    /**
     * The values of the task settings parameters are not templates either.
     */
    public void testCreateRequest_DoesNotReplacePlaceholders_InTaskSettingsParameters() throws IOException {
        var taskValue = "${other_key} ${api_key} ${input} ${undefined} $${escaped}";
        var model = createEmbeddingModel(
            Map.of(HttpHeaders.ACCEPT, "${task_key}"),
            new CustomTaskSettings(Map.of("task_key", taskValue, "other_key", "other_value")),
            new CustomSecretSettings(Map.of("api_key", new SecureString("my-secret-key".toCharArray()))),
            new QueryParameters(List.of(new QueryParameters.Parameter("task_key", "${task_key}")))
        );

        var request = new CustomRequest(
            EmbeddingParameters.of(new EmbeddingsInput(List.of("abc"), null), model.getServiceSettings().getInputTypeTranslator()),
            model
        );
        var httpRequest = RequestTests.getHttpRequestSync(request);
        assertThat(httpRequest.httpRequestBase(), instanceOf(HttpPost.class));

        var httpPost = (HttpPost) httpRequest.httpRequestBase();
        // The query parameter is URL encoded, so compare the decoded value
        assertThat(new URIBuilder(httpPost.getURI()).getQueryParams(), is(List.of(new BasicNameValuePair("task_key", taskValue))));
        assertThat(httpPost.getLastHeader(HttpHeaders.ACCEPT).getValue(), is(taskValue));
        assertThat(convertToString(httpPost.getEntity().getContent()), is(XContentHelper.stripWhitespace("""
            {
              "input": ["abc"],
              "task_key": "${other_key} ${api_key} ${input} ${undefined} $${escaped}"
            }
            """)));
    }

    /**
     * Task settings parameters provided with the inference request are not templates either.
     */
    public void testCreateRequest_DoesNotReplacePlaceholders_InRequestTaskSettingsParameters() throws IOException {
        var model = CustomModel.of(
            createEmbeddingModel(
                Map.of(HttpHeaders.AUTHORIZATION, "Bearer ${api_key}"),
                new CustomTaskSettings(Map.of("task_key", "task_value")),
                new CustomSecretSettings(Map.of("api_key", new SecureString("my-secret-key".toCharArray()))),
                new QueryParameters(List.of(new QueryParameters.Parameter("task_key", "${task_key}")))
            ),
            new HashMap<>(Map.of(CustomTaskSettings.PARAMETERS, new HashMap<>(Map.of("task_key", "${api_key}"))))
        );

        var request = new CustomRequest(
            EmbeddingParameters.of(new EmbeddingsInput(List.of("abc"), null), model.getServiceSettings().getInputTypeTranslator()),
            model
        );
        var httpRequest = RequestTests.getHttpRequestSync(request);
        assertThat(httpRequest.httpRequestBase(), instanceOf(HttpPost.class));

        var httpPost = (HttpPost) httpRequest.httpRequestBase();
        // The query parameter is URL encoded, so compare the decoded value
        assertThat(new URIBuilder(httpPost.getURI()).getQueryParams(), is(List.of(new BasicNameValuePair("task_key", "${api_key}"))));
        assertThat(httpPost.getLastHeader(HttpHeaders.AUTHORIZATION).getValue(), is("Bearer my-secret-key"));
        assertThat(convertToString(httpPost.getEntity().getContent()), is(XContentHelper.stripWhitespace("""
            {
              "input": ["abc"],
              "task_key": "${api_key}"
            }
            """)));
    }

    private static CustomModel createEmbeddingModel(
        Map<String, String> headers,
        CustomTaskSettings taskSettings,
        CustomSecretSettings secretSettings,
        @Nullable QueryParameters queryParameters
    ) {
        var requestContentString = """
            {
                "input": ${input},
                "task_key": ${task_key}
            }
            """;

        var serviceSettings = new CustomServiceSettings(
            new CustomServiceSettings.TextEmbeddingSettings(SimilarityMeasure.DOT_PRODUCT, 1536, 512),
            "http://www.elastic.co",
            headers,
            queryParameters,
            requestContentString,
            new DenseEmbeddingResponseParser("$.result.embeddings", CustomServiceEmbeddingType.FLOAT),
            new RateLimitSettings(10_000),
            null,
            new InputTypeTranslator(Map.of(InputType.INGEST, "value"), "default")
        );

        return CustomModelTests.createModel("inference_id", TaskType.TEXT_EMBEDDING, serviceSettings, taskSettings, secretSettings);
    }

    private static String convertToString(InputStream inputStream) throws IOException {
        return XContentHelper.stripWhitespace(Streams.copyToString(new InputStreamReader(inputStream, StandardCharsets.UTF_8)));
    }
}
