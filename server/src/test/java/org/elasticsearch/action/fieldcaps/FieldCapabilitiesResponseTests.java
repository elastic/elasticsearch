/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.fieldcaps;

import org.elasticsearch.ElasticsearchExceptionTests;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.xcontent.ChunkedToXContent;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponseTests.randomIndexResponsesWithMappingHash;
import static org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponseTests.randomIndexResponsesWithoutMappingHash;
import static org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponseTests.randomMappingHashToIndices;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class FieldCapabilitiesResponseTests extends AbstractWireSerializingTestCase<FieldCapabilitiesResponse> {

    @Override
    protected FieldCapabilitiesResponse createTestInstance() {
        FieldCapabilitiesResponse randomResponse;
        List<FieldCapabilitiesIndexResponse> responses = new ArrayList<>();
        int numResponse = randomIntBetween(0, 10);
        for (int i = 0; i < numResponse; i++) {
            Map<String, IndexFieldCapabilities> fieldCaps = FieldCapabilitiesIndexResponseTests.randomFieldCaps();
            var indexMode = randomFrom(IndexMode.availableModes());
            responses.add(new FieldCapabilitiesIndexResponse("index_" + i, null, fieldCaps, randomBoolean(), indexMode, 0, 0, 0, 0, null));
        }
        randomResponse = FieldCapabilitiesResponse.builder().withIndexResponses(responses).build();
        return randomResponse;
    }

    @Override
    protected Writeable.Reader<FieldCapabilitiesResponse> instanceReader() {
        return FieldCapabilitiesResponse::new;
    }

    @Override
    protected FieldCapabilitiesResponse mutateInstance(FieldCapabilitiesResponse response) {
        Map<String, Map<String, FieldCapabilities>> mutatedResponses = new HashMap<>(response.get());

        int mutation = response.get().isEmpty() ? 0 : randomIntBetween(0, 2);

        switch (mutation) {
            case 0 -> {
                String toAdd = randomAlphaOfLength(10);
                mutatedResponses.put(
                    toAdd,
                    Collections.singletonMap(randomAlphaOfLength(10), FieldCapabilitiesTests.randomFieldCaps(toAdd))
                );
            }
            case 1 -> {
                String toRemove = randomFrom(mutatedResponses.keySet());
                mutatedResponses.remove(toRemove);
            }
            case 2 -> {
                String toReplace = randomFrom(mutatedResponses.keySet());
                mutatedResponses.put(
                    toReplace,
                    Collections.singletonMap(randomAlphaOfLength(10), FieldCapabilitiesTests.randomFieldCaps(toReplace))
                );
            }
        }
        return FieldCapabilitiesResponse.builder().withFields(mutatedResponses).build();
    }

    public void testFailureSerialization() throws IOException {
        FieldCapabilitiesResponse randomResponse = createResponseWithFailures();
        FieldCapabilitiesResponse deserialized = copyInstance(randomResponse);
        assertThat(deserialized.getIndices(), Matchers.equalTo(randomResponse.getIndices()));
        // only match size of failure list and indices, most exceptions don't support 'equals'
        List<FieldCapabilitiesFailure> deserializedFailures = deserialized.getFailures();
        assertEquals(deserializedFailures.size(), randomResponse.getFailures().size());
        int i = 0;
        for (FieldCapabilitiesFailure originalFailure : randomResponse.getFailures()) {
            FieldCapabilitiesFailure deserializedFaliure = deserializedFailures.get(i);
            assertThat(deserializedFaliure.getIndices(), Matchers.equalTo(originalFailure.getIndices()));
            i++;
        }
    }

    public void testFailureParsing() throws IOException {
        FieldCapabilitiesResponse randomResponse = createResponseWithFailures();
        boolean humanReadable = randomBoolean();
        XContentType xContentType = randomFrom(XContentType.values());
        BytesReference originalBytes = toShuffledXContent(
            ChunkedToXContent.wrapAsToXContent(randomResponse),
            xContentType,
            ToXContent.EMPTY_PARAMS,
            humanReadable
        );
        FieldCapabilitiesResponse parsedResponse;
        try (XContentParser parser = createParser(xContentType.xContent(), originalBytes)) {
            parsedResponse = FieldCapsUtils.parseFieldCapsResponse(parser);
            assertNull(parser.nextToken());
        }
        assertNotSame(parsedResponse, randomResponse);
        assertThat(parsedResponse.getIndices(), Matchers.equalTo(randomResponse.getIndices()));
        // only match size of failure list and indices, most exceptions don't support 'equals'
        List<FieldCapabilitiesFailure> deserializedFailures = parsedResponse.getFailures();
        assertEquals(deserializedFailures.size(), randomResponse.getFailures().size());
        int i = 0;
        for (FieldCapabilitiesFailure originalFailure : randomResponse.getFailures()) {
            FieldCapabilitiesFailure deserializedFaliure = deserializedFailures.get(i);
            assertThat(deserializedFaliure.getIndices(), Matchers.equalTo(originalFailure.getIndices()));
            i++;
        }
    }

    public static FieldCapabilitiesResponse createResponseWithFailures() {
        String[] indices = randomArray(randomIntBetween(1, 5), String[]::new, () -> randomAlphaOfLength(5));
        List<FieldCapabilitiesFailure> failures = new ArrayList<>();
        for (String index : indices) {
            if (randomBoolean() || failures.size() == 0) {
                failures.add(new FieldCapabilitiesFailure(new String[] { index }, ElasticsearchExceptionTests.randomExceptions().v2()));
            } else {
                failures.get(failures.size() - 1).addIndex(index);
            }
        }
        return FieldCapabilitiesResponse.builder().withIndices(indices).withFailures(failures).build();
    }

    private static FieldCapabilitiesResponse randomCCSResponse(List<FieldCapabilitiesIndexResponse> indexResponses) {
        int numFailures = between(0, 4);
        List<FieldCapabilitiesFailure> failures = new ArrayList<>();
        for (int i = 0; i < numFailures; i++) {
            String index = "index_" + i;
            failures.add(new FieldCapabilitiesFailure(new String[] { index }, ElasticsearchExceptionTests.randomExceptions().v2()));
        }
        return FieldCapabilitiesResponse.builder().withIndexResponses(indexResponses).withFailures(failures).build();
    }

    /** Checks the analyzer version boundary for both grouped and ungrouped cross-cluster responses. */
    public void testIndexAnalyzerSerialization() throws IOException {
        var title = new IndexFieldCapabilitiesBuilder("title", "text").indexAnalyzer("english")
            .indexAnalyzerPositionIncrementGap(7)
            .build();
        var body = new IndexFieldCapabilitiesBuilder("body", "text").indexLocalAnalyzer(true).build();
        var tag = new IndexFieldCapabilitiesBuilder("tag", "keyword").build();
        var fields = Map.of("title", title, "body", body, "tag", tag);
        var response = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(
                    new FieldCapabilitiesIndexResponse("ungrouped", null, fields, true, IndexMode.STANDARD, 0, 0, 0, 0, null),
                    new FieldCapabilitiesIndexResponse("grouped-1", "mapping", fields, true, IndexMode.STANDARD, 0, 0, 0, 0, null),
                    new FieldCapabilitiesIndexResponse("grouped-2", "mapping", fields, true, IndexMode.STANDARD, 0, 0, 0, 0, null)
                )
            )
            .build();
        var withoutAnalyzers = Map.of(
            "title",
            new IndexFieldCapabilitiesBuilder("title", "text").build(),
            "body",
            new IndexFieldCapabilitiesBuilder("body", "text").build(),
            "tag",
            tag
        );

        var current = copyInstance(response, FieldCapabilities.FIELD_CAPS_INDEX_ANALYZER);
        assertThat(fieldsPerIndex(current), equalTo(Collections.nCopies(3, fields)));
        var previous = copyInstance(response, TransportVersionUtils.getPreviousVersion(FieldCapabilities.FIELD_CAPS_INDEX_ANALYZER));
        assertThat(fieldsPerIndex(previous), equalTo(Collections.nCopies(3, withoutAnalyzers)));
    }

    public void testRuntimeFieldSerialization() throws IOException {
        var runtime = new IndexFieldCapabilitiesBuilder("items.calc", "long").isRuntimeField(true).build();
        var mapped = new IndexFieldCapabilitiesBuilder("items.qty", "long").build();
        var fields = Map.of("items.calc", runtime, "items.qty", mapped);
        var response = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(
                    new FieldCapabilitiesIndexResponse("ungrouped", null, fields, true, IndexMode.STANDARD, 0, 0, 0, 0, null),
                    new FieldCapabilitiesIndexResponse("grouped-1", "mapping", fields, true, IndexMode.STANDARD, 0, 0, 0, 0, null),
                    new FieldCapabilitiesIndexResponse("grouped-2", "mapping", fields, true, IndexMode.STANDARD, 0, 0, 0, 0, null)
                )
            )
            .build();
        var withoutFlag = Map.of("items.calc", new IndexFieldCapabilitiesBuilder("items.calc", "long").build(), "items.qty", mapped);

        var current = copyInstance(response, FieldCapabilities.FIELD_CAPS_RUNTIME_FIELD);
        assertThat(fieldsPerIndex(current), equalTo(Collections.nCopies(3, fields)));
        var previous = copyInstance(response, TransportVersionUtils.getPreviousVersion(FieldCapabilities.FIELD_CAPS_RUNTIME_FIELD));
        assertThat(fieldsPerIndex(previous), equalTo(Collections.nCopies(3, withoutFlag)));
    }

    private static List<Map<String, IndexFieldCapabilities>> fieldsPerIndex(FieldCapabilitiesResponse response) {
        return response.getIndexResponses().stream().map(FieldCapabilitiesIndexResponse::get).toList();
    }

    public void testSerializeCCSResponseBetweenNewClusters() throws Exception {
        Map<String, List<String>> mappingHashToIndices = randomMappingHashToIndices();
        List<FieldCapabilitiesIndexResponse> indexResponses = CollectionUtils.concatLists(
            randomIndexResponsesWithMappingHash(mappingHashToIndices),
            randomIndexResponsesWithoutMappingHash()
        );
        Randomness.shuffle(indexResponses);
        FieldCapabilitiesResponse inResponse = randomCCSResponse(indexResponses);

        final TransportVersion version = TransportVersionUtils.randomCompatibleVersion();
        final boolean hasColumnarMode = indexResponses.stream()
            .anyMatch(r -> r.getIndexMode() == IndexMode.COLUMNAR || r.getIndexMode() == IndexMode.LOGSDB_COLUMNAR);
        assumeTrue(
            "columnar index modes require transport version " + IndexMode.COLUMNAR_INDEX_MODES_ADDED,
            hasColumnarMode == false || version.supports(IndexMode.COLUMNAR_INDEX_MODES_ADDED)
        );
        final boolean hasVectordbDocumentMode = indexResponses.stream().anyMatch(r -> r.getIndexMode() == IndexMode.VECTORDB_DOCUMENT);
        assumeTrue(
            "vectordb_document index mode requires transport version " + IndexMode.VECTORDB_DOCUMENT_INDEX_MODE,
            hasVectordbDocumentMode == false || version.supports(IndexMode.VECTORDB_DOCUMENT_INDEX_MODE)
        );
        final boolean hasVectordbColumnarMode = indexResponses.stream().anyMatch(r -> r.getIndexMode() == IndexMode.VECTORDB_COLUMNAR);
        assumeTrue(
            "vectordb_columnar index mode requires transport version " + IndexMode.VECTORDB_COLUMNAR_INDEX_MODE,
            hasVectordbColumnarMode == false || version.supports(IndexMode.VECTORDB_COLUMNAR_INDEX_MODE)
        );
        final boolean hasInferenceField = indexResponses.stream()
            .flatMap(r -> r.get().values().stream())
            .anyMatch(IndexFieldCapabilities::isInference);
        assumeTrue(
            "inference field flag requires transport version " + FieldCapabilities.FIELD_CAPS_INFERENCE_FIELD,
            hasInferenceField == false || version.supports(FieldCapabilities.FIELD_CAPS_INFERENCE_FIELD)
        );
        final boolean hasIndexAnalyzer = indexResponses.stream()
            .flatMap(r -> r.get().values().stream())
            .anyMatch(fc -> fc.indexAnalyzer() != null || fc.indexLocalAnalyzer());
        assumeTrue(
            "index analyzer requires transport version " + FieldCapabilities.FIELD_CAPS_INDEX_ANALYZER,
            hasIndexAnalyzer == false || version.supports(FieldCapabilities.FIELD_CAPS_INDEX_ANALYZER)
        );
        final boolean hasPassthrough = indexResponses.stream()
            .flatMap(r -> r.get().values().stream())
            .anyMatch(fc -> fc.isPassthrough() != null);
        assumeTrue(
            "passthrough flag requires transport version " + FieldCapabilities.FIELD_CAPS_PASSTHROUGH,
            hasPassthrough == false || version.supports(FieldCapabilities.FIELD_CAPS_PASSTHROUGH)
        );
        final boolean hasSingleValued = indexResponses.stream()
            .flatMap(r -> r.get().values().stream())
            .anyMatch(IndexFieldCapabilities::isStaticallySingleValued);
        assumeTrue(
            "single valued flag requires transport version " + FieldCapabilities.FIELD_CAPS_SINGLE_VALUED,
            hasSingleValued == false || version.supports(FieldCapabilities.FIELD_CAPS_SINGLE_VALUED)
        );

        final FieldCapabilitiesResponse outResponse = copyInstance(inResponse, version);
        assertThat(
            outResponse.getFailures().stream().flatMap(f -> Arrays.stream(f.getIndices())).toList(),
            equalTo(inResponse.getFailures().stream().flatMap(f -> Arrays.stream(f.getIndices())).toList())
        );
        final List<FieldCapabilitiesIndexResponse> inList = inResponse.getIndexResponses();
        final List<FieldCapabilitiesIndexResponse> outList = outResponse.getIndexResponses();
        assertThat(outList, hasSize(inList.size()));
        assertThat(
            outList.stream().sorted(Comparator.comparing(FieldCapabilitiesIndexResponse::getIndexName)).toList(),
            equalTo(inList.stream().sorted(Comparator.comparing(FieldCapabilitiesIndexResponse::getIndexName)).toList())
        );

        Map<String, List<FieldCapabilitiesIndexResponse>> groupedResponses = outList.stream()
            .filter(r -> r.canMatch() && r.getIndexMappingHash() != null)
            .collect(Collectors.groupingBy(FieldCapabilitiesIndexResponse::getIndexMappingHash));
        assertThat(groupedResponses.keySet(), equalTo(mappingHashToIndices.keySet()));

        // Asserts responses of indices with the same mapping hash must be shared.
        for (Map.Entry<String, List<FieldCapabilitiesIndexResponse>> e : groupedResponses.entrySet()) {
            List<String> indices = mappingHashToIndices.get(e.getKey());
            List<FieldCapabilitiesIndexResponse> rs = e.getValue();
            assertThat(rs.stream().map(FieldCapabilitiesIndexResponse::getIndexName).sorted().toList(), equalTo(indices));
            for (FieldCapabilitiesIndexResponse r : rs) {
                assertTrue(r.canMatch());
                assertSame(r.get(), rs.get(0).get());
            }
        }
    }
}
