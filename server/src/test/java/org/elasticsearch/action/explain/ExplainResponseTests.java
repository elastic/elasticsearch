/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.explain;

import org.apache.lucene.search.Explanation;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.index.get.GetResultTests;
import org.elasticsearch.test.AbstractXContentSerializingTestCase;
import org.elasticsearch.test.RandomObjects;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.function.Predicate;

import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.hamcrest.Matchers.equalTo;

public class ExplainResponseTests extends AbstractXContentSerializingTestCase<ExplainResponse> {

    private static final ConstructingObjectParser<ExplainResponse, Boolean> PARSER = new ConstructingObjectParser<>(
        "explain",
        true,
        (arg, exists) -> new ExplainResponse((String) arg[0], (String) arg[1], exists, (Explanation) arg[2], (GetResult) arg[3])
    );

    static {
        PARSER.declareString(ConstructingObjectParser.constructorArg(), ExplainResponse._INDEX);
        PARSER.declareString(ConstructingObjectParser.constructorArg(), ExplainResponse._ID);
        final ConstructingObjectParser<Explanation, Boolean> explanationParser = getExplanationsParser();
        PARSER.declareObject(ConstructingObjectParser.optionalConstructorArg(), explanationParser, ExplainResponse.EXPLANATION);
        PARSER.declareObject(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> GetResultTests.parseInstanceFromEmbedded(p),
            ExplainResponse.GET
        );
    }

    @SuppressWarnings("unchecked")
    private static ConstructingObjectParser<Explanation, Boolean> getExplanationsParser() {
        final ConstructingObjectParser<Explanation, Boolean> explanationParser = new ConstructingObjectParser<>(
            "explanation",
            true,
            arg -> {
                if ((float) arg[0] > 0) {
                    return Explanation.match((float) arg[0], (String) arg[1], (Collection<Explanation>) arg[2]);
                } else {
                    return Explanation.noMatch((String) arg[1], (Collection<Explanation>) arg[2]);
                }
            }
        );
        explanationParser.declareFloat(ConstructingObjectParser.constructorArg(), ExplainResponse.VALUE);
        explanationParser.declareString(ConstructingObjectParser.constructorArg(), ExplainResponse.DESCRIPTION);
        explanationParser.declareObjectArray(ConstructingObjectParser.constructorArg(), explanationParser, ExplainResponse.DETAILS);
        return explanationParser;
    }

    @Override
    protected ExplainResponse doParseInstance(XContentParser parser) throws IOException {
        return PARSER.apply(parser, randomBoolean());
    }

    @Override
    protected Writeable.Reader<ExplainResponse> instanceReader() {
        return ExplainResponse::new;
    }

    @Override
    protected ExplainResponse createTestInstance() {
        return new ExplainResponse(
            randomAlphaOfLength(5),
            String.valueOf(randomIntBetween(1, 100)),
            randomBoolean(),
            randomExplanation(randomExplanation(randomExplanation()), randomExplanation()),
            GetResultTests.randomGetResult(XContentType.JSON).v2()
        );
    }

    @Override
    protected ExplainResponse mutateInstance(ExplainResponse instance) {
        String index = instance.getIndex();
        String id = instance.getId();
        Explanation explanation = instance.getExplanation();
        // note: the top-level "exists" flag is not part of ExplainResponse#equals, so only mutate the fields it compares,
        // including the GetResult fields that ExplainResponse#equals considers (isExists, sourceAsMap, fields)
        GetResult getResult = instance.getGetResult();
        switch (randomIntBetween(0, 3)) {
            case 0 -> index = randomValueOtherThan(index, () -> randomAlphaOfLength(5));
            case 1 -> id = randomValueOtherThan(id, () -> String.valueOf(randomIntBetween(1, 100)));
            case 2 -> explanation = randomValueOtherThan(
                explanation,
                () -> randomExplanation(randomExplanation(randomExplanation()), randomExplanation())
            );
            case 3 -> getResult = mutateGetResult(getResult);
            default -> throw new IllegalArgumentException("invalid randomization case");
        }
        return new ExplainResponse(index, id, instance.isExists(), explanation, getResult);
    }

    private static GetResult mutateGetResult(GetResult toMutate) {
        long seqNo = toMutate.getSeqNo();
        long primaryTerm = toMutate.getPrimaryTerm();
        boolean exists = toMutate.isExists();
        BytesReference source = toMutate.internalSourceRef();
        Map<String, DocumentField> documentFields = toMutate.getDocumentFields();
        Map<String, DocumentField> metaFields = toMutate.getMetadataFields();
        switch (randomIntBetween(0, 3)) {
            // flip exists, honoring the seqNo/primaryTerm invariants that entails
            case 0 -> {
                exists = exists == false;
                seqNo = exists ? between(0, Integer.MAX_VALUE) : UNASSIGNED_SEQ_NO;
                primaryTerm = exists ? between(1, 10) : UNASSIGNED_PRIMARY_TERM;
            }
            case 1 -> source = randomValueOtherThan(source, () -> RandomObjects.randomSource(random()));
            case 2 -> documentFields = randomFieldsMap();
            case 3 -> metaFields = randomFieldsMap();
            default -> throw new IllegalArgumentException("invalid randomization case");
        }
        return new GetResult(
            toMutate.getIndex(),
            toMutate.getId(),
            seqNo,
            primaryTerm,
            toMutate.getVersion(),
            exists,
            source,
            documentFields,
            metaFields
        );
    }

    private static Map<String, DocumentField> randomFieldsMap() {
        String fieldName = randomAlphaOfLengthBetween(3, 10);
        return singletonMap(fieldName, new DocumentField(fieldName, singletonList(randomAlphaOfLength(5))));
    }

    @Override
    protected Predicate<String> getRandomFieldsExcludeFilter() {
        return field -> field.equals("get") || field.startsWith("get.fields") || field.startsWith("get._source");
    }

    public void testToXContent() throws IOException {
        String index = "index";
        String id = "1";
        boolean exist = true;
        Explanation explanation = Explanation.match(1.0f, "description", Collections.emptySet());
        GetResult getResult = new GetResult(
            null,
            null,
            0,
            1,
            -1,
            true,
            new BytesArray("""
                { "field1" : "value1", "field2":"value2"}"""),
            singletonMap("field1", new DocumentField("field1", singletonList("value1"))),
            null
        );
        ExplainResponse response = new ExplainResponse(index, id, exist, explanation, getResult);

        XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON);
        response.toXContent(builder, ToXContent.EMPTY_PARAMS);

        String generatedResponse = BytesReference.bytes(builder).utf8ToString().replaceAll("\\s+", "");

        String expectedResponse = ("""
            {
                "_index": "index",
                "_id": "1",
                "matched": true,
                "explanation": {
                    "value": 1.0,
                    "description": "description",
                    "details": []
                },
                "get": {
                    "_seq_no": 0,
                    "_primary_term": 1,
                    "found": true,
                    "_source": {
                        "field1": "value1",
                        "field2": "value2"
                    },
                    "fields": {
                        "field1": [
                          "value1"
                        ]
                    }
                }
            }
            """).replaceAll("\\s+", "");
        assertThat(expectedResponse, equalTo(generatedResponse));
    }

    private static Explanation randomExplanation(Explanation... explanations) {
        return Explanation.match(
            randomFloat(),
            randomAlphaOfLengthBetween(1, 10),
            explanations.length > 0 ? explanations : new Explanation[0]
        );
    }
}
