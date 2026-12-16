/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.ingest.common;

import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.ingest.IngestDocument;
import org.elasticsearch.ingest.TestTemplateService;
import org.elasticsearch.test.ESTestCase;

import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

import static org.hamcrest.Matchers.equalTo;

public class DateIndexNameProcessorTests extends ESTestCase {

    public void testFirstMatchingDateFormatWins() throws Exception {
        Function<String, ZonedDateTime> seconds = DateFormat.Unix.getFunction(null, ZoneOffset.UTC, null);
        Function<String, ZonedDateTime> millis = DateFormat.UnixMs.getFunction(null, ZoneOffset.UTC, null);
        IngestDocument document = new IngestDocument("_index", "_id", 1, null, null, Map.of("_field", "1700000000"));
        createProcessor("_field", List.of(seconds, millis), ZoneOffset.UTC, "events-", "d", "yyyyMMdd").execute(document);
        assertThat(document.getMetadata().getIndex(), equalTo("<events-{20231114||/d{yyyyMMdd|UTC}}>"));
        createProcessor("_field", List.of(millis, seconds), ZoneOffset.UTC, "events-", "d", "yyyyMMdd").execute(document);
        assertThat(document.getMetadata().getIndex(), equalTo("<events-{19700120||/d{yyyyMMdd|UTC}}>"));
    }

    public void testFallsBackAfterDateParseFailure() throws Exception {
        Function<String, ZonedDateTime> millis = DateFormat.UnixMs.getFunction(null, ZoneOffset.UTC, null);
        Function<String, ZonedDateTime> seconds = DateFormat.Unix.getFunction(null, ZoneOffset.UTC, null);
        IngestDocument document = new IngestDocument("_index", "_id", 1, null, null, Map.of("_field", "1700000000.5"));
        createProcessor("_field", List.of(millis, seconds), ZoneOffset.UTC, "events-", "d", "yyyyMMdd").execute(document);
        assertThat(document.getMetadata().getIndex(), equalTo("<events-{20231114||/d{yyyyMMdd|UTC}}>"));
    }

    public void testJavaPattern() throws Exception {
        Function<String, ZonedDateTime> function = DateFormat.Java.getFunction("yyyy-MM-dd'T'HH:mm:ss.SSSXX", ZoneOffset.UTC, Locale.ROOT);
        DateIndexNameProcessor processor = createProcessor("_field", List.of(function), ZoneOffset.UTC, "events-", "y", "yyyyMMdd");
        IngestDocument document = new IngestDocument("_index", "_id", 1, null, null, Map.of("_field", "2016-04-25T12:24:20.101Z"));
        processor.execute(document);
        assertThat(document.getMetadata().getIndex(), equalTo("<events-{20160425||/y{yyyyMMdd|UTC}}>"));
    }

    public void testTAI64N() throws Exception {
        Function<String, ZonedDateTime> function = DateFormat.Tai64n.getFunction(null, ZoneOffset.UTC, null);
        DateIndexNameProcessor dateProcessor = createProcessor("_field", List.of(function), ZoneOffset.UTC, "events-", "m", "yyyyMMdd");
        IngestDocument document = new IngestDocument(
            "_index",
            "_id",
            1,
            null,
            null,
            Map.of("_field", (randomBoolean() ? "@" : "") + "4000000050d506482dbdf024")
        );
        dateProcessor.execute(document);
        assertThat(document.getMetadata().getIndex(), equalTo("<events-{20121222||/m{yyyyMMdd|UTC}}>"));
    }

    public void testUnixMs() throws Exception {
        Function<String, ZonedDateTime> function = DateFormat.UnixMs.getFunction(null, ZoneOffset.UTC, null);
        DateIndexNameProcessor dateProcessor = createProcessor("_field", List.of(function), ZoneOffset.UTC, "events-", "m", "yyyyMMdd");
        IngestDocument document = new IngestDocument("_index", "_id", 1, null, null, Map.of("_field", "1000500"));
        dateProcessor.execute(document);
        assertThat(document.getMetadata().getIndex(), equalTo("<events-{19700101||/m{yyyyMMdd|UTC}}>"));

        document = new IngestDocument("_index", "_id", 1, null, null, Map.of("_field", 1000500L));
        dateProcessor.execute(document);
        assertThat(document.getMetadata().getIndex(), equalTo("<events-{19700101||/m{yyyyMMdd|UTC}}>"));
    }

    public void testUnix() throws Exception {
        Function<String, ZonedDateTime> function = DateFormat.Unix.getFunction(null, ZoneOffset.UTC, null);
        DateIndexNameProcessor dateProcessor = createProcessor("_field", List.of(function), ZoneOffset.UTC, "events-", "m", "yyyyMMdd");
        IngestDocument document = new IngestDocument("_index", "_id", 1, null, null, Map.of("_field", "1000.5"));
        dateProcessor.execute(document);
        assertThat(document.getMetadata().getIndex(), equalTo("<events-{19700101||/m{yyyyMMdd|UTC}}>"));
    }

    public void testTemplatedFields() throws Exception {
        String indexNamePrefix = randomAlphaOfLength(10);
        String dateRounding = randomFrom("y", "M", "w", "d", "h", "m", "s");
        String indexNameFormat = randomFrom("yyyy-MM-dd'T'HH:mm:ss.SSSZZ", "yyyyMMdd", "MM/dd/yyyy");
        String date = Integer.toString(randomInt());
        Function<String, ZonedDateTime> dateTimeFunction = DateFormat.Unix.getFunction(null, ZoneOffset.UTC, null);

        DateIndexNameProcessor dateProcessor = createProcessor(
            "_field",
            List.of(dateTimeFunction),
            ZoneOffset.UTC,
            indexNamePrefix,
            dateRounding,
            indexNameFormat
        );

        IngestDocument document = new IngestDocument("_index", "_id", 1, null, null, Map.of("_field", date));
        dateProcessor.execute(document);

        assertThat(
            document.getMetadata().getIndex(),
            equalTo(
                "<"
                    + indexNamePrefix
                    + "{"
                    + DateFormatter.forPattern(indexNameFormat).format(dateTimeFunction.apply(date))
                    + "||/"
                    + dateRounding
                    + "{"
                    + indexNameFormat
                    + "|UTC}}>"
            )
        );
    }

    private DateIndexNameProcessor createProcessor(
        String field,
        List<Function<String, ZonedDateTime>> dateFormats,
        ZoneId timezone,
        String indexNamePrefix,
        String dateRounding,
        String indexNameFormat
    ) {
        return new DateIndexNameProcessor(
            randomAlphaOfLength(10),
            null,
            field,
            dateFormats,
            timezone,
            new TestTemplateService.MockTemplateScript.Factory(indexNamePrefix),
            new TestTemplateService.MockTemplateScript.Factory(dateRounding),
            new TestTemplateService.MockTemplateScript.Factory(indexNameFormat)
        );
    }
}
