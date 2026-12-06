/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.ingest.common;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.ingest.IngestDocument;
import org.elasticsearch.ingest.TestTemplateService;
import org.elasticsearch.test.ESTestCase;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class LeefProcessorTests extends ESTestCase {

    private static final ZoneId BERLIN = ZoneId.of("Europe/Berlin");

    private static IngestDocument execute(String message) {
        return execute(message, "Europe/Berlin");
    }

    private static IngestDocument execute(String message, String timezone) {
        Map<String, Object> source = new HashMap<>();
        source.put("message", message);
        IngestDocument document = new IngestDocument("index", "id", 1L, null, null, source);
        LeefProcessor processor = new LeefProcessor(
            "tag",
            null,
            "message",
            "leef",
            false,
            true,
            timezone == null ? null : new TestTemplateService.MockTemplateScript.Factory(timezone)
        );
        processor.execute(document);
        return document;
    }

    private static Object field(IngestDocument document, String path) {
        return document.getFieldValue(path, Object.class, true);
    }

    public void testParseHeadersLeef1() {
        List<String> headers = LeefParser.parseHeaders("LEEF:1.0|Vendor|Product|1.2|EventId|key=value\tother=x");
        assertThat(headers, equalTo(List.of("1.0", "Vendor", "Product", "1.2", "EventId", "key=value\tother=x")));
    }

    public void testParseHeadersLeef2() {
        List<String> headers = LeefParser.parseHeaders("LEEF:2.0|Vendor|Product|1.2|EventId|^|key=value^other=x");
        assertThat(headers, equalTo(List.of("2.0", "Vendor", "Product", "1.2", "EventId", "^", "key=value^other=x")));
    }

    public void testParseHeadersWithEscapedPipe() {
        List<String> headers = LeefParser.parseHeaders("LEEF:1.0|Ven\\|dor|Pro\\\\duct|1|E|k=v");
        assertThat(headers, equalTo(List.of("1.0", "Ven|dor", "Pro\\duct", "1", "E", "k=v")));
    }

    public void testParseHeadersWithoutAttributes() {
        assertThat(LeefParser.parseHeaders("LEEF:1.0|V|P|1|E"), equalTo(List.of("1.0", "V", "P", "1", "E", "")));
    }

    public void testParseHeadersLeef2WithoutDelimiterField() {
        List<String> headers = LeefParser.parseHeaders("LEEF:2.0|V|P|1|E|cat=VPN\tsrc=192.0.2.90");
        assertThat(headers, equalTo(List.of("2.0", "V", "P", "1", "E", "cat=VPN\tsrc=192.0.2.90")));
        // the attributes are taken as sent, without the header unescaping
        headers = LeefParser.parseHeaders("LEEF:2.0|V|P|1|E|fname=\\\\server\\share\tpath=a\\|b");
        assertThat(headers, equalTo(List.of("2.0", "V", "P", "1", "E", "fname=\\\\server\\share\tpath=a\\|b")));
    }

    public void testParseHeadersSkipsPrefix() {
        List<String> headers = LeefParser.parseHeaders("<13>Dec  3 10:15:30 host01 LEEF:1.0|V|P|1|E|k=v");
        assertThat(headers, equalTo(List.of("1.0", "V", "P", "1", "E", "k=v")));
    }

    public void testInvalidFormat() {
        Exception e = expectThrows(IllegalArgumentException.class, () -> LeefParser.parseHeaders("this is not a LEEF record"));
        assertThat(e.getMessage(), equalTo(LeefParser.INVALID_LEEF_FORMAT));
        e = expectThrows(IllegalArgumentException.class, () -> LeefParser.parseHeaders("LEEF:1.0|Vendor"));
        assertThat(e.getMessage(), equalTo(LeefParser.INCOMPLETE_LEEF_HEADER));
        // the EventID is mandatory
        e = expectThrows(IllegalArgumentException.class, () -> LeefParser.parseHeaders("LEEF:1.0|V|P|1"));
        assertThat(e.getMessage(), equalTo(LeefParser.INCOMPLETE_LEEF_HEADER));
        e = expectThrows(IllegalArgumentException.class, () -> LeefParser.parseHeaders("LEEF:|V|P|1|E|k=v"));
        assertThat(e.getMessage(), equalTo(LeefParser.INCOMPLETE_LEEF_HEADER));
    }

    public void testParseDelimiter() {
        assertThat(LeefParser.parseDelimiter("^"), equalTo("^"));
        assertThat(LeefParser.parseDelimiter("x5E"), equalTo("^"));
        assertThat(LeefParser.parseDelimiter("X5e"), equalTo("^"));
        assertThat(LeefParser.parseDelimiter("0x5E"), equalTo("^"));
        assertThat(LeefParser.parseDelimiter("x7c"), equalTo("|"));
        assertThat(LeefParser.parseDelimiter("x09"), equalTo("\t"));
        assertThat(LeefParser.parseDelimiter("\\t"), equalTo("\t"));
        assertThat(LeefParser.parseDelimiter("x0009"), equalTo("\t"));
        for (String invalid : List.of("xZZ", "0x", "x12345", "ab")) {
            Exception e = expectThrows(IllegalArgumentException.class, () -> LeefParser.parseDelimiter(invalid));
            assertThat(e.getMessage(), equalTo("Invalid LEEF delimiter [" + invalid + "]"));
        }
    }

    public void testParseAttributes() {
        assertThat(
            LeefParser.parseAttributes("a=1\tb=two words\tc=x=y", "\t", true),
            equalTo(Map.of("a", "1", "b", "two words", "c", "x=y"))
        );
        // a token without key= continues the previous value
        assertThat(LeefParser.parseAttributes("msg=first\tsecond\tk=v", "\t", true), equalTo(Map.of("msg", "first\tsecond", "k", "v")));
        // the first value of a repeated key wins
        assertThat(LeefParser.parseAttributes("k=1^k=2", "^", true), equalTo(Map.of("k", "1")));
        // empty values and empty tokens
        assertThat(LeefParser.parseAttributes("a=\t\tb=1", "\t", true), equalTo(Map.of("b", "1")));
        assertThat(LeefParser.parseAttributes("a=\t\tb=1", "\t", false), equalTo(Map.of("a", "", "b", "1")));
        // a multi-character delimiter
        assertThat(LeefParser.parseAttributes("a=1||b=2", "||", true), equalTo(Map.of("a", "1", "b", "2")));
        assertThat(LeefParser.parseAttributes("", "\t", true), equalTo(Map.of()));
        // repeated delimiters inside a value are kept, trailing ones are dropped
        assertThat(LeefParser.parseAttributes("msg=one^^two^cat=test", "^", true), equalTo(Map.of("msg", "one^^two", "cat", "test")));
        assertThat(LeefParser.parseAttributes("a=1^^", "^", true), equalTo(Map.of("a", "1")));
    }

    public void testSpaceFallbackOnlyForLeef1() {
        IngestDocument document = execute("LEEF:2.0|V|P|1|E|^|msg=blocked request src=192.0.2.1", "UTC");
        assertThat(field(document, "source.ip"), nullValue());
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("msg", "blocked request src=192.0.2.1")));
        document = execute("LEEF:1.0|V|P|1|E|msg=blocked  request src=192.0.2.1", "UTC");
        assertThat(field(document, "source.ip"), equalTo("192.0.2.1"));
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("msg", "blocked  request")));
    }

    public void testToMac() {
        assertThat(LeefParser.toMac("00:1a:2b:3c:4d:5e"), equalTo("00-1A-2B-3C-4D-5E"));
        assertThat(LeefParser.toMac("00-1A-2B-3C-4D-5E"), equalTo("00-1A-2B-3C-4D-5E"));
        assertThat(LeefParser.toMac("001a.2b3c.4d5e"), equalTo("00-1A-2B-3C-4D-5E"));
        assertThat(LeefParser.toMac("001A2B3C4D5E"), equalTo("00-1A-2B-3C-4D-5E"));
        assertThat(LeefParser.toMac("00:1a:2b:ff:fe:3c:4d:5e"), equalTo("00-1A-2B-FF-FE-3C-4D-5E"));
        for (String invalid : List.of("unknown", "00:1a:2b:3c:4d", "00:1a:2b:3c:4d:zz", "")) {
            assertThat(LeefParser.toMac(invalid), nullValue());
        }
        IngestDocument document = execute("LEEF:1.0|V|P|1|E|srcMAC=001a.2b3c.4d5e\tdstMAC=unknown", "UTC");
        assertThat(field(document, "source.mac"), equalTo("00-1A-2B-3C-4D-5E"));
        assertThat(field(document, "destination.mac"), nullValue());
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("dstMAC", "unknown")));
    }

    public void testLeef1WithSyslogHeaderAndEpochMillis() {
        IngestDocument document = execute(
            "<13>Dec  3 10:15:30 fw01.example.com LEEF:1.0|ExampleCorp|ExampleFirewall|4.2.1|traffic_allowed|"
                + String.join(
                    "\t",
                    "cat=Traffic",
                    "src=192.0.2.10",
                    "dst=198.51.100.20",
                    "srcPort=51515",
                    "dstPort=443",
                    "proto=6",
                    "sev=3",
                    "srcBytes=1024",
                    "dstBytes=4096",
                    "srcPackets=8",
                    "dstPackets=12",
                    "totalPackets=20",
                    "srcMAC=00:1A:2B:3C:4D:5E",
                    "dstMAC=00-1a-2b-3c-4d-5f",
                    "usrName=alice",
                    "devTime=1796292930123",
                    "msg=connection allowed by rule 12"
                )
        );
        assertThat(field(document, "observer.vendor"), equalTo("ExampleCorp"));
        assertThat(field(document, "observer.product"), equalTo("ExampleFirewall"));
        assertThat(field(document, "observer.version"), equalTo("4.2.1"));
        assertThat(field(document, "event.code"), equalTo("traffic_allowed"));
        assertThat(field(document, "event.severity"), equalTo(3L));
        assertThat(field(document, "source.address"), equalTo("192.0.2.10"));
        assertThat(field(document, "source.ip"), equalTo("192.0.2.10"));
        assertThat(field(document, "source.port"), equalTo(51515L));
        assertThat(field(document, "source.bytes"), equalTo(1024L));
        assertThat(field(document, "source.packets"), equalTo(8L));
        assertThat(field(document, "source.mac"), equalTo("00-1A-2B-3C-4D-5E"));
        assertThat(field(document, "destination.ip"), equalTo("198.51.100.20"));
        assertThat(field(document, "destination.port"), equalTo(443L));
        assertThat(field(document, "destination.bytes"), equalTo(4096L));
        assertThat(field(document, "destination.packets"), equalTo(12L));
        assertThat(field(document, "destination.mac"), equalTo("00-1A-2B-3C-4D-5F"));
        assertThat(field(document, "network.iana_number"), equalTo("6"));
        assertThat(field(document, "network.transport"), equalTo("tcp"));
        assertThat(field(document, "network.packets"), equalTo(20L));
        assertThat(field(document, "user.name"), equalTo("alice"));
        assertThat(((ZonedDateTime) field(document, "@timestamp")).toInstant(), equalTo(Instant.parse("2026-12-03T10:15:30.123Z")));
        assertThat(field(document, "leef.version"), equalTo("1.0"));
        assertThat(field(document, "leef.delimiter"), nullValue());
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("cat", "Traffic", "msg", "connection allowed by rule 12")));
    }

    public void testLeef1SpaceSeparatedWithDevTimeFormat() {
        IngestDocument document = execute(
            "LEEF:1.0|ExampleCorp|ExampleProxy|2.0|login_failed|cat=Authentication src=203.0.113.5 usrName=bob proto=TCP sev=7 "
                + "devTime=Dec 03 2026 10:16:00 devTimeFormat=MMM dd yyyy HH:mm:ss isLoginEvent=true"
        );
        assertThat(field(document, "source.ip"), equalTo("203.0.113.5"));
        assertThat(field(document, "user.name"), equalTo("bob"));
        assertThat(field(document, "network.transport"), equalTo("tcp"));
        assertThat(field(document, "network.iana_number"), nullValue());
        assertThat(field(document, "event.severity"), equalTo(7L));
        // no zone in the value: the configured time zone applies
        assertThat(((ZonedDateTime) field(document, "@timestamp")).toInstant(), equalTo(Instant.parse("2026-12-03T09:16:00Z")));
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("cat", "Authentication", "isLoginEvent", "true")));
    }

    public void testLeef1NatAndValueWithDelimiter() {
        IngestDocument document = execute(
            "LEEF:1.0|ExampleCorp|ExampleGateway|1.1|nat_session|"
                + String.join(
                    "\t",
                    "src=192.0.2.30",
                    "srcPostNAT=203.0.113.30",
                    "srcPostNATPort=40001",
                    "dst=198.51.100.40",
                    "dstPostNAT=198.51.100.41",
                    "dstPostNATPort=8443",
                    "proto=17",
                    "url=https://www.example.com/path?a=1",
                    "msg=first part",
                    "second part",
                    "policy=default-allow"
                )
        );
        assertThat(field(document, "source.nat.ip"), equalTo("203.0.113.30"));
        assertThat(field(document, "source.nat.port"), equalTo(40001L));
        assertThat(field(document, "destination.nat.ip"), equalTo("198.51.100.41"));
        assertThat(field(document, "destination.nat.port"), equalTo(8443L));
        assertThat(field(document, "network.transport"), equalTo("udp"));
        assertThat(field(document, "url.original"), equalTo("https://www.example.com/path?a=1"));
        assertThat(field(document, "@timestamp"), nullValue());
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("msg", "first part\tsecond part", "policy", "default-allow")));
    }

    public void testLeef2WithCaretDelimiter() {
        IngestDocument document = execute(
            "<134>1 2026-12-03T10:17:00.000+01:00 sensor01.example.com examplesensor 4242 IDS - "
                + "LEEF:2.0|ExampleCorp|ExampleIDS|7.3|sig_1001|^|cat=Intrusion^src=192.0.2.50^dst=198.51.100.60^dstPort=22^proto=TCP"
                + "^sev=9^identHostName=host01.example.com"
        );
        assertThat(field(document, "leef.version"), equalTo("2.0"));
        assertThat(field(document, "leef.delimiter"), equalTo("^"));
        assertThat(field(document, "event.code"), equalTo("sig_1001"));
        assertThat(field(document, "destination.port"), equalTo(22L));
        assertThat(field(document, "event.severity"), equalTo(9L));
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("cat", "Intrusion", "identHostName", "host01.example.com")));
    }

    public void testLeef2WithHexDelimiterAndZonedDevTime() {
        IngestDocument document = execute(
            "LEEF:2.0|ExampleCorp|ExampleEDR|3.0|proc_start|x5E|cat=Process^usrName=carol^resource=host02.example.com"
                + "^devTime=2026-12-03 10:18:00 +0100^devTimeFormat=yyyy-MM-dd HH:mm:ss Z"
        );
        assertThat(field(document, "leef.delimiter"), equalTo("x5E"));
        assertThat(field(document, "user.name"), equalTo("carol"));
        assertThat(((ZonedDateTime) field(document, "@timestamp")).toInstant(), equalTo(Instant.parse("2026-12-03T09:18:00Z")));
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("cat", "Process", "resource", "host02.example.com")));
    }

    public void testLeef2WithPipeDelimiter() {
        IngestDocument document = execute(
            "LEEF:2.0|ExampleCorp|ExampleWAF|5.1|blocked|0x7C|cat=Web|src=203.0.113.70|dst=198.51.100.80|url=/login|sev=5"
        );
        assertThat(field(document, "source.ip"), equalTo("203.0.113.70"));
        assertThat(field(document, "destination.ip"), equalTo("198.51.100.80"));
        assertThat(field(document, "url.original"), equalTo("/login"));
        assertThat(field(document, "event.severity"), equalTo(5L));
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("cat", "Web")));
    }

    public void testLeef2WithEmptyDelimiterAndEpochSeconds() {
        IngestDocument document = execute(
            "LEEF:2.0|ExampleCorp|ExampleDB|12|query||cat=Database\tusrName=dbadmin\tdevTime=1796293200\tdomain=EXAMPLE"
        );
        assertThat(field(document, "leef.delimiter"), nullValue());
        assertThat(field(document, "user.name"), equalTo("dbadmin"));
        assertThat(((ZonedDateTime) field(document, "@timestamp")).toInstant(), equalTo(Instant.parse("2026-12-03T10:20:00Z")));
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("cat", "Database", "domain", "EXAMPLE")));
    }

    public void testLeef2WithoutDelimiterField() {
        IngestDocument document = execute("LEEF:2.0|ExampleCorp|ExampleVPN|1.0|tunnel_up|cat=VPN\tsrc=192.0.2.90\trole=user");
        assertThat(field(document, "source.ip"), equalTo("192.0.2.90"));
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("cat", "VPN", "role", "user")));
    }

    public void testInvalidValuesStayInAttributes() {
        IngestDocument document = execute(
            "LEEF:1.0|V|P|1|E|src=host01.example.com\tsrcPort=abc\tdstPort=80\tsrcPostNAT=bad\tdevTime=garbage\tsev=4",
            "UTC"
        );
        assertThat(field(document, "source.address"), equalTo("host01.example.com"));
        assertThat(field(document, "source.ip"), nullValue());
        assertThat(field(document, "source.port"), nullValue());
        assertThat(field(document, "destination.port"), equalTo(80L));
        assertThat(field(document, "event.severity"), equalTo(4L));
        assertThat(field(document, "@timestamp"), nullValue());
        assertThat(field(document, "leef.attributes"), equalTo(Map.of("srcPort", "abc", "srcPostNAT", "bad", "devTime", "garbage")));
    }

    public void testIpv6IsNormalized() {
        IngestDocument document = execute("LEEF:1.0|V|P|1|E|src=2001:DB8:0:0:0:0:0:1", null);
        assertThat(field(document, "source.address"), equalTo("2001:DB8:0:0:0:0:0:1"));
        assertThat(field(document, "source.ip"), equalTo("2001:db8::1"));
    }

    public void testDevTimeWithoutYearAndLocale() {
        LeefParser parser = new LeefParser(BERLIN, true);
        ZonedDateTime parsed = parser.parseDevTime("d\u00e9c. 03 10:16:00", "MMM dd HH:mm:ss", "fr", "FR");
        assertThat(parsed.getMonthValue(), equalTo(12));
        assertThat(parsed.getDayOfMonth(), equalTo(3));
        assertThat(parsed.getHour(), equalTo(10));
        assertThat(parsed.getZone(), equalTo(BERLIN));
        assertThat(parser.parseDevTime("Dec 03 10:16:00", null, null, null), nullValue());
    }

    public void testInvalidRecordFails() {
        Exception e = expectThrows(IllegalArgumentException.class, () -> execute("this is not a LEEF record"));
        assertThat(e.getMessage(), equalTo(LeefParser.INVALID_LEEF_FORMAT));
        e = expectThrows(IllegalArgumentException.class, () -> execute("LEEF:2.0|ExampleCorp|ExampleDB|12|query|xZZ|cat=Database"));
        assertThat(e.getMessage(), equalTo("Invalid LEEF delimiter [xZZ]"));
    }

    public void testMissingField() {
        IngestDocument document = new IngestDocument("index", "id", 1L, null, null, new HashMap<>(Map.of("other", "x")));
        LeefProcessor ignoring = new LeefProcessor("tag", null, "message", "leef", true, true, null);
        ignoring.execute(document);
        assertThat(document.getSource(), equalTo(Map.of("other", "x")));
        LeefProcessor failing = new LeefProcessor("tag", null, "message", "leef", false, true, null);
        expectThrows(IllegalArgumentException.class, () -> failing.execute(document));
    }

    public void testTargetField() {
        Map<String, Object> source = new HashMap<>(Map.of("message", "LEEF:1.0|V|P|1|E|cat=x"));
        IngestDocument document = new IngestDocument("index", "id", 1L, null, null, source);
        new LeefProcessor("tag", null, "message", "custom", false, true, null).execute(document);
        assertThat(field(document, "custom.version"), equalTo("1.0"));
        assertThat(field(document, "custom.attributes"), equalTo(Map.of("cat", "x")));
    }

    public void testFactory() {
        LeefProcessor.Factory factory = new LeefProcessor.Factory(TestTemplateService.instance());
        Map<String, Object> config = new HashMap<>(Map.of("field", "message"));
        LeefProcessor processor = factory.create(null, "tag", null, config, null);
        assertThat(processor.field, equalTo("message"));
        assertThat(processor.targetField, equalTo("leef"));
        assertThat(processor.ignoreMissing, equalTo(false));
        assertThat(processor.ignoreEmptyValues, equalTo(true));

        config = new HashMap<>(
            Map.of("field", "event.original", "target_field", "x", "ignore_missing", true, "ignore_empty_values", false, "timezone", "UTC")
        );
        processor = factory.create(null, "tag", null, config, null);
        assertThat(processor.field, equalTo("event.original"));
        assertThat(processor.targetField, equalTo("x"));
        assertThat(processor.ignoreMissing, equalTo(true));
        assertThat(processor.ignoreEmptyValues, equalTo(false));

        ElasticsearchParseException e = expectThrows(
            ElasticsearchParseException.class,
            () -> factory.create(null, "tag", null, new HashMap<>(), null)
        );
        assertThat(e.getMessage(), equalTo("[field] required property is missing"));
    }
}
