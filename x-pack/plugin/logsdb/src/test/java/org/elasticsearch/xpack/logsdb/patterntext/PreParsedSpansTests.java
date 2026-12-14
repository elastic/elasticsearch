/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.test.ESTestCase;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.M1;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.M2;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.M3;
import static org.hamcrest.Matchers.containsString;

public class PreParsedSpansTests extends ESTestCase {

    private static final String M6 = "a".repeat(200) + " x1";
    private static final String M7 = "b".repeat(200);

    private record Vector(String message, int[][] spans, String hex, String base64) {}

    private static final List<Vector> GOLDEN = List.of(
        new Vector(M1, new int[][] { { 6, 1, 'I' }, { 28, 8, 'A' } }, "060149150841", "BgFJFQhB"),
        new Vector(M2, new int[][] { { 12, 2, 'I' }, { 30, 8, '4' } }, "0c0249100834", "DAJJEAg0"),
        new Vector(M3, new int[][] { { 3, 23, 'T' } }, "031754", "AxdU"),
        new Vector("a[b1]c2", new int[][] { { 2, 2, 'A' }, { 5, 2, 'A' } }, "020241010241", "AgJBAQJB"),
        new Vector("abc123", new int[][] { { 0, 3, 'A' }, { 3, 3, 'I' } }, "000341000349", "AANBAANJ"),
        new Vector(M6, new int[][] { { 201, 2, 'A' } }, "c9010241", "yQECQQ=="),
        new Vector(M7, new int[][] { { 0, 200, 'A' } }, "00c80141", "AMgBQQ=="),
        new Vector("value 42", new int[][] { { 6, 2, 'I' } }, "060249", "BgJJ"),
        new Vector(M1, new int[][] {}, "", "")
    );

    public void testGoldenVectors() {
        for (Vector v : GOLDEN) {
            assertEquals(v.message(), v.hex(), HexFormat.of().formatHex(PreParsedTestUtils.rawSpans(v.spans())));
            assertEquals(v.message(), v.base64(), PreParsedTestUtils.encodeSpans(v.spans()));
            assertDecodes(v.base64(), v.message(), v.spans());
        }
    }

    public void testRandomRoundTrip() {
        PreParsedSpans spans = new PreParsedSpans();
        for (int iter = 0; iter < 20; iter++) {
            String message = randomRealisticUnicodeOfLengthBetween(0, 200);
            BytesRef utf8 = new BytesRef(message);
            List<int[]> expected = new ArrayList<>();
            int pos = 0;
            while (pos < utf8.length) {
                int start = nextBoundary(utf8, pos + randomIntBetween(0, 5));
                int end = nextBoundary(utf8, start + randomIntBetween(1, 6));
                if (start >= utf8.length || end <= start) {
                    break;
                }
                expected.add(new int[] { start, end - start, randomIntBetween(0, 255) });
                pos = end;
            }
            int[][] triples = expected.toArray(int[][]::new);
            spans.decode(new BytesRef(PreParsedTestUtils.encodeSpans(triples)), utf8);
            assertSpans(spans, triples);
        }
    }

    public void testEmptySpans() {
        PreParsedSpans spans = decode("", M1);
        assertEquals(0, spans.count());
    }

    public void testMultiByteVarints() {
        assertDecodes("yQECQQ==", M6, new int[][] { { 201, 2, 'A' } });
        assertDecodes("AMgBQQ==", M7, new int[][] { { 0, 200, 'A' } });
    }

    public void testAcceptsNonMinimalVarint() {
        assertDecodes("gAABQQ==", M1, new int[][] { { 0, 1, 'A' } });
        assertDecodes("gICAgAABQQ==", M1, new int[][] { { 0, 1, 'A' } });
        assertRejected("gICAgIAAAUE=", M1, "span [0] has a varint longer than 5 bytes");
    }

    public void testRejectsUnpadded() {
        assertRejected("AMgBQQ", M7, "[spans] is not valid padded base64");
    }

    public void testRejectsBadBase64Character() {
        assertRejected("BgF*FQhB", M1, "[spans] is not valid padded base64");
        assertRejected("BgF-FQhB", M1, "[spans] is not valid padded base64");
        assertRejected("BgF_FQhB", M1, "[spans] is not valid padded base64");
        assertRejected("Bg=JFQhB", M1, "[spans] is not valid padded base64");
        assertRejected("BgFJFQh=", M1, "[spans] is not valid padded base64");
    }

    public void testRejectsWhitespace() {
        assertRejected("BgFJ FQhB", M1, "[spans] is not valid padded base64");
        assertRejected("BgFJ\nFQhB", M1, "[spans] is not valid padded base64");
        assertRejected(" BgFJFQhB", M1, "[spans] is not valid padded base64");
    }

    public void testRejectsTruncatedVarint() {
        assertRejected("gA==", M1, "[spans] ends inside span [0]");
    }

    public void testRejectsRecordWithoutType() {
        assertRejected("BgE=", M1, "[spans] ends inside span [0]");
    }

    public void testRejectsVarintOverflow() {
        String twoToThe31 = Base64.getEncoder()
            .encodeToString(new byte[] { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x08, 1, 'A' });
        assertRejected(twoToThe31, M1, "span [0] has a varint larger than [2147483647]");
        assertRejected("gICAgIAAAUE=", M1, "span [0] has a varint longer than 5 bytes");
        assertDecodes("gICAgAABQQ==", M1, new int[][] { { 0, 1, 'A' } });
    }

    public void testRejectsEndOverflow() {
        assertRejected("Cv////8HQQ==", M1, "span [0] ends at byte [2147483657], beyond the message length [37]");
        assertRejected("/////wf/////B0E=", M1, "span [0] starts at byte [2147483647], beyond the message length [37]");
        assertRejected("AAFB/////wcBQQ==", M1, "span [1] starts at byte [2147483648], beyond the message length [37]");
    }

    public void testRejectsZeroLength() {
        assertRejected("BgBJ", M1, "span [0] is empty");
    }

    public void testRejectsPastEnd() {
        assertRejected("HghB", M1, "span [0] ends at byte [38], beyond the message length [37]");
    }

    public void testRejectsStartOnContinuationByte() {
        assertRejected("AwFB", M2, "span [0] starts inside a UTF-8 sequence at byte [3]");
    }

    public void testRejectsEndOnContinuationByte() {
        String spans = PreParsedTestUtils.encodeSpans(new int[][] { { 0, 3, 'A' } });
        assertRejected(spans, M2, "span [0] ends inside a UTF-8 sequence at byte [3]");
    }

    public void testAcceptsAnyTypeByte() {
        assertDecodes("BgFJFQhB", M1, new int[][] { { 6, 1, 'I' }, { 28, 8, 'A' } });
        assertDecodes("BgEAFQj/", M1, new int[][] { { 6, 1, 0 }, { 28, 8, 255 } });
        assertDecodes("BgFWFQhW", M1, new int[][] { { 6, 1, 'V' }, { 28, 8, 'V' } });
    }

    public void testDecodeRelativeToMessageOffset() {
        byte[] padded = ("xyz" + M1 + "uvw").getBytes(StandardCharsets.UTF_8);
        PreParsedSpans spans = new PreParsedSpans();
        spans.decode(new BytesRef("BgFJFQhB"), new BytesRef(padded, 3, M1.length()));
        assertSpans(spans, new int[][] { { 6, 1, 'I' }, { 28, 8, 'A' } });
    }

    private static int nextBoundary(BytesRef utf8, int pos) {
        while (pos < utf8.length && (utf8.bytes[utf8.offset + pos] & 0xC0) == 0x80) {
            pos++;
        }
        return Math.min(pos, utf8.length);
    }

    private static PreParsedSpans decode(String spans, String message) {
        PreParsedSpans decoded = new PreParsedSpans();
        decoded.decode(new BytesRef(spans), new BytesRef(message));
        return decoded;
    }

    private static void assertDecodes(String spans, String message, int[][] expected) {
        assertSpans(decode(spans, message), expected);
    }

    private static void assertSpans(PreParsedSpans spans, int[][] expected) {
        assertEquals(expected.length, spans.count());
        for (int i = 0; i < expected.length; i++) {
            assertEquals("start of span " + i, expected[i][0], spans.start(i));
            assertEquals("end of span " + i, expected[i][0] + expected[i][1], spans.end(i));
            assertEquals("type of span " + i, expected[i][2], spans.type(i));
        }
    }

    private static void assertRejected(String spans, String message, String reason) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> decode(spans, message));
        assertThat(Strings.format("spans [%s] on [%s]", spans, message), e.getMessage(), containsString(reason));
    }
}
