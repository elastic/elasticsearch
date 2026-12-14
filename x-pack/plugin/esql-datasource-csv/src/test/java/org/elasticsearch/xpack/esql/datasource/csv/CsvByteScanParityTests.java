/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStatsCapture;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentMap;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * Reads random, deliberately awkward CSV with the byte scan on and off and requires the same pages, or the same error.
 * The content mixes quoted and unquoted fields, doubled quotes, escapes, quoted line breaks, CR/LF/CRLF terminators,
 * non-ASCII and invalid UTF-8, junk after a closing quote, short and long rows and blank lines; the stream returns
 * small random reads so records straddle refills.
 */
public class CsvByteScanParityTests extends ESTestCase {

    private BlockFactory blockFactory;
    private boolean allowInvalidUtf8;

    @Before
    public void setUpReader() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    @After
    public void restore() {
        if (threadContext != null) {
            threadContext.stashContext();
        }
    }

    public void testRandomContentParity() throws IOException {
        for (int iter = 0; iter < 300; iter++) {
            int width = between(1, 7);
            int maxRecordBytes = randomBoolean() ? between(10, 120) : 1 << 20;
            // The decoding reader counts a record's bytes from its decoded chars, so an invalid UTF-8 byte (decoded to
            // U+FFFD) counts as three; the byte scan counts the real bytes. Near the record cap the two then differ on
            // which records are too large, so invalid bytes are generated only where the cap is out of reach.
            allowInvalidUtf8 = maxRecordBytes == 1 << 20;
            // Plain TSV is the other dialect the byte scan serves: no quoting, so the generated quotes are literal text.
            boolean tsv = randomBoolean();
            byte[] content = randomCsv(width, tsv ? '\t' : ',');
            List<DatasetField> schema = new ArrayList<>();
            for (int c = 0; c < width; c++) {
                schema.add(datasetColumn("col" + c, randomBoolean() ? DataType.KEYWORD : DataType.INTEGER, true));
            }
            List<String> projection = new ArrayList<>();
            for (int c = 0; c < width; c++) {
                if (randomBoolean()) {
                    projection.add("col" + c);
                }
            }
            // What precedes the data, and how the split starts, decide where the byte scan can take over.
            boolean firstSplit = frequently();
            boolean header = firstSplit && randomBoolean();
            int skipRows = firstSplit && rarely() ? between(1, 2) : 0;
            Map<String, Object> config = new HashMap<>(Map.of("header_row", header));
            if (tsv == false) {
                config.put("mode", "quoted");
                // Without it the read presumes one record per line and fails on a quoted line break.
                if (randomBoolean()) {
                    config.put("multiline_fields", true);
                }
            }
            if (skipRows > 0) {
                config.put("skip_rows", skipRows);
            }
            ByteArrayOutputStream file = new ByteArrayOutputStream();
            if (firstSplit && rarely()) {
                file.writeBytes(new byte[] { (byte) 0xEF, (byte) 0xBB, (byte) 0xBF });
            }
            for (int r = 0; r < skipRows; r++) {
                // A malformed byte ahead of the data makes the decoding reader's byte count unusable as a position.
                file.writeBytes(
                    allowInvalidUtf8 && rarely()
                        ? new byte[] { 's', (byte) 0xff }
                        : randomFrom("skipped", "skipped,привет", "").getBytes(StandardCharsets.UTF_8)
                );
                file.writeBytes(terminator());
            }
            if (header) {
                for (int c = 0; c < width; c++) {
                    file.writeBytes(((c == 0 ? "" : tsv ? "\t" : ",") + "col" + c).getBytes(StandardCharsets.UTF_8));
                }
                file.writeBytes(terminator());
            }
            if (firstSplit == false && allowInvalidUtf8 && rarely()) {
                file.write(0xB0); // a split that starts inside a multi-byte character
            }
            file.writeBytes(content);
            content = file.toByteArray();
            // A split that is not the first starts on a record, or anywhere, and then drops the record it starts inside.
            boolean recordAligned = firstSplit || randomBoolean();
            if (randomBoolean()) {
                config.put("max_field_size", between(3, 20));
            }
            ErrorPolicy policy = switch (between(0, 2)) {
                case 0 -> new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, Long.MAX_VALUE, 0.0, false);
                case 1 -> new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, Long.MAX_VALUE, 0.0, false);
                default -> ErrorPolicy.STRICT;
            };
            int batch = between(1, 50);
            String chars = read(false, tsv, content, config, schema, projection, policy, maxRecordBytes, batch, firstSplit, recordAligned);
            String bytes = read(true, tsv, content, config, schema, projection, policy, maxRecordBytes, batch, firstSplit, recordAligned);
            assertEquals(
                "content hex="
                    + HexFormat.of().formatHex(content)
                    + " text=["
                    + new String(content, StandardCharsets.UTF_8)
                    + "] projection="
                    + projection
                    + " policy="
                    + policy.mode()
                    + " cap="
                    + maxRecordBytes
                    + " tsv="
                    + tsv
                    + " firstSplit="
                    + firstSplit
                    + " recordAligned="
                    + recordAligned
                    + " config="
                    + config,
                chars,
                bytes
            );
        }
    }

    /**
     * The two paths are allowed one difference, and it shows which of them a read took: against the record cap the
     * decoding reader counts three bytes for each malformed sequence, the width of the replacement character, and the
     * byte scan counts the bytes there are. A record that fits only when its bytes are counted as they are is read by
     * the byte scan alone.
     */
    public void testMalformedDataCountsItsRealBytesOnTheByteScan() throws IOException {
        Map<String, Object> multiline = Map.of("header_row", false, "mode", "quoted", "multiline_fields", true);
        assertByteScanEngages(true, multiline, new byte[0], true, true);
    }

    /** The byte scan takes over after whatever the decoding reader has to read first, and in the default mode too. */
    public void testByteScanTakesOverAfterTheDecodingReader() throws IOException {
        Map<String, Object> plain = Map.of("header_row", false, "mode", "quoted");
        assertByteScanEngages(true, plain, new byte[0], true, true);
        assertByteScanEngages(true, Map.of("header_row", true, "mode", "quoted"), utf8("id,text\n"), true, true);
        assertByteScanEngages(true, Map.of("header_row", false, "mode", "quoted", "skip_rows", 2), utf8("é\r\nskipped\n"), true, true);
        assertByteScanEngages(true, plain, new byte[] { (byte) 0xEF, (byte) 0xBB, (byte) 0xBF }, true, true);
        // A split that starts inside a record drops it; one that starts inside a malformed one cannot say where it ended.
        assertByteScanEngages(true, plain, utf8("a tail\r\n"), false, false);
        assertByteScanEngages(false, plain, new byte[] { (byte) 0xb0, 'x', '\n' }, false, false);
        assertByteScanEngages(
            false,
            Map.of("header_row", false, "mode", "quoted", "skip_rows", 1),
            new byte[] { 's', (byte) 0xff, '\n' },
            true,
            true
        );
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Reads a record of six malformed bytes under a cap only their real length fits, behind {@code prefix}. */
    private void assertByteScanEngages(
        boolean engages,
        Map<String, Object> config,
        byte[] prefix,
        boolean firstSplit,
        boolean recordAligned
    ) throws IOException {
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.KEYWORD, true), datasetColumn("text", DataType.KEYWORD, true));
        ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, Long.MAX_VALUE, 0.0, false);
        ByteArrayOutputStream file = new ByteArrayOutputStream();
        file.writeBytes(prefix);
        file.writeBytes(new byte[] { (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff });
        file.writeBytes(",kept\nx,y\n".getBytes(StandardCharsets.UTF_8));
        List<String> all = List.of("id", "text");
        String kept = "6b657074"; // "kept", as the rows are rendered
        String chars = read(false, false, file.toByteArray(), config, schema, all, skipRow, 16, 10, firstSplit, recordAligned);
        String bytes = read(true, false, file.toByteArray(), config, schema, all, skipRow, 16, 10, firstSplit, recordAligned);
        assertThat(config + " decoding reader: " + chars, chars, not(containsString(kept)));
        assertThat(config + " decoding reader: " + chars, chars, not(containsString("ERROR")));
        assertThat(config + " byte scan on: " + bytes, bytes, engages ? containsString(kept) : not(containsString(kept)));
    }

    /**
     * The decoding reader reads what precedes the data and reports how many bytes it consumed, counting three for every
     * malformed sequence whatever its length. The byte scan may not start from that count.
     */
    public void testMalformedBytesAheadOfTheDataParity() throws IOException {
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.INTEGER, true), datasetColumn("text", DataType.KEYWORD, true));
        byte[] rows = "10,alpha\n20,beta\n30,gamma\n".getBytes(StandardCharsets.UTF_8);
        ErrorPolicy policy = new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, Long.MAX_VALUE, 0.0, false);

        ByteArrayOutputStream skipped = new ByteArrayOutputStream();
        skipped.writeBytes(new byte[] { 's', (byte) 0xff, '\n' });
        skipped.writeBytes(rows);
        Map<String, Object> skipOne = Map.of("header_row", false, "skip_rows", 1);
        String chars = read(false, false, skipped.toByteArray(), skipOne, schema, List.of("id", "text"), policy, 1 << 20, 10, true, true);
        assertThat(chars, containsString("616c706861")); // "alpha", as the rows are rendered
        assertEquals(
            chars,
            read(true, false, skipped.toByteArray(), skipOne, schema, List.of("id", "text"), policy, 1 << 20, 10, true, true)
        );

        // A split that starts inside a multi-byte character, and so inside a record it drops.
        ByteArrayOutputStream midCharacter = new ByteArrayOutputStream();
        midCharacter.writeBytes(new byte[] { (byte) 0xb0, 'x', '\n' });
        midCharacter.writeBytes(rows);
        Map<String, Object> noHeader = Map.of("header_row", false);
        chars = read(false, false, midCharacter.toByteArray(), noHeader, schema, List.of("id", "text"), policy, 1 << 20, 10, false, false);
        assertThat(chars, containsString("616c706861")); // "alpha", as the rows are rendered
        assertEquals(
            chars,
            read(true, false, midCharacter.toByteArray(), noHeader, schema, List.of("id", "text"), policy, 1 << 20, 10, false, false)
        );
    }

    /**
     * Stripe statistics are attributed by each record's byte offset and published only when the offsets add up to the
     * bytes of the split, so the byte scan has to account for every byte exactly as the decoding reader does.
     */
    public void testStripeStatisticsParity() throws Exception {
        StringBuilder sb = new StringBuilder();
        int rows = between(20, 200);
        for (int r = 0; r < rows; r++) {
            sb.append(r).append(',').append(randomFrom("plain", "привет", "\"a,b\"", "\"x\ny\"", "")).append(randomFrom("\n", "\r\n"));
        }
        byte[] content = sb.toString().getBytes(StandardCharsets.UTF_8);
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.INTEGER, true), datasetColumn("text", DataType.KEYWORD, true));
        long stripe = between(8, 64);
        List<Map<String, Object>> chars = stripeFragments(false, content, schema, stripe);
        List<Map<String, Object>> bytes = stripeFragments(true, content, schema, stripe);
        assertTrue("the read publishes stripes: " + bytes, bytes.stream().anyMatch(f -> f.containsKey(ExternalStats.STRIPE_SIZE_KEY)));
        assertEquals(chars, bytes);
    }

    private List<Map<String, Object>> stripeFragments(boolean byteScan, byte[] content, List<DatasetField> schema, long stripe)
        throws Exception {
        StorageObject object = new Mem(content, random().nextLong());
        FormatReadContext ctx = FormatReadContext.builder()
            .batchSize(between(1, 50))
            .readSchema(schema)
            .firstSplit(true)
            .lastSplit(true)
            .recordAligned(true)
            .splitStartByte(0)
            .stats(0, stripe, true)
            .build();
        ConcurrentMap<String, List<Map<String, Object>>> sink = ExternalStatsCapture.newSink();
        FormatReader reader = new CsvFormatReader(blockFactory, "csv", List.of(".csv")).withByteScanEnabled(byteScan)
            .withConfig(Map.of("header_row", false, "multiline_fields", true));
        try (var handle = ExternalStatsCapture.bind(sink); CloseableIterator<Page> pages = reader.read(object, ctx)) {
            while (pages.hasNext()) {
                pages.next().releaseBlocks();
            }
        }
        List<Map<String, Object>> fragments = sink.get(object.path().toString());
        return fragments == null ? List.of() : fragments;
    }

    private String read(
        boolean byteScan,
        boolean tsv,
        byte[] content,
        Map<String, Object> config,
        List<DatasetField> schema,
        List<String> projection,
        ErrorPolicy policy,
        int maxRecordBytes,
        int batch,
        boolean firstSplit,
        boolean recordAligned
    ) throws IOException {
        CsvFormatReader base = tsv
            ? new CsvFormatReader(blockFactory, CsvFormatOptions.TSV, "tsv", List.of(".tsv"))
            : new CsvFormatReader(blockFactory, "csv", List.of(".csv"));
        FormatReader reader = base.withByteScanEnabled(byteScan).withConfig(config);
        FormatReadContext ctx = FormatReadContext.builder()
            .projectedColumns(projection)
            .batchSize(batch)
            .readSchema(schema)
            .firstSplit(firstSplit)
            .lastSplit(true)
            .recordAligned(recordAligned)
            .errorPolicy(policy)
            .maxRecordBytes(maxRecordBytes)
            .build();
        StringBuilder out = new StringBuilder();
        try (CloseableIterator<Page> pages = reader.read(new Mem(content, random().nextLong()), ctx)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        out.append('[');
                        for (int b = 0; b < page.getBlockCount(); b++) {
                            out.append(valueAt(page.getBlock(b), p)).append('|');
                        }
                        out.append("]\n");
                    }
                    if (page.getBlockCount() == 0) {
                        out.append("rows=").append(page.getPositionCount()).append('\n');
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        } catch (Exception e) {
            out.append("ERROR ").append(e.getClass().getSimpleName()).append(": ").append(e.getMessage());
        }
        return out.toString();
    }

    private static String valueAt(Block block, int p) {
        if (block.isNull(p)) {
            return "null";
        }
        int first = block.getFirstValueIndex(p);
        return switch (block.elementType()) {
            case INT -> Integer.toString(((IntBlock) block).getInt(first));
            case BYTES_REF -> {
                BytesRef ref = ((BytesRefBlock) block).getBytesRef(first, new BytesRef());
                yield HexFormat.of().formatHex(ref.bytes, ref.offset, ref.offset + ref.length);
            }
            default -> throw new AssertionError("unexpected element type: " + block.elementType());
        };
    }

    private byte[] randomCsv(int width, char delimiter) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int rows = between(0, 12);
        for (int r = 0; r < rows; r++) {
            if (rarely()) {
                out.writeBytes(terminator());
                continue;
            }
            int fields = frequently() ? width : between(1, width + 2);
            for (int f = 0; f < fields; f++) {
                if (f > 0) {
                    out.write(delimiter);
                }
                out.writeBytes(randomField());
            }
            if (r < rows - 1 || randomBoolean()) {
                out.writeBytes(terminator());
            }
        }
        return out.toByteArray();
    }

    private byte[] terminator() {
        return switch (between(0, 4)) {
            case 0 -> new byte[] { '\r', '\n' };
            case 1 -> new byte[] { '\r' };
            default -> new byte[] { '\n' };
        };
    }

    private byte[] randomField() {
        return switch (between(0, 14)) {
            case 0 -> new byte[0];
            case 1 -> randomAlphaOfLengthBetween(1, 6).getBytes(StandardCharsets.UTF_8);
            case 2 -> Integer.toString(between(-500, 500)).getBytes(StandardCharsets.UTF_8);
            case 3 -> randomFrom("привет", "日本", "é", "x\uD83D\uDE00y").getBytes(StandardCharsets.UTF_8);
            case 4 -> allowInvalidUtf8
                ? randomFrom(new byte[] { (byte) 0xff }, new byte[] { 'a', (byte) 0xc3 }, new byte[] { (byte) 0xe2, (byte) 0x82 })
                : "é".getBytes(StandardCharsets.UTF_8);
            case 5 -> ("\"" + randomFrom("a,b", "x\ny", "q\"\"q", "\r\nz", "", "привет", " sp ") + "\"").getBytes(StandardCharsets.UTF_8);
            case 6 -> randomFrom("\"a\\\"b\"", "\"c\\\\\"", "\"\\n\"").getBytes(StandardCharsets.UTF_8);
            case 7 -> randomFrom("a\\,b", "x\\", "\\\"y", "p\\\nq").getBytes(StandardCharsets.UTF_8);
            case 8 -> randomFrom("  \"x\"", "\t\"y,z\"", " plain").getBytes(StandardCharsets.UTF_8);
            case 9 -> randomFrom("\"x\"y", "\"x\" ", "\"a\"\"", "\"x\"\"y\"z").getBytes(StandardCharsets.UTF_8);
            case 10 -> randomFrom("ab\"c", "1\"", "a \"b\"").getBytes(StandardCharsets.UTF_8);
            case 11 -> randomFrom(" 42 ", "null", "NULL", "12345678901").getBytes(StandardCharsets.UTF_8);
            case 12 -> randomAlphaOfLengthBetween(20, 60).getBytes(StandardCharsets.UTF_8);
            // A control char before a quote: the tokenizer opens a quoted field there, the record scan does not.
            case 13 -> randomFrom("\u000B\"a,b,c\"", "\u0001\"x\"", "\u001Fq", "\u000B\"a,b\"").getBytes(StandardCharsets.UTF_8);
            default -> rarely() ? "\"unterminated".getBytes(StandardCharsets.UTF_8) : "z".getBytes(StandardCharsets.UTF_8);
        };
    }

    /** Serves the content in small random reads, so both readers see records split across fills. */
    private static final class Mem extends AbstractTestStorageObject {
        private final byte[] bytes;
        private final long seed;

        Mem(byte[] bytes, long seed) {
            this.bytes = bytes;
            this.seed = seed;
        }

        @Override
        public InputStream newStream(long position, long length) {
            long available = bytes.length - position;
            long n = length < 0 ? available : Math.min(length, available);
            Random rnd = new Random(seed);
            return new FilterInputStream(new ByteArrayInputStream(bytes, Math.toIntExact(position), Math.toIntExact(n))) {
                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    return super.read(b, off, Math.min(len, 1 + rnd.nextInt(7)));
                }
            };
        }

        @Override
        public long length() {
            return bytes.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.ofEpochMilli(1000L);
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("mem://host/parity.csv");
        }
    }
}
