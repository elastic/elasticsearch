/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import com.google.protobuf.CodedInputStream;
import com.google.protobuf.WireFormat;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** A pinned manifest. Only its live fragments may participate in a scan. */
record LanceManifest(long version, List<Field> fields, List<Fragment> fragments) {
    static final int TAIL_PREFETCH_BYTES = 64 * 1024;
    static final int MAX_MANIFEST_BYTES = 64 * 1024 * 1024;
    private static final Pattern DATA_FILE = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]*[.]lance");

    record Field(int id, String name, String type) {}

    /** The manifest entry is a split boundary; firstRow remains relative to the complete pinned snapshot. */
    record Fragment(
        String file,
        int minor,
        long rows,
        Map<Integer, Integer> columns,
        long offset,
        int length,
        long firstRow,
        long fileSize
    ) {}

    private record FragmentRange(long offset, int length) {}

    long estimatedBytes() {
        long bytes = 256L + fields.size() * 128L;
        for (Fragment fragment : fragments) {
            bytes += 192L + fragment.columns().size() * 48L;
        }
        return bytes;
    }

    static LanceManifest open(LanceInput input) throws IOException {
        long size = input.length();
        if (size < 16) {
            throw new IOException("Invalid Lance manifest size");
        }
        int tailSize = (int) Math.min(size, TAIL_PREFETCH_BYTES);
        long tailStart = size - tailSize;
        ByteBuffer tail = input.bytes(tailStart, tailSize);
        long offset = parseFooterOffset(size, tail);
        if (offset >= tailStart) {
            return parseTailManifest(size, tailStart, tail, offset);
        }
        int length = input.bytes(offset, 4).getInt();
        validateBodyLength(size, offset, length);
        return parseBody(input.bytes(offset + 4, length, MAX_MANIFEST_BYTES), offset + 4);
    }

    static long parseFooterOffset(long fileSize, ByteBuffer tail) throws IOException {
        if (fileSize < 16 || tail.remaining() < 16) {
            throw new IOException("Invalid Lance manifest size");
        }
        ByteBuffer footer = tail.slice(tail.position() + tail.remaining() - 16, 16).order(ByteOrder.LITTLE_ENDIAN);
        LanceInput.magic(footer);
        short minorVersion = footer.getShort(10);
        if (footer.getShort(8) != 0 || (minorVersion != 1 && minorVersion != 2)) {
            throw new IOException("Unsupported Lance manifest version");
        }
        long offset = footer.getLong();
        if (offset < 0 || offset > fileSize - 20) {
            throw new IOException("Invalid Lance manifest size");
        }
        return offset;
    }

    static LanceManifest parseTailManifest(long fileSize, long tailStart, ByteBuffer tail, long offset) throws IOException {
        int base = tail.position() + Math.toIntExact(offset - tailStart);
        ByteBuffer view = tail.duplicate().order(ByteOrder.LITTLE_ENDIAN);
        int length = view.getInt(base);
        validateBodyLength(fileSize, offset, length);
        return parseBody(view.slice(base + 4, length).order(ByteOrder.LITTLE_ENDIAN), offset + 4);
    }

    static LanceManifest parsePrefixedBody(long fileSize, long offset, ByteBuffer prefixed) throws IOException {
        if (prefixed.remaining() < 4) {
            throw new IOException("Short Lance range read");
        }
        ByteBuffer view = prefixed.duplicate().order(ByteOrder.LITTLE_ENDIAN);
        int base = view.position();
        int length = view.getInt(base);
        validateBodyLength(fileSize, offset, length);
        if (view.remaining() - 4 < length) {
            throw new IOException("Short Lance range read");
        }
        return parseBody(view.slice(base + 4, length).order(ByteOrder.LITTLE_ENDIAN), offset + 4);
    }

    static void validateBodyLength(long fileSize, long offset, int length) throws IOException {
        if (length < 0 || length > MAX_MANIFEST_BYTES || offset > fileSize - 20 - length) {
            throw new IOException("Invalid Lance manifest size");
        }
    }

    static LanceManifest parseBody(ByteBuffer bytes, long bodyOffset) throws IOException {
        LanceProto manifest = LanceProto.parse(bytes.duplicate());
        long version = manifest.number(3);
        long flags = manifest.number(9);
        if ((flags & 1) != 0) {
            throw new IOException("Lance deletion files are not supported");
        }
        if (flags != 0) {
            throw new IOException("Unsupported Lance reader feature flags [" + Long.toUnsignedString(flags) + "]");
        }
        if (version <= 0 || manifest.has(18) || manifest.has(22)) {
            throw new IOException("Unsupported Lance manifest version, base paths or fragment tree");
        }
        var fields = new ArrayList<Field>();
        var names = new HashSet<String>();
        var ids = new HashSet<Integer>();
        for (LanceProto field : manifest.messages(1)) {
            if (field.number(4) == -1L) {
                String name = field.string(2);
                int id = LanceInput.count(field.number(3), "field ID");
                if (names.add(name) == false || ids.add(id) == false) {
                    throw new IOException("Duplicate field in Lance manifest [" + name + "]");
                }
                fields.add(new Field(id, name, field.has(9) ? "extension" : field.string(5)));
            }
        }
        var fragments = new ArrayList<Fragment>();
        var fragmentIds = new HashSet<Long>();
        List<FragmentRange> ranges = fragmentRanges(bytes, bodyOffset);
        long firstRow = 0;
        for (LanceProto fragment : manifest.messages(2)) {
            if (fragment.has(3) || fragment.has(11)) {
                throw new IOException("Lance deletion files and overlays are not supported");
            }
            if (fragmentIds.add(fragment.number(1)) == false) {
                throw new IOException("Duplicate Lance fragment");
            }
            var files = fragment.messages(2);
            if (files.size() != 1) {
                throw new IOException("Expected one Lance data file per fragment");
            }
            LanceProto file = files.getFirst();
            int minor = LanceInput.count(file.number(5), "storage version");
            if (file.has(7) || file.number(4) != 2 || minor > 2) {
                throw new IOException("Unsupported Lance data file version or base path");
            }
            String path = file.string(1);
            if (DATA_FILE.matcher(path).matches() == false) {
                throw new IOException("Invalid Lance fragment file name");
            }
            List<Long> fieldIds = file.numbers(2);
            List<Long> indices = file.numbers(3);
            if (fieldIds.size() != indices.size()) {
                throw new IOException("Mismatched Lance field and column indices");
            }
            var columns = new HashMap<Integer, Integer>();
            for (int i = 0; i < fieldIds.size(); i++) {
                int id = LanceInput.count(fieldIds.get(i), "fragment field ID");
                long raw = indices.get(i); // A nested logical field can have no physical column (-1).
                int column = raw == -1 ? -1 : LanceInput.count(raw, "physical column index");
                if (columns.put(id, column) != null) {
                    throw new IOException("Duplicate Lance fragment field ID");
                }
            }
            long rows = fragment.number(4);
            if (rows < 0 || fragment.has(4) == false) {
                throw new IOException("Missing or invalid Lance fragment row count");
            }
            long rawFileSize = file.has(6) ? file.number(6) : 0L;
            if (rawFileSize < 0 || (rawFileSize > 0 && rawFileSize < 40)) {
                throw new IOException("Invalid Lance fragment file size");
            }
            long fileSize = rawFileSize == 0 ? -1L : rawFileSize;
            FragmentRange range = ranges.get(fragments.size());
            fragments.add(new Fragment(path, minor, rows, Map.copyOf(columns), range.offset(), range.length(), firstRow, fileSize));
            try {
                firstRow = Math.addExact(firstRow, rows);
            } catch (ArithmeticException e) {
                throw new IOException("Lance snapshot row count exceeds the supported range", e);
            }
        }
        return new LanceManifest(version, List.copyOf(fields), List.copyOf(fragments));
    }

    /** Preserve real wire offsets so existing file splits can address independently readable fragment entries. */
    private static List<FragmentRange> fragmentRanges(ByteBuffer bytes, long base) throws IOException {
        var ranges = new ArrayList<FragmentRange>();
        CodedInputStream input = CodedInputStream.newInstance(bytes.duplicate());
        while (input.isAtEnd() == false) {
            int start = input.getTotalBytesRead();
            int tag = input.readTag();
            boolean fragment = WireFormat.getTagFieldNumber(tag) == 2;
            if (fragment && WireFormat.getTagWireType(tag) != WireFormat.WIRETYPE_LENGTH_DELIMITED) {
                throw new IOException("Invalid Lance fragment entry");
            }
            if (input.skipField(tag) == false) {
                throw new IOException("Unexpected end group in Lance manifest");
            }
            if (fragment) {
                ranges.add(new FragmentRange(base + start, input.getTotalBytesRead() - start));
            }
        }
        return ranges;
    }
}
