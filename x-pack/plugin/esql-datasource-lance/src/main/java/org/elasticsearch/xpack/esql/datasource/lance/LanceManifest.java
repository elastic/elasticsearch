/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** A pinned manifest. Only its live fragments may participate in a scan. */
record LanceManifest(long version, List<Field> fields, List<Fragment> fragments) {
    private static final Pattern DATA_FILE = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]*[.]lance");

    record Field(int id, String name, String type) {}

    record Fragment(String file, int minor, long rows, Map<Integer, Integer> columns) {}

    static LanceManifest open(LanceInput input) throws IOException {
        long size = input.length();
        ByteBuffer footer = input.bytes(size - 16, 16);
        LanceInput.magic(footer);
        short minorVersion = footer.getShort(10);
        if (footer.getShort(8) != 0 || (minorVersion != 1 && minorVersion != 2)) {
            throw new IOException("Unsupported Lance manifest version");
        }
        long offset = footer.getLong();
        int length = input.bytes(offset, 4).getInt();
        if (length < 0 || offset > size - 20 - length) {
            throw new IOException("Invalid Lance manifest size");
        }
        LanceProto manifest = LanceProto.parse(input.bytes(offset + 4, length));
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
            fragments.add(new Fragment(path, minor, rows, Map.copyOf(columns)));
        }
        return new LanceManifest(version, List.copyOf(fields), List.copyOf(fragments));
    }
}
