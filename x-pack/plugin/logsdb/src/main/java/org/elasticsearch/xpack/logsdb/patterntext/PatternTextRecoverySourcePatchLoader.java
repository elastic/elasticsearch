/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.store.ByteArrayDataOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.UnicodeUtil;
import org.elasticsearch.index.mapper.SourceLoader;

import java.io.IOException;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Restores pre-parsed {@code pattern_text} values in the synthetic {@code _source} that history snapshots replay. Synthetic
 * {@code _source} returns the message string, and re-indexing that string would split it with Elasticsearch's own parser, which
 * gives a different template id, template and args than the producer's spans and id did. For those documents this loader patches
 * the field to a pre-parsed object rebuilt from the stored columns, which re-indexes into exactly the same fields: one span per
 * stored arg (stored args are never empty and hold no space), and the stored id.
 * <p>
 * Documents whose stored columns are what Elasticsearch's own split of the message gives are left as strings.
 */
final class PatternTextRecoverySourcePatchLoader implements SourceLoader.SyntheticVectorsLoader {

    /** The type byte of every rebuilt span; types are not stored, and they do not affect indexing. */
    private static final byte SPAN_TYPE = 'A';

    private final String fullPath;
    private final PatternTextFieldType fieldType;

    PatternTextRecoverySourcePatchLoader(String fullPath, PatternTextFieldType fieldType) {
        this.fullPath = fullPath;
        this.fieldType = fieldType;
    }

    @Override
    public Leaf leaf(LeafReaderContext context) throws IOException {
        LeafReader reader = context.reader();
        SortedSetDocValues templateIds = DocValues.getSortedSet(reader, fieldType.templateIdFieldName());
        if (templateIds.getValueCount() == 0) {
            return null;
        }
        SortedSetDocValues templates = DocValues.getSortedSet(reader, fieldType.templateFieldName());
        SortedSetDocValues argsInfos = DocValues.getSortedSet(reader, fieldType.argsInfoFieldName());
        BinaryDocValues args = PatternTextDocValues.getArgsDocValues(reader, fieldType.argsFieldName(), fieldType.useBinaryDocValuesArgs());
        BinaryDocValues messages = PatternTextFallbackDocValues.fromEnabledPatternText(reader, fieldType);
        PatternTextUtf8Splitter splitter = new PatternTextUtf8Splitter();
        return (doc, acc) -> {
            if (templateIds.advanceExact(doc) == false) {
                return;
            }
            BytesRef storedId = templateIds.lookupOrd(templateIds.nextOrd());
            boolean found = messages.advanceExact(doc);
            assert found : "a document with a template id has a message";

            if (templates.advanceExact(doc) == false) {
                // stored as raw text: re-cutting the message gives LENGTH_EXCEEDED, so only the id can differ
                BytesRef message = messages.binaryValue();
                splitter.split(message);
                if (splitter.templateId().bytesEquals(storedId) == false) {
                    acc.add(patch(message.utf8ToString(), storedId, ""));
                }
                return;
            }

            BytesRef template = templates.lookupOrd(templates.nextOrd());
            boolean foundArgsInfo = argsInfos.advanceExact(doc);
            assert foundArgsInfo : "a templated document has args info";
            BytesRef argsInfo = argsInfos.lookupOrd(argsInfos.nextOrd());
            BytesRef joinedArgs = args.advanceExact(doc) ? args.binaryValue() : new BytesRef();

            // An edge id hashes a template with typed placeholders, so it practically never equals the hash of the stored one.
            if (splitter.hashTemplate(template).bytesEquals(storedId)
                && splitter.split(messages.binaryValue()) == PatternTextUtf8Splitter.Result.TEMPLATED
                && splitter.template().bytesEquals(template)
                && splitter.argsInfo().bytesEquals(argsInfo)
                && splitter.joinedArgs().bytesEquals(joinedArgs)) {
                return;
            }
            acc.add(rebuild(template, argsInfo, joinedArgs, storedId));
        };
    }

    /** The pre-parsed object whose spans cut out exactly the stored args. */
    private SourceLoader.SyntheticVectorPatch rebuild(BytesRef template, BytesRef argsInfo, BytesRef joinedArgs, BytesRef storedId)
        throws IOException {
        String templateString = template.utf8ToString();
        List<Arg.Info> infos = Arg.decodeInfo(argsInfo.utf8ToString());
        String[] argStrings = infos.isEmpty() ? new String[0] : Arg.decodeRemainingArgs(joinedArgs.utf8ToString());
        assert argStrings.length == infos.size();

        byte[] spans = new byte[infos.size() * (2 * Arg.VINT_MAX_BYTES + 1)];
        ByteArrayDataOutput out = new ByteArrayDataOutput(spans);
        int templateOffset = 0;
        int bytePosition = 0;
        int previousEnd = 0;
        for (int i = 0; i < infos.size(); i++) {
            int offsetInTemplate = infos.get(i).offsetInTemplate();
            bytePosition += UnicodeUtil.calcUTF16toUTF8Length(templateString, templateOffset, offsetInTemplate - templateOffset);
            int length = UnicodeUtil.calcUTF16toUTF8Length(argStrings[i], 0, argStrings[i].length());
            out.writeVInt(bytePosition - previousEnd);
            out.writeVInt(length);
            out.writeByte(SPAN_TYPE);
            bytePosition += length;
            previousEnd = bytePosition;
            templateOffset = offsetInTemplate;
        }
        String encodedSpans = Base64.getEncoder().encodeToString(Arrays.copyOf(spans, out.getPosition()));
        String message = PatternTextValueProcessor.merge(templateString, argStrings, infos);
        return patch(message, storedId, encodedSpans);
    }

    private SourceLoader.SyntheticVectorPatch patch(String message, BytesRef id, String spans) {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put(PatternTextFieldMapper.PRE_PARSED_MESSAGE, message);
        value.put(PatternTextFieldMapper.PRE_PARSED_ID, id.utf8ToString());
        value.put(PatternTextFieldMapper.PRE_PARSED_SPANS, spans);
        return new SourceLoader.LeafStringReplacePatch(fullPath, value);
    }
}
