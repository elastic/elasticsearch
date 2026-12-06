/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.compiler;

import org.elasticsearch.common.Strings;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.TimestampComponentType;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.BitmaskRegistry;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.CharSpecificParsingInfo;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.ParsingType;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.SubTokenType;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.TimestampFormat;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.Severity;

import java.io.IOException;
import java.util.Map;

/**
 * Writes a {@link CompiledSchema} as data. A port of the parser to another language loads this export instead of re-implementing
 * the schema compiler, so that both parsers run exactly the same tables and this one stays the reference.
 *
 * <p>The output is one JSON object holding every field of the compiled schema under its Java name, the timestamp component codes,
 * the three bitmask registries, the severity section and the per-character parsing infos, whose sub-token bitmask generators are
 * written as described in {@link BitmaskGenerator}. Arrays are written as arrays of numbers (or booleans), never as binary.
 */
public final class CompiledSchemaExporter {

    private CompiledSchemaExporter() {}

    public static String toJson(CompiledSchema compiledSchema) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            toXContent(compiledSchema, builder);
            return Strings.toString(builder);
        }
    }

    public static XContentBuilder toXContent(CompiledSchema cs, XContentBuilder builder) throws IOException {
        builder.startObject();
        builder.array("charToSubTokenBitmask", cs.charToSubTokenBitmask);
        builder.array("charToCharType", cs.charToCharType);
        builder.array("charLengthToAllowedSubTokenBitmask", cs.charLengthToAllowedSubTokenBitmask);
        builder.array("isSpecialSubTokenDelimiter", cs.isSpecialSubTokenDelimiter);
        builder.field("maxSubTokensPerToken", cs.maxSubTokensPerToken);
        builder.field("maxTokensPerMultiToken", cs.maxTokensPerMultiToken);
        builder.field("maxSubTokensPerMultiToken", cs.maxSubTokensPerMultiToken);
        builder.field("intSubTokenBitmask", cs.intSubTokenBitmask);
        builder.field("allIntegerSubTokenBitmask", cs.allIntegerSubTokenBitmask);
        builder.field("genericSubTokenTypesBitmask", cs.genericSubTokenTypesBitmask);
        builder.array("integerSubTokenBitmasks", cs.integerSubTokenBitmasks);
        builder.array("integerSubTokenBitmaskArrayRanges", cs.integerSubTokenBitmaskArrayRanges);
        builder.array("smallIntegerSubTokenBitmasks", cs.smallIntegerSubTokenBitmasks);
        builder.array("subTokenCountToTokenBitmask", cs.subTokenCountToTokenBitmask);
        builder.array("tokenCountToMultiTokenBitmask", cs.tokenCountToMultiTokenBitmask);
        builder.array("subTokenCountToMultiTokenBitmask", cs.subTokenCountToMultiTokenBitmask);
        builder.array("delimiterPartsTotalLengthToMultiTokenBitmask", cs.delimiterPartsTotalLengthToMultiTokenBitmask);
        builder.field("subTokenNumericValueRepresentation");
        cs.subTokenNumericValueRepresentation.entriesToXContent(builder);

        // the codes are enum ordinals, exported so that a port does not hard-code them
        builder.startObject("timestampComponentCodes");
        for (TimestampComponentType type : TimestampComponentType.values()) {
            builder.field(type.name(), type.getCode());
        }
        builder.field("AM_CODE", TimestampComponentType.AM_CODE);
        builder.field("PM_CODE", TimestampComponentType.PM_CODE);
        builder.endObject();

        registry("subTokenRegistry", cs.subTokenBitmaskRegistry, builder);
        registry("tokenRegistry", cs.tokenBitmaskRegistry, builder);
        registry("multiTokenRegistry", cs.multiTokenBitmaskRegistry, builder);

        severity(cs, builder);

        builder.startArray("charSpecificParsingInfos");
        for (CharSpecificParsingInfo info : cs.charSpecificParsingInfos) {
            if (info == null) {
                builder.nullValue();
                continue;
            }
            builder.startObject();
            builder.field("char", (int) info.character);
            builder.array("tokenBitmaskPerDelimiterPosition", info.tokenBitmaskPerDelimiterPosition);
            builder.array("multiTokenBitmaskPerDelimiterPartPosition", info.multiTokenBitmaskPerDelimiterPartPosition);
            if (info.bitmaskGeneratorPerPosition == null) {
                builder.nullField("bitmaskGeneratorPerPosition");
            } else {
                builder.startArray("bitmaskGeneratorPerPosition");
                for (BitmaskGenerator generator : info.bitmaskGeneratorPerPosition) {
                    if (generator == null) {
                        builder.nullValue();
                    } else {
                        generator.toXContent(builder, ToXContent.EMPTY_PARAMS);
                    }
                }
                builder.endArray();
            }
            builder.endObject();
        }
        builder.endArray();
        return builder.endObject();
    }

    /**
     * The severity section, or null when the schema has none: the words (sorted) and the single letters (sorted) with their numbers,
     * the raw rules, and the pattern, which is the rules expanded and joined into the one alternation that is run on templates. The
     * parser does not use it; a port detects severity once per template with it, as {@code TemplateSeverity} does, and can check its
     * own expansion of the rules against the pattern.
     */
    private static void severity(CompiledSchema cs, XContentBuilder builder) throws IOException {
        Severity severity = cs.severity;
        if (severity == null) {
            builder.nullField("severity");
            return;
        }
        builder.startObject("severity");
        builder.field("detect", severity.detect().schemaName());
        builder.startArray("words");
        for (Map.Entry<String, Integer> word : severity.words().entrySet()) {
            builder.startObject().field("word", word.getKey()).field("number", word.getValue()).endObject();
        }
        builder.endArray();
        builder.startArray("letters");
        for (Map.Entry<Character, Integer> letter : severity.letters().entrySet()) {
            builder.startObject().field("letter", String.valueOf(letter.getKey())).field("number", letter.getValue()).endObject();
        }
        builder.endArray();
        builder.array("rules", severity.rules().toArray(new String[0]));
        builder.field("pattern", severity.pattern());
        builder.endObject();
    }

    private static void registry(String name, BitmaskRegistry<? extends ParsingType> registry, XContentBuilder builder) throws IOException {
        builder.startObject(name);
        builder.field("combinedBitmask", registry.getCombinedBitmask());
        builder.field("size", registry.size());
        builder.startArray("types");
        for (int bit = 0; bit < registry.size(); bit++) {
            ParsingType type = registry.getTypeByBitIndex(bit);
            builder.startObject();
            builder.field("bit", bit);
            builder.field("name", type.name());
            builder.field("encodingType", type.encodingType().name());
            builder.field("symbol", String.valueOf(type.encodingType().getSymbol()));
            builder.field("numSubTokens", type.getNumSubTokens());
            if (type instanceof SubTokenType subTokenType) {
                builder.field("timestampComponentType", subTokenType.getTimestampComponentType().name());
            }
            TimestampFormat timestampFormat = type.getTimestampFormat();
            if (timestampFormat == null) {
                builder.nullField("timestampFormat");
            } else {
                builder.startObject("timestampFormat");
                builder.field("javaTimeFormat", timestampFormat.getJavaTimeFormat());
                builder.array("order", timestampFormat.getTimestampComponentsOrder());
                builder.endObject();
            }
            builder.endObject();
        }
        builder.endArray();
        int[][] higherLevel = registry.getHigherLevelBitmaskTable();
        if (higherLevel == null) {
            builder.nullField("higherLevelBitmaskByPosition");
        } else {
            builder.startArray("higherLevelBitmaskByPosition");
            for (int[] positionBitmasks : higherLevel) {
                builder.startArray();
                for (int bitmask : positionBitmasks) {
                    builder.value(bitmask);
                }
                builder.endArray();
            }
            builder.endArray();
        }
        builder.endObject();
    }
}
