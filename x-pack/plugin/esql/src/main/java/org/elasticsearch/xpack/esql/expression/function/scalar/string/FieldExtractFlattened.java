/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.xcontent.XContentParserUtils;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.ann.Fixed;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expression.TypeResolution;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.OptionalArgument;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlScalarFunction;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FIRST;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.THIRD;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isString;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;

public class FieldExtractFlattened extends EsqlScalarFunction implements OptionalArgument, AnyNullIsNull {

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "FieldExtractFlattened",
        FieldExtractFlattened::new
    );

    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(FieldExtractFlattened.class)
        .ternary(FieldExtractFlattened::new)
        .capabilities("returns_multi_value")
        .name("field_extract_flattened");

    private final Expression field;
    private final Expression path;
    private final Expression injectedKey;

    @FunctionInfo(
        returnType = "flattened",
        preview = true,
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "9.7.0") },
        briefSummary = "Extracts the entries nested under a path within a `flattened` field, grouped by their first "
            + "sub-segment into one `flattened` object per group.",
        description = "Given a `flattened` field and a `path`, returns the entries stored below `path`, grouped by their "
            + "first segment under `path`. For keys of the form `path.<group>.<key>`, each distinct `<group>` produces one "
            + "`flattened` object whose fields are the remaining sub-keys (`<key>`) and their values. The group segment is "
            + "removed from the keys; set `injected_key` to retain the group name, which is then stored as a field under that "
            + "key. Keys that sit directly under `path` with no further sub-key are ignored. The result is multivalued when "
            + "more than one group matches, and `null` when none do.",
        examples = @Example(file = "field_extract_flattened", tag = "field_extract_flattened_example")
    )
    public FieldExtractFlattened(
        Source source,
        @Param(name = "field", type = { "flattened" }, description = "The flattened field.") Expression field,
        @Param(name = "path", type = { "keyword", "text" }, description = "The path prefix to extract.") Expression path,
        @Param(
            optional = true,
            name = "injected_key",
            type = { "keyword", "text" },
            description = "Key to inject the group identifier into."
        ) Expression injectedKey
    ) {
        super(source, injectedKey == null ? Arrays.asList(field, path) : Arrays.asList(field, path, injectedKey));
        this.field = field;
        this.path = path;
        this.injectedKey = injectedKey;
    }

    public FieldExtractFlattened(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteable(Expression.class),
            in.readOptionalNamedWriteable(Expression.class)
        );
    }

    @Override
    public DataType dataType() {
        return DataType.FLATTENED;
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(field);
        out.writeNamedWriteable(path);
        out.writeOptionalNamedWriteable(injectedKey);
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, FieldExtractFlattened::new, field, path, injectedKey);
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        if (newChildren.size() == 2) {
            return new FieldExtractFlattened(source(), newChildren.get(0), newChildren.get(1), null);
        }
        return new FieldExtractFlattened(source(), newChildren.get(0), newChildren.get(1), newChildren.get(2));
    }

    @Override
    public boolean foldable() {
        return field.foldable() && path.foldable() && (injectedKey == null || injectedKey.foldable());
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }
        TypeResolution resolution = isType(field, t -> t == DataType.FLATTENED, sourceText(), FIRST, "flattened");
        if (resolution.unresolved()) {
            return resolution;
        }
        resolution = isString(path, sourceText(), SECOND);
        if (resolution.unresolved()) {
            return resolution;
        }
        if (injectedKey != null) {
            resolution = isString(injectedKey, sourceText(), THIRD);
            if (resolution.unresolved()) {
                return resolution;
            }
        }
        // A literal path is checked once, here. A path that is null or has several values is left to the evaluator, which turns it into
        // null with a warning, so only a single literal value is checked.
        if (foldedBytesRef(path, FoldContext.small()) instanceof BytesRef literalPath) {
            try {
                validatePath(literalPath.utf8ToString());
            } catch (IllegalArgumentException e) {
                return new TypeResolution(e.getMessage());
            }
        }
        return TypeResolution.TYPE_RESOLVED;
    }

    /**
     * Verifies that {@code path} is a usable flattened sub-field prefix: non-empty and free of JSONPath syntax. The {@code [} and
     * {@code ]} characters are rejected to catch both array indices ({@code tags[0]}) and quoted bracket keys ({@code ['host.name']}).
     * Neither has any meaning for flattened storage, where every leaf is addressed by its dotted key, and either would only ever
     * match nothing and give null.
     */
    static void validatePath(String path) {
        if (path.isEmpty()) {
            throw new IllegalArgumentException("field_extract_flattened path must not be empty");
        }
        if (path.indexOf('[') >= 0 || path.indexOf(']') >= 0) {
            throw new IllegalArgumentException(
                "field_extract_flattened path must be a literal flattened sub-field prefix. Brackets and array indices are not supported"
            );
        }
    }

    /**
     * The single value that {@code expression} folds to, or {@code null} if it is not foldable, or folds to null or to several values:
     * the constant evaluators take one string, and the others handle the rest of these, with a warning for a multivalue.
     */
    private static BytesRef foldedBytesRef(Expression expression, FoldContext foldContext) {
        return expression.foldable() && expression.fold(foldContext) instanceof BytesRef value ? value : null;
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        ExpressionEvaluator.Factory fieldEval = toEvaluator.apply(field);
        ExpressionEvaluator.Factory pathEval = toEvaluator.apply(path);

        BytesRef constantPath = foldedBytesRef(path, toEvaluator.foldCtx());
        if (injectedKey == null) {
            if (constantPath != null) {
                return new FieldExtractFlattenedNoKeyConstantEvaluator.Factory(source(), fieldEval, constantPath.utf8ToString());
            }
            return new FieldExtractFlattenedNoKeyEvaluator.Factory(source(), fieldEval, pathEval);
        } else {
            ExpressionEvaluator.Factory keyEval = toEvaluator.apply(injectedKey);
            BytesRef constantKey = foldedBytesRef(injectedKey, toEvaluator.foldCtx());
            if (constantPath != null && constantKey != null) {
                return new FieldExtractFlattenedConstantEvaluator.Factory(
                    source(),
                    fieldEval,
                    constantPath.utf8ToString(),
                    constantKey.utf8ToString()
                );
            }
            return new FieldExtractFlattenedEvaluator.Factory(source(), fieldEval, pathEval, keyEval);
        }
    }

    @Evaluator(extraName = "NoKey", warnExceptions = IllegalArgumentException.class)
    public static void process(BytesRefBlock.Builder builder, BytesRef flattenedJson, BytesRef path) {
        String prefix = path.utf8ToString();
        validatePath(prefix);
        extract(builder, flattenedJson, prefix, null);
    }

    @Evaluator(extraName = "NoKeyConstant", warnExceptions = IllegalArgumentException.class)
    public static void process(BytesRefBlock.Builder builder, BytesRef flattenedJson, @Fixed String path) {
        extract(builder, flattenedJson, path, null);
    }

    @Evaluator(warnExceptions = IllegalArgumentException.class)
    public static void process(BytesRefBlock.Builder builder, BytesRef flattenedJson, BytesRef path, BytesRef injectedKey) {
        String prefix = path.utf8ToString();
        validatePath(prefix);
        extract(builder, flattenedJson, prefix, injectedKey.utf8ToString());
    }

    @Evaluator(extraName = "Constant", warnExceptions = IllegalArgumentException.class)
    public static void process(BytesRefBlock.Builder builder, BytesRef flattenedJson, @Fixed String path, @Fixed String injectedKey) {
        extract(builder, flattenedJson, path, injectedKey);
    }

    private static void extract(BytesRefBlock.Builder builder, BytesRef str, String prefix, String injectedKey) {
        assert FlattenedFieldMapper.assertSortedKeys(str);

        String prefixDot = prefix.endsWith(".") ? prefix : prefix + ".";

        try (
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(XContentParserConfiguration.EMPTY, str.bytes, str.offset, str.length)
        ) {
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                builder.appendNull();
                return;
            }

            String currentGroup = null;
            TreeMap<BytesRef, Object> currentGroupFields = new TreeMap<>();
            List<BytesRef> resultJsonStrings = new ArrayList<>();

            XContentParser.Token token;
            while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                if (token == XContentParser.Token.FIELD_NAME) {
                    String name = parser.currentName();
                    parser.nextToken(); // move to value

                    if (name.startsWith(prefixDot)) {
                        String remainder = name.substring(prefixDot.length());
                        int dotIndex = remainder.indexOf('.');
                        String group;
                        String innerKey;
                        if (dotIndex != -1) {
                            group = remainder.substring(0, dotIndex);
                            innerKey = remainder.substring(dotIndex + 1);
                        } else {
                            continue; // skip, must have a sub-key
                        }

                        if (currentGroup == null) {
                            currentGroup = group;
                        } else if (!currentGroup.equals(group)) {
                            finalizeGroup(resultJsonStrings, currentGroup, currentGroupFields, injectedKey);
                            currentGroup = group;
                            currentGroupFields.clear();
                        }

                        Object parsedValue = XContentParserUtils.parseFieldsValue(parser);
                        currentGroupFields.put(new BytesRef(innerKey), parsedValue);
                    } else {
                        parser.skipChildren();
                    }
                }
            }

            if (currentGroup != null) {
                finalizeGroup(resultJsonStrings, currentGroup, currentGroupFields, injectedKey);
            }

            if (resultJsonStrings.isEmpty()) {
                builder.appendNull();
            } else if (resultJsonStrings.size() == 1) {
                builder.appendBytesRef(resultJsonStrings.get(0));
            } else {
                builder.beginPositionEntry();
                for (BytesRef r : resultJsonStrings) {
                    builder.appendBytesRef(r);
                }
                builder.endPositionEntry();
            }

        } catch (IOException | XContentParseException e) {
            throw new IllegalArgumentException("invalid JSON input");
        }
    }

    private static void finalizeGroup(List<BytesRef> resultJsonStrings, String group, TreeMap<BytesRef, Object> fields, String injectedKey)
        throws IOException {
        if (injectedKey != null) {
            fields.put(new BytesRef(injectedKey), group);
        }

        try (ByteArrayOutputStream baos = new ByteArrayOutputStream(); XContentBuilder builder = XContentFactory.jsonBuilder(baos)) {
            builder.startObject();
            for (Map.Entry<BytesRef, Object> entry : fields.entrySet()) {
                builder.field(entry.getKey().utf8ToString(), entry.getValue());
            }
            builder.endObject();
            builder.flush();

            BytesRef result = new BytesRef(baos.toByteArray());
            assert FlattenedFieldMapper.assertSortedKeys(result);
            resultJsonStrings.add(result);
        }
    }
}
