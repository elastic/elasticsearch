/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentLocation;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.parser.ParserUtils;
import org.elasticsearch.xpack.esql.parser.QueryParam;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.QuerySettingDef;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.elasticsearch.common.logging.LoggerMessageFormat.format;
import static org.elasticsearch.xcontent.ObjectParser.ValueType.VALUE_OBJECT_ARRAY;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.asyncEsqlQueryRequest;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.util.StringUtils.WILDCARD;
import static org.elasticsearch.xpack.esql.core.util.StringUtils.isValidParamName;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.ParamClassification.IDENTIFIER;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.ParamClassification.PATTERN;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.ParamClassification.VALUE;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.paramClassifications;

/** Static methods for parsing xcontent requests to transport requests. */
final class RequestXContent {

    private static class TempObjects {
        Map<String, Object> fields = new HashMap<>();

        TempObjects() {}

        void addField(String key, Object value) {
            fields.put(key, value);
        }

        String fields() {
            StringBuilder s = new StringBuilder();
            for (Map.Entry<?, ?> entry : fields.entrySet()) {
                if (s.length() > 0) {
                    s.append(", ");
                }
                s.append("{").append(entry.getKey()).append(":").append(entry.getValue()).append("}");
            }
            return s.toString();
        }
    }

    private static final ObjectParser<TempObjects, Void> PARAM_PARSER = new ObjectParser<>(
        "params",
        TempObjects::addField,
        TempObjects::new
    );

    static final ParseField QUERY_FIELD = new ParseField("query");
    private static final ParseField COLUMNAR_FIELD = new ParseField("columnar");
    private static final ParseField FILTER_FIELD = new ParseField("filter");
    static final ParseField PRAGMA_FIELD = new ParseField("pragma");
    private static final ParseField PARAMS_FIELD = new ParseField("params");
    private static final ParseField LOCALE_FIELD = new ParseField("locale");
    private static final ParseField PROFILE_FIELD = new ParseField("profile");
    private static final ParseField ACCEPT_PRAGMA_RISKS = new ParseField("accept_pragma_risks");
    private static final ParseField INCLUDE_CCS_METADATA_FIELD = new ParseField("include_ccs_metadata");
    private static final ParseField INCLUDE_EXECUTION_METADATA_FIELD = new ParseField("include_execution_metadata");
    static final ParseField TABLES_FIELD = new ParseField("tables");

    static final ParseField WAIT_FOR_COMPLETION_TIMEOUT = new ParseField("wait_for_completion_timeout");
    static final ParseField KEEP_ALIVE = new ParseField("keep_alive");
    static final ParseField TIMEOUT_FIELD = new ParseField("timeout");
    static final ParseField KEEP_ON_COMPLETION = new ParseField("keep_on_completion");
    static final ParseField SETTINGS_FIELD = new ParseField("settings");
    // Body fields of POST /_query/stream only. They are not part of EsqlQueryRequest.
    static final ParseField STORE_FIELD = new ParseField("store");
    static final ParseField MAX_ROWS_FIELD = new ParseField("max_rows");
    static final ParseField MAX_BYTES_FIELD = new ParseField("max_bytes");

    private static final ObjectParser<EsqlQueryRequest, Void> SYNC_PARSER = objectParserSync(() -> syncEsqlQueryRequest(null));
    private static final ObjectParser<EsqlQueryRequest, Void> ASYNC_PARSER = objectParserAsync(() -> asyncEsqlQueryRequest(null));
    private static final ObjectParser<EsqlQueryRequest, StreamOptions.Builder> STREAM_PARSER = objectParserStream();

    /** A parsed {@code POST /_query/stream} body: the query, and how its response is bounded. */
    record ParsedStreamRequest(EsqlQueryRequest request, StreamOptions options) {}

    /** Parses a synchronous request. */
    static EsqlQueryRequest parseSync(XContentParser parser) {
        EsqlQueryRequest request = SYNC_PARSER.apply(parser, null);
        request.applyCanonicalRequestSettings();
        return request;
    }

    /** Parses an asynchronous request. */
    static EsqlQueryRequest parseAsync(XContentParser parser) {
        EsqlQueryRequest request = ASYNC_PARSER.apply(parser, null);
        request.applyCanonicalRequestSettings();
        return request;
    }

    /**
     * Parses a {@code POST /_query/stream} request. The body is the synchronous one plus {@code store}, {@code max_rows}
     * and {@code max_bytes}, which are validated together once the whole body has been read.
     */
    static ParsedStreamRequest parseStream(XContentParser parser) {
        StreamOptions.Builder options = new StreamOptions.Builder();
        EsqlQueryRequest request = STREAM_PARSER.apply(parser, options);
        request.applyCanonicalRequestSettings();
        return new ParsedStreamRequest(request, options.build());
    }

    private static void objectParserCommon(ObjectParser<EsqlQueryRequest, ?> parser) {
        parser.declareString(EsqlQueryRequest::query, QUERY_FIELD);
        parser.declareBoolean(EsqlQueryRequest::columnar, COLUMNAR_FIELD);
        parser.declareObject(EsqlQueryRequest::filter, (p, c) -> AbstractQueryBuilder.parseTopLevelQuery(p), FILTER_FIELD);
        parser.declareBoolean(EsqlQueryRequest::acceptedPragmaRisks, ACCEPT_PRAGMA_RISKS);
        parser.declareBoolean(EsqlQueryRequest::includeCCSMetadata, INCLUDE_CCS_METADATA_FIELD);
        parser.declareBoolean(EsqlQueryRequest::includeExecutionMetadata, INCLUDE_EXECUTION_METADATA_FIELD);
        parser.declareObject(
            EsqlQueryRequest::pragmas,
            (p, c) -> new QueryPragmas(Settings.builder().loadFromMap(p.map()).build()),
            PRAGMA_FIELD
        );
        parser.declareField(EsqlQueryRequest::params, RequestXContent::parseParams, PARAMS_FIELD, VALUE_OBJECT_ARRAY);
        parser.declareString((request, localeTag) -> request.locale(Locale.forLanguageTag(localeTag)), LOCALE_FIELD);
        parser.declareBoolean(EsqlQueryRequest::profile, PROFILE_FIELD);
        parser.declareField((p, r, c) -> new ParseTables(r, p).parseTables(), TABLES_FIELD, ObjectParser.ValueType.OBJECT);
        declareRegistryAliases(parser);
        parser.declareField((p, request, c) -> parseSettingsObject(p, request), SETTINGS_FIELD, ObjectParser.ValueType.OBJECT);
        if (EsqlPlugin.QUERY_TIMEOUT_FEATURE_FLAG.isEnabled()) {
            // How long the query may take, from when the request arrives. Not keep_alive, which is how long the results are kept.
            parser.declareField(
                (p, request, c) -> request.timeout(TimeValue.parseTimeValue(p.text(), TIMEOUT_FIELD.getPreferredName())),
                TIMEOUT_FIELD,
                ObjectParser.ValueType.VALUE
            );
        }
    }

    /** Declares one parser per registered body alias. Nested-path aliases throw at parser-build time. */
    private static void declareRegistryAliases(ObjectParser<EsqlQueryRequest, ?> parser) {
        for (QuerySettingDef<?> def : QuerySettings.all()) {
            for (QuerySettingDef.RequestBodyBinding alias : def.aliases()) {
                if (alias.isAtRoot() == false) {
                    throw new IllegalStateException(
                        "Body alias for setting ["
                            + def.name()
                            + "] at nested path ["
                            + alias.parentPath()
                            + "."
                            + alias.name()
                            + "] is not wired in RequestXContent yet; only root-level aliases are currently parsed."
                    );
                }
                declareRootAlias(parser, def, alias.name());
            }
        }
    }

    private static <T> void declareRootAlias(ObjectParser<EsqlQueryRequest, ?> parser, QuerySettingDef<T> def, String aliasName) {
        parser.declareField((p, request, c) -> {
            // Deprecation warns on every surface a setting can arrive — including this legacy top-level alias,
            // which is where the BWC-aliased settings are most commonly supplied.
            QuerySettings.warnIfDeprecated(def);
            request.set(def, def.readFromJson(p));
        }, new ParseField(aliasName), VALUE_OBJECT_ARRAY);
    }

    private static void parseSettingsObject(XContentParser p, EsqlQueryRequest request) throws IOException {
        if (p.currentToken() != XContentParser.Token.START_OBJECT) {
            throw new XContentParseException(p.getTokenLocation(), "[" + SETTINGS_FIELD.getPreferredName() + "] must be an object");
        }
        XContentParser.Token token;
        while ((token = p.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token != XContentParser.Token.FIELD_NAME) {
                throw new XContentParseException(
                    p.getTokenLocation(),
                    "Expected a setting name inside [" + SETTINGS_FIELD.getPreferredName() + "], got [" + token + "]"
                );
            }
            String settingName = p.currentName();
            QuerySettingDef<?> def = QuerySettings.lookup(settingName);
            if (def == null) {
                throw new XContentParseException(
                    p.getTokenLocation(),
                    "Unknown setting [" + settingName + "] under [" + SETTINGS_FIELD.getPreferredName() + "]"
                );
            }
            if (def.requestBody() == false) {
                throw new XContentParseException(
                    p.getTokenLocation(),
                    "Setting [" + settingName + "] is not exposed as a request body parameter"
                );
            }
            QuerySettings.warnIfDeprecated(def);
            p.nextToken(); // move to value
            Object value;
            try {
                value = def.readFromJson(p);
            } catch (IOException e) {
                // Propagate low-level parse/IO failures unwrapped; only reader-thrown validation errors below
                // get turned into a friendly "Failed to parse value" message.
                throw e;
            } catch (Exception e) {
                throw new XContentParseException(
                    p.getTokenLocation(),
                    "Failed to parse value for setting [" + settingName + "]: " + e.getMessage()
                );
            }
            request.canonicalRequestSettings().put(def, value);
        }
    }

    private static ObjectParser<EsqlQueryRequest, Void> objectParserSync(Supplier<EsqlQueryRequest> supplier) {
        ObjectParser<EsqlQueryRequest, Void> parser = new ObjectParser<>("esql/query", false, supplier);
        objectParserCommon(parser);
        return parser;
    }

    private static ObjectParser<EsqlQueryRequest, StreamOptions.Builder> objectParserStream() {
        ObjectParser<EsqlQueryRequest, StreamOptions.Builder> parser = new ObjectParser<>(
            "esql/stream_query",
            false,
            () -> syncEsqlQueryRequest(null)
        );
        objectParserCommon(parser);
        parser.declareField(
            (p, request, options) -> options.store(StreamOptions.Store.fromString(p.text())),
            STORE_FIELD,
            ObjectParser.ValueType.STRING
        );
        parser.declareField((p, request, options) -> options.maxRows(p.longValue(false)), MAX_ROWS_FIELD, ObjectParser.ValueType.LONG);
        parser.declareField((p, request, options) -> options.maxBytes(parseMaxBytes(p)), MAX_BYTES_FIELD, ObjectParser.ValueType.VALUE);
        parser.declareField(
            (p, request, options) -> request.keepAlive(TimeValue.parseTimeValue(p.text(), KEEP_ALIVE.getPreferredName())),
            KEEP_ALIVE,
            ObjectParser.ValueType.VALUE
        );
        return parser;
    }

    /**
     * A JSON number is a whole count of bytes; a fraction is rejected rather than rounded down. A string is a size that must
     * have a unit, such as {@code 1kb} or {@code 1mb}, so {@code "1024"} is rejected: use the number {@code 1024} instead.
     */
    private static long parseMaxBytes(XContentParser p) throws IOException {
        if (p.currentToken() == XContentParser.Token.VALUE_NUMBER) {
            return p.longValue(false);
        }
        return ByteSizeValue.parseBytesSizeValue(p.text(), MAX_BYTES_FIELD.getPreferredName()).getBytes();
    }

    private static ObjectParser<EsqlQueryRequest, Void> objectParserAsync(Supplier<EsqlQueryRequest> supplier) {
        ObjectParser<EsqlQueryRequest, Void> parser = new ObjectParser<>("esql/async_query", false, supplier);
        objectParserCommon(parser);
        parser.declareBoolean(EsqlQueryRequest::keepOnCompletion, KEEP_ON_COMPLETION);
        parser.declareField(
            EsqlQueryRequest::waitForCompletionTimeout,
            (p, c) -> TimeValue.parseTimeValue(p.text(), WAIT_FOR_COMPLETION_TIMEOUT.getPreferredName()),
            WAIT_FOR_COMPLETION_TIMEOUT,
            ObjectParser.ValueType.VALUE
        );
        parser.declareField(
            EsqlQueryRequest::keepAlive,
            (p, c) -> TimeValue.parseTimeValue(p.text(), KEEP_ALIVE.getPreferredName()),
            KEEP_ALIVE,
            ObjectParser.ValueType.VALUE
        );
        return parser;
    }

    private static QueryParams parseParams(XContentParser p) throws IOException {
        List<QueryParam> namedParams = new ArrayList<>();
        List<QueryParam> unNamedParams = new ArrayList<>();
        List<XContentParseException> errors = new ArrayList<>();
        XContentParser.Token token = p.currentToken();

        if (token == XContentParser.Token.START_ARRAY) {
            Object paramValue = null;
            DataType type = null;
            QueryParam currentParam = null;
            TempObjects param;

            while ((token = p.nextToken()) != XContentParser.Token.END_ARRAY) {
                XContentLocation loc = p.getTokenLocation();
                if (token == XContentParser.Token.START_OBJECT) {
                    param = PARAM_PARSER.apply(p, null);
                    if (param.fields.size() > 1) {
                        errors.add(
                            new XContentParseException(
                                loc,
                                "Cannot parse more than one key:value pair as parameter, found [" + param.fields() + "]"
                            )
                        );
                    }
                    for (Map.Entry<String, Object> entry : param.fields.entrySet()) {
                        ParserUtils.ParamClassification classification = null;
                        String paramName = entry.getKey();
                        checkParamNameValidity(paramName, errors, loc);

                        if (entry.getValue() instanceof Map<?, ?> value) {// parameter specified as a key:value pair
                            checkParamValueSize(paramName, value, loc, errors);
                            for (Object keyName : value.keySet()) {
                                classification = getParamClassification(keyName.toString(), errors, loc);
                                if (classification != null) {
                                    paramValue = value.get(keyName);
                                    checkParamValueValidity(entry, classification, paramValue, loc, errors);
                                }
                            }
                        } else {// parameter specifies a single or multi value
                            paramValue = entry.getValue();
                            classification = VALUE;
                            checkParamValueValidity(entry, classification, paramValue, loc, errors);
                        }
                        if (classification == VALUE && paramValue instanceof List<?> list && list.isEmpty()) {
                            paramValue = null;
                        }
                        type = DataType.fromJava(paramValue);
                        currentParam = new QueryParam(
                            paramName,
                            paramValue,
                            (classification == VALUE) ? type : DataType.NULL,
                            classification
                        );
                        namedParams.add(currentParam);
                    }
                } else {
                    if (token == XContentParser.Token.START_ARRAY) {
                        DataType arrayType = DataType.NULL;
                        List<Object> paramValues = new ArrayList<>();
                        boolean nullValueFound = false, mixedTypesFound = false;
                        while ((p.nextToken()) != XContentParser.Token.END_ARRAY) {
                            ParamValueAndType valueAndDataType = parseSingleParamValue(p, errors);
                            DataType currentType = valueAndDataType.type;
                            nullValueFound = nullValueFound || (currentType == DataType.NULL);
                            mixedTypesFound = mixedTypesFound || (arrayType != DataType.NULL && arrayType != currentType);
                            if (currentType != DataType.NULL) {
                                arrayType = currentType;
                            }
                            paramValues.add(valueAndDataType.value);
                        }
                        if (nullValueFound) {
                            addNullEntryError(errors, loc, null, paramValues);
                        } else if (mixedTypesFound) {
                            addMixedTypesError(errors, loc, null, paramValues);
                        }
                        if (paramValues.isEmpty()) {
                            unNamedParams.add(new QueryParam(null, null, DataType.NULL, VALUE));
                        } else {
                            unNamedParams.add(new QueryParam(null, paramValues, arrayType, VALUE));
                        }
                    } else {
                        ParamValueAndType valueAndDataType = parseSingleParamValue(p, errors);
                        unNamedParams.add(new QueryParam(null, valueAndDataType.value, valueAndDataType.type, VALUE));
                    }
                }
            }
        } else {
            errors.add(
                new XContentParseException(
                    "Unexpected token ["
                        + token
                        + "] at "
                        + p.getTokenLocation()
                        + ", expected "
                        + XContentParser.Token.START_ARRAY
                        + ". Please check documentation for the correct format of the 'params' field."
                )
            );
        }
        // don't allow mixed named and unnamed parameters
        if (namedParams.isEmpty() == false && unNamedParams.isEmpty() == false) {
            errors.add(
                new XContentParseException(
                    "Params cannot contain both named and unnamed parameters; got "
                        + Arrays.toString(namedParams.stream().map(QueryParam::nameValue).toArray())
                        + " and "
                        + Arrays.toString(unNamedParams.stream().map(QueryParam::nameValue).toArray())
                )
            );
        }
        if (errors.isEmpty() == false) {
            throw new XContentParseException(
                "Failed to parse params: "
                    + String.join("; ", errors.stream().map(XContentParseException::getMessage).toArray(String[]::new))
            );
        }
        return new QueryParams(namedParams.isEmpty() ? unNamedParams : namedParams);
    }

    private static void addMixedTypesError(
        List<XContentParseException> errors,
        XContentLocation loc,
        String paramName,
        List<?> paramValues
    ) {
        errors.add(
            new XContentParseException(
                loc,
                "Parameter "
                    + (paramName == null ? "" : "[" + paramName + "] ")
                    + "contains mixed data types: "
                    + paramValues
                    + ". Mixed data types are not allowed in multivalued params."
            )
        );
    }

    private static void addNullEntryError(
        List<XContentParseException> errors,
        XContentLocation loc,
        String paramName,
        List<?> paramValues
    ) {
        errors.add(
            new XContentParseException(
                loc,
                "Parameter "
                    + (paramName == null ? "" : "[" + paramName + "] ")
                    + "contains a null entry: "
                    + paramValues
                    + ". Null values are not allowed in multivalued params"
            )
        );
    }

    private record ParamValueAndType(Object value, DataType type) {}

    private static ParamValueAndType parseSingleParamValue(XContentParser p, List<XContentParseException> errors) throws IOException {
        Object paramValue = null;
        DataType type = DataType.NULL;
        XContentParser.Token token = p.currentToken();
        if (token == XContentParser.Token.VALUE_STRING) {
            paramValue = p.text();
            type = DataType.KEYWORD;
        } else if (token == XContentParser.Token.VALUE_NUMBER) {
            XContentParser.NumberType numberType = p.numberType();
            if (numberType == XContentParser.NumberType.INT) {
                paramValue = p.intValue();
                type = DataType.INTEGER;
            } else if (numberType == XContentParser.NumberType.LONG) {
                paramValue = p.longValue();
                type = DataType.LONG;
            } else if (numberType == XContentParser.NumberType.DOUBLE) {
                paramValue = p.doubleValue();
                type = DataType.DOUBLE;
            }
        } else if (token == XContentParser.Token.VALUE_BOOLEAN) {
            paramValue = p.booleanValue();
            type = DataType.BOOLEAN;
        } else if (token == XContentParser.Token.VALUE_NULL) {
            type = DataType.NULL;
        } else {
            XContentLocation loc = p.getTokenLocation();
            errors.add(new XContentParseException(loc, token + " is not supported as a parameter"));
        }
        return new ParamValueAndType(paramValue, type);
    }

    private static void checkParamNameValidity(String name, List<XContentParseException> errors, XContentLocation loc) {
        if (isValidParamName(name) == false) {
            errors.add(
                new XContentParseException(
                    loc,
                    "["
                        + name
                        + "] is not a valid parameter name, "
                        + "a valid parameter name starts with a letter or underscore, "
                        + "and contains letters, digits and underscores only"
                )
            );
        }
    }

    private static void checkParamValueSize(
        String paramName,
        Map<?, ?> paramValue,
        XContentLocation loc,
        List<XContentParseException> errors
    ) {
        if (paramValue.size() == 1) {
            return;
        }
        String errorMessage;
        if (paramValue.isEmpty()) {
            errorMessage = " has no valid param attribute";
        } else {
            errorMessage = " has multiple param attributes ["
                + paramValue.keySet().stream().map(Object::toString).collect(Collectors.joining(", "))
                + "]";
        }
        errors.add(
            new XContentParseException(
                loc,
                "["
                    + paramName
                    + "]"
                    + errorMessage
                    + ", only one of "
                    + Arrays.stream(ParserUtils.ParamClassification.values())
                        .map(ParserUtils.ParamClassification::name)
                        .collect(Collectors.joining(", "))
                    + " can be defined in a param"
            )
        );
    }

    private static ParserUtils.ParamClassification getParamClassification(
        String paramKeyName,
        List<XContentParseException> errors,
        XContentLocation loc
    ) {
        ParserUtils.ParamClassification paramType = paramClassifications.get(paramKeyName.toUpperCase(Locale.ROOT));
        if (paramType == null) {
            errors.add(
                new XContentParseException(
                    loc,
                    "["
                        + paramKeyName
                        + "] is not a valid param attribute, a valid attribute is any of "
                        + Arrays.stream(ParserUtils.ParamClassification.values())
                            .map(ParserUtils.ParamClassification::name)
                            .collect(Collectors.joining(", "))
                )
            );
        }
        return paramType;
    }

    private static void checkParamValueValidity(
        Map.Entry<String, Object> entry,
        ParserUtils.ParamClassification classification,
        Object value,
        XContentLocation loc,
        List<XContentParseException> errors
    ) {
        if (value instanceof List<?> valueList) {
            if (classification != VALUE) {
                errors.add(
                    new XContentParseException(
                        loc,
                        entry + " parameter is multivalued, only " + VALUE.name() + " parameters can be multivalued"
                    )
                );
                return;
            }
            // Multivalued field
            DataType arrayType = null;
            for (Object currentValue : valueList) {
                checkParamValueValidity(entry, classification, currentValue, loc, errors);
                DataType currentType = DataType.fromJava(currentValue);
                if (currentType == DataType.NULL) {
                    addNullEntryError(errors, loc, entry.getKey(), valueList);
                    break;
                } else if (arrayType != null && arrayType != currentType) {
                    addMixedTypesError(errors, loc, entry.getKey(), valueList);
                    break;
                }
                arrayType = currentType;
            }
            return;
        }

        DataType type = DataType.fromJava(value);
        if (type == null) {
            errors.add(new XContentParseException(loc, entry + " is not supported as a parameter"));
        }

        // If a param is an "identifier" or a "pattern", validate it is a string.
        // If a param is a "pattern", validate it contains *.
        if (classification == IDENTIFIER || classification == PATTERN) {
            if (DataType.fromJava(value) != KEYWORD
                || (classification == PATTERN && value != null && value.toString().contains(WILDCARD) == false)) {
                errors.add(
                    new XContentParseException(
                        loc,
                        format(
                            null,
                            "[{}] is not a valid value for {} parameter, a valid value for {} parameter is a string{}",
                            value,
                            classification.name(),
                            classification.name(),
                            classification == PATTERN ? " and contains *" : ""
                        )
                    )
                );
            }
        }
    }
}
