/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.eql;

import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.xcontent.XContentElasticsearchExtension;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BlockUtils.BuilderWrapper;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse.Event;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse.Sequence;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * Converts the rows of a bounded {@link EqlSearchResponse} into {@link Page}s under the typed schema of the
 * {@code EQL} source command (see {@link EqlRelation}), one page at a time. Kept separate from the source operator so
 * the conversion is unit-testable against a hand-built response, with no client or driver involved.
 *
 * <p>The schema is the field-caps mapping the analyzer resolved for the target indices (one typed column per
 * mapped, ES|QL-convertible field), plus, for sequence and sample queries, three prepended synthetics:
 * {@code _sequence} (long — which match a row belongs to), {@code _sequence_stage} (int — stage index within
 * the match) and {@code _join_keys} (keyword — the match's join keys). Columns are emitted in schema order and
 * dispatched by attribute class, not by name; a mapped field literally named {@code _sequence}/{@code _join_keys}
 * is shadowed by the synthetic and dropped upstream at analysis (see {@code Analyzer.ResolveEqlRelation}).
 *
 * <p>Field values come from the EQL response's fields API ({@link Event#fetchFields()}); the request asks for
 * every convertible field (see {@link EqlRequests}). A field absent from an event, or an event that the EQL
 * engine reported as {@code missing}, yields a null in that column. Types ES|QL cannot yet extract were turned
 * into {@link UnsupportedAttribute}s at resolve time and render as all-null columns, matching {@code FROM}.
 *
 * <p>{@code METADATA} columns ({@code _index}, {@code _id}, {@code _source}) are appended last and come from the
 * event envelope ({@link Event#index()}/{@link Event#id()}/{@link Event#source()}), not the fields API.
 */
public final class EqlPageConverter {

    private static final Map<String, Function<Event, Object>> METADATA_EXTRACTORS = Map.of(
        MetadataAttribute.INDEX,
        Event::index,
        IdFieldMapper.NAME,
        Event::id,
        SourceFieldMapper.NAME,
        // appendBytesRef copies into the block, so we do not retain the ref-counted response's bytes.
        event -> event.source() == null ? null : event.source().toBytesRef()
    );

    public static final Set<String> SUPPORTED_METADATA = METADATA_EXTRACTORS.keySet();

    private final List<Attribute> schema;
    private final boolean[] alwaysNull;
    private final List<Event> events;
    private final List<Sequence> sequences;
    private final int totalRows;
    private int convertedRows;
    private int sequenceIndex;
    private int stageIndex;

    EqlPageConverter(EqlSearchResponse response, EqlRelation.Mode mode, List<Attribute> schema) {
        this.schema = schema;
        this.alwaysNull = new boolean[schema.size()];
        for (int c = 0; c < alwaysNull.length; c++) {
            Attribute attr = schema.get(c);
            // NULL-typed columns have no fields-API value — the NO_FIELDS placeholder and NULLIFY-mode unmapped
            // columns — as do unsupported columns; render them all as constant-null columns, like FROM.
            alwaysNull[c] = attr instanceof UnsupportedAttribute || attr.dataType() == DataType.NULL;
        }
        if (mode == EqlRelation.Mode.EVENT) {
            this.events = Objects.requireNonNullElse(response.hits().events(), List.of());
            this.sequences = List.of();
            this.totalRows = events.size();
        } else {
            this.events = List.of();
            this.sequences = Objects.requireNonNullElse(response.hits().sequences(), List.of());
            int rows = 0;
            for (Sequence s : sequences) {
                rows += s.events().size();
            }
            this.totalRows = rows;
        }
    }

    int remainingRows() {
        return totalRows - convertedRows;
    }

    static boolean readsSource(List<Attribute> schema) {
        // Must match valueFor: only a METADATA _source column reads Event#source().
        for (Attribute attr : schema) {
            if (attr instanceof MetadataAttribute && SourceFieldMapper.NAME.equals(attr.name())) {
                return true;
            }
        }
        return false;
    }

    /** One output row: an event plus, for sequence/sample matches, the match ordinal, stage index and join keys. */
    private record Row(long sequenceOrdinal, int stage, List<Object> joinKeys, Event event) {}

    Page nextPage(BlockFactory blockFactory, int maxRows, long maxBytes) {
        assert maxRows > 0 : "a page must be allowed to hold a row";
        int maxPositions = Math.min(maxRows, remainingRows());
        int width = schema.size();
        BuilderWrapper[] wrappers = new BuilderWrapper[width];
        Block[] blocks = new Block[width];
        int positions = 0;
        boolean success = false;
        try {
            while (positions < maxPositions) {
                Row row = nextRow();
                for (int c = 0; c < width; c++) {
                    if (alwaysNull[c]) {
                        continue;
                    }
                    Attribute attr = schema.get(c);
                    Object value = valueFor(attr, row);
                    if (wrappers[c] == null) {
                        if (value == null) {
                            continue;
                        }
                        wrappers[c] = BlockUtils.wrapperFor(blockFactory, PlannerUtils.toElementType(attr.dataType()), maxPositions);
                        for (int n = 0; n < positions; n++) {
                            wrappers[c].accept(null);
                        }
                    }
                    wrappers[c].accept(value);
                }
                positions++;
                if (estimatedBytes(wrappers) >= maxBytes) {
                    break;
                }
            }
            for (int c = 0; c < width; c++) {
                blocks[c] = wrappers[c] != null ? wrappers[c].builder().build() : blockFactory.newConstantNullBlock(positions);
            }
            Page page = new Page(blocks);
            success = true;
            return page;
        } finally {
            if (success == false) {
                Releasables.closeExpectNoException(wrappers);
                Releasables.closeExpectNoException(blocks);
            }
        }
    }

    private static long estimatedBytes(BuilderWrapper[] wrappers) {
        long bytes = 0;
        for (BuilderWrapper wrapper : wrappers) {
            if (wrapper != null) {
                bytes += wrapper.builder().estimatedBytes();
            }
        }
        return bytes;
    }

    private Row nextRow() {
        int row = convertedRows++;
        if (sequences.isEmpty()) {
            return new Row(0L, 0, null, events.get(row));
        }
        while (stageIndex == sequences.get(sequenceIndex).events().size()) {
            sequenceIndex++;
            stageIndex = 0;
        }
        Sequence current = sequences.get(sequenceIndex);
        Row next = new Row(sequenceIndex, stageIndex, current.joinKeys(), current.events().get(stageIndex));
        stageIndex++;
        return next;
    }

    /**
     * The value for one column of one row: a synthetic derived from the match, a {@code METADATA} provenance value
     * from the event envelope, or a field pulled from the event's fields API. Dispatch is by attribute class, not by
     * name; a mapped field named like a declared metadata column is shadowed by it and dropped upstream at analysis.
     */
    private static Object valueFor(Attribute attr, Row row) {
        if (attr instanceof ReferenceAttribute) {
            return switch (attr.name()) {
                case EqlRelation.SEQUENCE_COLUMN -> row.sequenceOrdinal();
                case EqlRelation.SEQUENCE_STAGE_COLUMN -> row.stage();
                case EqlRelation.JOIN_KEYS_COLUMN -> joinKeysValue(row.joinKeys());
                default -> throw new EsqlIllegalArgumentException("unexpected EQL synthetic column [{}]", attr.name());
            };
        }
        if (attr instanceof MetadataAttribute) {
            return metadataValue(attr.name(), row.event());
        }
        if (attr instanceof FieldAttribute fa) {
            return fieldValue(fa, row.event());
        }
        throw new EsqlIllegalArgumentException("unexpected EQL column [{}] of type [{}]", attr.name(), attr.getClass().getName());
    }

    /**
     * The value of a {@code METADATA} column for one event, from the response envelope. {@code null} for a missing
     * event (checked before the accessors so {@code MISSING_EVENT}'s empty index/id/source do not leak).
     */
    private static Object metadataValue(String name, Event event) {
        if (event == null || event.missing()) {
            return null;
        }
        Function<Event, Object> extractor = METADATA_EXTRACTORS.get(name);
        if (extractor == null) {
            throw new EsqlIllegalArgumentException("unexpected EQL metadata column [{}]", name);
        }
        return extractor.apply(event);
    }

    /**
     * Join keys as a single keyword value: {@code null} when empty, one value, or a multivalue entry. A null key renders as
     * {@code "null"} so the remaining keys keep their positions.
     */
    private static Object joinKeysValue(List<Object> joinKeys) {
        if (joinKeys == null || joinKeys.isEmpty()) {
            return null;
        }
        List<Object> out = new ArrayList<>(joinKeys.size());
        for (Object key : joinKeys) {
            if (key instanceof ZonedDateTime date) {
                out.add(XContentElasticsearchExtension.DEFAULT_FORMATTER.format(date));
            } else {
                out.add(String.valueOf(key));
            }
        }
        return out.size() == 1 ? out.get(0) : out;
    }

    /** The typed value of one field for one event: {@code null} for a missing event or an absent/empty field. */
    private static Object fieldValue(FieldAttribute fa, Event event) {
        if (event == null || event.missing()) {
            return null;
        }
        Map<String, DocumentField> fetched = event.fetchFields();
        if (fetched == null) {
            return null;
        }
        DocumentField field = fetched.get(fa.fieldName().string());
        if (field == null) {
            return null;
        }
        List<Object> values = field.getValues();
        if (values == null || values.isEmpty()) {
            return null;
        }
        DataType type = fa.dataType();
        if (values.size() == 1) {
            Object value = values.get(0);
            return value == null ? null : norm(value, type);
        }
        List<Object> out = new ArrayList<>(values.size());
        for (Object value : values) {
            // Drop null elements — norm never returns null, and a multivalue position cannot hold a null.
            if (value != null) {
                out.add(norm(value, type));
            }
        }
        return out.isEmpty() ? null : out;
    }

    /**
     * Normalizes one fields-API value to the exact Java type {@link BlockUtils#appendValue} expects for the
     * column's {@link org.elasticsearch.compute.data.ElementType}. The fields API renders values as whatever the
     * fetch phase produced (numbers can arrive boxed as {@code Integer} where {@code Long} is expected, dates as
     * epoch-millis strings), so every arm tolerates both {@link Number} and {@link String} rather than blind-casting.
     * The {@code default} arm is an unreachable tripwire — the resolve-time gate ({@link EqlRelation#CONVERTIBLE_TYPES}) turns
     * any other type into an {@link UnsupportedAttribute} before it can reach here.
     */
    private static Object norm(Object value, DataType type) {
        return switch (type) {
            case KEYWORD, TEXT -> value.toString();
            case LONG, DATETIME -> value instanceof Number n ? n.longValue() : Long.parseLong(value.toString());
            case INTEGER -> value instanceof Number n ? n.intValue() : Integer.parseInt(value.toString());
            case DOUBLE -> value instanceof Number n ? n.doubleValue() : Double.parseDouble(value.toString());
            case BOOLEAN -> value instanceof Boolean b ? b : Booleans.parseBoolean(value.toString());
            case IP -> EsqlDataTypeConverter.stringToIP(value.toString());
            case VERSION -> EsqlDataTypeConverter.stringToVersion(value.toString());
            default -> throw new EsqlIllegalArgumentException("EQL command cannot convert [{}] value", type.typeName());
        };
    }
}
