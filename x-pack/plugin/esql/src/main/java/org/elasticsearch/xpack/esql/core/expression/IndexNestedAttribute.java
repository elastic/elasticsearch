/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;

import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The parent of an index's nested objects, as a column: the {@link NestedAttribute} whose field is an {@link EsField}. The
 * fields of one nested object are the field's children.
 */
public final class IndexNestedAttribute extends NestedAttribute {

    /**
     * @param sourcePath the full name of the nested object in the index, as {@code orders.items} is: an {@link EsField} is
     *                   named by its last part only, so the path is not read from the field
     */
    public IndexNestedAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        EsField field,
        String sourcePath,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field, sourcePath, nullability, id, synthetic);
    }

    /**
     * One field attribute for each field of a nested object, holding that field as the shards load it, built as the columns
     * of an index are: a small number is widened, and a field of an unsupported type is an unsupported attribute. An object is
     * walked into, a field indexed in more than one way gives its other forms too, as {@code note.keyword} below {@code note},
     * and a nested object below another is not told apart from the other fields.
     * <p>
     * Each is named by where it is in the index, {@code items.qty}, and not after this column: the name of a field attribute
     * is the field a shard loads, so a column the query renamed to {@code i} still gives {@code items.qty}. Naming the
     * columns of an expansion after the renamed column is for the command, with an alias, as for any renamed field.
     */
    @Override
    public SortedMap<String, List<Attribute>> children(Source source) {
        SortedMap<String, List<Attribute>> children = new TreeMap<>();
        collect(source, "", field().children(), children);
        return children;
    }

    /**
     * As {@code Analyzer.mappingAsAttributes} gives the columns of an index: by the mapping's keys, widened, with what is
     * unsupported saying so.
     */
    private void collect(Source source, String prefix, Map<String, EsField> fields, SortedMap<String, List<Attribute>> children) {
        for (Map.Entry<String, EsField> entry : fields.entrySet()) {
            EsField child = entry.getValue();
            if (child == null) {
                continue;
            }
            // The key and not the field's own name, which is the full path for some unsupported fields
            String path = prefix + entry.getKey();
            Map<String, EsField> below = child.children();
            child = child.withWidenedSmallNumeric();
            // An object is no column. Its fields are, and so are the other forms of a field indexed in more than one way
            if (DataType.isPrimitive(child.getDataType())) {
                String childName = sourcePath() + "." + path;
                String parentName = childName.substring(0, childName.lastIndexOf('.'));
                children.put(path, List.of(FieldAttribute.ofMappedField(source, parentName, childName, child, false)));
            }
            collect(source, path + ".", below, children);
        }
    }

    @Override
    public EsField field() {
        return (EsField) super.field();
    }

    @Override
    protected Attribute clone(
        Source source,
        String qualifier,
        String name,
        DataType dataType,
        Nullability nullability,
        NameId id,
        boolean synthetic
    ) {
        return new IndexNestedAttribute(source, qualifier, name, field(), sourcePath(), nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, IndexNestedAttribute::new, qualifier(), name(), field(), sourcePath(), nullable(), id(), synthetic());
    }
}
