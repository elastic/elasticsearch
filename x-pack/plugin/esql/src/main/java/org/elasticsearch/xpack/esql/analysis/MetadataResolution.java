/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.ExternalMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.FileMetadataColumns;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;

/**
 * Resolves the names of a {@code METADATA} clause against what one source answers for them. Every source goes through the one
 * {@link #resolve} loop; what an index, an index with project tags and a dataset answer differs only in the {@link Vocabulary}.
 */
final class MetadataResolution {

    private MetadataResolution() {}

    /**
     * What one source answers for a {@code METADATA} name or pattern: a function of the name's own source and its text.
     */
    @FunctionalInterface
    interface Vocabulary {
        /**
         * The attributes this source answers for {@code nameOrPattern}, written at {@code at}; empty when it answers nothing.
         */
        List<? extends Attribute> answer(Source at, String nameOrPattern);
    }

    /**
     * The names of {@link MetadataAttribute#ATTRIBUTES_MAP}, each answered by itself only, as its {@link MetadataAttribute}.
     */
    static final Vocabulary INDEX_NAMES = (at, name) -> MetadataAttribute.isSupported(name)
        ? List.of((MetadataAttribute) MetadataAttribute.create(at, name))
        : List.of();

    /**
     * {@code names}, the names of {@link MetadataAttribute#ATTRIBUTES_MAP} and the project's tags, matched against a pattern
     * and answered in name order. A name of the map is its {@link MetadataAttribute}; a tag is a non-searchable {@code keyword}.
     */
    static Vocabulary indexNamesAndTags(Set<String> names) {
        return (at, pattern) -> {
            Pattern matcher = Pattern.compile(StringUtils.wildcardToJavaPattern(pattern, '\\'));
            List<Attribute> answers = new ArrayList<>();
            for (String name : names.stream().filter(n -> matcher.matcher(n).matches()).sorted().toList()) {
                answers.add(
                    MetadataAttribute.isSupported(name)
                        ? (MetadataAttribute) MetadataAttribute.create(at, name)
                        : new MetadataAttribute(at, name, KEYWORD, false)
                );
            }
            return answers;
        };
    }

    /**
     * The names a dataset answers, exactly: every name in {@link ExternalMetadataColumns#STANDARD_NAMES} ({@code _index},
     * {@code _score}, {@code _ignored}, ...) and every name in {@link FileMetadataColumns#COLUMNS} ({@code _file.path},
     * {@code _file.name}, ...), as an {@link ExternalMetadataAttribute} of the registered type written at the whole
     * {@code relation}. {@code _id}, {@code _version} and {@code _source} are among the standard names and bind to a column
     * that is SQL NULL on every row, because a file holds no document identity, no document version and no stored source.
     */
    static Vocabulary dataset(Source relation) {
        return (at, name) -> {
            DataType type = ExternalMetadataColumns.STANDARD_NAMES.contains(name) ? MetadataAttribute.dataType(name) : null;
            if (type == null) {
                type = FileMetadataColumns.COLUMNS.get(name);
            }
            return type == null ? List.of() : List.of(new ExternalMetadataAttribute(relation, name, type));
        };
    }

    /**
     * {@code requested} resolved against {@code vocabulary}, in order. An item that is already resolved, such as the {@code _doc}
     * an info command injects, is kept as it is, without asking the vocabulary. Any other is looked up by its name, read without
     * resolving it, and a name the vocabulary answers nothing for is kept, unresolved, for the caller to report.
     * <p>
     * A resolved item and each attribute the vocabulary answers take the place of an earlier item of their name, an unresolved
     * one included, and move to the end. So an injected {@code _doc} after a {@code _doc} the user wrote would erase the user's
     * item and the error it carries; that is closed only by the info command not injecting {@code _doc} when the user wrote it.
     */
    static List<NamedExpression> resolve(List<? extends NamedExpression> requested, Vocabulary vocabulary) {
        if (requested.isEmpty()) {
            return List.of();
        }
        LinkedHashMap<String, NamedExpression> resolved = new LinkedHashMap<>();
        for (NamedExpression item : requested) {
            if (item.resolved()) {
                resolved.remove(item.name());
                resolved.put(item.name(), item);
                continue;
            }
            String name = MetadataAttribute.metadataName(item);
            List<? extends Attribute> answers = vocabulary.answer(item.source(), name);
            if (answers.isEmpty()) {
                resolved.put(name, item);
            }
            for (Attribute answer : answers) {
                resolved.remove(answer.name());
                resolved.put(answer.name(), answer);
            }
        }
        return List.copyOf(resolved.values());
    }
}
