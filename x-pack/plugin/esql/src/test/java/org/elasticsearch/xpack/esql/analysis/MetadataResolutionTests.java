/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedMetadataAttributeExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.FileMetadataColumns;

import java.util.List;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class MetadataResolutionTests extends ESTestCase {

    private static final Source RELATION = new Source(1, 1, "FROM x METADATA _index, _ind*, _bogus");

    private static UnresolvedMetadataAttributeExpression written(String name, int column) {
        return new UnresolvedMetadataAttributeExpression(new Source(1, column, name), name);
    }

    private static List<String> names(List<NamedExpression> resolved) {
        return resolved.stream().map(MetadataAttribute::metadataName).toList();
    }

    /**
     * Exact index names are typed at their own token; a pattern and an unknown name are kept unresolved, in place.
     */
    public void testIndexNamesAreExact() {
        UnresolvedMetadataAttributeExpression exact = written(MetadataAttribute.INDEX, 17);
        UnresolvedMetadataAttributeExpression pattern = written("_ind*", 25);
        UnresolvedMetadataAttributeExpression bogus = written("_bogus", 32);
        List<NamedExpression> resolved = MetadataResolution.resolve(List.of(exact, pattern, bogus), MetadataResolution.INDEX_NAMES);

        assertThat(names(resolved), contains(MetadataAttribute.INDEX, "_ind*", "_bogus"));
        MetadataAttribute index = as(resolved.get(0), MetadataAttribute.class);
        assertThat(index.dataType(), equalTo(DataType.KEYWORD));
        assertThat(index.source(), equalTo(exact.source()));
        assertThat(resolved.get(1), sameInstance(pattern));
        assertThat(resolved.get(2), sameInstance(bogus));
    }

    /**
     * An item that is already resolved, such as an injected {@code _doc}, is kept as it is, not looked up.
     */
    public void testResolvedItemIsKept() {
        MetadataAttribute doc = new MetadataAttribute(Source.EMPTY, MetadataAttribute.DOC, DataType.DOC_DATA_TYPE, false);
        for (MetadataResolution.Vocabulary vocabulary : List.of(
            MetadataResolution.INDEX_NAMES,
            MetadataResolution.indexNamesAndTags(Set.of(MetadataAttribute.INDEX)),
            MetadataResolution.dataset(RELATION)
        )) {
            List<NamedExpression> resolved = MetadataResolution.resolve(List.of(doc), vocabulary);
            assertThat(resolved, contains(sameInstance(doc)));
        }
    }

    /**
     * Against names and tags a pattern expands in name order, a tag is a non-searchable keyword, and each answer replaces an earlier
     * item of its name at the end.
     */
    public void testIndexNamesAndTagsMatchPatterns() {
        String tag = "_project.region";
        UnresolvedMetadataAttributeExpression pattern = written("_*i*", 25);
        List<NamedExpression> resolved = MetadataResolution.resolve(
            List.of(written(MetadataAttribute.INDEX, 17), pattern),
            MetadataResolution.indexNamesAndTags(Set.of(MetadataAttribute.INDEX, "_id", tag, MetadataAttribute.SCORE))
        );

        assertThat(names(resolved), contains("_id", MetadataAttribute.INDEX, tag));
        MetadataAttribute tagAttribute = as(resolved.get(2), MetadataAttribute.class);
        assertThat(tagAttribute.dataType(), equalTo(DataType.KEYWORD));
        assertFalse(tagAttribute.searchable());
        assertThat(tagAttribute.source(), equalTo(pattern.source()));
    }

    /**
     * A dataset answers its names exactly, at the whole relation; a pattern matches nothing there.
     */
    public void testDatasetNamesAreExact() {
        UnresolvedMetadataAttributeExpression pattern = written("_ind*", 25);
        List<NamedExpression> resolved = MetadataResolution.resolve(
            List.of(written(MetadataAttribute.INDEX, 17), pattern, written(FileMetadataColumns.PATH, 32)),
            MetadataResolution.dataset(RELATION)
        );

        assertThat(names(resolved), contains(MetadataAttribute.INDEX, "_ind*", FileMetadataColumns.PATH));
        ExternalMetadataAttribute index = as(resolved.get(0), ExternalMetadataAttribute.class);
        assertThat(index.source(), equalTo(RELATION));
        assertThat(resolved.get(1), sameInstance(pattern));
        ExternalMetadataAttribute path = as(resolved.get(2), ExternalMetadataAttribute.class);
        assertThat(path.dataType(), equalTo(FileMetadataColumns.COLUMNS.get(FileMetadataColumns.PATH)));
    }
}
