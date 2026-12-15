/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.license.License;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.license.internal.XPackLicenseStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.dataset.DatasetDefinitionValidator;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunction;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionArgument;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionInvocation;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * What {@code DATASET(...)} accepts and refuses, and what it binds a call to. The validator's own refusals are covered
 * where the validator is ({@code DatasetDefinitionValidatorTests}) and a read end to end in {@code InlineDatasetReadIT}.
 */
public class DatasetSourceFunctionTests extends ESTestCase {

    private static final String DATA_SOURCE = "parent";
    private static final String RESOURCE = "s3://bucket/*.csv";

    private static final DatasetSourceFunction FUNCTION = function(License.OperationMode.ENTERPRISE);

    public void testTheShapeIsADataSourceAndADefinition() {
        assertThat(FUNCTION.signature().arguments().size(), equalTo(2));

        ParsingException tooFew = expectThrows(ParsingException.class, () -> FUNCTION.signature().check(call(string("s3"))));
        assertThat(tooFew.getMessage(), containsString("[dataset] takes [data source, definition], found [1]"));

        ParsingException tooMany = expectThrows(
            ParsingException.class,
            () -> FUNCTION.signature().check(call(string("s3"), string("s3://b/*.csv"), namedValues(Map.of())))
        );
        assertThat(tooMany.getMessage(), containsString("found [3]"));
    }

    /** The definition may be written either way, so both spellings pass the shape check. */
    public void testTheDefinitionIsAcceptedAsAResourceOrAsNamedValues() {
        FUNCTION.signature().check(call(string("s3"), string("s3://bucket/*.csv")));
        FUNCTION.signature().check(call(string("s3"), namedValues(Map.of("resource", "s3://bucket/*.csv"))));
    }

    /** The data source is never the {@code {...}}: the read has to know which source's credentials it uses. */
    public void testTheDataSourceMustBeAString() {
        ParsingException e = expectThrows(
            ParsingException.class,
            () -> FUNCTION.signature().check(call(namedValues(Map.of()), string("s3://bucket/*.csv")))
        );
        assertThat(e.getMessage(), containsString("[dataset] expects a string for [data source]"));
    }

    /**
     * The data source is looked up by its exact name, so a pattern, a list, an exclusion or a remote prefix names no
     * data source, since a registered name can hold none of those characters, and is answered as an unknown one.
     */
    public void testADataSourceIsLookedUpByItsExactName() {
        for (String notAName : List.of("", "*", "logs-*", "d?1", "a,b", "-a", "remote:a")) {
            Exception e = expectThrows(Exception.class, () -> bind(FUNCTION, project(true), call(string(notAName), string(RESOURCE))));
            assertThat(e.getMessage(), containsString("unknown data source [" + notAName + "]"));
        }
    }

    /** Registered only while the feature flag is enabled and federation is available, and never otherwise. */
    public void testTheFunctionIsRegisteredOnlyWithTheFlagAndFederation() {
        DatasetDefinitionValidator validator = new DatasetDefinitionValidator(Map.of());
        FederationLicense license = new FederationLicense(
            () -> new XPackLicenseState(System::currentTimeMillis, new XPackLicenseStatus(License.OperationMode.ENTERPRISE, true, null))
        );
        assertThat(
            DatasetSourceFunction.ifRegistered(true, true, validator, license).map(SourceFunction::name),
            equalTo(Optional.of("dataset"))
        );
        assertThat(DatasetSourceFunction.ifRegistered(false, true, validator, license), equalTo(Optional.empty()));
        assertThat(DatasetSourceFunction.ifRegistered(true, false, validator, license), equalTo(Optional.empty()));
        assertThat(DatasetSourceFunction.ifRegistered(false, false, validator, license), equalTo(Optional.empty()));
    }

    /**
     * A call is bound to the read {@code FROM <dataset>} would make over the named data source, with nothing to name
     * the dataset by: the context carries the source and its type, and no dataset name, not even a placeholder.
     */
    public void testACallIsBoundToTheNamedDataSourceWithNoDatasetName() {
        Map<String, Object> mapping = Map.of("properties", Map.of("a", Map.of("type", "keyword")));
        LeafPlan leaf = bind(
            FUNCTION,
            project(true),
            call(string(DATA_SOURCE), namedValues(Map.of("resource", RESOURCE, "mappings", mapping)))
        );

        UnresolvedExternalRelation relation = (UnresolvedExternalRelation) leaf;
        assertThat(relation.tablePath().fold(FoldContext.small()), equalTo(new BytesRef(RESOURCE)));
        assertThat(relation.datasetName(), nullValue());
        assertThat(relation.mapping(), notNullValue());
        assertThat(
            relation.config().get(ExternalSourceResolver.DATASET_CONTEXT_KEY),
            equalTo(Map.of("datasource", DATA_SOURCE, "type", "strict"))
        );
    }

    /** As for {@code FROM <dataset>}, and before the data source is looked up, so the answer does not depend on what is registered. */
    public void testWithoutAFederationLicenseTheCallIsRefusedBeforeTheDataSourceIsLookedUp() {
        DatasetSourceFunction basic = function(License.OperationMode.BASIC);
        Exception e = expectThrows(
            Exception.class,
            () -> bind(basic, project(true), call(string("nobody_registered_this"), string(RESOURCE)))
        );
        assertThat(e.getMessage(), containsString("A valid Enterprise license is required to use ES|QL data federation"));
    }

    /** A closed data source reads nothing, and the refusal names the data source, the only name the read has. */
    public void testAClosedDataSourceIsRefusedByItsOwnName() {
        DatasetClosedException e = expectThrows(
            DatasetClosedException.class,
            () -> bind(FUNCTION, project(false), call(string(DATA_SOURCE), string(RESOURCE)))
        );
        assertThat(e.getMessage(), containsString("data source [" + DATA_SOURCE + "] is closed"));
        assertThat(e.dataSource(), equalTo(DATA_SOURCE));
        assertThat(e.dataset(), nullValue());
    }

    /**
     * The data source's name stands in for the dataset name a registration request needs, and a registration's own name
     * rules refuse upper case. A source that is not registered is answered as one, not by those rules.
     */
    public void testAnUnregisteredDataSourceIsAnsweredAsOneWhateverItsName() {
        Exception e = expectThrows(Exception.class, () -> bind(FUNCTION, project(true), call(string("MyDs"), string(RESOURCE))));
        assertThat(e.getMessage(), containsString("unknown data source [MyDs]"));
    }

    private static LeafPlan bind(DatasetSourceFunction function, ProjectMetadata project, SourceFunctionInvocation call) {
        PlainActionFuture<LeafPlan> future = new PlainActionFuture<>();
        function.toRelation(call, List.of(), project, future);
        return future.actionGet();
    }

    private static DatasetSourceFunction function(License.OperationMode mode) {
        XPackLicenseState license = new XPackLicenseState(System::currentTimeMillis, new XPackLicenseStatus(mode, true, null));
        return new DatasetSourceFunction(
            new DatasetDefinitionValidator(Map.of("strict", new AcceptingValidator())),
            new FederationLicense(() -> license)
        );
    }

    private static ProjectMetadata project(boolean open) {
        DataSource parent = new DataSource(DATA_SOURCE, "strict", null, Map.of(), open);
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of(DATA_SOURCE, parent)))
            .build();
    }

    /** Accepts any dataset settings as given: what is under test is the binding, not a format's vocabulary. */
    private static class AcceptingValidator implements DataSourceValidator {
        @Override
        public String type() {
            return "strict";
        }

        @Override
        public Map<String, DataSourceSetting> validateDatasource(Map<String, Object> datasourceSettings) {
            return Map.of();
        }

        @Override
        public Map<String, Object> validateDataset(
            Map<String, DataSourceSetting> datasourceSettings,
            String resource,
            Map<String, Object> datasetSettings
        ) {
            return datasetSettings == null ? Map.of() : new HashMap<>(datasetSettings);
        }
    }

    private static SourceFunctionInvocation call(SourceFunctionArgument... arguments) {
        return new SourceFunctionInvocation(Source.EMPTY, DatasetSourceFunction.NAME, List.of(arguments));
    }

    private static SourceFunctionArgument string(String value) {
        return new SourceFunctionArgument.Value(Source.EMPTY, DataType.KEYWORD, value);
    }

    private static SourceFunctionArgument namedValues(Map<String, Object> values) {
        return new SourceFunctionArgument.NamedValues(Source.EMPTY, values);
    }
}
