/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.datasources.dataset.DatasetDefinitionValidator;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.session.EsqlLicenseChecker;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunction;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionInvocation;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionSignature;

import java.util.List;
import java.util.Map;

/**
 * {@code DATASET(<data source>, <definition>)}: a dataset read written where it is read, without registering the
 * dataset first.
 * <p>
 * It denotes exactly what {@code FROM <dataset>} denotes — an {@link UnresolvedExternalRelation}, resolved by the
 * ordinary analyzer. The two differ only in where the definition comes from: a registered read looks it up by name,
 * this one is given it ({@link InlineDataset}). Either way the coordinator binds the definition to its data source
 * here, and a data node runs the read it is sent, so nothing about this function reaches a data node.
 * <p>
 * The second argument is a dataset definition in the shape a registration body has. A definition whose only field is
 * its resource may be written as that resource alone. It goes through the validator a registration goes through
 * ({@link DatasetDefinitionValidator}), so whatever a registration refuses this refuses in the same words.
 * <p>
 * It checks no privilege of its own, and the facility checks none on its behalf. So a caller who may run the query
 * may describe a dataset against any data source registered in the project. That is why the function is registered
 * only while {@link #FEATURE_FLAG} is enabled: the permission model for a dataset described where it is read is still
 * being designed.
 */
public final class DatasetSourceFunction implements SourceFunction {

    public static final String NAME = "dataset";

    /**
     * Whether the function is registered: by default on a snapshot build, and on a release build only when
     * {@code es.esql_dataset_function_feature_flag_enabled} is set.
     */
    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("esql_dataset_function");

    /** The definition field the shorthand form supplies on its own. */
    private static final String RESOURCE_FIELD = "resource";

    private final DatasetDefinitionValidator definitionValidator;
    private final FederationLicense federationLicense;

    /**
     * Constructed only where federation is available, so with federation switched off the function is not registered and a
     * call is refused as a call to any unregistered function is.
     */
    public DatasetSourceFunction(DatasetDefinitionValidator definitionValidator, FederationLicense federationLicense) {
        this.definitionValidator = definitionValidator;
        this.federationLicense = federationLicense;
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public SourceFunctionSignature signature() {
        return SourceFunctionSignature.of(
            SourceFunctionSignature.string("data source"),
            SourceFunctionSignature.either("definition", SourceFunctionSignature.Kind.STRING, SourceFunctionSignature.Kind.NAMED_VALUES)
        );
    }

    /**
     * The data source is one registered name, not a way of asking for several: it is looked up exactly, so a pattern,
     * comma list, remote prefix or exclusion would resolve to nothing at all rather than to the several sources it
     * looks like it asks for. The definition itself is checked by the validator that holds a registration to it.
     */
    @Override
    public void validate(SourceFunctionInvocation call) {
        String dataSource = call.string(0);
        if (isExactLocalName(dataSource) == false) {
            throw new ParsingException(call.arguments().get(0).source(), "[{}] reads one data source, found [{}]", call.name(), dataSource);
        }
    }

    /** Nothing here needs I/O, so the listener completes on the caller's thread, which is the planning pool. */
    @Override
    public void toRelation(
        SourceFunctionInvocation call,
        List<NamedExpression> metadataFields,
        ProjectMetadata projectMetadata,
        ActionListener<LeafPlan> listener
    ) {
        InlineDataset inline = new InlineDataset(call.string(0), definitionOf(call));
        ActionListener.completeWith(listener, () -> bind(call, metadataFields, projectMetadata, inline));
    }

    private LeafPlan bind(
        SourceFunctionInvocation call,
        List<NamedExpression> metadataFields,
        ProjectMetadata projectMetadata,
        InlineDataset inline
    ) {
        // Before anything is looked up, as for FROM <dataset>, so the license error does not depend on what is registered.
        if (federationLicense.isAllowedWithoutTracking() == false) {
            throw EsqlLicenseChecker.invalidLicenseForFederationException(federationLicense.get());
        }
        DatasetDefinitionValidator.BoundDataset bound = definitionValidator.validateInline(projectMetadata, inline);
        // A closed data source reads nothing, whether the dataset over it was registered or written here. Refused at
        // planning as a registered one is, so the query never reaches a node.
        if (bound.dataSource().enabled() == false) {
            throw DatasetClosedException.ofDataSource(inline.dataSource());
        }
        federationLicense.isAllowed(); // records feature usage, now that the query reads through an open data source
        return new UnresolvedExternalRelation(
            call.source(),
            Literal.keyword(call.source(), bound.dataset().resource()),
            DatasetRewriter.datasetConfig(bound.dataSource(), bound.dataset(), null),
            metadataFields,
            null,
            bound.dataset().mapping()
        );
    }

    /**
     * A name that can only mean one registered data source: non-empty, not an exclusion, no comma, no colon (a remote
     * prefix or a selector), and nothing read as a pattern.
     */
    static boolean isExactLocalName(String name) {
        return name.isEmpty() == false
            && name.charAt(0) != '-'
            && name.charAt(0) != '/'
            && name.indexOf(',') < 0
            && name.indexOf(':') < 0
            && name.indexOf('*') < 0
            && name.indexOf('?') < 0;
    }

    /** The definition the call supplied, with a resource written on its own expanded into the definition it means. */
    private static Map<String, Object> definitionOf(SourceFunctionInvocation call) {
        String resource = call.string(1);
        return resource != null ? Map.of(RESOURCE_FIELD, resource) : call.namedValues(1);
    }
}
