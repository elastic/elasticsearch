/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.dataset;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.datasources.InlineDataset;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;

import java.util.HashMap;
import java.util.Map;

import static org.elasticsearch.xpack.esql.datasources.DataSourceLimits.MAX_DESCRIPTION_LENGTH;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * A definition carried by a query, through {@link DatasetDefinitionValidator#validateInline}. Most of what it is held
 * to is what a registration is held to, which {@code DatasetServiceTests} covers through the registration; these run
 * the same checks with no transport layer in front of them, plus the ones only an inline definition reaches.
 */
public class DatasetDefinitionValidatorTests extends ESTestCase {

    private static final String DATA_SOURCE = "parent";
    private static final String RESOURCE = "s3://bucket/*.csv";

    /** A valid definition binds to its data source, with the settings the source's validator kept. */
    public void testAValidDefinitionIsBoundToItsDataSource() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("resource", RESOURCE, "settings", Map.of("accepted", "value")));
        DatasetDefinitionValidator.BoundDataset bound = validator().validateInline(project(), inline);
        assertThat(bound.dataSource().name(), equalTo(DATA_SOURCE));
        // The placeholder a registration request needs; DatasetRewriter.inlineRelation keeps it out of the read.
        assertThat(bound.dataset().name(), equalTo(DATA_SOURCE));
        assertThat(bound.dataset().resource(), equalTo(RESOURCE));
        assertThat(bound.dataset().settings(), equalTo(Map.of("accepted", "value")));
    }

    /**
     * Checked before anything else, so a registration's name rules never answer for a data source that does not exist,
     * and refused as a mistake in the query (400), as an unknown index is, rather than as a missing resource (404).
     */
    public void testAMissingDataSourceIsRefusedByName() {
        InlineDataset inline = new InlineDataset("nowhere", Map.of("resource", RESOURCE));
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(e.getMessage(), containsString("unknown data source [nowhere]"));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
    }

    /** A setting naming one of the source's secrets is refused as a shadow, before the source's validator sees it. */
    public void testASettingShadowingASecretIsRefused() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("resource", RESOURCE, "settings", Map.of("secret_key", "x")));
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(e.getMessage(), containsString("dataset setting [secret_key] shadows a secret data-source setting"));
    }

    /** The data source is given separately, so a definition naming one as well is ambiguous. */
    public void testDefinitionNamingItsOwnDataSourceIsRefused() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("resource", RESOURCE, "data_source", "somewhere_else"));
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(e.getMessage(), containsString("is given separately; remove [data_source] from the definition"));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    /** A resource written on its own means the definition whose only field is that resource. */
    public void testAResourceAloneIsTheDefinitionOfThatResource() {
        DatasetDefinitionValidator.BoundDataset bound = validator().validateInline(
            project(),
            InlineDataset.ofResource(DATA_SOURCE, RESOURCE)
        );
        assertThat(bound.dataset().resource(), equalTo(RESOURCE));
    }

    /** The values are the caller's text, so what a log line renders is the field names alone. */
    public void testAnInlineDatasetRendersItsFieldNamesOnly() {
        InlineDataset inline = new InlineDataset(
            DATA_SOURCE,
            Map.of("resource", "s3://private/key", "settings", Map.of("a", "secret-ish"))
        );
        String rendered = inline.toString();
        assertThat(rendered, containsString("resource"));
        assertThat(rendered, containsString("settings"));
        assertThat(rendered, not(containsString("s3://private/key")));
        assertThat(rendered, not(containsString("secret-ish")));
    }

    /** A field a registration body has no slot for is refused by the registration parser, which this reuses. */
    public void testDefinitionWithAnUnknownFieldIsRefused() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("resource", RESOURCE, "formt", "csv"));
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(e.getMessage(), containsString("[formt]"));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
        assertInQueryTerms(e);
    }

    /**
     * A field of the wrong type is named with why it failed, and without the positions in, or the parser of, the JSON
     * the definition was turned into, which the query's author never wrote.
     */
    public void testAFieldOfTheWrongTypeIsNamedWithItsReason() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("resource", RESOURCE, "settings", "not an object"));
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(e.getMessage(), equalTo("settings doesn't support values of type: VALUE_STRING"));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
        assertInQueryTerms(e);
    }

    /** A field whose contents failed to parse is named, followed by why its contents failed. */
    public void testANestedFailureKeepsItsReason() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("resource", RESOURCE, "mappings", Map.of("f", "not a mapping")));
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(e.getMessage(), equalTo("failed to parse field [mappings]: unknown mappings field [f]"));
        assertInQueryTerms(e);
    }

    /** A typo inside a column's mapping is refused without the name of the inner parser that caught it. */
    public void testATypoInAColumnMappingIsRefusedWithoutItsParsersName() {
        InlineDataset inline = new InlineDataset(
            DATA_SOURCE,
            Map.of("resource", RESOURCE, "mappings", Map.of("properties", Map.of("c", Map.of("tpye", "keyword"))))
        );
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(e.getMessage(), equalTo("failed to parse field [mappings]: unknown field [tpye]"));
        assertInQueryTerms(e);
    }

    /** A reason that is not an argument error is still shown after the field it was found under. */
    public void testAReasonOfAnotherKindIsKept() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("resource", RESOURCE, "mappings", Map.of("properties", "x")));
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(
            e.getMessage(),
            equalTo(
                "failed to parse field [mappings]: Failed to parse object: expecting token of type [START_OBJECT] but found [VALUE_STRING]"
            )
        );
        assertInQueryTerms(e);
    }

    private static void assertInQueryTerms(VerificationException e) {
        // A response renders every cause's own message, so a cause would put back what the message dropped.
        assertNull(e.getCause());
        assertThat(e.getMessage(), not(containsString(PutDatasetAction.Request.PARSER_NAME)));
        assertThat(e.getMessage(), not(containsString("dataset_field_mapping")));
        assertFalse(e.getMessage(), e.getMessage().matches("(?s).*\\[\\d+:\\d+\\].*"));
    }

    /** A definition with no resource cannot name anything to read; the registration body's own requirement. */
    public void testDefinitionWithNoResourceIsRefused() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("settings", Map.of("accepted", "value")));
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(e.getMessage(), containsString("[resource]"));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    /**
     * An <i>empty</i> resource: the parser is satisfied by the field being present and the shared validator never
     * looks at it, so only the request's own {@code validate()} catches this. A registration has that run for it by
     * the transport layer; an inline definition has nothing in front of it, so {@code validateInline} runs it. Delete
     * that call and this is the only test that reddens.
     */
    public void testDefinitionWithAnEmptyResourceIsRefused() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("resource", ""));
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(e.getMessage(), containsString("dataset resource is missing or empty"));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    /** The description limit is the request's too, and reaches an inline definition by the same one call. */
    public void testDefinitionWithTooLongADescriptionIsRefused() {
        InlineDataset inline = new InlineDataset(
            DATA_SOURCE,
            Map.of("resource", RESOURCE, "description", randomAlphaOfLength(MAX_DESCRIPTION_LENGTH + 1))
        );
        VerificationException e = expectThrows(VerificationException.class, () -> validator().validateInline(project(), inline));
        assertThat(e.getMessage(), containsString("dataset description is too large"));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    /**
     * A data source whose type nothing can validate. Reachable because the validators come from the plugins a node
     * loaded while the data source lives in cluster state: a node missing the plugin refuses the read rather than
     * binding a definition nothing checked.
     */
    public void testADataSourceWithNoValidatorIsRefused() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("resource", RESOURCE));
        DatasetDefinitionValidator noValidators = new DatasetDefinitionValidator(Map.of());

        IllegalStateException e = expectThrows(IllegalStateException.class, () -> noValidators.validateInline(project(), inline));
        assertThat(e.getMessage(), containsString("no validator registered for data source type [strict]"));
    }

    /**
     * The second shadow check, over the settings the validator <i>returned</i> rather than those the request sent.
     * A validator that invents a key naming one of the source's secrets would otherwise put it on the Dataset, where
     * it reads as a dataset-level override of a credential.
     */
    public void testAValidatorThatInventsAShadowingSettingIsRefused() {
        InlineDataset inline = new InlineDataset(DATA_SOURCE, Map.of("resource", RESOURCE));
        DatasetDefinitionValidator inventing = new DatasetDefinitionValidator(Map.of("strict", new SecretInventingValidator()));

        VerificationException e = expectThrows(VerificationException.class, () -> inventing.validateInline(project(), inline));
        assertThat(e.getMessage(), containsString("dataset setting [secret_key] shadows a secret data-source setting"));
    }

    /** Returns a key the request never sent, which only the post-validator check can catch. */
    private static class SecretInventingValidator implements DataSourceValidator {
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
            Map<String, Object> invented = new HashMap<>(datasetSettings);
            invented.put("secret_key", "mine-not-the-sources");
            return invented;
        }
    }

    private static DatasetDefinitionValidator validator() {
        return new DatasetDefinitionValidator(Map.of("strict", new UnknownKeyRejectingValidator()));
    }

    /**
     * The same unknown-key contract the real file validators have, so a setting outside the vocabulary is refused
     * rather than passed through. {@code DatasetServiceTests} uses the same shape for the same reason.
     */
    private static class UnknownKeyRejectingValidator implements DataSourceValidator {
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
            for (String key : datasetSettings.keySet()) {
                if (key.equals("accepted") == false) {
                    ValidationException e = new ValidationException();
                    e.addValidationError("unknown setting [" + key + "]");
                    throw e;
                }
            }
            return new HashMap<>(datasetSettings);
        }
    }

    private static ProjectMetadata project() {
        DataSource parent = new DataSource(
            DATA_SOURCE,
            "strict",
            null,
            Map.of("secret_key", new DataSourceSetting("s3cr3t", true), "accepted", new DataSourceSetting("parent-value", false))
        );
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of(DATA_SOURCE, parent)))
            .build();
    }
}
