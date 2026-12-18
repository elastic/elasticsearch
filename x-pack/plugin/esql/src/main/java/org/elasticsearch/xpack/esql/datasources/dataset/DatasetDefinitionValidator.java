/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.dataset;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.datasources.DeclaredSchemaValidator;
import org.elasticsearch.xpack.esql.datasources.InlineDataset;
import org.elasticsearch.xpack.esql.datasources.PartitionSpec;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;

import java.util.Map;
import java.util.regex.Pattern;

/**
 * Decides what a dataset definition means, or refuses it: which data source it reads through, which settings survive
 * that source's own validator, and what the declared mapping does to them. Everything a definition must satisfy is
 * here, so the two callers — a registration and an inline read — cannot come to disagree. What <em>registering</em>
 * additionally requires (a free name, the ceiling) stays with the registration, and what <em>reading</em> requires (the
 * federation license, an open data source) stays with the reader.
 */
public final class DatasetDefinitionValidator {

    /** Never read: the request is validated in process and never sent. Supplied so its non-null invariant holds. */
    private static final TimeValue UNUSED_TIMEOUT = TimeValue.timeValueSeconds(30);

    private final Map<String, DataSourceValidator> validatorsByType;

    public DatasetDefinitionValidator(Map<String, DataSourceValidator> validatorsByType) {
        this.validatorsByType = Map.copyOf(validatorsByType);
    }

    /**
     * A validated definition together with the data source it was validated against, which its query config needs.
     * For a definition read inline, the dataset's name is a placeholder, the data source's: read it through
     * {@code DatasetRewriter.inlineRelation}, which names no dataset.
     */
    public record BoundDataset(DataSource dataSource, Dataset dataset) {}

    /**
     * The {@link Dataset} this definition denotes, validated against {@code project} as the caller has it.
     *
     * @throws ResourceNotFoundException if the definition names a data source this project does not have
     * @throws ValidationException if a setting shadows one of that source's secrets
     * @throws IllegalArgumentException if the source's own validator refuses a setting, or the mapping is not declarable
     * @throws IllegalStateException if no validator is registered for the data source's type
     */
    public Dataset validate(ProjectMetadata project, PutDatasetAction.Request request) {
        return bind(project, request).dataset();
    }

    /**
     * The same validation for a definition read inline, via the request a registration would have made. Its
     * {@code validate()} is run here because, unlike a REST registration, nothing in front of this will run it.
     *
     * @throws VerificationException if the definition is refused, for an unknown data source or anything it says
     * @throws IllegalStateException if no validator is registered for the data source's type, a fault of the node
     */
    public BoundDataset validateInline(ProjectMetadata project, InlineDataset inline) {
        // First, because the request below takes the data source's name as the dataset's, and a registration's name rules
        // would otherwise answer for a data source that does not exist. A query naming a missing data source made a
        // mistake in the query, so this is a 400 like an unknown index, not the 404 a missing resource is over REST.
        if (DataSourceMetadata.get(project).get(inline.dataSource()) == null) {
            throw new VerificationException("unknown data source [{}]", inline.dataSource());
        }
        // A definition refused here is a mistake in the query, so it is answered as one whichever check refused it, and
        // counted with the query's other verification failures. Registration goes through validate, which lets these
        // exceptions through as they are. A type with no validator is the node's fault, not the query's, so it is not caught.
        try {
            PutDatasetAction.Request request = inline.asRegistrationRequest(UNUSED_TIMEOUT);
            ActionRequestValidationException invalid = request.validate();
            if (invalid != null) {
                throw invalid;
            }
            return bind(project, request);
        } catch (IllegalArgumentException e) {
            // Without the cause: a response renders each cause's own message, which would put back what was dropped.
            throw new VerificationException(inQueryTerms(e));
        }
    }

    /** The {@code [name] } an object parser puts at the head of what it raises. */
    private static final Pattern PARSER_NAME = Pattern.compile("^\\[[a-z_]+\\] ");

    /**
     * A refusal as the query's author can read it. The registration parsers read JSON built from the query rather than
     * written by its author, so the location a parser puts at the head of a parse failure and the name of the parser
     * mean nothing to them and are dropped. A parse failure under a field is followed by the reason it carries, whatever
     * kind of failure that reason is, and as that reason words it.
     */
    static String inQueryTerms(IllegalArgumentException refused) {
        StringBuilder message = new StringBuilder();
        Throwable t = refused;
        while (t != null) {
            String part = t.getMessage();
            if (part != null && t instanceof XContentParseException parse) {
                if (parse.getLocation() != null) {
                    part = part.substring(("[" + parse.getLocation() + "] ").length());
                }
                part = PARSER_NAME.matcher(part).replaceFirst("");
            }
            if (part != null) {
                if (message.isEmpty() == false) {
                    message.append(": ");
                }
                message.append(part);
            }
            // Only a parse failure nests the reason under the field it was parsing; anything else is the reason itself.
            t = t instanceof XContentParseException ? t.getCause() : null;
        }
        return message.toString();
    }

    /** The data source a definition reads through, as {@code project} has it. */
    public static DataSource requireDataSource(ProjectMetadata project, String name) {
        DataSource parent = DataSourceMetadata.get(project).get(name);
        if (parent == null) {
            throw new ResourceNotFoundException("data source [{}] not found", name);
        }
        return parent;
    }

    private BoundDataset bind(ProjectMetadata project, PutDatasetAction.Request request) {
        final DataSource parent = requireDataSource(project, request.dataSource());
        final DataSourceValidator validator = validatorsByType.get(parent.type());
        if (validator == null) {
            throw new IllegalStateException("no validator registered for data source type [" + parent.type() + "]");
        }
        // Pre-validator shadow check: if a raw setting key matches a parent secret, report the
        // specific shadow-rejection message rather than the generic "unknown setting [key]" the
        // format validator would produce when it sees an unrecognised key.
        if (request.rawSettings() != null) {
            for (String key : request.rawSettings().keySet()) {
                DataSourceSetting parentSetting = parent.settings().get(key);
                if (parentSetting != null && parentSetting.secret()) {
                    throwShadowError(key);
                }
            }
        }
        final Map<String, Object> validatedSettings = validator.validateDataset(
            parent.settings().asMap(),
            request.resource(),
            request.rawSettings()
        );
        // Over what the validator returned: catches one that RETURNS a shadowing key the request never sent. Before the
        // mapping is looked at; aligning with the mapping changes no key.
        for (String key : validatedSettings.keySet()) {
            DataSourceSetting parentSetting = parent.settings().get(key);
            if (parentSetting != null && parentSetting.secret()) {
                throwShadowError(key);
            }
        }

        // Shape-only validation of the declared mapping (no file I/O): declarable types and rename name collisions.
        // A `path` column rename is honored by all formats (translation is centralized at the reader boundary).
        DeclaredSchemaValidator.validate(request.mapping());
        Map<String, Object> settings = PartitionSpec.alignWithMapping(validatedSettings, request.mapping());
        return new BoundDataset(
            parent,
            new Dataset(
                request.name(),
                new DataSourceReference(request.dataSource()),
                request.resource(),
                request.description(),
                settings,
                request.mapping()
            )
        );
    }

    private static void throwShadowError(String key) {
        ValidationException ex = new ValidationException();
        ex.addValidationError("dataset setting [" + key + "] shadows a secret data-source setting; remove from dataset settings");
        throw ex;
    }
}
