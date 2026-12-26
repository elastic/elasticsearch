/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.ingest.common;

import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.ingest.AbstractProcessor;
import org.elasticsearch.ingest.ConfigurationUtils;
import org.elasticsearch.ingest.IngestDocument;
import org.elasticsearch.ingest.Processor;
import org.elasticsearch.ingest.common.LeefParser.LeefEvent;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.script.TemplateScript;

import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;

/**
 * Parses an event in the Log Event Extended Format (LEEF) 1.0 or 2.0. The header and the predefined attributes are mapped to
 * ECS fields at the root of the document; the LEEF version, the declared delimiter and all other attributes are written to
 * {@code target_field}.
 */
public final class LeefProcessor extends AbstractProcessor {

    public static final String TYPE = "leef";

    // visible for testing
    final String field;
    final String targetField;
    final boolean ignoreMissing;
    final boolean ignoreEmptyValues;
    private final TemplateScript.Factory timezone;

    LeefProcessor(
        String tag,
        String description,
        String field,
        String targetField,
        boolean ignoreMissing,
        boolean ignoreEmptyValues,
        @Nullable TemplateScript.Factory timezone
    ) {
        super(tag, description);
        this.field = field;
        this.targetField = targetField;
        this.ignoreMissing = ignoreMissing;
        this.ignoreEmptyValues = ignoreEmptyValues;
        this.timezone = timezone;
    }

    @Override
    public IngestDocument execute(IngestDocument document) {
        String message = document.getFieldValue(field, String.class, ignoreMissing);
        if (message == null && ignoreMissing) {
            return document;
        } else if (message == null) {
            throw new IllegalArgumentException("field [" + field + "] is null, cannot process it.");
        }
        LeefEvent event = new LeefParser(getTimezone(document), ignoreEmptyValues).process(message);
        event.root.forEach(document::setFieldValue);
        event.leef.forEach((key, value) -> document.setFieldValue(targetField + "." + key, value));
        return document;
    }

    @Override
    public String getType() {
        return TYPE;
    }

    ZoneId getTimezone(IngestDocument document) {
        String value = timezone == null ? null : document.renderTemplate(timezone);
        if (value == null || value.isEmpty()) {
            return ZoneOffset.UTC;
        }
        return ZoneId.of(value);
    }

    public static final class Factory implements Processor.Factory {

        private final ScriptService scriptService;

        public Factory(ScriptService scriptService) {
            this.scriptService = scriptService;
        }

        @Override
        public LeefProcessor create(
            Map<String, Processor.Factory> registry,
            String tag,
            String description,
            Map<String, Object> config,
            ProjectId projectId
        ) {
            String field = ConfigurationUtils.readStringProperty(TYPE, tag, config, "field");
            String targetField = ConfigurationUtils.readStringProperty(TYPE, tag, config, "target_field", "leef");
            boolean ignoreMissing = ConfigurationUtils.readBooleanProperty(TYPE, tag, config, "ignore_missing", false);
            boolean ignoreEmptyValues = ConfigurationUtils.readBooleanProperty(TYPE, tag, config, "ignore_empty_values", true);
            String timezoneString = ConfigurationUtils.readOptionalStringProperty(TYPE, tag, config, "timezone");
            TemplateScript.Factory compiledTimezoneTemplate = null;
            if (timezoneString != null) {
                compiledTimezoneTemplate = ConfigurationUtils.compileTemplate(TYPE, tag, "timezone", timezoneString, scriptService);
            }
            return new LeefProcessor(tag, description, field, targetField, ignoreMissing, ignoreEmptyValues, compiledTimezoneTemplate);
        }
    }
}
