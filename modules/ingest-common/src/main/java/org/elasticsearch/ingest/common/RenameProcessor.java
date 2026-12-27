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
import org.elasticsearch.ingest.AbstractProcessor;
import org.elasticsearch.ingest.ConfigurationUtils;
import org.elasticsearch.ingest.FieldPath;
import org.elasticsearch.ingest.IngestDocument;
import org.elasticsearch.ingest.IngestPipelineFieldAccessPattern;
import org.elasticsearch.ingest.Processor;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.script.TemplateScript;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Processor that allows to rename existing fields. Will throw exception if the field is not present.
 */
public final class RenameProcessor extends AbstractProcessor {

    public static final String TYPE = "rename";
    private final FieldPath field;
    private final FieldPath targetField;
    private final boolean ignoreMissing;
    private final boolean overrideEnabled;

    RenameProcessor(
        String tag,
        String description,
        TemplateScript.Factory field,
        TemplateScript.Factory targetField,
        boolean ignoreMissing,
        boolean overrideEnabled
    ) {
        super(tag, description);
        this.field = FieldPath.of(field);
        this.targetField = FieldPath.of(targetField);
        this.ignoreMissing = ignoreMissing;
        this.overrideEnabled = overrideEnabled;
    }

    FieldPath getField() {
        return field;
    }

    FieldPath getTargetField() {
        return targetField;
    }

    boolean isIgnoreMissing() {
        return ignoreMissing;
    }

    public boolean isOverrideEnabled() {
        return overrideEnabled;
    }

    @Override
    public IngestDocument execute(IngestDocument document) {
        // an empty field is treated as one that is missing (rather than as an invalid path), which is what the null is for
        FieldPath path = field.resolveUnlessEmpty(document);
        if (path == null || document.hasField(path, true) == false) {
            if (ignoreMissing) {
                return document;
            } else {
                throw new IllegalArgumentException("field [" + (path == null ? "" : path.toString()) + "] doesn't exist");
            }
        }

        // We fail here if the target field point to an array slot that is out of range.
        // If we didn't do this then we would fail if we set the value in the target_field
        // and then on failure processors would not see that value we tried to rename as we already
        // removed it.
        FieldPath target = targetField.resolve(document);
        if (document.hasField(target, true) && overrideEnabled == false) {
            throw new IllegalArgumentException("field [" + target + "] already exists");
        }

        Object value = document.getFieldValue(path, Object.class);
        // Classic array removal shifts subsequent elements, so restoring an array slot requires insertion rather than assignment.
        List<Object> sourceList = null;
        int sourceIndex = -1;
        if (document.getAccessPattern() == IngestPipelineFieldAccessPattern.CLASSIC) {
            String[] elements = path.toString().split("\\.");
            if (elements.length > 1) {
                String parentPath = String.join(".", Arrays.copyOf(elements, elements.length - 1));
                // A namespace root is always a map, even if the source has a field of the same name.
                Object parent = switch (parentPath) {
                    case IngestDocument.INGEST_KEY -> document.getIngestMetadata();
                    case IngestDocument.SOURCE_KEY -> document.getSource();
                    default -> document.getFieldValue(parentPath, Object.class, true);
                };
                if (parent instanceof List<?>) {
                    @SuppressWarnings("unchecked")
                    List<Object> list = (List<Object>) parent;
                    sourceList = list;
                    sourceIndex = Integer.parseInt(elements[elements.length - 1]);
                }
            }
        }
        document.removeField(path);
        try {
            document.setFieldValue(target, value);
        } catch (Exception e) {
            try {
                if (sourceList != null) {
                    sourceList.add(sourceIndex, value);
                } else {
                    document.setFieldValue(path, value);
                }
            } catch (Exception rollbackFailure) {
                e.addSuppressed(rollbackFailure);
            }
            throw e;
        }
        return document;
    }

    @Override
    public String getType() {
        return TYPE;
    }

    public static final class Factory implements Processor.Factory {

        private final ScriptService scriptService;

        public Factory(ScriptService scriptService) {
            this.scriptService = scriptService;
        }

        @Override
        public RenameProcessor create(
            Map<String, Processor.Factory> registry,
            String processorTag,
            String description,
            Map<String, Object> config,
            ProjectId projectId
        ) throws Exception {
            String field = ConfigurationUtils.readStringProperty(TYPE, processorTag, config, "field");
            TemplateScript.Factory fieldTemplate = ConfigurationUtils.compileTemplate(TYPE, processorTag, "field", field, scriptService);
            String targetField = ConfigurationUtils.readStringProperty(TYPE, processorTag, config, "target_field");
            TemplateScript.Factory targetFieldTemplate = ConfigurationUtils.compileTemplate(
                TYPE,
                processorTag,
                "target_field",
                targetField,
                scriptService
            );
            boolean ignoreMissing = ConfigurationUtils.readBooleanProperty(TYPE, processorTag, config, "ignore_missing", false);
            boolean overrideEnabled = ConfigurationUtils.readBooleanProperty(TYPE, processorTag, config, "override", false);
            return new RenameProcessor(processorTag, description, fieldTemplate, targetFieldTemplate, ignoreMissing, overrideEnabled);
        }
    }
}
