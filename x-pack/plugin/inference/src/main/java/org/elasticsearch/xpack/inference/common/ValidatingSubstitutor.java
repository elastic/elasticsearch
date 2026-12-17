/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.common;

import org.apache.commons.text.StringSubstitutor;
import org.elasticsearch.common.Strings;

import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Substitutes placeholder values in a string that match the keys in a provided map with the map's corresponding values.
 * <p>
 * Only the source string is treated as a template. The values are inserted as they are and are not searched for placeholders,
 * so a value is allowed to contain text that looks like a placeholder.
 */
public class ValidatingSubstitutor {
    /**
     * This regex pattern matches on the string {@code ${<any characters>}} excluding newlines.
     */
    private static final Pattern VARIABLE_PLACEHOLDER_PATTERN = Pattern.compile("\\$\\{.*?\\}");

    private final StringSubstitutor substitutor;
    /**
     * Removes the placeholders that have a definition from a source string, leaving only the ones that are undefined.
     * This allows validating the source without inspecting the values, which may legitimately contain text that looks like a
     * placeholder.
     */
    private final StringSubstitutor definedPlaceholderRemover;

    /**
     * @param params a map containing the placeholders as the keys, the values will be used to replace the placeholders
     * @param prefix a string indicating the start of a placeholder
     * @param suffix a string indicating the end of a placeholder
     */
    public ValidatingSubstitutor(Map<String, String> params, String prefix, String suffix) {
        substitutor = new StringSubstitutor(params, prefix, suffix).setDisableSubstitutionInValues(true);
        definedPlaceholderRemover = new StringSubstitutor(
            key -> params.containsKey(key) ? "" : null,
            prefix,
            suffix,
            StringSubstitutor.DEFAULT_ESCAPE
        ).setDisableSubstitutionInValues(true);
    }

    /**
     * Substitutes placeholder values in a string that match the keys in a provided map with the map's corresponding values.
     * If the source contains a placeholder that does not have a corresponding key in the map an {@link IllegalArgumentException}
     * is thrown. The values are not validated, they are allowed to contain text that looks like a placeholder and that text is
     * left as is.
     * @param source the string that will be searched for placeholders to be replaced
     * @param field a description of the source string
     * @return a string with the placeholders replaced by string values
     */
    public String replace(String source, String field) {
        ensureAllPlaceholdersAreDefined(source, field);
        return substitutor.replace(source);
    }

    private void ensureAllPlaceholdersAreDefined(String source, String field) {
        Matcher matcher = VARIABLE_PLACEHOLDER_PATTERN.matcher(definedPlaceholderRemover.replace(source));
        if (matcher.find()) {
            throw new IllegalArgumentException(
                Strings.format(
                    "Found placeholder [%s] in field [%s] after replacement call, "
                        + "please check that all templates have a corresponding field definition.",
                    matcher.group(),
                    field
                )
            );
        }
    }
}
