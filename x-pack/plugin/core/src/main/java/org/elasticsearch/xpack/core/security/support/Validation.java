/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.security.support;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.core.security.authc.esnative.ClientReservedRealm;
import org.elasticsearch.xpack.core.security.authc.service.ServiceAccountSettings;
import org.elasticsearch.xpack.core.security.authz.store.ReservedRolesStore;

import java.text.BreakIterator;
import java.util.Collection;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

public final class Validation {

    static final int MIN_NAME_LENGTH = 1;
    static final int MAX_NAME_LENGTH = 1024;

    public static final Set<Character> VALID_NAME_CHARS = Set.of(
        ' ',
        '!',
        '"',
        '#',
        '$',
        '%',
        '&',
        '\'',
        '(',
        ')',
        '*',
        '+',
        ',',
        '-',
        '.',
        '/',
        '0',
        '1',
        '2',
        '3',
        '4',
        '5',
        '6',
        '7',
        '8',
        '9',
        ':',
        ';',
        '<',
        '=',
        '>',
        '?',
        '@',
        'A',
        'B',
        'C',
        'D',
        'E',
        'F',
        'G',
        'H',
        'I',
        'J',
        'K',
        'L',
        'M',
        'N',
        'O',
        'P',
        'Q',
        'R',
        'S',
        'T',
        'U',
        'V',
        'W',
        'X',
        'Y',
        'Z',
        '[',
        '\\',
        ']',
        '^',
        '_',
        '`',
        'a',
        'b',
        'c',
        'd',
        'e',
        'f',
        'g',
        'h',
        'i',
        'j',
        'k',
        'l',
        'm',
        'n',
        'o',
        'p',
        'q',
        'r',
        's',
        't',
        'u',
        'v',
        'w',
        'x',
        'y',
        'z',
        '{',
        '|',
        '}',
        '~'
    );

    private static final String INVALID_NAME_MESSAGE = "%1s names must be at least "
        + MIN_NAME_LENGTH
        + " and no more than %s characters. "
        + "They can contain alphanumeric characters (a-z, A-Z, 0-9), spaces, punctuation, and printable symbols in the "
        + "Basic Latin (ASCII) block. Leading or trailing whitespace is not allowed.";

    private static final Pattern VALID_SERVICE_ACCOUNT_TOKEN_NAME = Pattern.compile("^[a-zA-Z0-9-][a-zA-Z0-9_-]{0,255}$");

    public static final String INVALID_SERVICE_ACCOUNT_TOKEN_NAME_MESSAGE = "service account token name must have at least 1 character "
        + "and at most 256 characters that are alphanumeric (A-Z, a-z, 0-9) or hyphen (-) or underscore (_). "
        + "It must not begin with an underscore (_).";

    private static boolean isValidUserOrRoleName(String name, int maxLength) {
        assert maxLength >= MIN_NAME_LENGTH : "maxLength cannot be less than " + MIN_NAME_LENGTH;

        if (name.length() < MIN_NAME_LENGTH || name.length() > maxLength) {
            return false;
        }

        for (char character : name.toCharArray()) {
            if (VALID_NAME_CHARS.contains(character) == false) {
                return false;
            }
        }

        // We only check against the space character here (U+0020) since it's the only whitespace character in the
        // set that we allow.
        //
        // Note for the future if we allow the full unicode range: the String and Character methods that deal with
        // whitespace don't work for the whole range. They match characters that are considered whitespace to the Java
        // language, which doesn't include characters like IDEOGRAPHIC SPACE (U+3000). The best approach here may be
        // to match against java.util.regex.Pattern's \p{Space} class (which is by default broader than \s) or make a
        // list from the codepoints listed in this page https://en.wikipedia.org/wiki/Whitespace_character
        if (name.startsWith(" ") || name.endsWith(" ")) {
            return false;
        }

        return true;
    }

    public static boolean isValidServiceAccountTokenName(String name) {
        return name != null && VALID_SERVICE_ACCOUNT_TOKEN_NAME.matcher(name).matches();
    }

    public static String formatInvalidServiceTokenNameErrorMessage(String name) {
        return "invalid service token name [" + name + "]. " + INVALID_SERVICE_ACCOUNT_TOKEN_NAME_MESSAGE;
    }

    public static final class Users {

        private static final int MIN_PASSWD_LENGTH = 6;

        /**
         * Validate the username
         * @param username the username to validate
         * @param allowReserved whether or not to allow reserved user names
         * @param settings the settings which may contain information about reserved users
         * @return {@code null} if valid
         */
        public static Error validateUsername(String username, boolean allowReserved, Settings settings) {
            return validateUsername(username, allowReserved, settings, MAX_NAME_LENGTH);
        }

        static Error validateUsername(String username, boolean allowReserved, Settings settings, int maxLength) {
            if (username == null) {
                return new Error("username is missing");
            }
            if (isValidUserOrRoleName(username, maxLength) == false) {
                return new Error(String.format(Locale.ROOT, INVALID_NAME_MESSAGE, "User", maxLength));
            }
            if (allowReserved == false && ClientReservedRealm.isReserved(username, settings)) {
                return new Error("Username [" + username + "] is reserved and may not be used.");
            }
            return null;
        }

        public static Error validatePassword(SecureString password) {
            return password.length() >= MIN_PASSWD_LENGTH
                ? null
                : new Error("passwords must be at least [" + MIN_PASSWD_LENGTH + "] characters long");
        }

    }

    public static final class Roles {

        public static final int MAX_DESCRIPTION_LENGTH = 1000;

        public static Error validateRoleName(String roleName, boolean allowReserved) {
            return validateRoleName(roleName, allowReserved, MAX_NAME_LENGTH);
        }

        public static Error validateRoleDescription(String description) {
            if (description != null && description.length() > MAX_DESCRIPTION_LENGTH) {
                return new Error(Strings.format("Role description must be less than %s characters.", MAX_DESCRIPTION_LENGTH));
            }
            return null;
        }

        static Error validateRoleName(String roleName, boolean allowReserved, int maxLength) {
            if (roleName == null) {
                return new Error("role name is missing");
            }
            if (isValidUserOrRoleName(roleName, maxLength) == false) {
                return new Error(String.format(Locale.ROOT, INVALID_NAME_MESSAGE, "Role", maxLength));
            }
            if (allowReserved == false && ReservedRolesStore.isReserved(roleName)) {
                return new Error("Role [" + roleName + "] is reserved and may not be used.");
            }
            return null;
        }
    }

    /**
     * Validation helpers for API key create and clone requests.
     */
    public static final class ApiKey {

        public static final int MAX_NAME_LENGTH = 256;

        private ApiKey() {}

        /**
         * Validates API key name. Returns an error if invalid, null if valid.
         */
        public static Error validateName(String name) {
            if (Strings.isNullOrEmpty(name)) {
                return new Error("api key name is required");
            }
            if (name.length() > MAX_NAME_LENGTH) {
                return new Error("api key name may not be more than 256 characters long");
            }
            if (name.equals(name.trim()) == false) {
                return new Error("api key name may not begin or end with whitespace");
            }
            if (name.startsWith("_")) {
                return new Error("api key name may not begin with an underscore");
            }
            return null;
        }

        /**
         * Validates API key metadata. Returns an error if metadata contains reserved keys, null if valid or metadata is null.
         */
        public static Error validateMetadata(Map<String, Object> metadata) {
            if (metadata != null && MetadataUtils.containsReservedMetadata(metadata)) {
                return new Error("API key metadata keys may not start with [" + MetadataUtils.RESERVED_PREFIX + "]");
            }
            return null;
        }
    }

    /**
     * Validation helpers for the {@code {namespace}/{service-name}} ID of a user-managed service account.
     * <p>
     * Built-in accounts are declared in code, so the only rules they need are the structural ones enforced by
     * {@link org.elasticsearch.xpack.core.security.authc.service.ServiceAccount.ServiceAccountId}. A user-managed ID
     * is caller-supplied and ends up in a document ID, an authenticated principal and audit records, so it is held to
     * a narrower charset than a username is.
     */
    public static final class UserManagedServiceAccounts {

        public static final int MAX_COMPONENT_LENGTH = 128;
        public static final int MAX_ROLES = 1000;
        public static final int MAX_DESCRIPTION_LENGTH = 1000;
        public static final int MAX_FULL_NAME_LENGTH = 50;
        /** In extended grapheme clusters, the characters a person sees. */
        public static final int MAX_INITIALS_LENGTH = 2;
        /** In UTF-16 code units, like every other length limit here. */
        public static final int MAX_INITIALS_UTF16_LENGTH = 32;

        private static final Pattern VALID_COMPONENT = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9_-]*$");
        private static final Pattern VALID_COLOR = Pattern.compile("#(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{6})");

        private UserManagedServiceAccounts() {}

        public static Error validateNamespace(String namespace) {
            if (namespace != null && ServiceAccountSettings.BUILTIN_NAMESPACE.equalsIgnoreCase(namespace)) {
                return new Error(
                    "the [" + ServiceAccountSettings.BUILTIN_NAMESPACE + "] namespace is reserved for built-in service accounts"
                );
            }
            return validateComponent(namespace, "namespace");
        }

        public static Error validateServiceName(String serviceName) {
            return validateComponent(serviceName, "service name");
        }

        /**
         * Caps how many role names one request may list. Length is counted, not distinct names, so a
         * repeated role still costs a slot.
         */
        public static Error validateRoles(Collection<String> roles) {
            if (roles.size() > MAX_ROLES) {
                return new Error("a service account may not have more than " + MAX_ROLES + " roles, but [" + roles.size() + "] were given");
            }
            return null;
        }

        /**
         * Caps the length of the free-text description. The description carries no meaning to Elasticsearch, so this
         * is the only rule: it exists to bound the size of the stored document, not to shape the text.
         */
        public static Error validateDescription(@Nullable String description) {
            if (description != null && description.length() > MAX_DESCRIPTION_LENGTH) {
                return new Error(
                    "a service account description may not be more than "
                        + MAX_DESCRIPTION_LENGTH
                        + " characters long, but ["
                        + description.length()
                        + "] were given"
                );
            }
            return null;
        }

        /**
         * Checks the account's optional full name. Like the description it means nothing to Elasticsearch, so any
         * characters are allowed, and like the description it is counted in UTF-16 code units.
         */
        public static Error validateFullName(@Nullable String fullName) {
            if (fullName == null) {
                return null;
            }
            if (fullName.length() > MAX_FULL_NAME_LENGTH) {
                return new Error(
                    "a service account full name may not be more than "
                        + MAX_FULL_NAME_LENGTH
                        + " characters long, but ["
                        + fullName.length()
                        + "] were given"
                );
            }
            return null;
        }

        /**
         * Checks the account's optional initials. They are counted as the characters a person sees, extended
         * grapheme clusters, so that an emoji with a skin tone or a joined family counts as one however many code
         * points it is made of, and with or without a variation selector.
         * <p>
         * One grapheme cluster can hold any number of combining code points, so the value is also capped in UTF-16
         * code units. The cap leaves room for two of the longest emoji in common use, such as a subdivision flag,
         * which is fourteen code units.
         */
        public static Error validateInitials(@Nullable String initials) {
            if (initials == null) {
                return null;
            }
            final int characters = countGraphemeClusters(initials);
            if (characters > MAX_INITIALS_LENGTH) {
                return new Error(
                    "service account initials may not be more than "
                        + MAX_INITIALS_LENGTH
                        + " characters long, but ["
                        + characters
                        + "] were given"
                );
            }
            if (initials.length() > MAX_INITIALS_UTF16_LENGTH) {
                return new Error(
                    "service account initials may not be more than "
                        + MAX_INITIALS_UTF16_LENGTH
                        + " UTF-16 code units long, but ["
                        + initials.length()
                        + "] were given"
                );
            }
            return null;
        }

        /**
         * Checks the account's optional color: a hex RGB color of three or six digits after a {@code #}, in either case.
         * This is what Kibana's avatar component accepts, and that component fails to render on any other value, so a
         * color that a CSS parser would take, such as one with an alpha channel or a named color, is still refused.
         * The value is stored as given rather than normalized, so it reads back exactly as it was written.
         */
        public static Error validateColor(@Nullable String color) {
            if (color == null || VALID_COLOR.matcher(color).matches()) {
                return null;
            }
            return new Error(
                "a service account color must be a hex color of 3 or 6 digits after a [#], such as [#ABC] or [#AABBCC], but ["
                    + color
                    + "] was given"
            );
        }

        private static int countGraphemeClusters(String value) {
            final BreakIterator characters = BreakIterator.getCharacterInstance(Locale.ROOT);
            characters.setText(value);
            int count = 0;
            while (characters.next() != BreakIterator.DONE) {
                count++;
            }
            return count;
        }

        public static Error validatePrincipal(String principal) {
            if (principal == null) {
                return new Error("service account principal is missing");
            }
            final int split = principal.indexOf('/');
            if (split == -1) {
                return new Error("a service account ID must be in the form {namespace}/{service-name}, but was [" + principal + "]");
            }
            final Error namespaceError = validateNamespace(principal.substring(0, split));
            if (namespaceError != null) {
                return namespaceError;
            }
            return validateServiceName(principal.substring(split + 1));
        }

        private static Error validateComponent(String component, String label) {
            if (Strings.isNullOrEmpty(component)) {
                return new Error("service account " + label + " is missing");
            }
            if (component.length() > MAX_COMPONENT_LENGTH) {
                return new Error(
                    "service account "
                        + label
                        + " may not be more than "
                        + MAX_COMPONENT_LENGTH
                        + " characters long, but ["
                        + component
                        + "] is "
                        + component.length()
                );
            }
            if (VALID_COMPONENT.matcher(component).matches() == false) {
                return new Error(
                    "service account "
                        + label
                        + " ["
                        + component
                        + "] must begin with a letter or digit and may contain only letters, digits, hyphens (-) "
                        + "and underscores (_)"
                );
            }
            return null;
        }
    }

    public static class Error {

        private final String message;

        private Error(String message) {
            this.message = message;
        }

        @Override
        public String toString() {
            return message;
        }
    }
}
