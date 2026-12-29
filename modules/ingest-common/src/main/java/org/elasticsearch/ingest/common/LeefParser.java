/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.ingest.common;

import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.network.NetworkAddress;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Parses events in the IBM Log Event Extended Format (LEEF), versions 1.0 and 2.0.
 * <p>
 * A LEEF record looks like {@code LEEF:Version|Vendor|Product|Version|EventID|[DelimiterCharacter|]key=value<delim>key=value}.
 * The delimiter field only exists in LEEF 2.0. It holds a single character or its hex value prefixed with {@code x} or {@code 0x}.
 * LEEF 1.0 separates attributes with tabs. Text in front of the record, such as a syslog header, is ignored.
 */
final class LeefParser {

    static final String INVALID_LEEF_FORMAT = "Invalid LEEF format";
    static final String INCOMPLETE_LEEF_HEADER = "Incomplete LEEF header";

    private static final String TAB = "\t";

    private static final Map<String, String> PROTOCOL_NAMES = Map.of("1", "icmp", "6", "tcp", "17", "udp", "58", "ipv6-icmp");

    /** Numeric LEEF attributes and the ECS fields they map to. */
    private static final Map<String, String> LONG_MAPPINGS = Map.ofEntries(
        Map.entry("srcPort", "source.port"),
        Map.entry("dstPort", "destination.port"),
        Map.entry("srcPostNATPort", "source.nat.port"),
        Map.entry("dstPostNATPort", "destination.nat.port"),
        Map.entry("srcBytes", "source.bytes"),
        Map.entry("dstBytes", "destination.bytes"),
        Map.entry("srcPackets", "source.packets"),
        Map.entry("dstPackets", "destination.packets"),
        Map.entry("totalPackets", "network.packets"),
        Map.entry("sev", "event.severity")
    );

    private final ZoneId timezone;
    private final boolean ignoreEmptyValues;

    LeefParser(ZoneId timezone, boolean ignoreEmptyValues) {
        this.timezone = timezone;
        this.ignoreEmptyValues = ignoreEmptyValues;
    }

    LeefEvent process(String message) {
        List<String> headers = parseHeaders(message);
        String payload = headers.removeLast();
        LeefEvent event = new LeefEvent();

        String version = headers.get(0);
        event.leef.put("version", version);
        putIfNotEmpty(event.root, "observer.vendor", headers.get(1));
        putIfNotEmpty(event.root, "observer.product", headers.get(2));
        putIfNotEmpty(event.root, "observer.version", headers.get(3));
        putIfNotEmpty(event.root, "event.code", headers.get(4));

        String delimiter = TAB;
        if (headers.size() > 5) {
            String rawDelimiter = headers.get(5);
            if (rawDelimiter.isEmpty() == false) {
                event.leef.put("delimiter", rawDelimiter);
                delimiter = parseDelimiter(rawDelimiter);
            }
        }
        if (version.startsWith("2") == false && payload.contains(delimiter) == false && payload.indexOf(' ') >= 0) {
            // a LEEF 1.0 record without tabs: senders commonly separate the attributes with spaces instead
            delimiter = " ";
        }

        Map<String, String> attributes = parseAttributes(payload, delimiter, ignoreEmptyValues);
        mapAttributes(attributes, event.root);
        if (attributes.isEmpty() == false) {
            event.leef.put("attributes", new HashMap<>(attributes));
        }
        return event;
    }

    /**
     * Splits the LEEF header into its fields. The returned list holds the version (without the {@code LEEF:} prefix),
     * vendor, product, product version, event ID, for LEEF 2.x the raw delimiter, and as its last element the unparsed
     * attribute string.
     */
    // visible for testing
    static List<String> parseHeaders(String message) {
        int start = findLeefStart(message);
        if (start < 0) {
            throw new IllegalArgumentException(INVALID_LEEF_FORMAT);
        }
        List<String> fields = new ArrayList<>(7);
        StringBuilder buffer = new StringBuilder();
        int expected = 5;
        int i = start + "LEEF:".length();
        int fieldStart = i;
        int length = message.length();
        for (; i < length; i++) {
            char curr = message.charAt(i);
            char next = i < length - 1 ? message.charAt(i + 1) : '\0';
            if (curr == '\\' && (next == '|' || next == '\\')) {
                buffer.append(next);
                i++;
            } else if (curr == '|') {
                fields.add(buffer.toString());
                buffer = new StringBuilder();
                if (fields.size() == 1 && fields.getFirst().startsWith("2")) {
                    expected = 6;
                }
                if (fields.size() == expected) {
                    i++;
                    break;
                }
                fieldStart = i + 1;
            } else {
                buffer.append(curr);
            }
        }
        String payload = i < length ? message.substring(i) : "";
        if (fields.size() < expected && buffer.isEmpty() == false) {
            fields.add(buffer.toString());
        }
        if (fields.size() < 5 || fields.getFirst().isEmpty() || Character.isDigit(fields.getFirst().charAt(0)) == false) {
            throw new IllegalArgumentException(INCOMPLETE_LEEF_HEADER);
        }
        if (expected == 6 && fields.size() > 5 && fields.get(5).indexOf('=') > 0) {
            // a LEEF 2.0 record without the delimiter field: the attributes start at the sixth field. Take them from the raw
            // message, because the header loop has already unescaped them.
            fields.removeLast();
            payload = message.substring(fieldStart);
        }
        fields.add(payload);
        return fields;
    }

    private static int findLeefStart(String message) {
        if (message.startsWith("LEEF:")) {
            return 0;
        }
        int idx = message.indexOf(" LEEF:");
        return idx < 0 ? -1 : idx + 1;
    }

    /**
     * Decodes the LEEF 2.0 delimiter field: a single character, or its hex value with an {@code x} or {@code 0x} prefix.
     */
    // visible for testing
    static String parseDelimiter(String raw) {
        if (raw.length() == 1) {
            return raw;
        }
        if (raw.equals("\\t")) {
            return TAB;
        }
        String hex = null;
        if (raw.length() > 2 && (raw.startsWith("0x") || raw.startsWith("0X"))) {
            hex = raw.substring(2);
        } else if (raw.startsWith("x") || raw.startsWith("X")) {
            hex = raw.substring(1);
        }
        if (hex != null && hex.length() <= 4) {
            try {
                return String.valueOf((char) Integer.parseInt(hex, 16));
            } catch (NumberFormatException e) {
                // fall through to the error below
            }
        }
        throw new IllegalArgumentException("Invalid LEEF delimiter [" + raw + "]");
    }

    /**
     * Splits the attributes on the delimiter. A new attribute only starts where a token has the form {@code key=...} with a key
     * that contains no whitespace, so values can contain the delimiter. When a key repeats, the first value wins.
     */
    // visible for testing
    static Map<String, String> parseAttributes(String payload, String delimiter, boolean ignoreEmptyValues) {
        Map<String, String> attributes = new LinkedHashMap<>();
        String key = null;
        StringBuilder value = null;
        int from = 0;
        // repeated delimiters inside a value are kept; they are dropped if no further value text follows
        int pending = 0;
        while (from <= payload.length()) {
            int to = payload.indexOf(delimiter, from);
            if (to < 0) {
                to = payload.length();
            }
            String token = payload.substring(from, to);
            from = to + delimiter.length();
            if (token.isEmpty()) {
                pending++;
                continue;
            }
            int eq = token.indexOf('=');
            if (eq > 0 && containsWhitespace(token, eq) == false) {
                putAttribute(attributes, key, value, ignoreEmptyValues);
                key = token.substring(0, eq);
                value = new StringBuilder(token.substring(eq + 1));
            } else if (key != null) {
                value.append(delimiter.repeat(pending + 1)).append(token);
            }
            pending = 0;
        }
        putAttribute(attributes, key, value, ignoreEmptyValues);
        return attributes;
    }

    private static void putAttribute(Map<String, String> attributes, String key, StringBuilder value, boolean ignoreEmptyValues) {
        if (key == null || attributes.containsKey(key) || (ignoreEmptyValues && value.isEmpty())) {
            return;
        }
        attributes.put(key, value.toString());
    }

    private static boolean containsWhitespace(String s, int end) {
        for (int i = 0; i < end; i++) {
            if (Character.isWhitespace(s.charAt(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Moves the predefined LEEF attributes to ECS fields. A value that cannot be converted stays in the attributes.
     */
    private void mapAttributes(Map<String, String> attributes, Map<String, Object> root) {
        mapAddress(attributes, root, "src", "source");
        mapAddress(attributes, root, "dst", "destination");
        mapIp(attributes, root, "srcPostNAT", "source.nat.ip");
        mapIp(attributes, root, "dstPostNAT", "destination.nat.ip");
        for (Map.Entry<String, String> mapping : LONG_MAPPINGS.entrySet()) {
            String value = attributes.get(mapping.getKey());
            if (value != null) {
                try {
                    root.put(mapping.getValue(), Long.parseLong(value.trim()));
                    attributes.remove(mapping.getKey());
                } catch (NumberFormatException e) {
                    // keep the value in the attributes
                }
            }
        }
        mapMac(attributes, root, "srcMAC", "source.mac");
        mapMac(attributes, root, "dstMAC", "destination.mac");
        moveString(attributes, root, "usrName", "user.name");
        moveString(attributes, root, "url", "url.original");

        String proto = attributes.remove("proto");
        if (proto != null) {
            if (isDigits(proto)) {
                root.put("network.iana_number", proto);
                String name = PROTOCOL_NAMES.get(proto);
                if (name != null) {
                    root.put("network.transport", name);
                }
            } else {
                root.put("network.transport", proto.toLowerCase(Locale.ROOT));
            }
        }

        String devTime = attributes.get("devTime");
        if (devTime != null) {
            ZonedDateTime timestamp = parseDevTime(
                devTime.trim(),
                attributes.get("devTimeFormat"),
                attributes.get("calLanguage"),
                attributes.get("calCountryOrRegion")
            );
            if (timestamp != null) {
                root.put("@timestamp", timestamp);
                attributes.remove("devTime");
                attributes.remove("devTimeFormat");
            }
        }
    }

    private static void mapAddress(Map<String, String> attributes, Map<String, Object> root, String key, String prefix) {
        String value = attributes.remove(key);
        if (value != null) {
            root.put(prefix + ".address", value);
            String ip = toIp(value);
            if (ip != null) {
                root.put(prefix + ".ip", ip);
            }
        }
    }

    private static void mapIp(Map<String, String> attributes, Map<String, Object> root, String key, String target) {
        String value = attributes.get(key);
        if (value != null) {
            String ip = toIp(value);
            if (ip != null) {
                root.put(target, ip);
                attributes.remove(key);
            }
        }
    }

    private static void mapMac(Map<String, String> attributes, Map<String, Object> root, String key, String target) {
        String value = attributes.get(key);
        if (value != null) {
            String mac = toMac(value);
            if (mac != null) {
                root.put(target, mac);
                attributes.remove(key);
            }
        }
    }

    /**
     * Normalizes a MAC address in colon, hyphen or dotted notation, or as a bare hex string, to the ECS format: upper-case
     * octets separated by hyphens. Returns {@code null} if the value is not a 48- or 64-bit MAC address.
     */
    // visible for testing
    static String toMac(String value) {
        String hex = value.trim().replace(":", "").replace("-", "").replace(".", "").toUpperCase(Locale.ROOT);
        if (hex.length() != 12 && hex.length() != 16) {
            return null;
        }
        for (int i = 0; i < hex.length(); i++) {
            if (Character.digit(hex.charAt(i), 16) < 0) {
                return null;
            }
        }
        StringBuilder mac = new StringBuilder(hex.length() * 3 / 2);
        for (int i = 0; i < hex.length(); i += 2) {
            if (i > 0) {
                mac.append('-');
            }
            mac.append(hex, i, i + 2);
        }
        return mac.toString();
    }

    private static void moveString(Map<String, String> attributes, Map<String, Object> root, String key, String target) {
        String value = attributes.remove(key);
        if (value != null) {
            root.put(target, value);
        }
    }

    private static void putIfNotEmpty(Map<String, Object> map, String key, String value) {
        if (value != null && value.isEmpty() == false) {
            map.put(key, value);
        }
    }

    private static String toIp(String value) {
        if (InetAddresses.isInetAddress(value) == false) {
            return null;
        }
        return NetworkAddress.format(InetAddresses.forString(value));
    }

    private static boolean isDigits(String s) {
        if (s.isEmpty()) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            if (Character.isDigit(s.charAt(i)) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Parses {@code devTime}: an epoch of 10 (seconds) or 13 (milliseconds) digits, or a value in the Java date pattern given in
     * {@code devTimeFormat}. Returns {@code null} if the value cannot be parsed.
     */
    // visible for testing
    ZonedDateTime parseDevTime(String value, String format, String language, String country) {
        if (isDigits(value) && value.length() == 10) {
            return Instant.ofEpochSecond(Long.parseLong(value)).atZone(timezone);
        }
        if (isDigits(value) && value.length() == 13) {
            return Instant.ofEpochMilli(Long.parseLong(value)).atZone(timezone);
        }
        if (format == null) {
            return null;
        }
        try {
            Locale locale = Locale.ENGLISH;
            if (language != null) {
                locale = Locale.forLanguageTag(country == null ? language : language + "-" + country);
            }
            DateTimeFormatterBuilder builder = new DateTimeFormatterBuilder().parseCaseInsensitive().appendPattern(format);
            if (format.indexOf('y') < 0 && format.indexOf('u') < 0) {
                builder.parseDefaulting(ChronoField.YEAR_OF_ERA, LocalDate.now(timezone).getYear());
            }
            // the configured time zone applies only when the value itself has no zone or offset
            DateTimeFormatter formatter = builder.toFormatter(locale).withZone(timezone);
            return ZonedDateTime.from(formatter.parse(value)).withZoneSameInstant(timezone);
        } catch (RuntimeException e) {
            return null;
        }
    }

    static final class LeefEvent {
        final Map<String, Object> root = new HashMap<>();
        final Map<String, Object> leef = new HashMap<>();
    }
}
