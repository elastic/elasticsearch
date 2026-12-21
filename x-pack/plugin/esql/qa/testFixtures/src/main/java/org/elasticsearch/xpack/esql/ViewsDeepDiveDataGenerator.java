/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * Generates the randomized log data behind {@code views_deep_dive.csv-spec} and the logical views blog series.
 * <p>
 * The data models a platform team's mixed logs for 2026-01-01 to 2026-11-30: application and auth events with a
 * {@code level} field, and web access logs with an ECS-style HTTP {@code http.response.status_code} field instead, so that views have a schema
 * to normalize. Each source gets 2 to 15 events per day, plus a few injected incidents that give charts and triage
 * queries something to find. A fixed seed keeps the output identical across runs, so test expectations stay exact.
 * <p>
 * Indices use mixed time granularity, like real retention setups, which keeps the index count low while still giving
 * wildcard patterns several indices to match: monthly {@code app-events-2026-MM}, quarterly {@code auth-events-2026-qN},
 * and yearly {@code nginx-access-2026}, {@code apache-access-2026} and {@code cdn-events-2026}.
 * <p>
 * This class has no dependencies beyond the JDK so it can run without a build:
 * <pre>
 * java x-pack/plugin/esql/qa/testFixtures/src/main/java/org/elasticsearch/xpack/esql/ViewsDeepDiveDataGenerator.java \
 *     x-pack/plugin/esql/qa/testFixtures/src/main/resources/data
 * </pre>
 * Changing the seed, vocabularies or incidents changes the expected results in {@code views_deep_dive.csv-spec}.
 */
public final class ViewsDeepDiveDataGenerator {

    private static final long SEED = 20261130L;
    private static final LocalDate FIRST_DAY = LocalDate.of(2026, 1, 1);
    private static final LocalDate LAST_DAY = LocalDate.of(2026, 11, 30);
    private static final int MIN_EVENTS_PER_DAY = 2;
    private static final int MAX_EVENTS_PER_DAY = 15;

    private static final String EVENT_HEADER = "@timestamp:date,level:keyword,msg:keyword,service:keyword";
    private static final String ACCESS_HEADER = "@timestamp:date,http.response.status_code:long,msg:keyword,service:keyword";
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", Locale.ROOT);

    /** One generated row, before formatting. {@code value} is either a level or an HTTP status. */
    private record Event(ZonedDateTime timestamp, String value, String msg, String service) {}

    /** Messages a service logs at each level. */
    private record EventService(String name, List<String> info, List<String> warn, List<String> error) {}

    /** Request lines a web service logs for each status class. */
    private record AccessService(
        String name,
        List<String> ok,
        List<String> redirect,
        List<String> notFound,
        int serverError,
        List<String> serverErrorPaths
    ) {}

    /** A source of events, the index naming rule for it, and the rows generated so far, keyed by index name. */
    private record Source(String header, Function<LocalDate, String> indexName, Map<String, List<Event>> rows) {
        void add(LocalDate day, Event event) {
            rows.computeIfAbsent(indexName.apply(day), k -> new ArrayList<>()).add(event);
        }
    }

    private static final EventService ORDERS = new EventService(
        "orders-api",
        List.of("Order created", "Order updated", "Order shipped", "Order delivered", "Order cancelled"),
        List.of("Stock low"),
        List.of("Order fulfillment failed")
    );
    private static final EventService BILLING = new EventService(
        "billing-api",
        List.of("Invoice sent", "Tax computed", "Statement generated"),
        List.of("Card expiring"),
        List.of("Payment processing failed", "Refund failed")
    );
    private static final EventService AUTH = new EventService(
        "auth-api",
        List.of("User login succeeded", "Logout", "OAuth token refresh"),
        List.of("Session token expired"),
        List.of("Login failed")
    );
    private static final EventService CDN = new EventService(
        "cdn-edge",
        List.of("Cache populated", "Cache invalidation", "Cache hit"),
        List.of("Origin slow"),
        List.of("Origin unreachable")
    );
    private static final AccessService NGINX = new AccessService(
        "web-frontend",
        List.of("GET /", "GET /api/orders", "GET /api/products", "POST /api/cart"),
        List.of("GET /home"),
        List.of("GET /missing", "GET /favicon.ico"),
        503,
        List.of("GET /api/products", "GET /api/orders")
    );
    private static final AccessService APACHE = new AccessService(
        "web-backend",
        List.of("GET /healthcheck", "GET /api/inventory", "POST /api/restock"),
        List.of("GET /v1/legacy"),
        List.of("GET /v1/unknown"),
        500,
        List.of("POST /api/restock")
    );

    private final Random random = new Random(SEED);

    private final Source appEvents = new Source(
        EVENT_HEADER,
        day -> String.format(Locale.ROOT, "app-events-2026-%02d", day.getMonthValue()),
        new TreeMap<>()
    );
    private final Source authEvents = new Source(
        EVENT_HEADER,
        day -> "auth-events-2026-q" + ((day.getMonthValue() - 1) / 3 + 1),
        new TreeMap<>()
    );
    private final Source nginxAccess = new Source(ACCESS_HEADER, day -> "nginx-access-2026", new TreeMap<>());
    private final Source apacheAccess = new Source(ACCESS_HEADER, day -> "apache-access-2026", new TreeMap<>());
    private final Source cdnEvents = new Source(EVENT_HEADER, day -> "cdn-events-2026", new TreeMap<>());

    public static void main(String[] args) throws IOException {
        if (args.length != 1) {
            throw new IllegalArgumentException("usage: ViewsDeepDiveDataGenerator <output-directory>");
        }
        ViewsDeepDiveDataGenerator generator = new ViewsDeepDiveDataGenerator();
        generator.generate();
        generator.write(Path.of(args[0]));
    }

    private void generate() {
        for (LocalDate day = FIRST_DAY; day.isAfter(LAST_DAY) == false; day = day.plusDays(1)) {
            for (int i = eventsToday(); i > 0; i--) {
                EventService service = switch (random.nextInt(10)) {
                    case 0, 1, 2, 3 -> ORDERS;
                    case 4, 5, 6 -> BILLING;
                    case 7, 8, 9 -> AUTH;
                    default -> throw new AssertionError("unreachable");
                };
                appEvents.add(day, event(day, service));
            }
            for (int i = eventsToday(); i > 0; i--) {
                authEvents.add(day, event(day, AUTH));
            }
            for (int i = eventsToday(); i > 0; i--) {
                nginxAccess.add(day, access(day, NGINX));
            }
            for (int i = eventsToday(); i > 0; i--) {
                apacheAccess.add(day, access(day, APACHE));
            }
            for (int i = eventsToday(); i > 0; i--) {
                cdnEvents.add(day, event(day, CDN));
            }
        }
        injectIncidents();
    }

    /**
     * Bursts of errors on top of the background noise. Each one is a story the blogs can point at: an orders outage,
     * a credential-stuffing attack on login, and a CDN origin failure that surfaces as 503s on the web frontend.
     */
    private void injectIncidents() {
        LocalDate ordersOutage = LocalDate.of(2026, 3, 17);
        for (int i = 0; i < 40; i++) {
            String msg = random.nextInt(4) == 0 ? "Payment processing failed" : "Order fulfillment failed";
            String service = msg.startsWith("Payment") ? BILLING.name() : ORDERS.name();
            appEvents.add(ordersOutage, new Event(within(ordersOutage, 9, 12), "ERROR", msg, service));
        }

        LocalDate credentialStuffing = LocalDate.of(2026, 7, 8);
        for (int i = 0; i < 60; i++) {
            String level = random.nextInt(3) == 0 ? "WARN" : "ERROR";
            String msg = level.equals("WARN") ? "Session token expired" : "Login failed";
            authEvents.add(credentialStuffing, new Event(within(credentialStuffing, 14, 16), level, msg, AUTH.name()));
        }

        LocalDate originFailure = LocalDate.of(2026, 10, 21);
        for (int i = 0; i < 30; i++) {
            cdnEvents.add(originFailure, new Event(within(originFailure, 18, 20), "ERROR", "Origin unreachable", CDN.name()));
        }
        for (int i = 0; i < 25; i++) {
            nginxAccess.add(originFailure, new Event(within(originFailure, 18, 20), "503", pick(NGINX.serverErrorPaths()), NGINX.name()));
        }
    }

    private int eventsToday() {
        return MIN_EVENTS_PER_DAY + random.nextInt(MAX_EVENTS_PER_DAY - MIN_EVENTS_PER_DAY + 1);
    }

    /** Roughly 75% INFO, 12% WARN and 13% ERROR. */
    private Event event(LocalDate day, EventService service) {
        int roll = random.nextInt(100);
        String level;
        String msg;
        if (roll < 75) {
            level = "INFO";
            msg = pick(service.info());
        } else if (roll < 87) {
            level = "WARN";
            msg = pick(service.warn());
        } else {
            level = "ERROR";
            msg = pick(service.error());
        }
        return new Event(within(day, 0, 24), level, msg, service.name());
    }

    /** Roughly 72% 200, 8% 301, 12% 404 and 8% 5xx. */
    private Event access(LocalDate day, AccessService service) {
        int roll = random.nextInt(100);
        int status;
        String msg;
        if (roll < 72) {
            status = 200;
            msg = pick(service.ok());
        } else if (roll < 80) {
            status = 301;
            msg = pick(service.redirect());
        } else if (roll < 92) {
            status = 404;
            msg = pick(service.notFound());
        } else {
            status = service.serverError();
            msg = pick(service.serverErrorPaths());
        }
        return new Event(within(day, 0, 24), Integer.toString(status), msg, service.name());
    }

    /** A random whole-second timestamp on {@code day} in the hours {@code [fromHour, toHour)}, UTC. */
    private ZonedDateTime within(LocalDate day, int fromHour, int toHour) {
        int second = fromHour * 3600 + random.nextInt((toHour - fromHour) * 3600);
        return ZonedDateTime.of(day, LocalTime.ofSecondOfDay(second), ZoneOffset.UTC);
    }

    private String pick(List<String> values) {
        return values.get(random.nextInt(values.size()));
    }

    private void write(Path directory) throws IOException {
        for (Source source : List.of(appEvents, authEvents, nginxAccess, apacheAccess, cdnEvents)) {
            for (Map.Entry<String, List<Event>> index : source.rows().entrySet()) {
                List<Event> events = new ArrayList<>(index.getValue());
                events.sort((a, b) -> a.timestamp().compareTo(b.timestamp()));
                List<String> lines = new ArrayList<>(events.size() + 1);
                lines.add(source.header());
                for (Event e : events) {
                    lines.add(String.join(",", TIMESTAMP.format(e.timestamp()), e.value(), e.msg(), e.service()));
                }
                Files.write(directory.resolve(index.getKey() + ".csv"), lines, StandardCharsets.UTF_8);
            }
        }
    }
}
