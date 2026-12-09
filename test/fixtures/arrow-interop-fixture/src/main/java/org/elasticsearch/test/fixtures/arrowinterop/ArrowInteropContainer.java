/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.fixtures.arrowinterop;

import org.elasticsearch.test.fixtures.testcontainers.DockerAvailability;
import org.elasticsearch.test.fixtures.testcontainers.DockerEnvironmentAwareTestContainer;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.ExecConfig;
import org.testcontainers.images.RemoteDockerImage;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.util.stream.Collectors.joining;

/**
 * A container with an official Apache Arrow client ({@code pyarrow} or {@code apache-arrow} for Node.js), that
 * fetches ES|QL Arrow responses from a running Elasticsearch node.
 * <p>
 * The client POSTs a JSON body to the given URL asking for an Arrow stream, decodes the response with its
 * Arrow library, and prints a JSON description of the schema and values on stdout (see {@code fetch_arrow.py}
 * and {@code fetch_arrow.mjs} for the exact shape). Tests parse that JSON and assert against the values they
 * expect, so that expectations live in Java only.
 * <p>
 * Both clients normalize their output (type names, timestamps as epoch millis, big integers as strings, etc.)
 * so that they print identical JSON for the same stream: a test needs a single table of expected values for
 * all languages. The conventions are documented in the scripts, which must be kept in sync.
 * <p>
 * The container is meant to be used as a JUnit {@code @ClassRule}: it is started once for a test class (which
 * builds its image and skips the class if Docker isn't available), idles, and each {@link #fetch} runs the client in
 * it with {@code docker exec}.
 * <p>
 * The images are always built locally from the Dockerfiles in {@code docker/<language>/}; they are not
 * published. Docker's layer cache makes subsequent builds cheap.
 * <p>
 * Since the node under test runs on the Docker host, use {@link #HOST_ADDRESS} to reach it. This requires its port to be
 * exposed with {@link #exposeHostPort} <em>before</em> the container starts. The port is relayed by Testcontainers, so the node
 * can keep listening on the loopback interface only.
 */
public final class ArrowInteropContainer extends DockerEnvironmentAwareTestContainer {

    public enum Language {
        PYTHON("python"),
        NODE("node");

        private final String directory;

        Language(String directory) {
            this.directory = directory;
        }

        /** Dockerfile build context, relative to the classpath root. */
        private String resourceDir() {
            return "docker/" + directory + "/";
        }

        private String imageName() {
            return "elasticsearch-test/arrow-interop-" + directory + ":1";
        }

        private String[] contextFiles() {
            return switch (this) {
                case PYTHON -> new String[] { "Dockerfile", "requirements.txt", "fetch_arrow.py" };
                case NODE -> new String[] { "Dockerfile", "package.json", "package-lock.json", "fetch_arrow.mjs" };
            };
        }

        /** The command that runs the client. */
        private String[] clientCommand() {
            return switch (this) {
                case PYTHON -> new String[] { "python", "/app/fetch_arrow.py" };
                case NODE -> new String[] { "node", "/app/fetch_arrow.mjs" };
            };
        }
    }

    /**
     * Host name under which a container reaches the ports of the Docker host (where the Elasticsearch node under test runs)
     * that were exposed with {@link #exposeHostPort}.
     */
    public static final String HOST_ADDRESS = "host.testcontainers.internal";

    /**
     * The image that Testcontainers uses to relay host ports to containers (see {@link #exposeHostPort}). It is part of the
     * Testcontainers implementation, and must be updated when upgrading it to a version that uses another one.
     */
    private static final String PORT_RELAY_IMAGE = "testcontainers/sshd:1.3.0";

    /** How long {@link #exposeHostPort} waits for the relay to accept SSH connections, checked between attempts. */
    private static final Duration RELAY_READY_TIMEOUT = Duration.ofSeconds(60);

    /** Pause between two attempts to connect to the relay. */
    private static final long RELAY_RETRY_DELAY_MILLIS = 500;

    /** The sockets that hold the ports exposed by {@link #awaitRelay}, so that nothing else listens on them. Never closed. */
    private static final List<ServerSocket> RESERVED_PROBE_PORTS = new CopyOnWriteArrayList<>();

    /** A client that doesn't terminate in this time is killed, and its {@link #fetch} fails. */
    private static final int CLIENT_TIMEOUT_SECONDS = 120;

    /** Exit code of the {@code timeout} command when it had to kill its command. */
    private static final int TIMEOUT_EXIT_CODE = 124;

    private final Language language;

    /**
     * For caching images in CI agent images only: {@code CacheCacheableTestFixtures} calls this by reflection, then
     * {@link #cache()}, which builds the images of all languages, so the language here is irrelevant.
     */
    protected ArrowInteropContainer() {
        this(Language.PYTHON);
    }

    public ArrowInteropContainer(Language language) {
        super(image(language));
        this.language = language;
        // Keep the container running, as clients are run in it
        withCommand("sleep", "infinity");
    }

    /**
     * Makes a port of the Docker host reachable from the containers that start after this call, as {@link #HOST_ADDRESS} and that
     * port. Testcontainers relays it through a helper container, so that the service doesn't have to listen on a non-loopback
     * interface and be reachable from the network.
     * <p>
     * Waits for the relay to be ready, for at most {@link #RELAY_READY_TIMEOUT}, see {@link #awaitRelay}.
     */
    public static void exposeHostPort(int port) {
        awaitRelay(port);
        Testcontainers.exposeHostPorts(port);
    }

    /**
     * Establishes the connection from Testcontainers to its relay, retrying until it works.
     * <p>
     * Testcontainers starts the relay (an {@code sshd} container) when the first port is exposed, and connects to it right away.
     * It considers the container started as soon as its SSH port accepts connections, but Docker accepts them before {@code sshd}
     * runs: connecting can then fail with {@code Premature connection close}, intermittently.
     * <p>
     * Retrying to expose the same port is not an option, as Testcontainers records a port as exposed <em>before</em> it connects,
     * and then silently does nothing for it: the port would never be relayed. So the connection is established with ports that nothing
     * uses, one per attempt. Testcontainers starts a new relay container for each failed attempt, and leaves the failed ones to be
     * removed when the JVM exits. Once the connection exists, exposing the actual port can't fail that way.
     * <p>
     * Exposing a port makes the same port of the host reachable from the containers that use the relay. So that this can't reach
     * a service that happens to listen on the port of an attempt, each attempt uses a free port of the loopback interface, which is
     * held by a socket that never accepts connections. The socket of the attempt that succeeds is kept until the JVM exits, as the
     * relay keeps forwarding that port until then; the ones of failed attempts are closed.
     * <p>
     * Only connection failures are retried: other failures (such as the relay container not starting) can't be fixed by waiting.
     *
     * @param port the port that will be exposed, which is never used for an attempt
     * @throws IllegalStateException if the relay is not ready in {@link #RELAY_READY_TIMEOUT}, with the last failure as its cause
     */
    private static void awaitRelay(int port) {
        long deadline = System.nanoTime() + RELAY_READY_TIMEOUT.toNanos();
        for (int attempt = 0;; attempt++) {
            ServerSocket reserved = null;
            try {
                reserved = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                int probePort = reserved.getLocalPort();
                if (probePort != port) {
                    // Testcontainers throws the IOException of the connection as is, without declaring it
                    Testcontainers.exposeHostPorts(Map.of(probePort, probePort));
                    RESERVED_PROBE_PORTS.add(reserved);
                    return;
                }
                reserved.close();
                continue;
            } catch (IOException e) {
                if (reserved != null) {
                    try {
                        reserved.close();
                    } catch (IOException closeFailure) {
                        e.addSuppressed(closeFailure);
                    }
                }
                if (System.nanoTime() - deadline > 0) {
                    throw new IllegalStateException(
                        "The port relay did not accept connections in " + RELAY_READY_TIMEOUT.toSeconds() + " seconds",
                        e
                    );
                }
                LOGGER.warn("The port relay is not ready (attempt {}), retrying: {}", attempt + 1, e.getMessage());
                try {
                    Thread.sleep(RELAY_RETRY_DELAY_MILLIS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting for the port relay", interrupted);
                }
            }
        }
    }

    public Language language() {
        return language;
    }

    private static ImageFromDockerfile image(Language language) {
        // Don't delete the image on exit so that Docker's layer cache avoids re-installing the Arrow library every time
        var image = new ImageFromDockerfile(language.imageName(), false);
        for (String file : language.contextFiles()) {
            image.withFileFromClasspath(file, language.resourceDir() + file);
        }
        return image;
    }

    /**
     * Builds the images of all languages, without running them, so that they are in the Docker image store of the CI
     * agent images (including their base images and the Arrow libraries installed by the Dockerfiles). The tests
     * rebuild the images, which then only reuses the cached layers instead of needing the network. The image that relays host ports to the containers is pulled too. A Dockerfile or
     * dependency change invalidates the affected layers until the agent images are rebuilt.
     */
    @Override
    public void cache() {
        try {
            DockerAvailability.assumeDockerIsAvailable();
            for (Language language : Language.values()) {
                LOGGER.info("Building image {}", language.imageName());
                image(language).get();
            }
            LOGGER.info("Pulling image {}", PORT_RELAY_IMAGE);
            new RemoteDockerImage(DockerImageName.parse(PORT_RELAY_IMAGE)).get();
        } catch (RuntimeException e) {
            LOGGER.warn("Error while caching container images.", e);
        }
    }

    /**
     * Runs the Arrow client in the (started) container: POSTs {@code jsonBody} to {@code url} and returns what the
     * client printed on stdout. The URL must be reachable from inside the container, e.g.
     * {@code "http://" + HOST_ADDRESS + ":" + port + "/_query?format=arrow"}.
     *
     * @throws AssertionError if the client failed, with its output as the message
     */
    public String fetch(String url, String jsonBody) {
        return fetch(url, jsonBody, Map.of(), 0);
    }

    /**
     * Same, with options.
     *
     * @param headers request headers that replace the ones of the client ({@code Content-Type}, and {@code Accept} that asks for an Arrow stream),
     *                or are added to them
     * @param abortAfterBatches if not 0, the number of batches after which the client closes the connection, instead of reading
     *                          the whole response. It then prints what it has read
     */
    public String fetch(String url, String jsonBody, Map<String, String> headers, int abortAfterBatches) {
        return fetch("POST", url, jsonBody, headers, abortAfterBatches);
    }

    /**
     * Same, with the HTTP method of the request. A {@code GET} has no body ({@code jsonBody} is ignored), and the client then
     * doesn't send a {@code Content-Type} either, unless {@code headers} has one.
     */
    public String fetch(String method, String url, String jsonBody, Map<String, String> headers, int abortAfterBatches) {
        Map<String, String> env = new HashMap<>();
        env.put("ARROW_URL", url);
        if (method.equals("POST")) {
            env.put("ARROW_BODY", jsonBody);
        } else {
            env.put("ARROW_METHOD", method);
        }
        if (headers.isEmpty() == false) {
            env.put("ARROW_HEADERS", headers.entrySet().stream().map(e -> e.getKey() + ": " + e.getValue()).collect(joining("\n")));
        }
        if (abortAfterBatches > 0) {
            env.put("ARROW_ABORT_AFTER", Integer.toString(abortAfterBatches));
        }
        ExecResult result;
        try {
            result = execInContainer(
                StandardCharsets.UTF_8,
                ExecConfig.builder()
                    // "timeout" kills a client that hangs, which would otherwise block the test until the suite times out
                    .command(withTimeout(language.clientCommand()))
                    .envVars(env)
                    .build()
            );
        } catch (IOException e) {
            throw new AssertionError("Failed to run the Arrow " + language + " client", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while running the Arrow " + language + " client", e);
        }

        if (result.getExitCode() != 0) {
            // The client reports errors on stderr
            throw new AssertionError(
                "Arrow "
                    + language
                    + " client failed"
                    + (result.getExitCode() == TIMEOUT_EXIT_CODE ? " (timeout after " + CLIENT_TIMEOUT_SECONDS + "s)" : "")
                    + ", exit code "
                    + result.getExitCode()
                    + ":\n"
                    + result.getStderr()
            );
        }
        return result.getStdout();
    }

    private static String[] withTimeout(String[] command) {
        String[] withTimeout = new String[command.length + 2];
        withTimeout[0] = "timeout";
        withTimeout[1] = String.valueOf(CLIENT_TIMEOUT_SECONDS);
        System.arraycopy(command, 0, withTimeout, 2, command.length);
        return withTimeout;
    }
}
