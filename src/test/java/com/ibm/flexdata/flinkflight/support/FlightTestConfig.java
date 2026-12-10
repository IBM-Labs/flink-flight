//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.support;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Properties;

/**
 * Resolves Flight endpoint configuration for tests.
 *
 * <p>Values are resolved in the following priority order:
 * <ol>
 *   <li>JVM system property (e.g. {@code -Dflight.test.host=myhost})</li>
 *   <li>Environment variable (e.g. {@code FLIGHT_TEST_HOST=myhost})</li>
 *   <li>{@code flight-test.properties} on the test classpath</li>
 * </ol>
 *
 * <p>A profile-specific override file can be activated with
 * {@code -Dflight.test.profile=<profile>}, which causes
 * {@code flight-test-<profile>.properties} to be loaded first (before the
 * base file) so it can selectively override individual keys.
 *
 * <p>Usage:
 * <pre>{@code
 * private static final String HOST     = FlightTestConfig.host();
 * private static final int    PORT     = FlightTestConfig.port();
 * private static final String GRPC_URL = FlightTestConfig.grpcUrl();
 * }</pre>
 *
 * <p>Typical CI override (no file change needed):
 * <pre>{@code
 * ./gradlew test -Dflight.test.host=ci-server -Dflight.test.port=8815
 * # or via environment:
 * FLIGHT_TEST_HOST=ci-server FLIGHT_TEST_PORT=8815 ./gradlew test
 * }</pre>
 */
public final class FlightTestConfig {

    private static final String PROP_HOST    = "flight.test.host";
    private static final String PROP_PORT    = "flight.test.port";
    private static final String PROP_PROFILE = "flight.test.profile";

    private static final String ENV_HOST = "FLIGHT_TEST_HOST";
    private static final String ENV_PORT = "FLIGHT_TEST_PORT";

    private static final String BASE_RESOURCE = "flight-test.properties";

    // Eagerly resolved at class-load time so tests see a stable value.
    private static final String RESOLVED_HOST;
    private static final int    RESOLVED_PORT;

    static {
        Properties props = loadProperties();
        RESOLVED_HOST = resolve(PROP_HOST, ENV_HOST, props, "localhost");
        RESOLVED_PORT = Integer.parseInt(resolve(PROP_PORT, ENV_PORT, props, "4010"));
    }

    private FlightTestConfig() {}

    /** Resolved Flight server hostname. */
    public static String host() {
        return RESOLVED_HOST;
    }

    /** Resolved Flight server port. */
    public static int port() {
        return RESOLVED_PORT;
    }

    /** Convenience: {@code grpc://<host>:<port>}. */
    public static String grpcUrl() {
        return "grpc://" + RESOLVED_HOST + ":" + RESOLVED_PORT;
    }

    /**
     * Returns {@code true} if the resolved Flight endpoint is reachable
     * (TCP connect within 500 ms).
     */
    public static boolean isAvailable() {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(RESOLVED_HOST, RESOLVED_PORT), 500);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    // -------------------------------------------------------------------------
    // Internals
    // -------------------------------------------------------------------------

    /**
     * Loads base properties then overlays a profile file if
     * {@code -Dflight.test.profile=<profile>} is set.
     */
    private static Properties loadProperties() {
        Properties base = new Properties();
        loadResource(BASE_RESOURCE, base);

        String profile = System.getProperty(PROP_PROFILE);
        if (profile != null && !profile.isBlank()) {
            Properties overlay = new Properties(base);
            loadResource("flight-test-" + profile + ".properties", overlay);
            return overlay;
        }
        return base;
    }

    private static void loadResource(String name, Properties target) {
        try (InputStream in = FlightTestConfig.class.getClassLoader().getResourceAsStream(name)) {
            if (in != null) {
                target.load(in);
            }
        } catch (IOException e) {
            // Non-fatal: fall through to system-property / env resolution.
        }
    }

    /**
     * Resolves a value from (in order): system property → environment variable
     * → properties file → hardcoded default.
     */
    private static String resolve(String sysProp, String envVar,
                                  Properties props, String fallback) {
        String v = System.getProperty(sysProp);
        if (v != null && !v.isBlank()) return v;

        v = System.getenv(envVar);
        if (v != null && !v.isBlank()) return v;

        v = props.getProperty(sysProp);
        if (v != null && !v.isBlank()) return v;

        return fallback;
    }
}
