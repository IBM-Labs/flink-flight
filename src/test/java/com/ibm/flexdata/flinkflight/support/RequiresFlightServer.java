//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.support;

import org.junit.jupiter.api.condition.EnabledIf;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * JUnit 5 annotation that skips a test (or entire test class) when the
 * configured Flight server is not reachable.
 *
 * <p>The server endpoint is resolved by {@link FlightTestConfig}; set
 * {@code -Dflight.test.host} / {@code -Dflight.test.port} (or the matching
 * environment variables) to override the defaults.
 *
 * <p>Usage — per-method:
 * <pre>{@code
 * @Test
 * @RequiresFlightServer
 * public void myIntegrationTest() throws Exception { ... }
 * }</pre>
 *
 * <p>Usage — per-class (skips all tests in the class):
 * <pre>{@code
 * @RequiresFlightServer
 * public class MyIntegrationTest { ... }
 * }</pre>
 */
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@EnabledIf("com.ibm.flexdata.flinkflight.support.FlightTestConfig#isAvailable")
public @interface RequiresFlightServer {}
