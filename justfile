#
# Copyright IBM Corp. 2026
# SPDX-License-Identifier: Apache-2.0
#

# flink-flight justfile
# Run `just` or `just --list` to see available recipes.

# Default: show available recipes
default:
    @just --list

# ── Build ────────────────────────────────────────────────────────────────────

# Compile main and test sources
build:
    ./gradlew compileJava compileTestJava

# Build the JAR
jar:
    ./gradlew jar

# ── Test ─────────────────────────────────────────────────────────────────────

# Run all tests (skips server-dependent tests if no server is reachable)
test:
    ./gradlew test

# Run only tests that need no external server
test-unit:
    ./gradlew test --tests "com.ibm.flexdata.flinkflight.unit.*" \
                   --tests "com.ibm.flexdata.flinkflight.fv.InProcessFlightSqlSourceTest"

# Run all integration + system tests against localhost:4010 (DuckDB Flight SQL)
test-local:
    ./gradlew test \
        -Dflight.test.host=localhost \
        -Dflight.test.port=4010

# Run integration + system tests against a custom endpoint
# Usage: just test-remote myhost 8815
test-remote host port:
    ./gradlew test \
        -Dflight.test.host={{host}} \
        -Dflight.test.port={{port}}

# ── Quality ──────────────────────────────────────────────────────────────────

# Run Gradle check (compile + test)
check:
    ./gradlew check

# ── Utility ──────────────────────────────────────────────────────────────────

# Show resolved Flight test config for the default profile
config:
    @echo "flight.test.host = $(grep '^flight.test.host' src/test/resources/flight-test.properties | cut -d= -f2)"
    @echo "flight.test.port = $(grep '^flight.test.port' src/test/resources/flight-test.properties | cut -d= -f2)"

# Clean build outputs
clean:
    ./gradlew clean
