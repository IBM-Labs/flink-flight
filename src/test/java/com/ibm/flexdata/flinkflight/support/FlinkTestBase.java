//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.support;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.util.ArrayList;
import java.util.List;

/**
 * Shared test infrastructure for Flink batch integration tests.
 */
public abstract class FlinkTestBase {

    protected static TableEnvironment buildBatchEnv() {
        Configuration conf = new Configuration();
        conf.set(SecurityOptions.DELEGATION_TOKENS_ENABLED, false);
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inBatchMode()
                .withConfiguration(conf)
                .build();
        return TableEnvironment.create(settings);
    }

    protected static List<Row> collectAll(TableResult result) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> it = result.collect()) {
            while (it.hasNext()) rows.add(it.next());
        }
        return rows;
    }
}
