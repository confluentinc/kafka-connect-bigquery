/*
 * Copyright 2020 Confluent, Inc.
 *
 * This software contains code derived from the WePay BigQuery Kafka Connector, Copyright WePay, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.wepay.kafka.connect.bigquery.convert;

import com.google.cloud.bigquery.LegacySQLTypeName;

import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;

import org.slf4j.Logger;

/**
 * Helper for warning when a Kafka Connect {@link Decimal} field's scale exceeds the scale that the
 * configured BigQuery decimal type can represent. Emitted from the schema conversion path, which
 * runs when auto table creation / schema updates are enabled -- i.e. when the connector is about
 * to create or evolve the BigQuery column, the point at which the mapping is most actionable.
 * BigQuery itself rejects any over-scale value at write time, so this is an early, best-effort
 * diagnostic rather than a correctness guard.
 */
final class DecimalTypeWarnings {

  // Must match BigQuerySinkConfig.BIGQUERY_DECIMAL_TYPE_CONFIG. Duplicated as a literal here to
  // avoid a convert -> config package dependency (config already depends on convert).
  private static final String BIGQUERY_DECIMAL_TYPE_CONFIG = "bigQueryDecimalType";

  // Maximum decimal scale that each BigQuery type can represent. BigQuery REJECTS (does not round)
  // values whose scale exceeds the column's scale, on both the streaming insert and batch load
  // paths, so such records fail to be written. This check covers scale only, not overall
  // magnitude/precision, since Kafka Connect's Decimal schema reliably carries only the scale.
  private static final int NUMERIC_MAX_SCALE = 9;
  private static final int BIGNUMERIC_MAX_SCALE = 38;

  private DecimalTypeWarnings() {
  }

  /**
   * Warn (but do not fail) when a Decimal field's scale exceeds the scale supported by
   * {@code bqType}. Only NUMERIC and BIGNUMERIC impose a scale limit; FLOAT and STRING do not, so
   * no warning is emitted for them.
   *
   * @param logger    the logger to emit the warning on, so the warning is attributed to the caller.
   * @param schema    the Kafka Connect schema of the field.
   * @param fieldName the name of the field, used in the warning message.
   * @param bqType    the BigQuery type the field will be mapped to.
   */
  static void warnIfScaleExceeded(Logger logger,
                                  Schema schema,
                                  String fieldName,
                                  LegacySQLTypeName bqType) {
    if (!Decimal.LOGICAL_NAME.equals(schema.name())) {
      return;
    }

    int maxScale;
    if (bqType == LegacySQLTypeName.NUMERIC) {
      maxScale = NUMERIC_MAX_SCALE;
    } else if (bqType == LegacySQLTypeName.BIGNUMERIC) {
      maxScale = BIGNUMERIC_MAX_SCALE;
    } else {
      return;
    }

    String scaleParam = schema.parameters() == null
        ? null
        : schema.parameters().get(Decimal.SCALE_FIELD);
    if (scaleParam == null) {
      return;
    }

    try {
      int scale = Integer.parseInt(scaleParam);
      if (scale > maxScale) {
        String suggestion = bqType == LegacySQLTypeName.NUMERIC
            ? "BIGNUMERIC (scale up to 38) or STRING"
            : "STRING";
        logger.warn(
            "Decimal field '{}' has scale {}, which exceeds the maximum scale ({}) supported by "
            + "BigQuery {}. BigQuery rejects values whose scale exceeds the column's scale -- both "
            + "streaming inserts and batch load jobs fail with an 'Invalid value' error -- so these "
            + "records will not be written. Set '{}' to {} to preserve these values.",
            fieldName, scale, maxScale, bqType, BIGQUERY_DECIMAL_TYPE_CONFIG, suggestion);
      }
    } catch (NumberFormatException e) {
      // Scale parameter was not a valid integer; nothing we can meaningfully warn about.
      logger.debug("Unable to parse scale '{}' for Decimal field '{}'", scaleParam, fieldName);
    }
  }
}
