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
import org.apache.kafka.connect.data.SchemaBuilder;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Verifies the edge-case/guard branches of {@link DecimalTypeWarnings}. The warning itself is only
 * logged (not returned), so these tests assert the guard paths do not throw; the end-to-end warning
 * behaviour is covered by the schema and record converter tests.
 */
public class DecimalTypeWarningsTest {

  private static final Logger logger = LoggerFactory.getLogger(DecimalTypeWarningsTest.class);

  @Test
  public void nullParametersDoesNotThrow() {
    // A schema carrying the Decimal logical name but no parameters (hence no scale) must be handled
    // gracefully rather than NPE'ing.
    Schema schema = SchemaBuilder.bytes().name(Decimal.LOGICAL_NAME).build();
    DecimalTypeWarnings.warnIfScaleExceeded(logger, schema, "field", LegacySQLTypeName.NUMERIC);
  }

  @Test
  public void nonDecimalSchemaIsIgnored() {
    Schema schema = SchemaBuilder.int64().build();
    DecimalTypeWarnings.warnIfScaleExceeded(logger, schema, "field", LegacySQLTypeName.NUMERIC);
  }

  @Test
  public void floatAndStringImposeNoScaleLimit() {
    Schema schema = Decimal.schema(30);
    DecimalTypeWarnings.warnIfScaleExceeded(logger, schema, "field", LegacySQLTypeName.FLOAT);
    DecimalTypeWarnings.warnIfScaleExceeded(logger, schema, "field", LegacySQLTypeName.STRING);
  }

  @Test
  public void overScaleNumericDoesNotThrow() {
    Schema schema = Decimal.schema(12);
    DecimalTypeWarnings.warnIfScaleExceeded(logger, schema, "field", LegacySQLTypeName.NUMERIC);
  }
}
