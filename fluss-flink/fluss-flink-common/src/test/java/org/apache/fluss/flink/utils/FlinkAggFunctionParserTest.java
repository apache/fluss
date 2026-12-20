/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.flink.utils;

import org.apache.fluss.metadata.AggFunction;
import org.apache.fluss.metadata.AggFunctionType;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link FlinkAggFunctionParser}. */
class FlinkAggFunctionParserTest {

    @Test
    void testIgnoreRetractRoundTripAndDefaultFunction() {
        Configuration options = new Configuration();
        options.setString("fields.maximum.agg", "max");
        options.setString("fields.maximum.ignore-retract", "TRUE");
        AggFunction function =
                FlinkAggFunctionParser.parseAggFunction("maximum", DataTypes.INT(), options).get();
        assertThat(function.isIgnoreRetract()).isTrue();
        Map<String, String> roundTrip = new HashMap<>();
        FlinkAggFunctionParser.formatAggFunctionToOptions("maximum", function, roundTrip);
        options.setString("fields.maximum.ignore-retract", "true");
        assertThat(roundTrip).isEqualTo(options.toMap());

        Configuration onlyRule = new Configuration();
        onlyRule.setString("fields.value.ignore-retract", "true");
        AggFunction defaultFunction =
                FlinkAggFunctionParser.parseAggFunction("value", DataTypes.INT(), onlyRule).get();
        assertThat(defaultFunction.getType()).isEqualTo(AggFunctionType.LAST_VALUE_IGNORE_NULLS);
        assertThat(defaultFunction.isIgnoreRetract()).isTrue();
        onlyRule.setString("fields.value.ignore-retract", "invalid");
        assertThatThrownBy(
                        () ->
                                FlinkAggFunctionParser.parseAggFunction(
                                        "value", DataTypes.INT(), onlyRule))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fields.value.ignore-retract");

        Configuration nested = new Configuration();
        nested.setString("fields.value.agg", "sum");
        nested.setString("fields.value.sum.ignore-retract", "true");
        assertThatThrownBy(
                        () ->
                                FlinkAggFunctionParser.parseAggFunction(
                                        "value", DataTypes.INT(), nested))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fields.value.ignore-retract");
    }

    @Test
    void testExplicitFalseIgnoreRetractIsOmitted() {
        Configuration options = new Configuration();
        options.setString("fields.value.ignore-retract", "false");
        assertThat(FlinkAggFunctionParser.parseAggFunction("value", DataTypes.INT(), options))
                .isEmpty();

        options.setString("fields.value.agg", "sum");
        AggFunction function =
                FlinkAggFunctionParser.parseAggFunction("value", DataTypes.INT(), options).get();
        assertThat(function.isIgnoreRetract()).isFalse();
        Map<String, String> roundTrip = new HashMap<>();
        FlinkAggFunctionParser.formatAggFunctionToOptions("value", function, roundTrip);
        assertThat(roundTrip)
                .containsExactlyEntriesOf(Collections.singletonMap("fields.value.agg", "sum"));
    }

    @Test
    void testParseNoAggFunction() {
        Configuration options = new Configuration();
        assertThat(FlinkAggFunctionParser.parseAggFunction("total", DataTypes.INT(), options))
                .isEmpty();
    }

    @Test
    void testParseFunctionWithoutParameters() {
        Configuration options = new Configuration();
        options.setString("fields.total.agg", "sum");

        Optional<AggFunction> result =
                FlinkAggFunctionParser.parseAggFunction("total", DataTypes.INT(), options);

        assertThat(result).isPresent();
        assertThat(result.get().getType()).isEqualTo(AggFunctionType.SUM);
        assertThat(result.get().hasParameters()).isFalse();
    }

    @Test
    void testParseHllSketchFunction() {
        Configuration options = new Configuration();
        options.setString("fields.user_hll.agg", "hll_sketch");

        Optional<AggFunction> result =
                FlinkAggFunctionParser.parseAggFunction("user_hll", DataTypes.BYTES(), options);

        assertThat(result).isPresent();
        assertThat(result.get()).isEqualTo(AggFunctions.HLL_SKETCH());
    }

    @Test
    void testParseKllDoubleSketchFunction() {
        Configuration options = new Configuration();
        options.setString("fields.latency_kll.agg", "kll_double_sketch");

        Optional<AggFunction> result =
                FlinkAggFunctionParser.parseAggFunction("latency_kll", DataTypes.BYTES(), options);

        assertThat(result).isPresent();
        assertThat(result.get()).isEqualTo(AggFunctions.KLL_DOUBLE_SKETCH());
    }

    @Test
    void testParseFunctionWithParameters() {
        Configuration options = new Configuration();
        options.setString("fields.tags.agg", "listagg");
        options.setString("fields.tags.listagg.delimiter", ";");

        Optional<AggFunction> result =
                FlinkAggFunctionParser.parseAggFunction("tags", DataTypes.STRING(), options);

        assertThat(result).isPresent();
        assertThat(result.get().getType()).isEqualTo(AggFunctionType.LISTAGG);
        assertThat(result.get().getParameter("delimiter")).contains(";");

        Map<String, String> newOptions = new HashMap<>();
        FlinkAggFunctionParser.formatAggFunctionToOptions(
                "tags", AggFunctions.LISTAGG(";"), newOptions);
        assertThat(newOptions).isEqualTo(options.toMap());
    }

    @Test
    void testParseFunctionWithUpperCaseName() {
        Configuration options = new Configuration();
        options.setString("fields.tags.agg", "LISTAGG");
        options.setString("fields.tags.listagg.delimiter", ";");

        Optional<AggFunction> result =
                FlinkAggFunctionParser.parseAggFunction("tags", DataTypes.STRING(), options);

        assertThat(result).isPresent();
        assertThat(result.get().getType()).isEqualTo(AggFunctionType.LISTAGG);
        assertThat(result.get().getParameter("delimiter")).contains(";");
    }

    @Test
    void testParseColumnNameIsolation() {
        // Test that configurations for different columns don't interfere with each other
        Configuration options = new Configuration();
        options.setString("fields.col1.agg", "sum");
        options.setString("fields.col2.agg", "listagg");
        options.setString("fields.col2.listagg.delimiter", "|"); // This should not affect col1

        Optional<AggFunction> col1Func =
                FlinkAggFunctionParser.parseAggFunction("col1", DataTypes.INT(), options);
        Optional<AggFunction> col2Func =
                FlinkAggFunctionParser.parseAggFunction("col2", DataTypes.STRING(), options);
        Optional<AggFunction> col3Func =
                FlinkAggFunctionParser.parseAggFunction("col3", DataTypes.STRING(), options);

        // col1 should have SUM without parameters
        assertThat(col1Func).isPresent();
        assertThat(col1Func.get().getType()).isEqualTo(AggFunctionType.SUM);
        assertThat(col1Func.get().hasParameters()).isFalse();

        // col2 should have LISTAGG with delimiter parameter
        assertThat(col2Func).isPresent();
        assertThat(col2Func.get().getType()).isEqualTo(AggFunctionType.LISTAGG);
        assertThat(col2Func.get().getParameter("delimiter")).contains("|");

        // col3 should have no configuration
        assertThat(col3Func).isEmpty();
    }

    @Test
    void testParseInvalidFunctionName() {
        Configuration options = new Configuration();
        options.setString("fields.total.agg", "invalid_function");

        assertThatThrownBy(
                        () ->
                                FlinkAggFunctionParser.parseAggFunction(
                                        "total", DataTypes.STRING(), options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown aggregation function")
                .hasMessageContaining("invalid_function");
    }

    @Test
    void testParseHllSketchFunctionWithInvalidType() {
        Configuration options = new Configuration();
        options.setString("fields.user_hll.agg", "hll_sketch");

        assertThatThrownBy(
                        () ->
                                FlinkAggFunctionParser.parseAggFunction(
                                        "user_hll", DataTypes.STRING(), options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid aggregation function configuration")
                .hasMessageContaining("hll_sketch");
    }

    @Test
    void testParseKllDoubleSketchFunctionWithInvalidType() {
        Configuration options = new Configuration();
        options.setString("fields.latency_kll.agg", "kll_double_sketch");

        assertThatThrownBy(
                        () ->
                                FlinkAggFunctionParser.parseAggFunction(
                                        "latency_kll", DataTypes.DOUBLE(), options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid aggregation function configuration")
                .hasMessageContaining("kll_double_sketch");
    }

    @Test
    void testParseEmptyFunctionName() {
        Configuration options = new Configuration();
        options.setString("fields.total.agg", "");

        assertThatThrownBy(
                        () ->
                                FlinkAggFunctionParser.parseAggFunction(
                                        "total", DataTypes.STRING(), options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Empty aggregation function name");
    }

    @Test
    void testRoundTripConversion() {
        // Test that parse and format are inverse operations
        Map<String, String> options = new HashMap<>();

        // Format functions to options
        FlinkAggFunctionParser.formatAggFunctionToOptions("col1", AggFunctions.SUM(), options);
        FlinkAggFunctionParser.formatAggFunctionToOptions(
                "col2", AggFunctions.LISTAGG(";"), options);
        FlinkAggFunctionParser.formatAggFunctionToOptions(
                "events", AggFunctions.LAST_N(3, true), options);
        assertThat(options).containsEntry("fields.events.last_n.distinct", "true");

        // Parse them back
        Configuration config = Configuration.fromMap(options);
        Optional<AggFunction> col1Func =
                FlinkAggFunctionParser.parseAggFunction("col1", DataTypes.INT(), config);
        Optional<AggFunction> col2Func =
                FlinkAggFunctionParser.parseAggFunction("col2", DataTypes.STRING(), config);

        // Verify they match the original functions
        assertThat(col1Func).isPresent();
        assertThat(col1Func.get()).isEqualTo(AggFunctions.SUM());

        assertThat(col2Func).isPresent();
        assertThat(col2Func.get()).isEqualTo(AggFunctions.LISTAGG(";"));
        assertThat(
                        FlinkAggFunctionParser.parseAggFunction(
                                "events", DataTypes.ARRAY(DataTypes.STRING()), config))
                .contains(AggFunctions.LAST_N(3, true));
    }

    @ParameterizedTest
    @ValueSource(strings = {"collect", "last_n"})
    void testRejectInvalidDistinctParameter(String function) {
        Configuration options = new Configuration();
        options.setString("fields.tags.agg", function);
        options.setString("fields.tags." + function + ".distinct", "yes");
        if (function.equals("last_n")) {
            options.setString("fields.tags.last_n.size", "3");
        }
        assertThatThrownBy(
                        () ->
                                FlinkAggFunctionParser.parseAggFunction(
                                        "tags", DataTypes.ARRAY(DataTypes.INT()), options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("distinct")
                .hasMessageContaining("must be 'true' or 'false'");
    }

    @Test
    void testParseFunctionNormalizesWhitespaceHyphensAndLocale() {
        Configuration whitespaceOptions = new Configuration();
        whitespaceOptions.setString("fields.tags.agg", " listagg ");
        whitespaceOptions.setString("fields.tags.listagg.delimiter", ";");
        assertThat(
                        FlinkAggFunctionParser.parseAggFunction(
                                "tags", DataTypes.STRING(), whitespaceOptions))
                .contains(AggFunctions.LISTAGG(";"));

        Configuration hyphenOptions = new Configuration();
        hyphenOptions.setString("fields.events.agg", "last-n");
        hyphenOptions.setString("fields.events.last-n.size", "3");
        assertThat(
                        FlinkAggFunctionParser.parseAggFunction(
                                "events", DataTypes.ARRAY(DataTypes.STRING()), hyphenOptions))
                .contains(AggFunctions.LAST_N(3));

        // Parameter keys using hyphenated or uppercase function segments match canonical agg names.
        Configuration canonicalAggWithHyphenParam = new Configuration();
        canonicalAggWithHyphenParam.setString("fields.events.agg", "last_n");
        canonicalAggWithHyphenParam.setString("fields.events.last-n.size", "4");
        assertThat(
                        FlinkAggFunctionParser.parseAggFunction(
                                "events",
                                DataTypes.ARRAY(DataTypes.STRING()),
                                canonicalAggWithHyphenParam))
                .contains(AggFunctions.LAST_N(4));

        Configuration uppercaseParamKey = new Configuration();
        uppercaseParamKey.setString("fields.events.agg", "last_n");
        uppercaseParamKey.setString("fields.events.LAST_N.size", "5");
        assertThat(
                        FlinkAggFunctionParser.parseAggFunction(
                                "events", DataTypes.ARRAY(DataTypes.STRING()), uppercaseParamKey))
                .contains(AggFunctions.LAST_N(5));

        Configuration duplicateParamKeys = new Configuration();
        duplicateParamKeys.setString("fields.events.agg", "last_n");
        duplicateParamKeys.setString("fields.events.last_n.size", "3");
        duplicateParamKeys.setString("fields.events.LAST_N.size", "5");
        assertThatThrownBy(
                        () ->
                                FlinkAggFunctionParser.parseAggFunction(
                                        "events",
                                        DataTypes.ARRAY(DataTypes.STRING()),
                                        duplicateParamKeys))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate parameter 'size'");

        assertThat(FlinkAggFunctionParser.isAggOption("fields.col. sum .param")).isFalse();
        assertThat(FlinkAggFunctionParser.isAggOption("fields.col.sum .param")).isFalse();
        assertThat(FlinkAggFunctionParser.isAggOption("fields.col. sum.param")).isFalse();

        Locale previousLocale = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("tr-TR"));
        try {
            Configuration localeOptions = new Configuration();
            localeOptions.setString("fields.tags.agg", "LISTAGG");
            localeOptions.setString("fields.tags.listagg.delimiter", "|");
            assertThat(
                            FlinkAggFunctionParser.parseAggFunction(
                                    "tags", DataTypes.STRING(), localeOptions))
                    .contains(AggFunctions.LISTAGG("|"));
        } finally {
            Locale.setDefault(previousLocale);
        }
    }
}
