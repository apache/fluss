#!/usr/bin/env bash
################################################################################
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

STAGE_CORE="core"
STAGE_FLINK1="flink1"
STAGE_FLINK2="flink2"
STAGE_SPARK="spark3"
STAGE_SPARK_LAKE="spark3-lake"
STAGE_SPARK_SCALA213="spark3-scala213"
STAGE_SPARK4="spark4"
STAGE_SPARK4_LAKE="spark4-lake"
STAGE_LAKE="lake"
STAGE_LAKE_FLINK22="lake-flink2.2"
STAGE_LAKE_FLINK23="lake-flink2.3"

SPARK_LAKE_TEST_TAG="org.apache.fluss.spark.lake.SparkLakeTest"

MODULES_FLINK1="\
fluss-flink/fluss-flink-1.20,\
fluss-flink/fluss-flink-1.19,\
fluss-flink/fluss-flink-1.18\
"

MODULES_FLINK2="\
fluss-flink,\
fluss-flink/fluss-flink-common,\
fluss-flink/fluss-flink-2.2,\
fluss-flink/fluss-flink-2.3\
"

MODULES_DEFAULT_SPARK="\
fluss-spark,\
fluss-spark/fluss-spark-common,\
fluss-spark/fluss-spark-ut,\
fluss-spark/fluss-spark-tiering,\
fluss-spark/fluss-spark-3.5\
"

MODULES_SPARK3="$MODULES_DEFAULT_SPARK,fluss-spark/fluss-spark-3.4"

MODULES_SPARK4="\
fluss-spark,\
fluss-spark/fluss-spark-4.2\
"

MODULES_LAKE="\
fluss-lake,\
fluss-lake/fluss-lake-paimon,\
fluss-lake/fluss-lake-iceberg-common,\
fluss-lake/fluss-lake-iceberg,\
fluss-lake/fluss-lake-iceberg-1.12,\
fluss-lake/fluss-lake-lance,\
fluss-lake/fluss-lake-hudi
"

function get_test_modules_for_stage() {
    local stage=$1

    local modules_flink1=$MODULES_FLINK1
    local modules_flink2=$MODULES_FLINK2
    local modules_spark3=$MODULES_SPARK3
    local modules_spark4=$MODULES_SPARK4
    local modules_lake=$MODULES_LAKE
    local negated_flink1=\!${MODULES_FLINK1//,/,\!}
    local negated_flink2=\!${MODULES_FLINK2//,/,\!}
    local negated_spark=\!${MODULES_DEFAULT_SPARK//,/,\!}
    local negated_lake=\!${MODULES_LAKE//,/,\!}
    local modules_core="$negated_flink1,$negated_flink2,$negated_spark,$negated_lake"

    case ${stage} in
        (${STAGE_CORE})
            echo "-pl $modules_core"
        ;;
        (${STAGE_FLINK1})
            echo "-pl fluss-test-coverage,$modules_flink1"
        ;;
        (${STAGE_FLINK2})
            echo "-pl fluss-test-coverage,$modules_flink2"
        ;;
        (${STAGE_SPARK})
            echo "-Pspark3.4,spark3.5 -DtagsToExclude=$SPARK_LAKE_TEST_TAG -pl fluss-test-coverage,$modules_spark3"
        ;;
        (${STAGE_SPARK_LAKE})
            echo "-Pspark3.4,spark3.5 -DtagsToInclude=$SPARK_LAKE_TEST_TAG -pl fluss-test-coverage,$modules_spark3"
        ;;
        (${STAGE_SPARK_SCALA213})
            echo "-Pspark3.4,spark3.5,scala-2.13 -DtagsToExclude=$SPARK_LAKE_TEST_TAG -pl fluss-test-coverage,$modules_spark3"
        ;;
        (${STAGE_SPARK4})
            echo "-Pspark4 -DtagsToExclude=$SPARK_LAKE_TEST_TAG -pl fluss-test-coverage,$modules_spark4"
        ;;
        (${STAGE_SPARK4_LAKE})
            echo "-Pspark4 -DtagsToInclude=$SPARK_LAKE_TEST_TAG -pl fluss-test-coverage,$modules_spark4"
        ;;
        (${STAGE_LAKE})
            echo "-pl fluss-test-coverage,$modules_lake"
        ;;
        # Iceberg has Flink 2.x connectors from 1.12 on; the lake stage gates coverage.
        (${STAGE_LAKE_FLINK22})
            echo "-Pflink-2.2 -pl fluss-lake/fluss-lake-iceberg-1.12"
        ;;
        (${STAGE_LAKE_FLINK23})
            echo "-Pflink-2.3 -pl fluss-lake/fluss-lake-iceberg-1.12"
        ;;
    esac
}

get_test_modules_for_stage $1
