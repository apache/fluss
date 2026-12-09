#!/usr/bin/env bash

#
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
#

##
## Variables with defaults (if not overwritten by environment)
##
MVN=${MVN:-mvn}

# fail immediately
set -o errexit
set -o nounset
# print command before executing
set -o xtrace

CURR_DIR=`pwd`
if [[ `basename $CURR_DIR` != "tools" ]] ; then
  echo "You have to call the script from the tools/ dir"
  exit 1
fi

###########################
COMMON_OPTIONS="-Prelease -DskipTests -DretryFailedDeploymentCount=10 "

cd ..

# Check the Spark 4 JDK before staging any artifacts.
SPARK4_JAVA_HOME=${JAVA17_HOME:-${JAVA_HOME:-}}
if [[ -z "$SPARK4_JAVA_HOME" || ! -x "$SPARK4_JAVA_HOME/bin/javac" ]] ||
    ! "$SPARK4_JAVA_HOME/bin/javac" -version 2>&1 | grep -Eq '^javac 17([.]|$)'; then
  echo "Set JAVA17_HOME to a JDK 17 installation for the Spark 4 release." >&2
  exit 1
fi

echo "Deploying to repository.apache.org"
$MVN clean deploy $COMMON_OPTIONS -Pspark3.4,spark3.5
JAVA_HOME="$SPARK4_JAVA_HOME" PATH="$SPARK4_JAVA_HOME/bin:$PATH" \
  $MVN clean deploy $COMMON_OPTIONS -Pspark4 -pl fluss-spark/fluss-spark-4.2
