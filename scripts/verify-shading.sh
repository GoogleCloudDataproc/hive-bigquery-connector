#!/bin/sh

# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

JAR_FILE="$1"

if [ -z "${JAR_FILE}" ] || [ ! -f "${JAR_FILE}" ] || [ ! -s "${JAR_FILE}" ]; then
  echo "Error: JAR file '${JAR_FILE}' does not exist or is empty."
  exit 1
fi

JAR_ENTRIES=$(jar tvf "${JAR_FILE}")
if [ $? -ne 0 ]; then
  echo "jar failed on ${JAR_FILE}"
  exit 1
fi

printf '%s\n' "${JAR_ENTRIES}" | \
  grep -v META-INF | \
  grep -E "\.class$" | \
  grep -v com/google/cloud/hive/bigquery

if [ $? -eq 0 ]; then
  # grep found classes where there shouldn't be any. Print error message and exit
  echo ""
  echo "Found unshaded classes, please fix above findings"
  exit 1
else
  echo "No unshaded classes found"
fi

# Check that every relocated class referenced by the classes in the jar is in the jar. A
# dependency that the shade plugin leaves out (for example because it inherits the provided
# scope of Hive's or Hadoop's own dependency on it) is otherwise only noticed at runtime, as a
# NoClassDefFoundError in the classes that reference it.

RELOCATION_PREFIX="com.google.cloud.hive.bigquery.repackaged."

# Relocated classes that the shaded libraries reference but that are deliberately not packaged,
# as extended regular expressions matched against the class name without the relocation prefix.
ALLOWED_MISSING_CLASSES='
# The App Engine transport and data store of the Google HTTP client, used only on App Engine.
^com\.google\.appengine\.
# The v1beta1 and v1beta2 BigQuery Storage APIs, excluded since the connector uses v1.
^com\.google\.cloud\.bigquery\.storage\.v1beta[12]\.
# grpc-netty-shaded, excluded in favor of grpc-netty. Referenced by grpc-alts.
^io\.grpc\.netty\.shaded\.
# Optional gRPC OpenTelemetry support referenced by google-cloud-storage when gRPC is excluded.
^io\.grpc\.opentelemetry\.
# The xDS support used by the google-c2p name resolver of grpc-googleapis, not packaged.
^io\.grpc\.xds\.
# Optional test certificate generator of netty-handler.
^io\.netty\.pkitesting\.
# Optional DNS resolver referenced by netty-resolver-dns-native-macos.
^io\.netty\.resolver\.dns\.
# Optional OpenTelemetry incubating API referenced by opentelemetry-sdk.
^io\.opentelemetry\.api\.incubator\.
# XZ and LZMA support, an optional dependency of commons-compress.
^org\.tukaani\.xz\.
'
ALLOWED_PATTERN=$(printf '%s\n' "${ALLOWED_MISSING_CLASSES}" | grep -v -e '^#' -e '^$' | paste -sd '|' -)

# jdeps lists class dependencies in two formats depending on JDK version:
#   JDK 8:   "<class>" on one line, followed by "   -> <dependency>   not found"
#   JDK 11+: "<class> -> <dependency>   not found" on a single line
DEPENDENCIES=$(jdeps -verbose:class "${JAR_FILE}")
if [ $? -ne 0 ]; then
  echo "jdeps failed on ${JAR_FILE}"
  exit 1
fi

MISSING_CLASSES=$(printf '%s\n' "${DEPENDENCIES}" | \
  awk -v prefix="${RELOCATION_PREFIX}" '
    # JDK 8 source class header line (indented, no "->")
    /^   [^ ]/ && $0 !~ /->/ {
      cur_src = $1
      next
    }
    # JDK 8 target line: "      -> <dst>   not found"
    NF >= 4 && $1 == "->" && $(NF-1) == "not" && $NF == "found" && index($2, prefix) == 1 {
      missing = substr($2, length(prefix) + 1)
      if (!(missing in referrers)) {
        referrers[missing] = substr(cur_src, index(cur_src, prefix) == 1 ? length(prefix) + 1 : 1)
      }
      next
    }
    # JDK 11+ single-line format: "<src> -> <dst>   not found"
    NF >= 4 && $2 == "->" && $(NF-1) == "not" && $NF == "found" && index($3, prefix) == 1 {
      missing = substr($3, length(prefix) + 1)
      if (!(missing in referrers)) {
        referrers[missing] = substr($1, index($1, prefix) == 1 ? length(prefix) + 1 : 1)
      }
    }
    END {
      for (missing in referrers) {
        print missing " (referenced by " referrers[missing] ")"
      }
    }' | \
  grep -v -E "${ALLOWED_PATTERN:-^$}" | \
  LC_ALL=C sort)

if [ -n "${MISSING_CLASSES}" ]; then
  printf '%s\n' "${MISSING_CLASSES}"
  echo ""
  echo "Found references to relocated classes (without the ${RELOCATION_PREFIX} prefix) that"
  echo "the jar doesn't contain, please fix above findings"
  exit 1
else
  echo "No missing relocated classes found"
  exit 0
fi
