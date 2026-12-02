#!/usr/bin/env bash
# Runs a lake-loader main class in Spark local mode on this machine, without a Spark install, for
# smoke-testing the benchmark scripts at small scale. It uses the -Pspark4.1 jar and its Maven
# classpath, built on first use. Needs JDK 17 and the Hudi 1.3.0-SNAPSHOT bundle in ~/.m2.
#
# Use it through the benchmark scripts: LAUNCHER=benchmarks/variant-shredding/local-launcher.sh
# Usage: local-launcher.sh <main class> <args...>

set -euo pipefail

LAKE_LOADER_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CLASSPATH_FILE="${LOCAL_CLASSPATH_FILE:-$LAKE_LOADER_ROOT/target/spark4.1-classpath.txt}"
JAR="${LAKE_LOADER_JAR:-$LAKE_LOADER_ROOT/target/lake-loader-0.2.jar}"
JAVA_HOME="${JAVA_HOME_17:-$(/usr/libexec/java_home -v 17)}"
LOCAL_MASTER="${LOCAL_MASTER:-local[4]}"
LOCAL_DRIVER_MEMORY="${LOCAL_DRIVER_MEMORY:-6g}"

if [[ ! -s "$CLASSPATH_FILE" ]]; then
  echo "Building the -Pspark4.1 classpath into $CLASSPATH_FILE" >&2
  (cd "$LAKE_LOADER_ROOT" && JAVA_HOME="$JAVA_HOME" mvn -B -q -ntp dependency:build-classpath \
    -Pspark4.1 -Dmdep.outputFile="$CLASSPATH_FILE" >&2)
fi

# Spark settings from the benchmark scripts arrive as space-separated key=value pairs.
spark_conf_args=()
for conf in ${BENCHMARK_SPARK_CONF:-}; do
  spark_conf_args+=("-D$conf")
done

main_class=$1
shift
# Spark 4 on JDK 17 needs these opens; spark-submit adds them itself on a cluster.
exec "$JAVA_HOME/bin/java" "-Xmx$LOCAL_DRIVER_MEMORY" \
  --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED \
  --add-opens=java.base/sun.util.calendar=ALL-UNNAMED \
  -Djdk.reflect.useDirectMethodHandle=false -Dio.netty.tryReflectionSetAccessible=true \
  "-Dspark.master=$LOCAL_MASTER" -Dspark.driver.host=127.0.0.1 -Dspark.ui.enabled=false \
  ${spark_conf_args[@]+"${spark_conf_args[@]}"} \
  -cp "$JAR:$(cat "$CLASSPATH_FILE")" "$main_class" "$@"
