#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if command -v cs >/dev/null 2>&1; then
  COURSER=cs
elif [[ -x /Users/ram/.metals/cs ]]; then
  COURSER=/Users/ram/.metals/cs
else
  echo "Coursier (cs) is required. Install it from https://get-coursier.io/." >&2
  exit 1
fi

mkdir -p tools target/classes results
COURSIER_REPOSITORIES=https://repo.maven.apache.org/maven2 \
  "$COURSER" fetch -p \
  org.apache.spark:spark-sql_2.12:3.5.7 \
  org.scala-lang:scala-compiler:2.12.18 > tools/classpath.txt
IFS= read -r SCALA_CP < tools/classpath.txt
java -Xmx2g -cp "$SCALA_CP" scala.tools.nsc.Main -usejavacp \
  -d target/classes src/main/scala/SalesAnalysis.scala
SPARK_LOCAL_IP=127.0.0.1 java -Xmx2g -cp "target/classes:$SCALA_CP" \
  SalesAnalysis . > results/complete_execution_log.txt 2>&1
cat results/complete_execution_log.txt
