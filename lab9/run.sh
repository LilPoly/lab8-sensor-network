#!/usr/bin/env bash
# Використання: bash run.sh [слово] [метадані]
set -e
WORD=${1:-дані}
META=${2:-iot}

mvn -q clean package

docker run --rm --user root -e LANG=C.UTF-8 -v "$PWD":/work -w /work apache/spark:3.5.1 bash -c '
rm -rf output
/opt/spark/bin/spark-submit --master "local[2]" --class com.example.App \
  --driver-java-options "-Dfile.encoding=UTF-8" target/lab9-1.0.jar "$1" "$2"
status=$?
chown -R "$3" output target 2>/dev/null
exit $status
' _ "$WORD" "$META" "$(id -u):$(id -g)"
