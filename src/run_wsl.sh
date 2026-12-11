#!/bin/sh
# Lance le Python Linux installé dans .runtime et réutilise les JAR Spark du projet.
set -eu
cd "$(dirname "$0")/.."
project=$PWD
runtime="$project/.runtime"
export UV_CACHE_DIR="$runtime/uv-cache"
export TMPDIR="$runtime/tmp"
export SPARK_LOCAL_DIRS="$runtime/spark-local"
export SPARK_LOCAL_IP=127.0.0.1
export JAVA_HOME="$runtime/java-linux"
export SPARK_HOME="$project/.venv/Lib/site-packages/pyspark"
export PYTHONPATH="$project/.venv/Lib/site-packages:$runtime/duckdb-linux"
unset SPARK_ENV_LOADED
mkdir -p "$TMPDIR" "$SPARK_LOCAL_DIRS"
if [ "${1:-}" = "--bootstrap-python" ]; then
    "$runtime/uv-linux/uv" python install 3.13 --install-dir "$runtime/python-linux" --no-bin
fi
python=$(find "$runtime/python-linux" -path '*/bin/python3.13' -print -quit)
if [ -z "$python" ]; then
    echo "Python Linux 3.13 absent dans .runtime/python-linux" >&2
    exit 1
fi
if [ "${1:-}" = "--bootstrap-python" ]; then
    "$runtime/uv-linux/uv" pip install --python "$python" --target "$runtime/duckdb-linux" duckdb==1.4.3
    exit
fi
export PYSPARK_PYTHON="$python"
export PYTHONDONTWRITEBYTECODE=1
exec "$python" "$@"