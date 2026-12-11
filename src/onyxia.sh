#!/usr/bin/env bash
# Déploiement dans le service vscode-pyspark. À lancer depuis le clone du service.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
project=$PWD
unset PYTHONPATH
names=(Caract_2024.csv Lieux_2024.csv Vehicules_2024.csv Usagers_2024.csv)

namespace=${BAAC_NAMESPACE:-${KUBERNETES_NAMESPACE:-${POD_NAMESPACE:-}}}
namespace_file=/var/run/secrets/kubernetes.io/serviceaccount/namespace
if [[ -z "$namespace" && -r "$namespace_file" ]]; then
    namespace=$(<"$namespace_file")
fi
bucket=${BAAC_BUCKET:-${AWS_BUCKET_NAME:-}}
endpoint=${BAAC_S3_ENDPOINT:-${AWS_S3_ENDPOINT:-${AWS_ENDPOINT_URL_S3:-}}}
run=${BAAC_RUN_ID:-}
[[ "$namespace" =~ ^[a-z0-9][a-z0-9-]*$ ]] || { echo "Renseigner BAAC_NAMESPACE." >&2; exit 2; }
[[ "$bucket" =~ ^[a-z0-9][a-z0-9.-]+$ ]] || { echo "Renseigner BAAC_BUCKET depuis Mes fichiers." >&2; exit 2; }
[[ "$run" =~ ^[a-zA-Z0-9][a-zA-Z0-9_-]*$ ]] || { echo "Renseigner BAAC_RUN_ID." >&2; exit 2; }
endpoint=${endpoint%/}
[[ "$endpoint" == *://* ]] || endpoint="https://$endpoint"
[[ "$endpoint" =~ ^https?://[a-zA-Z0-9.-]+(:[0-9]+)?$ ]] || { echo "Endpoint S3 absent ou invalide." >&2; exit 2; }
prefix="${BAAC_PREFIX:-bigdata-road-accidents}/$namespace"
[[ "$prefix" =~ ^[a-zA-Z0-9_-]+(/[a-zA-Z0-9_-]+)*$ ]] || { echo "BAAC_PREFIX invalide." >&2; exit 2; }
export BAAC_S3_ENDPOINT="$endpoint"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-${AWS_REGION:-us-east-1}}"
export BAAC_BRONZE="s3a://$bucket/$prefix/bronze"
export BAAC_SILVER="s3a://$bucket/$prefix/runs/$run/silver"
export BAAC_GOLD="s3a://$bucket/$prefix/runs/$run/gold"
export BAAC_QUALITY="s3a://$bucket/$prefix/runs/$run/quality"
runtime="$project/.runtime/onyxia/$run"
python="$project/.venv-onyxia/bin/python"
aws="$project/.venv-onyxia/bin/aws"
bronze_key="$prefix/bronze"
bronze_uri="s3://$bucket/$bronze_key"

stamp() {
    printf 'Onyxia namespace=%s | pod=%s | run=%s | ' "$namespace" "$(hostname)" "$run"
    date -u '+%Y-%m-%d %H:%M:%S UTC'
}

s3() {
    "$aws" --endpoint-url "$endpoint" s3 "$@"
}

s3api() {
    "$aws" --endpoint-url "$endpoint" s3api "$@"
}

require_credentials() {
    : "${AWS_ACCESS_KEY_ID:?Activer les identifiants S3 dans le service.}"
    : "${AWS_SECRET_ACCESS_KEY:?Activer les identifiants S3 dans le service.}"
}

check_bronze() {
    "$python" src/06_fetch_baac.py bronze --directory "$1"
}

copy_bronze() {
    local target=$1 name
    mkdir -p "$target"
    for name in "${names[@]}"; do
        s3 cp "$bronze_uri/$name" "$target/$name" --only-show-errors
    done
    check_bronze "$target"
}

upload_bronze() {
    local name existing temporary
    check_bronze "$project/data/bronze"
    temporary=$(mktemp -d "$runtime/bronze-readback.XXXXXX")
    for name in "${names[@]}"; do
        existing=$(s3api list-objects-v2 --bucket "$bucket" --prefix "$bronze_key/$name" \
            --query "Contents[?Key=='$bronze_key/$name'].Key | [0]" --output text)
        if [[ "$existing" == None || -z "$existing" ]]; then
            s3api put-object --bucket "$bucket" --key "$bronze_key/$name" \
                --body "$project/data/bronze/$name" --if-none-match '*' >/dev/null
            printf 'Objet créé : %s\n' "$name"
        else
            printf 'Objet existant conservé : %s\n' "$name"
        fi
    done
    copy_bronze "$temporary"
    s3 ls "$bronze_uri/"
}

run_spark() (
    unset SPARK_HOME SPARK_CONF_DIR SPARK_ENV_LOADED SPARK_REMOTE SPARK_CONNECT_MODE_ENABLED
    export BAAC_ONYXIA=1 BAAC_MASTER="local[2]" PYSPARK_PYTHON="$python"
    export PYSPARK_SUBMIT_ARGS="--packages org.apache.hadoop:hadoop-aws:3.4.1 --conf \"spark.jars.ivy=$project/.runtime/onyxia/ivy\" pyspark-shell"
    "$python" src/03_pipeline.py --stage "$1"
)

run_benchmark() (
    unset SPARK_HOME SPARK_CONF_DIR SPARK_ENV_LOADED SPARK_REMOTE SPARK_CONNECT_MODE_ENABLED PYSPARK_SUBMIT_ARGS
    export PYSPARK_PYTHON="$python"
    "$python" src/05_benchmark.py --bronze "$1" --output "$runtime/benchmark"
)

list_layer() {
    local path=$1
    s3 ls "s3://${path#s3a://}/" --recursive
}

command=${1:-}
[[ -x "$python" && -x "$aws" ]] || { echo "Créer .venv-onyxia et installer les dépendances." >&2; exit 2; }
mkdir -p "$runtime"
stamp
case "$command" in
    preflight)
        require_credentials
        java -version
        "$python" -c 'import sys, pyspark, duckdb; print(sys.version); print("Spark",pyspark.__version__,"DuckDB",duckdb.__version__)'
        "$aws" --version
        printf '%s\n' "$BAAC_BRONZE" "$BAAC_SILVER" "$BAAC_GOLD" "$BAAC_QUALITY"
        s3api list-objects-v2 --bucket "$bucket" --prefix "$prefix/" --max-keys 1 --query KeyCount --output text >/dev/null
        echo "Accès S3 en lecture confirmé."
        ;;
    ingest)
        require_credentials
        upload_bronze
        ;;
    silver|gold)
        require_credentials
        if [[ "$command" == silver ]]; then
            copy_bronze "$(mktemp -d "$runtime/bronze-before-spark.XXXXXX")"
        else
            for table in caract lieux vehicules usagers; do
                s3 ls "s3://${BAAC_SILVER#s3a://}/$table/_SUCCESS"
            done
        fi
        printf 'Spark stage=%s\n' "$command"
        run_spark "$command"
        if [[ "$command" == silver ]]; then
            list_layer "$BAAC_SILVER"
            list_layer "$BAAC_QUALITY"
        else
            list_layer "$BAAC_GOLD"
        fi
        ;;
    storage)
        require_credentials
        s3 ls "$bronze_uri/"
        list_layer "$BAAC_SILVER"
        list_layer "$BAAC_GOLD"
        ;;
    verify)
        require_credentials
        snapshot=$(mktemp -d "$runtime/verify.XXXXXX")
        copy_bronze "$snapshot/bronze"
        mkdir -p "$snapshot/gold"
        s3 ls "s3://${BAAC_GOLD#s3a://}/gravite/_SUCCESS"
        s3 cp "s3://${BAAC_GOLD#s3a://}/gravite/" "$snapshot/gold/" \
            --recursive --exclude '*' --include '*.parquet' --only-show-errors
        "$python" src/04_verify_duckdb.py --bronze "$snapshot/bronze" --gold "$snapshot/gold" --output "$runtime/verification"
        cat "$runtime/verification/verification.json"
        ;;
    benchmark)
        require_credentials
        snapshot=$(mktemp -d "$runtime/bench.XXXXXX")
        copy_bronze "$snapshot/bronze"
        run_benchmark "$snapshot/bronze"
        ;;
    *)
        echo "Usage : bash src/onyxia.sh preflight|ingest|silver|gold|storage|verify|benchmark" >&2
        exit 2
        ;;
esac
stamp