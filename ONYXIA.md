# Déploiement dans Onyxia — Gr05

## 1. Ouvrir le service

Connectez-vous au Datalab, lancez `vscode-pyspark` avec le stockage S3 activé puis ouvrez son terminal Bash. Dans **Mes fichiers**, relevez le bucket accessible. Affichez le namespace depuis le service ou l’interface si le script ne le résout pas. Le catalogue et les images peuvent varier selon l’instance Onyxia. [Catalogue Onyxia](https://github.com/InseeFrLab/helm-charts-interactive-services) · [Stockage SSPCloud](https://docs.sspcloud.fr/en/content/storage.html)

Depuis le dépôt public, lancez :

```bash
git clone https://github.com/paulvillanovaece/bigdata-road-accidents.git
cd bigdata-road-accidents
git rev-parse --short HEAD
```

Le pipeline peut également être exécuté depuis une copie locale complète du dépôt.

## 2. Dépendances et prévol

```bash
python --version
java -version
mkdir -p "$HOME/work/baac-tmp"
export TMPDIR="$HOME/work/baac-tmp"
python -m venv .venv-onyxia
.venv-onyxia/bin/python -m pip install -r requirements-onyxia.txt
export BAAC_RUN_ID=gr05-01
bash src/onyxia.sh preflight
```

Utilisez l’image ou un interpréteur Python 3.13. Si le binaire disponible se nomme `python3.13`, remplacez `python -m venv` par `python3.13 -m venv`. Java 17 ou 21 est nécessaire. Le code utilise des API Spark 4.0, dont `Column.try_cast`. La venv installe PySpark 4.0.1, DuckDB 1.4.3 et AWS CLI 1.42.0. Spark utilise le Hadoop 3.4.1 de PySpark et résout `org.apache.hadoop:hadoop-aws:3.4.1` avec ses dépendances Maven au premier lancement. Python 3.13, Java 17 et les calculs Spark et DuckDB ont été validés localement sous Linux WSL2. Le run `gr05-01` du 11 décembre 2026 a également validé la chaîne sur Onyxia avec Python 3.13.15 et Java 21 (voir les [preuves](evidence/) et le [bilan](data/PIPELINE.md)). [PySpark 4.0.1](https://spark.apache.org/docs/4.0.1/api/python/getting_started/install.html) · [Hadoop S3A 3.4.1](https://hadoop.apache.org/docs/r3.4.1/hadoop-aws/tools/hadoop-aws/index.html) · [AWS CLI 1.42.0](https://pypi.org/project/awscli/1.42.0/)

Si le prévol signale une variable absente, configurez seulement les paramètres nécessaires avec les valeurs de votre service :

```bash
export BAAC_BUCKET='<nom exact du bucket dans Mes fichiers>'
export BAAC_NAMESPACE='<namespace du service>'
export BAAC_S3_ENDPOINT='https://<hôte S3 de votre instance>'
```

Le script cherche le namespace dans `KUBERNETES_NAMESPACE`, `POD_NAMESPACE` ou le fichier du compte de service Kubernetes. Le bucket est pris dans `BAAC_BUCKET` ou `AWS_BUCKET_NAME`, et l’endpoint dans `BAAC_S3_ENDPOINT`, `AWS_S3_ENDPOINT` ou `AWS_ENDPOINT_URL_S3`. La région provient de `AWS_DEFAULT_REGION` ou `AWS_REGION`, avec `us-east-1` comme défaut. Utilisez les identifiants AWS temporaires injectés par Onyxia. Si le jeton expire, relancez un service avec des identifiants à jour et reprenez le même run. [Configuration S3 Onyxia](https://docs.onyxia.sh/admin-doc/s3-configuration)

Le choix `local[2]` exécute Spark **dans le pod du cluster Onyxia**. Le benchmark utilise `local[1]` et DuckDB avec un thread pour la comparabilité. Les benchmarks lisent une copie vérifiée sur le disque du pod, hors mesure de la latence S3.

### Si l’image du service fournit une version plus ancienne

Sur un pod Linux x86_64, installez les runtimes dans le clone si nécessaire. Vérifiez d’abord l’architecture avec `uname -m`. Les URLs ci-dessous sont celles des distributions officielles. L’installation portable a servi à la validation locale WSL2.

```bash
mkdir -p .runtime/onyxia-tools/{uv,java}
curl --fail --location https://github.com/astral-sh/uv/releases/latest/download/uv-x86_64-unknown-linux-gnu.tar.gz -o .runtime/onyxia-tools/uv.tar.gz
tar -xzf .runtime/onyxia-tools/uv.tar.gz -C .runtime/onyxia-tools/uv --strip-components=1
export UV_CACHE_DIR="$PWD/.runtime/onyxia-tools/cache"
.runtime/onyxia-tools/uv/uv python install 3.13 --install-dir "$PWD/.runtime/onyxia-tools/python" --no-bin
BAAC_PYTHON=$(find "$PWD/.runtime/onyxia-tools/python" -path '*/bin/python3.13' -print -quit)
"$BAAC_PYTHON" -m venv .venv-onyxia
curl --fail --location https://aka.ms/download-jdk/microsoft-jdk-17-linux-x64.tar.gz -o .runtime/onyxia-tools/java.tar.gz
tar -xzf .runtime/onyxia-tools/java.tar.gz -C .runtime/onyxia-tools/java --strip-components=1
export JAVA_HOME="$PWD/.runtime/onyxia-tools/java"
export PATH="$JAVA_HOME/bin:$PATH"
.venv-onyxia/bin/python -m pip install -r requirements-onyxia.txt
export BAAC_RUN_ID=gr05-01
bash src/onyxia.sh preflight
```

### Réglages validés sur le service Onyxia du groupe

Le service du run `gr05-01` était limité à 2 CPU et 2000 Mi de mémoire. Les réglages suivants ont permis de terminer les traitements ; adaptez le bucket à vos droits et vérifiez le stockage dans Mes fichiers.

```bash
export BAAC_S3_ENDPOINT="$AWS_ENDPOINT_URL"
export BAAC_BUCKET="$KUBERNETES_NAMESPACE"
export SPARK_DRIVER_MEMORY=512m
export JAVA_TOOL_OPTIONS='-XX:+UseSerialGC -XX:ReservedCodeCacheSize=64m -XX:MaxMetaspaceSize=256m -Xss512k'
```

Sur cette instance, `AWS_ENDPOINT_URL` contenait l'endpoint S3. Le répertoire temporaire sur `~/work` évite de saturer le disque temporaire lors de l'installation. Les réglages JVM ci-dessus ont résolu les arrêts OOMKilled observés. Spark fonctionne dans un seul pod en mode `local[2]` et non sur plusieurs nœuds. Pour les autres environnements, ces réglages ne sont pas forcément nécessaires.

## 3. Recréer le Bronze dans un clone neuf

```bash
.venv-onyxia/bin/python src/06_fetch_baac.py source
.venv-onyxia/bin/python src/01_prepare_data.py
.venv-onyxia/bin/python src/06_fetch_baac.py bronze
.venv-onyxia/bin/python src/02_verify_bronze.py
.venv-onyxia/bin/python src/test_pipeline.py -v
```

Les versions officielles et les empreintes des sources et du Bronze sont figées dans le [manifeste](data/BAAC_2024_manifest.json). Pour reprendre avec le Bronze déjà présent, lancer directement le contrôle `06_fetch_baac.py bronze`. Si une URL ne rend plus les mêmes octets, récupérer la copie source ou Bronze déjà vérifiée et contrôler son SHA-256 avant la suite.

## 4. Exécuter et collecter les preuves

Suivez [evidence/CHECKLIST.md](evidence/CHECKLIST.md) pour les commandes journalisées et les captures. L’ordre est `ingest → silver → gold → storage → verify → benchmark`. L’import vérifie les quatre fichiers locaux, crée uniquement les objets absents avec une écriture conditionnelle, puis relit les objets S3 et vérifie leurs empreintes. Si un objet existant présente une empreinte différente, conservez-le pour diagnostic et utilisez un préfixe distinct autorisé avant de relancer. DuckDB relit les CSV et le Gold depuis S3 via des copies locales et contrôle les mêmes indicateurs qu’en local.

## 5. Reprise

Réexportez le même `BAAC_RUN_ID` et les mêmes paramètres après avoir ouvert un nouveau terminal. Si Silver a échoué, relancez `silver`, puis `gold` et `verify`. Si Gold seul a échoué, relancez `gold`, puis `verify`. Les étapes Spark écrasent les sorties de leur étape sur ce run. Attendez la fin de chaque commande avant l’étape suivante. Pour une nouvelle série de preuves qui conserve la précédente, choisissez un nouvel identifiant de run. Le même préfixe Bronze reste partagé entre les runs du même namespace. Les résultats locaux du pod sont enregistrés dans `.runtime/onyxia/<run>/`. Récupérez les journaux et mesures voulus avant de supprimer le service. Les tables et l’audit Spark persistent dans S3.