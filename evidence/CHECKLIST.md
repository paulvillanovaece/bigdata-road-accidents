# Checklist des preuves Onyxia — Gr05

Captures à réaliser dans le service réel `vscode-pyspark`. Chaque image doit montrer, dans la même vue, le **namespace ou identifiant Onyxia**, ainsi que la **date, l’heure et le fuseau**. Chaque commande `src/onyxia.sh` affiche le namespace, le pod, le run et l’heure UTC au début et à la fin. Pour cadrer une sortie longue, affichez la fin du journal où figurent l’horodatage et les résultats. Gardez les captures réussies dans `evidence/` avec les noms ci-dessous. Masquez les onglets, notifications et panneaux susceptibles d’afficher des identifiants S3 ou des jetons.

## Commandes

Depuis la racine du projet dans le service, exécutez d’abord les étapes 1 à 3 du [guide Onyxia](../ONYXIA.md). Conservez le même identifiant de run pour toute la série. Dans Bash :

```bash
set -o pipefail
export BAAC_RUN_ID=gr05-01
logdir=".runtime/onyxia/$BAAC_RUN_ID/logs"
mkdir -p "$logdir"
bash src/onyxia.sh preflight 2>&1 | tee "$logdir/00_preflight.log"
bash src/onyxia.sh ingest    2>&1 | tee "$logdir/01_ingest.log"
bash src/onyxia.sh silver    2>&1 | tee "$logdir/02_silver.log"
bash src/onyxia.sh gold      2>&1 | tee "$logdir/03_gold.log"
bash src/onyxia.sh storage   2>&1 | tee "$logdir/04_storage.log"
bash src/onyxia.sh verify    2>&1 | tee "$logdir/05_verify.log"
bash src/onyxia.sh benchmark 2>&1 | tee "$logdir/06_benchmark.log"
```

Exécutez une ligne à la fois et vérifiez que la commande se termine avec succès avant de continuer. En cas d’échec, corrigez le problème et reprenez selon [ONYXIA.md](../ONYXIA.md).

| Capture à enregistrer | Commande / affichage | Éléments à rendre lisibles |
|---|---|---|
| `01_preflight.png` | `tail -n 18 "$logdir/00_preflight.log"` | Accès S3, versions réellement installées, chemins du run et UTC |
| `02_s3_bronze.png` | `tail -n 18 "$logdir/01_ingest.log"` | Quatre CSV dans S3, leur taille et contrôle SHA-256 après relecture |
| `03_pyspark_silver.png` | `tail -n 32 "$logdir/02_silver.log"` | Exécution Silver, audit et chemins ou marqueurs de sortie ; si besoin, joindre `03a_audit_silver.png` avec la ligne d’audit visible et l’en-tête du même run |
| `04_spark_sql_gold.png` | `tail -n 20 "$logdir/03_gold.log"` | Exécution Gold, sortie Parquet et marqueur de succès |
| `05_s3_silver.png` | `tail -n 40 "$logdir/02_silver.log"` | Objets Silver des quatre tables dans le bucket ; prendre plusieurs vues si nécessaire |
| `06_s3_gold.png` | `tail -n 15 "$logdir/04_storage.log"` | Objets Gold et préfixe `gravite/` |
| `07_duckdb.png` | `tail -n 28 "$logdir/05_verify.log"` | Vérification Bronze–Gold, nombre de modalités, accord et métriques comparées |
| `08_performances.png` | `tail -n 60 "$logdir/06_benchmark.log"` | Configurations, octets CSV/Parquet, médianes Spark et DuckDB ; utiliser deux captures horodatées si nécessaire |

Si l’horodatage et le début du journal sortent de l’écran, utilisez le terminal pour afficher le premier et le dernier en-tête avec un extrait du **même** journal. Exemple pour Silver :

```bash
head -n 1 "$logdir/02_silver.log"
grep -E 'Spark stage=|^\{|_SUCCESS' "$logdir/02_silver.log" | cut -c1-220
tail -n 1 "$logdir/02_silver.log"
```

Pour la capture Silver, les sorties des quatre tables et de l’audit peuvent aussi être affichées dans la vue **Mes fichiers** à côté d’un terminal déjà horodaté. Récupérez les journaux et mesures avant la suppression du pod. Dans le rapport PDF, référencez les numéros de captures correspondant à chaque étape. Les mesures d’Onyxia et les mesures locales doivent porter leur environnement d’origine.