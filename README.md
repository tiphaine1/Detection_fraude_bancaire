# Détection de fraude bancaire : règles Spark évaluées contre une vérité terrain

## Auteurs
KENMOGNE YOUTE Tiphaine Laure, PIMAGHA LONTCHI Jaurès (groupe Gr07)

## Prérequis
- Onyxia, service `vscode-pyspark` (image `py3.13.15-spark4.1.1`, 2 CPU, 3 Go, rôle `admin`) : Spark, AWS CLI, kubectl et variables `AWS_*` fournis.
- Dépendances Python : `requirements.txt` (duckdb, pandas, matplotlib).

## Jeu de données
- Transactions bancaires synthétiques (`transactions.csv`) et vérité terrain (`labels.csv`), générateur à graine 1109.
- URL : https://github.com/tiphaine1/Detection_fraude_bancaire/blob/main/src/generate_fraud.py
- Licence libre (données fictives de l'équipe), générées le 09/12/2026 : 2,14 Mo, 36 800 lignes, 570 fraudes.

## Problématique
Des règles simples (rafale, voyage impossible, montant anormal, montants ronds répétés) détectent-elles les fraudes à la carte ? Nous mesurons précision, rappel et coût métier contre une vérité terrain connue. Les résultats sont recalculés indépendamment avec DuckDB.

## Chemins S3 (bucket = namespace Onyxia)
- Brut : `s3://<namespace>/fraude/bronze/`
- Traité : `s3://<namespace>/fraude/silver/`, `.../fraude/quarantine/`, `.../fraude/gold/`

## Reproduction (terminal du service)
1. `git clone https://github.com/tiphaine1/Detection_fraude_bancaire.git && cd Detection_fraude_bancaire`
2. `pip install -r requirements.txt`
3. `bash src/ingest.sh` : ingestion par Job Kubernetes
4. `bash src/run_all.sh` : Spark, DuckDB, seuils, mesures, MLlib, partitions par date, Iceberg
5. `bash src/cronjob.sh` : CronJob nocturne, déclenché une fois puis suspendu
6. `source src/env.sh && BASE=$S3A bash src/bench_partitions.sh` : 200 contre 8 partitions

## Détection au moment du paiement
Les règles rafale et ronds regardent aussi les transactions suivantes. `ajoute_regles(..., passe_seulement=True)` limite leurs fenêtres au passé. Comparaison : `source src/env.sh && BASE=$S3A python src/compare_passe.py` (résultats dans `evidence/resultats_passe_seulement.txt`) : avec le réglage final, le rappel du score >= 1 passe de 1,000 à 0,498 et le coût de 445 € à 29 005 €.

## Redémarrage
- Chaque étape est relançable (écritures `overwrite`, `kubectl apply`, Jobs recréés).
- `ExpiredToken` : supprimer et relancer le service Onyxia, puis reprendre à l'étape 1.
- Job en échec : `kubectl logs job/ingest-bronze --all-containers`, corriger, relancer l'étape 3.
- Contrôle qualité en échec : le pipeline s'arrête avant d'écrire.

## Service Onyxia à 2 Go de mémoire
Sur un service à 2 Go, Spark est arrêté par le conteneur (`oom_kill` dans `/sys/fs/cgroup/memory.events`). Avant `run_all.sh` :
`export DRIVER_MEM=512m PYSPARK_SUBMIT_ARGS="--driver-java-options '-XX:ActiveProcessorCount=2 -XX:+UseSerialGC -XX:MaxMetaspaceSize=200m -XX:MaxDirectMemorySize=96m' pyspark-shell"`
Avec ce réglage, le pipeline complet passe en 95 s (captures 21 à 24). Avec 200 partitions de shuffle, il échoue toujours sur 2 Go.

## Répartition du travail
- **KENMOGNE YOUTE Tiphaine Laure** : structure du dépôt, générateur de données (`src/generate_fraud.py`), Job Kubernetes d'ingestion (`k8s/job-ingest.yaml`), première version du pipeline (nettoyage silver, règles par fenêtres Spark, correctif du score NULL), première vérification DuckDB, mesure des partitions de shuffle sur 2 Go, exécution complète sur son namespace (captures 21 à 24).
- **PIMAGHA LONTCHI Jaurès** : quatrième règle et coût métier, quarantaine et contrôles bloquants, vérification DuckDB des quatre règles, balayage des seuils, MLlib, partitionnement par date, Iceberg, CronJob, mesures pandas/DuckDB/Spark, captures 01 à 20.
- Commun : choix du sujet, relecture du code et rédaction du rapport.
