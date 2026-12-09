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

## Redémarrage
- Chaque étape est relançable (écritures `overwrite`, `kubectl apply`, Jobs recréés).
- `ExpiredToken` : supprimer et relancer le service Onyxia, puis reprendre à l'étape 1.
- Job en échec : `kubectl logs job/ingest-bronze --all-containers`, corriger, relancer l'étape 3.
- Contrôle qualité en échec : le pipeline s'arrête avant d'écrire.
