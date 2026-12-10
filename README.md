# Détection de fraude bancaire avec Spark sur Onyxia

**Auteurs (Gr07)** : KENMOGNE YOUTE Tiphaine Laure, PIMAGHA LONTCHI Jaurès

## Prérequis
Service Onyxia **Vscode-pyspark** (image `py3.13.15-spark4.1.1`, mémoire 3000 Mi, rôle Kubernetes `admin`) : il fournit `kubectl`, `aws` et PySpark. Bibliothèques en plus : `pip install -r requirements.txt`.

## Jeu de données
- **Nom** : transactions par carte synthétiques (`transactions.csv`) et vérité terrain (`labels.csv`)
- **URL** : produites par [`src/generate_fraud.py`](src/generate_fraud.py) (graine 23), aucune donnée réelle
- **Licence** : données générées par nous, libres de réutilisation
- **Date de génération** : 09/12/2026 · **Taille** : 2,13 Mo (36 670 lignes brutes, 480 fraudes étiquetées)

## Problématique
Peut-on repérer les paiements par carte frauduleux avec des règles simples (rafale, voyage impossible, montant anormal) ? Combien de fraudes retrouvent-elles, au prix de combien de clients bloqués à tort ?

## Chemins S3 (`s3://<namespace>/`)
`bronze/` (CSV bruts) · `silver/transactions` (nettoyé) et `silver/transactions_par_jour` · `quarantine/transactions` (rejets) · `gold/` : `fraud_alerts`, `fraud_metrics`, `metrics_reglages`, `scored_transactions`, `quality_report`…

## Reproduction (depuis la racine du dépôt)
```bash
git clone https://github.com/tiphaine1/Detection_fraude_bancaire.git && cd Detection_fraude_bancaire
pip install -r requirements.txt
bash src/ingest.sh    # Job Kubernetes : génère les CSV et les envoie dans bronze/
bash src/run_all.sh   # silver, gold, contrôles, vérification DuckDB, mesures et extras
bash src/cronjob.sh   # extra : CronJob nocturne, testé une fois puis suspendu
```
**Redémarrage** : chaque script se relance sans nettoyage (écritures en `overwrite`, Job recréé, ConfigMaps et Secret remplacés). Les identifiants S3 d'Onyxia expirent : si `InvalidAccessKeyId` apparaît, relancer un service neuf puis `src/ingest.sh`.

Détection au moment du paiement (passé seulement) : [`src/temps_reel.md`](src/temps_reel.md). Captures d'exécution : [`evidence/`](evidence/).
