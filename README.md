# Détection de fraude bancaire avec Spark sur Onyxia

**Auteurs (Gr07)** : KENMOGNE YOUTE Tiphaine Laure, PIMAGHA LONTCHI Jaurès

## Prérequis
Service Onyxia **Vscode-pyspark** (image `py3.13.15-spark4.1.1`, 3000 Mi, rôle Kubernetes `admin`) avec `kubectl`, `aws` et PySpark ; en plus : `pip install -r requirements.txt`.

## Jeu de données
- **Nom** : transactions par carte synthétiques (`transactions.csv`), vérité terrain `labels.csv`
- **URL** : produites par [`src/generate_fraud.py`](src/generate_fraud.py) (graine 23), aucune donnée réelle
- **Licence** : données générées par nous, libres de réutilisation
- **Date de génération** : 09/12/2026 · **Taille** : 2,13 Mo (36 670 lignes, 480 fraudes)

## Problématique
Peut-on repérer les paiements par carte frauduleux avec des règles simples (rafale, voyage impossible, montant anormal) ? Combien de fraudes retrouvent-elles, au prix de combien de clients bloqués à tort ?

## Chemins S3 (`s3://<namespace>/`)
`bronze/` (CSV bruts) · `silver/transactions` (nettoyé) et `silver/transactions_par_jour` · `quarantine/transactions` (rejets) · `gold/` : `fraud_alerts`, `fraud_metrics`, `metrics_reglages`, `scored_transactions`, `quality_report`…

## Reproduction (depuis la racine du dépôt)
```bash
git clone https://github.com/tiphaine1/Detection_fraude_bancaire.git && cd Detection_fraude_bancaire
pip install -r requirements.txt
bash src/ingest.sh    # Job Kubernetes : génère les CSV et les envoie dans bronze/
bash src/run_all.sh   # silver, gold, contrôles, DuckDB, mesures, extras
bash src/cronjob.sh   # extra : CronJob nocturne, testé une fois puis suspendu
```
**Redémarrage** : chaque script se relance tel quel (écritures en `overwrite`, Job et ConfigMaps recréés). Si `InvalidAccessKeyId` apparaît (identifiants S3 expirés) : relancer un service neuf puis `src/ingest.sh`.

Détection au moment du paiement : [`src/temps_reel.md`](src/temps_reel.md). Captures : [`evidence/`](evidence/).  
**Historique des envois** : mon premier envoi (10/12, 00:25) a modifié ou supprimé des fichiers de Tiphaine, à tort ; elle les a restaurés le 10/12 à 08:02, d'où cette date à côté de ses scripts (dates d'origine : « History »). J'ai renvoyé mon travail à 23:36 sans toucher aux siens. Détail avec les dates : [`evidence/HISTORIQUE.md`](evidence/HISTORIQUE.md).
