# Historique des envois sur GitHub : qui a envoyé quoi, et quand

Je suis Jaurès PIMAGHA LONTCHI. J'ai écrit ce document pour que les dates affichées dans ce dépôt soient bien comprises, surtout celles des fichiers de Tiphaine KENMOGNE YOUTE, qui sont différentes de leurs dates d'origine. Il décrit, fichier par fichier, ce qui a été envoyé, par qui et à quelle date. Nous avons d'abord évolué ensemble en faisant des push uniquement à partir de son compte mais en voulant faire les push à partir du mien, j'ai fait une erreur et j'ai remplacé la plupart de ses fichiers parce que je travaillais seul ce jour là puisqu'elle était souffrante. Elle m'en a fait la remarque dans la matinée et plusieurs évènements destinés à rétablir ce qu'elle avait fait, ont intervenus. Je vous les détaille plus bas. 

- **Sources** : l'historique Git (`git log`) et l'onglet *Activity* du dépôt, qui donne l'heure réelle de chaque envoi (push).
- **Heures** : heure de Paris.
- **Qui** : « moi » désigne mon compte GitHub `jauresplj1-commits`. « Tiphaine » désigne ses commits (signés `tl-kenmogneyoute-ece`), envoyés depuis le compte `tiphaine1`.
- **Date d'envoi et date de commit** : un commit garde l'heure où il a été enregistré, alors que GitHub garde l'heure où il l'a reçu. Mes 9 premiers commits sont ainsi datés du 09/12 entre 22:25 et 23:22, mais GitHub les a reçus le 10/12 à 00:25.

## 1. Ce qu'il faut retenir

1. Tiphaine a créé le dépôt le 18/11 et y a envoyé son travail en 9 envois, jusqu'au 09/12 à 20:05.
2. Le 10/12 à 00:25, j'ai envoyé mon travail en un seul envoi de 9 commits. Il a modifié 9 fichiers de Tiphaine, en a supprimé 7 (`src/clean_silver.py` et 6 de ses captures) et a ajouté mes propres fichiers. Nous avons reconnu que c'était une erreur : son travail ne devait pas être remplacé.
3. Le 10/12 à 08:02, Tiphaine a annulé cet envoi et ses propres ajouts du matin, par le commit « Retour à l'état du dépôt au commit b7a9e84 », « d'un commun accord entre les deux auteurs » (nous deux). Ses fichiers ont retrouvé exactement leur contenu du 09/12 à 20:05. Les commits annulés restent dans l'historique.
4. Le 10/12 à 23:36, j'ai renvoyé mon travail en 13 commits, sans modifier ni supprimer aucun fichier de Tiphaine (19 fichiers, identiques aux dernières versions qu'elle avait envoyées). Seul le README change : il ne contenait que son texte sur la détection au moment du paiement. J'ai déplacé ce texte tel quel dans `src/temps_reel.md` et j'ai rédigé le README demandé par l'énoncé du TP.
5. C'est pour cela que GitHub affiche « 10/12 08:02 » à côté de la plupart de ses scripts : c'est la date de sa restauration. Les dates d'origine (18/11, 23/11, 26/11, 09/12) restent visibles avec le bouton **History** de chaque fichier, ou dans la liste des commits.

## 2. Les 15 envois, dans l'ordre

| N° | Envoi (Paris) | Par | Commits | Fichiers envoyés |
|---|---|---|---|---|
| 1 | 18/11 03:15 | Tiphaine | 1 | `.gitignore`, `README.md` (vide) : création du dépôt |
| 2 | 18/11 03:25 | Tiphaine | 1 | `src/generate_fraud.py` (création), `.gitignore` |
| 3 | 23/11 15:54 | Tiphaine | 1 | `src/generate_fraud.py` |
| 4 | 23/11 16:11 | Tiphaine | 1 | `evidence/.gitkeep`, `k8s/.gitkeep` |
| 5 | 26/11 13:09 | Tiphaine | 1 | `k8s/job-ingest.yaml` |
| 6 | 09/12 19:17 | Tiphaine | 1 | `src/clean_silver.py`, `src/spark_session.py` |
| 7 | 09/12 19:18 | Tiphaine | 1 | `src/fraud_pipeline.py` |
| 8 | 09/12 19:18 | Tiphaine | 1 | `src/bench_partitions.sh`, `src/verify_fraud.py` |
| 9 | 09/12 20:05 | Tiphaine | 2 | `src/verify_fraud.py` (correctif), `.gitignore`, `evidence/02_variables_bucket.jpg`, `evidence/03_job_kubernetes_ingestion.jpg`, `evidence/04_s3_bronze_silver_gold.jpg`, `evidence/05_spark_silver_nettoyage.jpg`, `evidence/06_spark_gold_precision_rappel.jpg`, `evidence/07_verification_duckdb_vs_spark.jpg`, `evidence/08_mesure_partitions_spark.jpg` |
| 10 | 10/12 00:25 | moi | 9 | voir le § 3 |
| 11 | 10/12 06:33 | Tiphaine | 2 | `evidence/21_job_ingestion_kenmogne.jpg`, `evidence/22_pipeline_spark_kenmogne.jpg`, `evidence/23_verification_duckdb_kenmogne.jpg`, `evidence/24_s3_quatre_zones_kenmogne.jpg`, `README.md` |
| 12 | 10/12 07:33 | Tiphaine | 4 | `src/regles.py`, `src/compare_passe.py`, `evidence/resultats_passe_seulement.txt`, `README.md` |
| 13 | 10/12 08:02 | Tiphaine | 1 | restauration du dépôt : voir le § 4 |
| 14 | 10/12 08:35 | Tiphaine | 3 | `src/temps_reel.py`, `evidence/resultats_temps_reel.txt`, `README.md` (texte sur la détection au moment du paiement) |
| 15 | 10/12 23:36 | moi | 13 | voir le § 5 |

Chaque ligne est un envoi (push) : la colonne « Commits » donne le nombre de commits reçus par GitHub en une seule fois.

## 3. Mon premier envoi : 10/12 à 00:25 (9 commits)

**Fichiers de Tiphaine que j'ai modifiés (9)** : `.gitignore`, `README.md`, `evidence/03_job_kubernetes_ingestion.jpg`, `k8s/job-ingest.yaml`, `src/bench_partitions.sh`, `src/fraud_pipeline.py`, `src/generate_fraud.py`, `src/spark_session.py`, `src/verify_fraud.py`.

**Fichiers de Tiphaine que j'ai supprimés (7)** : `evidence/02_variables_bucket.jpg`, `evidence/04_s3_bronze_silver_gold.jpg`, `evidence/05_spark_silver_nettoyage.jpg`, `evidence/06_spark_gold_precision_rappel.jpg`, `evidence/07_verification_duckdb_vs_spark.jpg`, `evidence/08_mesure_partitions_spark.jpg`, `src/clean_silver.py`.

**Fichiers que j'ai ajoutés (35)** : `evidence/01_service_onyxia.jpg`, `evidence/02_namespace_s3_droits.jpg`, `evidence/04_s3_bronze.jpg`, `evidence/05_qualite_donnees.jpg`, `evidence/06_precision_rappel_cout.jpg`, `evidence/07_s3_bucket_complet.jpg`, `evidence/08_verification_duckdb_vs_spark.jpg`, `evidence/09_partitions_200_vs_8.jpg`, `evidence/10_benchmark_moteurs.jpg`, `evidence/11_balayage_seuils.jpg`, `evidence/13_historique_git.jpg`, `evidence/14_arborescence_depot.jpg`, `evidence/15_controle_qualite_en_echec.jpg`, `evidence/16_regles_contre_mllib.jpg`, `evidence/17_partitionnement_par_date.jpg`, `evidence/18_table_iceberg_voyage_temps.jpg`, `evidence/19_cronjob_nocturne.jpg`, `evidence/20_s3_sorties_finales.jpg`, `evidence/fig_seuils.png`, `evidence/resultats_benchmark.txt`, `evidence/resultats_partitions.txt`, `evidence/resultats_seuils.csv`, `k8s/cronjob-pipeline.yaml`, `requirements.txt`, `src/benchmark.py`, `src/cronjob.sh`, `src/env.sh`, `src/iceberg_gold.py`, `src/ingest.sh`, `src/mllib_baseline.py`, `src/partition_date.py`, `src/quality_checks.py`, `src/regles.py`, `src/run_all.sh`, `src/sweep_thresholds.py`.

Le README, créé vide par Tiphaine le 18/11, a reçu le texte que j'avais rédigé.

## 4. La restauration par Tiphaine : 10/12 à 08:02 (1 commit)

Le commit « Retour à l'état du dépôt au commit b7a9e84 (09/12/2026, 19:05) » annule tout ce qui avait été envoyé après son dernier envoi du 09/12 à 20:05 : mon premier envoi du § 3 et ses envois de 06:33 et 07:33 (§ 2, nos 11 et 12). Son message précise : « Annule les commits b7a9e84..aa177cd, d'un commun accord entre les deux auteurs. Ils restent dans l'historique. »

- Fichiers de Tiphaine rétablis : 9 modifiés (`.gitignore`, `README.md`, `evidence/03_job_kubernetes_ingestion.jpg`, `k8s/job-ingest.yaml`, `src/bench_partitions.sh`, `src/fraud_pipeline.py`, `src/generate_fraud.py`, `src/spark_session.py`, `src/verify_fraud.py`) et 7 recréés (`evidence/02_variables_bucket.jpg`, `evidence/04_s3_bronze_silver_gold.jpg`, `evidence/05_spark_silver_nettoyage.jpg`, `evidence/06_spark_gold_precision_rappel.jpg`, `evidence/07_verification_duckdb_vs_spark.jpg`, `evidence/08_mesure_partitions_spark.jpg`, `src/clean_silver.py`).
- Fichiers retirés : 41, ceux de mon premier envoi et ceux de Tiphaine envoyés le matin du 10/12 (liste au § 7).

## 5. Mon second envoi : 10/12 à 23:36 (13 commits)

Cet envoi ne modifie ni ne supprime aucun fichier de Tiphaine : il ajoute des fichiers et déplace le texte de son README.

- **Déplacement** : le texte de Tiphaine (ancien `README.md`) devient `src/temps_reel.md`, contenu inchangé.
- **Nouveau README** : `README.md`, rédigé selon l'énoncé du TP.
- **Fichiers de code et manifestes (16)** : `k8s/cronjob-pipeline.yaml`, `requirements.txt`, `src/benchmark.py`, `src/cronjob.sh`, `src/env.sh`, `src/evaluation.py`, `src/iceberg_gold.py`, `src/ingest.sh`, `src/mllib_baseline.py`, `src/partition_date.py`, `src/quality_checks.py`, `src/regle_montant_rond.py`, `src/regles.py`, `src/run_all.sh`, `src/sweep_thresholds.py`, `src/verify_complet.py`.
- **Captures et résultats (22)** : `evidence/01_service_onyxia.jpg`, `evidence/09_job_ingestion.jpg`, `evidence/10_silver_gold_pipeline.jpg`, `evidence/11_qualite_et_controles.jpg`, `evidence/12_evaluation_deux_reglages.jpg`, `evidence/13_verification_duckdb.jpg`, `evidence/14_detection_temps_reel.jpg`, `evidence/15_balayage_des_seuils.jpg`, `evidence/16_benchmark_pandas_duckdb_spark.jpg`, `evidence/17_regles_contre_mllib.jpg`, `evidence/18_silver_partitionne_par_jour.jpg`, `evidence/19_iceberg_voyage_dans_le_temps.jpg`, `evidence/20_experience_montant_rond.jpg`, `evidence/21_cronjob.jpg`, `evidence/22_s3_contenu.jpg`, `evidence/23_rejeu_clone_neuf.jpg`, `evidence/24_historique_git.jpg`, `evidence/25_arborescence.jpg`, `evidence/fig_seuils.png`, `evidence/resultats_benchmark.txt`, `evidence/resultats_regle_montant_rond.txt`, `evidence/resultats_seuils.csv`.

## 6. Autres opérations visibles dans l'onglet Activity

- **10/12 à 08:02** : Tiphaine crée la branche `sauvegarde-main-10-12`, copie de l'état d'avant la restauration. Elle est supprimée le 10/12 à 11:24.
- **10/12 à 08:07** : Tiphaine envoie un *force push* sur `main`. Les commits antérieurs figurent depuis sous de nouveaux identifiants (hash) ; leurs dates et leurs messages sont restés les mêmes.
- **11/12 de 10:33 à 10:36** : une branche temporaire `temp-recalcul` est créée puis supprimée depuis le compte de Tiphaine, sur le commit `eea4b0d`, sans effet sur `main`.

## 7. Fichiers qui ne sont plus dans le dépôt actuel mais restent dans l'historique

Ils ont été retirés par la restauration du 10/12 à 08:02 et je ne les ai pas renvoyés sous le même nom. Chacun reste consultable dans les anciens commits.

- Envoyés par moi le 10/12 00:25 (18) : `evidence/02_namespace_s3_droits.jpg`, `evidence/04_s3_bronze.jpg`, `evidence/05_qualite_donnees.jpg`, `evidence/06_precision_rappel_cout.jpg`, `evidence/07_s3_bucket_complet.jpg`, `evidence/08_verification_duckdb_vs_spark.jpg`, `evidence/09_partitions_200_vs_8.jpg`, `evidence/10_benchmark_moteurs.jpg`, `evidence/11_balayage_seuils.jpg`, `evidence/13_historique_git.jpg`, `evidence/14_arborescence_depot.jpg`, `evidence/15_controle_qualite_en_echec.jpg`, `evidence/16_regles_contre_mllib.jpg`, `evidence/17_partitionnement_par_date.jpg`, `evidence/18_table_iceberg_voyage_temps.jpg`, `evidence/19_cronjob_nocturne.jpg`, `evidence/20_s3_sorties_finales.jpg`, `evidence/resultats_partitions.txt`.
- Envoyés par Tiphaine le 10/12 06:33 (4) : `evidence/21_job_ingestion_kenmogne.jpg`, `evidence/22_pipeline_spark_kenmogne.jpg`, `evidence/23_verification_duckdb_kenmogne.jpg`, `evidence/24_s3_quatre_zones_kenmogne.jpg`.
- Envoyés par Tiphaine le 10/12 07:33 (2) : `evidence/resultats_passe_seulement.txt`, `src/compare_passe.py`.

## 8. Fichier par fichier : historique des envois de chaque fichier du dépôt actuel

Pour chaque fichier : toutes les dates d'envoi, dans l'ordre. La dernière colonne dit à quel envoi correspond la version qui est dans le dépôt aujourd'hui.

| Fichier | Historique des envois | Version actuelle |
|---|---|---|
| `.gitignore` | créé par Tiphaine le 18/11 03:15 ; modifié par Tiphaine le 18/11 03:25 ; modifié par Tiphaine le 09/12 20:05 ; modifié par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 20:05, identique |
| `README.md` | créé (vide) par Tiphaine le 18/11 03:15 ; remplacé par mon texte le 10/12 00:25 ; textes ajoutés par Tiphaine le 10/12 06:33 et 07:33 ; rétabli (vide) par Tiphaine le 10/12 08:02 ; texte sur le paiement ajouté par Tiphaine le 10/12 08:35 ; ce texte déplacé par moi dans `src/temps_reel.md`, puis nouveau README écrit par moi le 10/12 23:36 | mon README du 10/12 23:36 (le texte de Tiphaine est dans `src/temps_reel.md`) |
| `requirements.txt` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/.gitkeep` | créé par Tiphaine le 23/11 16:11 | version de Tiphaine du 23/11 16:11 |
| `evidence/01_service_onyxia.jpg` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/02_variables_bucket.jpg` | créé par Tiphaine le 09/12 20:05 ; supprimé par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 20:05, identique |
| `evidence/03_job_kubernetes_ingestion.jpg` | créé par Tiphaine le 09/12 20:05 ; modifié par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 20:05, identique |
| `evidence/04_s3_bronze_silver_gold.jpg` | créé par Tiphaine le 09/12 20:05 ; supprimé par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 20:05, identique |
| `evidence/05_spark_silver_nettoyage.jpg` | créé par Tiphaine le 09/12 20:05 ; supprimé par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 20:05, identique |
| `evidence/06_spark_gold_precision_rappel.jpg` | créé par Tiphaine le 09/12 20:05 ; supprimé par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 20:05, identique |
| `evidence/07_verification_duckdb_vs_spark.jpg` | créé par Tiphaine le 09/12 20:05 ; supprimé par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 20:05, identique |
| `evidence/08_mesure_partitions_spark.jpg` | créé par Tiphaine le 09/12 20:05 ; supprimé par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 20:05, identique |
| `evidence/09_job_ingestion.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/10_silver_gold_pipeline.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/11_qualite_et_controles.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/12_evaluation_deux_reglages.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/13_verification_duckdb.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/14_detection_temps_reel.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/15_balayage_des_seuils.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/16_benchmark_pandas_duckdb_spark.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/17_regles_contre_mllib.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/18_silver_partitionne_par_jour.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/19_iceberg_voyage_dans_le_temps.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/20_experience_montant_rond.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/21_cronjob.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/22_s3_contenu.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/23_rejeu_clone_neuf.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/24_historique_git.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/25_arborescence.jpg` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/fig_seuils.png` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/resultats_benchmark.txt` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/resultats_regle_montant_rond.txt` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/resultats_seuils.csv` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `evidence/resultats_temps_reel.txt` | créé par Tiphaine le 10/12 08:35 | version de Tiphaine du 10/12 08:35 |
| `k8s/.gitkeep` | créé par Tiphaine le 23/11 16:11 | version de Tiphaine du 23/11 16:11 |
| `k8s/cronjob-pipeline.yaml` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `k8s/job-ingest.yaml` | créé par Tiphaine le 26/11 13:09 ; modifié par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 26/11 13:09, identique |
| `src/bench_partitions.sh` | créé par Tiphaine le 09/12 19:18 ; modifié par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 19:18, identique |
| `src/benchmark.py` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/clean_silver.py` | créé par Tiphaine le 09/12 19:17 ; supprimé par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 19:17, identique |
| `src/cronjob.sh` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/env.sh` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/evaluation.py` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/fraud_pipeline.py` | créé par Tiphaine le 09/12 19:18 ; modifié par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 19:18, identique |
| `src/generate_fraud.py` | créé par Tiphaine le 18/11 03:25 ; modifié par Tiphaine le 23/11 15:54 ; modifié par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 23/11 15:54, identique |
| `src/iceberg_gold.py` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/ingest.sh` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/mllib_baseline.py` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/partition_date.py` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/quality_checks.py` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/regle_montant_rond.py` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/regles.py` | créé par moi le 10/12 00:25 ; modifié par Tiphaine le 10/12 07:33 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/run_all.sh` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/spark_session.py` | créé par Tiphaine le 09/12 19:17 ; modifié par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 19:17, identique |
| `src/sweep_thresholds.py` | créé par moi le 10/12 00:25 ; retiré par la restauration du 10/12 08:02 ; renvoyé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/temps_reel.md` | texte de Tiphaine déplacé par moi le 10/12 23:36, contenu inchangé | texte de Tiphaine du 10/12 08:35, identique |
| `src/temps_reel.py` | créé par Tiphaine le 10/12 08:35 | version de Tiphaine du 10/12 08:35 |
| `src/verify_complet.py` | créé par moi le 10/12 23:36 | ma version du 10/12 23:36 |
| `src/verify_fraud.py` | créé par Tiphaine le 09/12 19:18 ; modifié par Tiphaine le 09/12 20:05 ; modifié par moi le 10/12 00:25 ; rétabli par Tiphaine le 10/12 08:02 | version de Tiphaine du 09/12 20:05, identique |

Les envois de ce fichier et du README mis à jour, faits après sa rédaction, sont visibles dans l'onglet *Activity* et ne figurent pas dans les listes ci-dessus.
