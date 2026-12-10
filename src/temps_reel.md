
## Détection au moment du paiement (`src/temps_reel.py`)
Dans `fraud_pipeline.py`, la règle rafale compte aussi les achats qui suivent (± 10 min) et la règle montant compare à la médiane de toutes les transactions de la carte, futures comprises : elles détectent après coup. `src/temps_reel.py` recalcule les trois règles avec le passé seulement (rafale sur les 10 minutes précédentes, médiane des achats précédents avec au moins 5 achats d'historique) et compare les deux versions contre `labels.csv`.

Lancement : `BASE=s3a://$LAB_BUCKET_NAME python src/temps_reel.py` (ou `BASE=data` : sans silver, le nettoyage est refait depuis `bronze/transactions.csv`). Résultats : `evidence/resultats_temps_reel.txt`.

| score >= 1 | fenêtres centrées | temps réel, seuil 5 | temps réel, seuil 3 | temps réel, seuil 2 |
|---|---|---|---|---|
| alertes | 597 | 312 | 434 | 647 |
| rappel | 1,000 | 0,444 | 0,696 | 0,819 |
| précision | 0,804 | 0,683 | 0,770 | 0,607 |
| coût (5 € / 100 €) | 585 € | 27 195 € | 15 100 € | 9 970 € |

En temps réel, une rafale frauduleuse de 6 achats n'est signalée qu'au 5e : 4 achats passent avant la première alerte. Les montants anormaux tombent à 52/80 (pas assez d'historique ou médiane encore basse). Baisser le seuil rafale à 3 divise le coût par 1,8 et garde la précision de la règle rafale à 0,996 ; un seuil de 2 donne le coût le plus bas mais 161 fausses alertes rafale.
