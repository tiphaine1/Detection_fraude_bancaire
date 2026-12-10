"""Compare les règles (réglage final) avec des fenêtres centrées et limitées au passé.

Usage (racine du dépôt) : BASE=data python src/compare_passe.py
Affiche alertes, VP, FP, précision, rappel, f1 et coût pour passe_seulement=False puis True.
"""
import os, sys
sys.path.insert(0, 'src')
from pyspark.sql import functions as F
from regles import REGLAGES, ajoute_regles
from spark_session import get_spark
B = os.environ.get('BASE', 'data')
s = get_spark('compare-passe')
s.sparkContext.setLogLevel('ERROR')
silver = s.read.parquet(f'{B}/silver/transactions')
lab = (s.read.csv(f'{B}/bronze/labels.csv', header=True).withColumn('tx_id', F.col('tx_id').cast('int')).withColumn('vf', F.lit(1)))
DET = [('rafale', 'r_rafale = 1'), ('voyage', 'r_voyage = 1'), ('montant', 'r_montant = 1'), ('rond', 'r_rond = 1'), ('score>=1', 'score >= 1'), ('score>=2', 'score >= 2')]
for p in (False, True):
    ev = ajoute_regles(silver, *REGLAGES['final'], passe_seulement=p).join(lab, 'tx_id', 'left').fillna(0, ['vf']).cache()
    tot = ev.agg(F.sum('vf')).first()[0]
    print('RESULTAT passe_seulement=%s fraudes=%d' % (p, tot))
    for nom, c in DET:
        n, vp = ev.filter(c).agg(F.count('*'), F.sum('vf')).first()
        vp = int(vp or 0)
        pr = round(vp / n, 3) if n else 0.0
        ra = round(vp / tot, 3)
        f1 = round(2 * pr * ra / (pr + ra), 3) if vp else 0.0
        print('RESULTAT', p, nom, n, vp, n - vp, pr, ra, f1, 5 * (n - vp) + 100 * (tot - vp))
    for r in ev.filter('vf = 1').groupBy('fraud_type').agg(F.count('*').alias('n'), F.sum('r_rafale').alias('rafale'), F.sum('r_rond').alias('rond'), F.sum((F.col('score') >= 1).cast('int')).alias('s1')).orderBy('fraud_type').collect():
        print('TYPE', p, r['fraud_type'], r['n'], r['rafale'], r['rond'], r['s1'])
