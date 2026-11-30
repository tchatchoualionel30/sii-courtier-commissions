-- Contrôle exécuté par recette.py contre la vue Spark issue des Parquet écrits.
SELECT mois,
       COUNT(*) AS lignes,
       COUNT(DISTINCT struct(assureur, contrat, mois, nature)) AS grains_distincts,
       SUM(attendu_centimes) AS attendu_centimes,
       SUM(recu_centimes) AS recu_centimes,
       SUM(ecart_centimes) AS net_centimes,
       SUM(a_relancer_centimes) AS a_relancer_centimes,
       SUM(trop_percu_centimes) AS trop_percu_centimes,
       SUM(CASE WHEN ecart_centimes <> (attendu_centimes - recu_centimes)
                 OR a_relancer_centimes <> CASE WHEN statut = 'À relancer' THEN ecart_centimes ELSE 0 END
                 OR (statut = 'À relancer' AND (ecart_centimes <= 0 OR arrete <= echeance))
                THEN 1 ELSE 0 END) AS incoherences
FROM rapprochement_verifie
GROUP BY mois
ORDER BY mois
