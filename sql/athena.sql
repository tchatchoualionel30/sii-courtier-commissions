-- Dans Athena, remplacer __RUN_S3__ par le préfixe de sortie du lot, sans barre finale.
-- Exécuter les instructions séparément. Utiliser une base dédiée avec les droits du projet.
CREATE DATABASE IF NOT EXISTS sii_demo;

CREATE EXTERNAL TABLE IF NOT EXISTS sii_demo.rapprochement (
    assureur string,
    contrat string,
    nature string,
    produit string,
    date_prime date,
    prime_centimes bigint,
    taux_pb int,
    attendu_centimes bigint,
    echeance date,
    recu_centimes bigint,
    nb_versements bigint,
    dernier_versement date,
    dernier_bordereau string,
    ecart_centimes bigint,
    retard_jours int,
    statut string,
    a_relancer_centimes bigint,
    trop_percu_centimes bigint,
    arrete date
)
PARTITIONED BY (mois string)
STORED AS PARQUET
LOCATION '__RUN_S3__/rapprochement/'
TBLPROPERTIES (
    'projection.enabled'='true',
    'projection.mois.type'='date',
    'projection.mois.range'='2025-11,2026-10',
    'projection.mois.format'='yyyy-MM',
    'projection.mois.interval'='1',
    'projection.mois.interval.unit'='MONTHS',
    'storage.location.template'='__RUN_S3__/rapprochement/mois=${mois}/'
);

SELECT mois, assureur, COUNT(*) AS primes,
       SUM(attendu_centimes) / DECIMAL '100.00' AS attendu_eur,
       SUM(recu_centimes) / DECIMAL '100.00' AS recu_eur,
       SUM(a_relancer_centimes) / DECIMAL '100.00' AS a_relancer_eur,
       SUM(trop_percu_centimes) / DECIMAL '100.00' AS trop_percu_eur
FROM sii_demo.rapprochement
WHERE mois = '2026-10'
GROUP BY mois, assureur
ORDER BY a_relancer_eur DESC;

SELECT assureur, contrat, nature, echeance, dernier_bordereau, a_relancer_centimes, statut
FROM sii_demo.rapprochement
WHERE mois = '2026-10' AND contrat = 'CT-DEMO-001';
