# Rapprochement des commissions d’un courtier en assurance

Prototype pour l’offre **Data Analyst / Engineer** de Groupe SII à Nantes. La responsable de la clôture veut savoir combien les assureurs devaient verser, combien ils ont versé et quels dossiers méritent une relance.

Le cas couvre **douze mois et un million de lignes de base entièrement fictives**. Les trois sources sont 500 000 primes, 499 964 lignes de versement et 36 barèmes datés. Deux fichiers supplémentaires servent aux scénarios de recette.

## Aperçu de Power BI

[Consulter le rapport PDF illustré](Rapport%20du%20projet%20-%20Rapprochement%20courtier.pdf)

### Clôture mensuelle

![Commissions attendues et reçues, trop-perçus et montants échus à relancer](captures/cloture.png)

### Contrôles du flux

![Résultats du rejeu, du complément tardif et de la mise en quarantaine](captures/controles.png)

## Voir la démonstration

1. Lire le PDF **Rapport du projet - Rapprochement courtier.pdf** ou ouvrir les captures dans `captures/`.
2. Ouvrir **Commissions courtier - Clôture et contrôles.pbix** dans Power BI Desktop. La page **Clôture mensuelle** présente les montants d’octobre 2026 à l’arrêté du 30 novembre. Les filtres Assureur et Produit s’appliquent aux indicateurs, à la tendance et à l’extrait des relances.
3. La page **Contrôles du flux** montre les trois tests. Le contrat `CT-DEMO-001` passe de **90 € à 120 € reçus** après un versement tardif de 30 €. Le bordereau et la ligne de la référence inconnue restent visibles pour reprise.

## Indicateurs et règles de gestion

| Indicateur | Définition |
| --- | --- |
| Commission attendue | Prime × taux du barème de l’assureur et du produit, en vigueur à la date de la prime. Arrondi au centime, demi-centime vers le haut. |
| Commission reçue | Somme des paiements distincts appariés, dont la date de versement est au plus tard à l’arrêté. |
| Commission à relancer | Partie positive du solde après l’échéance. L’échéance fictive est le 20 du mois suivant. Le dossier passe en relance le lendemain. |
| Trop-perçu | Montant reçu au-delà de l’attendu, compté séparément par ligne de rapprochement. |
| Écart net | Attendu moins reçu. Il tient compte des écarts dans les deux sens. |

Le rapprochement se fait par assureur, référence du contrat, mois de commission et nature. Plusieurs versements distincts peuvent solder un même montant. La date de versement et le mois de commission sont deux notions différentes. Toutes les valeurs métier sont calculées en centimes entiers. Le périmètre se limite aux primes positives d’un courtier fictif et à leurs versements.

Les doublons identiques sont décomptés puis réduits à une seule ligne par paiement. Des versions incompatibles pour le même identifiant de versement sont mises en quarantaine. Le traitement bloque si une prime est invalide, si sa clé est ambiguë ou si elle ne correspond pas à exactement un barème. Une référence non appariée conserve son numéro de versement, son bordereau, sa ligne et son fichier.

## Refaire le calcul et les tests

Depuis le dossier extrait, avec **Python 3.13 et le JDK 17** dans l’environnement de commande. Installer PySpark, puis lancer `python recette.py` sous Linux ou macOS.

```bash
python -m pip install -r requirements.txt
python recette.py
```

Sous Windows, définir `JAVA_HOME` sur le JDK 17 et lancer `powershell -NoProfile -File .\windows\recette.ps1` après installation de PySpark. Cette commande compile l’adaptateur de fichiers locaux à partir du code fourni. Il utilise les ACL héritées du dossier Windows et permet la lecture et l’écriture Parquet sans installer d’extension native Hadoop. Spark utilise un port de boucle locale pour communiquer avec Python.

Tout est calculé dans Spark et chaque exécution écrit son propre dossier sous `sorties/`. Le script y dépose les faits Parquet partitionnés par mois, un agrégat, la quarantaine, le journal, les résultats des contrôles et l’état BI. Les requêtes de `sql/controles.sql` contrôlent notamment l’unicité et la conservation des montants.

Les données sont déjà fournies dans `donnees/`. `python generer.py --sortie donnees-regeneres` régénère une copie déterministe pour inspection. Les CSV restent compressés et sont lus directement par Spark. Les fichiers `resultats/evaluation.json` et `resultats/etat-bi.json` contiennent les résultats livrés avec le rapport.

### Critères d’acceptation

| User story | Critère testé |
| --- | --- |
| Rejouer le bordereau d’octobre | Le deuxième chargement de toutes ses lignes ne change aucun grain de rapprochement et ne change aucun montant reçu. |
| Intégrer un complément tardif | Le contrat reste en attente avant l’échéance, passe en relance à 30 €, puis est rapproché après le complément. Octobre gagne 30 € reçus et perd 30 € à relancer. |
| Isoler un contrat inconnu | Le versement de 43 € est absent des totaux. La quarantaine identifie le fichier, le bordereau, la ligne et le motif. |

Le PBIX contient les données de démonstration. Après une nouvelle recette, utiliser **Accueil → Transformer les données → Modifier les paramètres** dans Power BI Desktop. Renseigner le chemin complet du nouveau `etat-bi.json` dans `FichierEtatBI` et actualiser les tables.

## Parcours AWS

Le script `pipeline.py` est l’entrée commune. Le parcours AWS utilise **S3 → Glue 6.0 (Spark 4.1.1) → Parquet → Athena**. Le job écrit un préfixe par exécution. Le journal renseigné en dernier identifie une sortie complète.

`aws/lancer.py` utilise un profil AWS connecté et un bucket S3 et un rôle Glue existants dans la région de déploiement. L’appelant doit pouvoir utiliser ce rôle, déposer les fichiers, créer et démarrer le job. Le rôle doit permettre au job de lire les entrées, d’écrire sous le préfixe du projet et de journaliser son activité. S3 et Glue sont des services facturables.

```bash
python -m pip install boto3
python aws/lancer.py --profil demo --region REGION --bucket BUCKET --role ARN_DU_ROLE
```

Dans Athena, reprendre le préfixe de sortie affiché par le job et remplacer `__RUN_S3__` dans `sql/athena.sql` avant d’exécuter les instructions. Le filtre `mois` limite le périmètre analysé. Pour un deuxième instantané, créer une table distincte ou mettre à jour le chemin de la table dédiée.

La recette locale a vérifié le pipeline PySpark et les requêtes de contrôle SQL sur les fichiers Parquet relus. Elle fournit les chiffres du PBIX. Le lancement sur Glue et l’exécution dans Athena restent à valider.

Références techniques [AWS Glue et S3](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-connect-s3-home.html), [versions de Glue](https://docs.aws.amazon.com/glue/latest/dg/release-notes.html), [Athena et Glue Data Catalog](https://docs.aws.amazon.com/athena/latest/ug/data-sources-glue.html).
