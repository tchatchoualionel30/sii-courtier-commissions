"""Rapprochement de commissions Spark. Même traitement en local et dans AWS Glue."""

import argparse
import json
import os
import re
from dataclasses import dataclass
from datetime import date

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F


CLES = ["assureur", "contrat", "mois", "nature"]
ID_VERSEMENT = ["assureur", "versement_id"]
PRIMES = "assureur string, contrat string, mois string, nature string, produit string, date_prime date, prime_centimes long"
VERSEMENTS = ("assureur string, versement_id string, contrat string, mois string, nature string, date_versement date, "
              "verse_centimes long, bordereau string, ligne int")
BAREMES = "assureur string, produit string, debut date, fin_exclue date, taux_pb int"
CHAMPS_VERSEMENT = ["assureur", "versement_id", "contrat", "mois", "nature", "date_versement", "verse_centimes", "bordereau", "ligne"]
QUARANTAINE = [*CHAMPS_VERSEMENT, "fichier", "motif", "occurrences"]


def ouvrir_spark(master=None):
    app = SparkSession.builder.appName("Rapprochement des commissions")
    if master:
        app = (app.master(master).config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "16")
               .config("spark.driver.bindAddress", "127.0.0.1"))
    spark = (app.config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def lire(spark, fichier, schema):
    return (spark.read.option("header", True).option("mode", "PERMISSIVE")
            .option("pathGlobFilter", "*.csv.gz").schema(schema).csv(fichier)
            .withColumn("fichier", F.regexp_extract(F.input_file_name(), r"([^/\\]+)$", 1)))


def cle_absente(champs):
    statut = F.lit(False)
    for k in champs:
        statut = statut | F.col(k).isNull() | (F.length(F.trim(k)) == 0)
    return statut


def lire_sources(spark, base, mois=None, ajouts=(), dupliquer=False):
    base = base.rstrip("/\\")
    suffixe = f"/part-{mois}.csv.gz" if mois else ""
    primes = lire(spark, f"{base}/primes{suffixe}", PRIMES)
    paiements = lire(spark, f"{base}/versements{suffixe}", VERSEMENTS)
    taux = lire(spark, f"{base}/baremes/taux.csv.gz", BAREMES)
    if dupliquer:
        paiements = paiements.unionByName(paiements)
    for ajout in ajouts:
        entree = lire(spark, ajout, VERSEMENTS)
        if mois and entree.where(F.col("mois").isNotNull() & (F.col("mois") != mois)).take(1):
            raise ValueError(f"Le complément contient une période hors de {mois}.")
        paiements = paiements.unionByName(entree)
    return primes, paiements, taux


@dataclass
class Rapprochement:
    faits: DataFrame
    quarantaine: DataFrame
    flux: dict
    caches: list

    def fermer(self):
        for cadre in self.caches:
            cadre.unpersist()


def executer(primes, paiements, taux, arrete):
    """Reconstruit un état à partir des entrées brutes. Les montants restent en centimes."""
    caches = []

    def cache(df):
        caches.append(df.persist(StorageLevel.MEMORY_AND_DISK))
        return df

    try:
        primes = cache(primes)
        paiements = cache(paiements)
        nb_primes = primes.count()
        nb_versements = paiements.count()
        nb_taux = taux.count()
        rate_invalide = cle_absente(["assureur", "produit"]) | F.col("debut").isNull() | F.col("fin_exclue").isNull() | (
            F.col("debut") >= F.col("fin_exclue")) | F.col("taux_pb").isNull() | ~F.col("taux_pb").between(0, 10_000)
        if nb_taux == 0 or taux.where(rate_invalide).take(1):
            raise ValueError("Barème absent ou invalide.")
        prime_invalide = (cle_absente(CLES + ["produit"]) | F.col("date_prime").isNull() |
                          F.col("prime_centimes").isNull() | (F.col("prime_centimes") <= 0) |
                          (F.date_format("date_prime", "yyyy-MM") != F.col("mois")))
        if primes.where(prime_invalide).take(1) or primes.groupBy(*CLES).count().where("count != 1").take(1):
            raise ValueError("Prime invalide ou clé métier non unique.")

        prime, tarif = primes.alias("p"), F.broadcast(taux).alias("b")
        rapproche = ((F.col("p.assureur") == F.col("b.assureur")) & (F.col("p.produit") == F.col("b.produit")) &
                     (F.col("p.date_prime") >= F.col("b.debut")) & (F.col("p.date_prime") < F.col("b.fin_exclue")))
        attendu = cache(prime.join(tarif, rapproche, "left")
                        .select("p.*", F.col("b.taux_pb").alias("taux_pb"))
                        .withColumn("attendu_centimes", F.round(F.col("prime_centimes").cast("decimal(21,0)") *
                                                               F.col("taux_pb") / 10_000, 0).cast("long"))
                        .withColumn("echeance", F.date_add(F.last_day("date_prime"), 20)))
        total_tarife = attendu.agg(F.count("*").alias("total"), F.count("taux_pb").alias("tarifes")).first()
        if total_tarife.total != nb_primes or total_tarife.tarifes != nb_primes:
            raise ValueError("Chaque prime doit correspondre à un seul barème daté.")

        invalide = (cle_absente(CLES + ["versement_id", "bordereau"]) | F.col("date_versement").isNull() |
                    F.col("verse_centimes").isNull() | (F.col("verse_centimes") <= 0) |
                    F.col("ligne").isNull() | (F.col("ligne") <= 0))
        structure = (paiements.where(invalide).withColumn("motif", F.lit("Champs de versement invalides"))
                     .withColumn("occurrences", F.lit(1).cast("long")))
        uniques = cache(paiements.where(~invalide).groupBy(*CHAMPS_VERSEMENT)
                        .agg(F.min("fichier").alias("fichier"), F.count("*").alias("occurrences")))
        repetitions = uniques.agg(F.sum(F.col("occurrences") - 1)).first()[0] or 0
        conflictuels = uniques.groupBy(*ID_VERSEMENT).count().where("count > 1").select(*ID_VERSEMENT)
        conflit = uniques.join(conflictuels, ID_VERSEMENT, "left_semi").withColumn("motif", F.lit("Clé de versement en conflit"))
        valides = uniques.join(conflictuels, ID_VERSEMENT, "left_anti")
        references = primes.select(*CLES)
        inconnus = valides.join(references, CLES, "left_anti").withColumn("motif", F.lit("Contrat ou période inconnus"))
        refus = cache(structure.select(*QUARANTAINE).unionByName(conflit.select(*QUARANTAINE))
                      .unionByName(inconnus.select(*QUARANTAINE)))
        apparies = valides.join(references, CLES, "left_semi").where(F.col("date_versement") <= F.lit(arrete))
        par_prime = apparies.groupBy(*CLES).agg(
            F.sum("verse_centimes").alias("recu_centimes"), F.count("*").alias("nb_versements"),
            F.max("date_versement").alias("dernier_versement"),
            F.max_by("bordereau", F.struct("date_versement", "versement_id")).alias("dernier_bordereau"),
        )
        faits = cache(attendu.where(F.col("date_prime") <= F.lit(arrete)).drop("fichier").join(par_prime, CLES, "left")
                      .fillna({"recu_centimes": 0, "nb_versements": 0})
                      .withColumn("ecart_centimes", F.col("attendu_centimes") - F.col("recu_centimes"))
                      .withColumn("retard_jours", F.datediff(F.lit(arrete), F.col("echeance")))
                      .withColumn("statut", F.when(F.col("ecart_centimes") == 0, "Rapprochée")
                                  .when(F.col("ecart_centimes") < 0, "Trop-perçu")
                                  .when(F.col("retard_jours") > 0, "À relancer").otherwise("En attente"))
                      .withColumn("a_relancer_centimes", F.when(F.col("statut") == "À relancer", F.col("ecart_centimes")).otherwise(0))
                      .withColumn("trop_percu_centimes", F.greatest(-F.col("ecart_centimes"), F.lit(0)))
                      .withColumn("arrete", F.lit(arrete)))
        recus_rejetes = refus.groupBy("motif").agg(F.count("*").alias("lignes"), F.sum("verse_centimes").alias("centimes"))
        flux = {"lignes_brutes": {"primes": nb_primes, "versements": nb_versements, "baremes": nb_taux},
                "doublons_ecartes": repetitions,
                "quarantaine": [r.asDict() for r in recus_rejetes.orderBy("motif").collect()]}
        return Rapprochement(faits, refus, flux, caches)
    except Exception:
        for cadre in caches:
            cadre.unpersist()
        raise


def indicateurs(spark, resultat):
    resultat.faits.createOrReplaceTempView("rapprochement")
    return spark.sql("""
        SELECT mois, assureur, produit, COUNT(*) AS primes,
               SUM(attendu_centimes) AS attendu_centimes, SUM(recu_centimes) AS recu_centimes,
               SUM(ecart_centimes) AS ecart_centimes, SUM(a_relancer_centimes) AS a_relancer_centimes,
               SUM(trop_percu_centimes) AS trop_percu_centimes,
               SUM(CASE WHEN statut = 'À relancer' THEN 1 ELSE 0 END) AS relances,
               SUM(CASE WHEN statut = 'Rapprochée' THEN 1 ELSE 0 END) AS rapprochees
        FROM rapprochement
        GROUP BY mois, assureur, produit
    """)


def publier(spark, resultat, sortie):
    """Écrit un instantané au chemin de cette exécution. Le manifeste est écrit en dernier."""
    sortie = sortie.rstrip("/\\")
    repartitions = 12 if not spark.sparkContext.master.startswith("local") else 6
    resultat.faits.repartition(repartitions, "mois").write.mode("errorifexists").partitionBy("mois").parquet(sortie + "/rapprochement")
    resultat.quarantaine.write.mode("errorifexists").parquet(sortie + "/quarantaine")
    indicateurs(spark, resultat).coalesce(2).write.mode("errorifexists").partitionBy("mois").parquet(sortie + "/indicateurs")
    charge = json.dumps(resultat.flux, ensure_ascii=False)
    # Le manifeste est un petit objet, écrit sans distribuer de données Python aux workers.
    spark.range(1).select(F.lit(charge).alias("value")).coalesce(1).write.mode("errorifexists").text(sortie + "/journal")


def arguments():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--entrees", required=True, help="Racine base contenant primes, versements et baremes.")
    cli.add_argument("--sortie", required=True, help="Préfixe vierge de l'exécution.")
    cli.add_argument("--arrete", required=True, type=date.fromisoformat)
    cli.add_argument("--mois", help="Recalcul ciblé du mois YYYY-MM.")
    cli.add_argument("--ajout", action="append", default=[])
    cli.add_argument("--local", action="store_true", help="Démarre Spark en local. À omettre dans Glue.")
    args, inconnus = cli.parse_known_args()
    if args.local and inconnus:
        cli.error(f"Arguments inconnus : {' '.join(inconnus)}")
    if args.mois and not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", args.mois):
        cli.error("Le mois doit être au format YYYY-MM.")
    return args


def main():
    args = arguments()
    spark = ouvrir_spark(os.environ.get("SII_SPARK_MASTER", "local[4]") if args.local else None)
    resultat = None
    try:
        resultat = executer(*lire_sources(spark, args.entrees, args.mois, args.ajout), args.arrete)
        publier(spark, resultat, args.sortie)
        print(json.dumps(resultat.flux, ensure_ascii=False))
    finally:
        if resultat:
            resultat.fermer()
        spark.stop()


if __name__ == "__main__":
    main()
