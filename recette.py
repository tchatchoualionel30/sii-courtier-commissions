"""Exécute le lot complet et les trois scénarios, puis exporte les indicateurs Power BI."""

import argparse
import json
from datetime import date
from pathlib import Path
from tempfile import mkdtemp
from time import perf_counter

from pyspark.sql import Window, functions as F

from pipeline import CLES, executer, indicateurs, lire_sources, ouvrir_spark, publier


PROJET = Path(__file__).resolve().parent
MOIS = "2026-10"
CONTRAT = "CT-DEMO-001"
INITIAL = date(2026, 11, 30)
APRES = date(2026, 12, 3)
VALEURS = [*CLES, "attendu_centimes", "recu_centimes", "a_relancer_centimes", "statut", "nb_versements"]


def verifier(condition, message):
    if not condition:
        raise AssertionError(message)


def ligne_demo(faits):
    lignes = faits.where(F.col("contrat") == CONTRAT).select(*VALEURS, "dernier_bordereau", "echeance", "arrete").collect()
    verifier(len(lignes) == 1, "Une seule ligne de rapprochement pour le contrat de démonstration.")
    return lignes[0].asDict()


def persist_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")


def fabriquer_bi(spark, resultat, controle, bilan):
    agregats = [r.asDict() for r in indicateurs(spark, resultat).orderBy("mois", "assureur", "produit").collect()]
    section = {"mois": MOIS, "periode": "Octobre 2026", "arrete": "30/11/2026"}
    echeances = Window.partitionBy("mois", "assureur", "produit").orderBy(F.desc("a_relancer_centimes"), "contrat", "nature")
    relances = (resultat.faits.where((F.col("statut") == "À relancer") & (F.col("mois") == MOIS))
                .withColumn("rang", F.row_number().over(echeances)).where(F.col("rang") <= 8)
                .select("assureur", "produit", "contrat", "echeance", "a_relancer_centimes", "rang",
                        F.coalesce("dernier_bordereau", F.lit("Sans versement")).alias("dernier_bordereau"),
                        (F.col("a_relancer_centimes") / 100).alias("montant"))
                .orderBy("assureur", "produit", "rang"))
    demo = bilan["cas_demo"]
    return {
        "Suivi": agregats, "Relances": [r.asDict() for r in relances.collect()],
        "Mois": [{"mois": m["mois"], "ordre": i} for i, m in enumerate(controle)],
        "Assureurs": [{"assureur": code} for code in sorted({r["assureur"] for r in agregats})],
        "Produits": [{"produit": nom} for nom in sorted({r["produit"] for r in agregats})],
        "Contexte": [section | {"lignes_brutes": sum(bilan["flux"]["lignes_brutes"].values()),
                                 "doublons": bilan["flux"]["doublons_ecartes"],
                                 "tests_reussis": sum(c["resultat"] == "Réussi" for c in bilan["scenarios"]),
                                 "rejeu_delta": bilan["rejeu"]["delta_recu_centimes"],
                                 "contrat": CONTRAT}],
        "Scenarios": bilan["scenarios"],
        "Trace": [{"ordre": i, "date": point["arrete"], "attendu_euros": point["attendu_centimes"] / 100,
                   "recu_euros": point["recu_centimes"] / 100,
                   "solde_euros": (point["attendu_centimes"] - point["recu_centimes"]) / 100, "statut": point["statut"]}
                  for i, point in enumerate(demo)],
        "Quarantaine": [r | {"montant": r["verse_centimes"] / 100} for r in bilan["lignes_quarantaine"]],
    }


def recette(donnees, sortie, master="local[4]", inclut_parquet=True):
    debut = perf_counter()
    spark = ouvrir_spark(master)
    base = None
    racine = (donnees / "base").as_uri()
    ajouts = donnees / "scenarios"
    complement = (ajouts / "complement" / "complement.csv.gz").as_uri()
    inconnu = (ajouts / "inconnu" / "inconnu.csv.gz").as_uri()
    man = json.loads((donnees / "simulation.json").read_text(encoding="utf-8"))
    try:
        base = executer(*lire_sources(spark, racine), INITIAL)
        verifier(base.flux["lignes_brutes"] == man["sources"], "Volumes bruts du manifeste.")
        verifier(base.flux["doublons_ecartes"] == man["doublons_exacts_injectes"], "Doublons de la base initiale.")
        verifier(base.flux["quarantaine"] == [], "Aucune anomalie de référence dans le lot initial.")
        if inclut_parquet:
            publier(spark, base, (sortie / "parquet").as_uri())
            faits_publies = spark.read.parquet((sortie / "parquet" / "rapprochement").as_uri())
        else:
            faits_publies = base.faits
        faits_publies.createOrReplaceTempView("rapprochement_verifie")
        controle = [r.asDict() for r in spark.sql((PROJET / "sql" / "controles.sql").read_text(encoding="utf-8")).collect()]
        verifier(len(controle) == 12 and sum(r["lignes"] for r in controle) == man["sources"]["primes"], "Couverture du rapprochement.")
        verifier(all(r["grains_distincts"] == r["lignes"] and r["incoherences"] == 0 and
                     r["attendu_centimes"] - r["recu_centimes"] == r["net_centimes"] for r in controle),
                 "Unicité et conservation des montants sur les douze mois.")
        octobre = next(m for m in controle if m["mois"] == MOIS)
        point_initial = ligne_demo(base.faits)
        verifier((point_initial["attendu_centimes"], point_initial["recu_centimes"], point_initial["statut"]) ==
                 (12_000, 9_000, "À relancer"), "Le contrat de démo a 30 € échus.")
        print("Lot complet contrôlé. Exécution du rejeu ciblé.", flush=True)

        double = executer(*lire_sources(spark, racine, MOIS, dupliquer=True), INITIAL)
        try:
            ref = base.faits.where(F.col("mois") == MOIS).select(*VALEURS)
            nouveau = double.faits.select(*VALEURS)
            ecarts = nouveau.exceptAll(ref).unionByName(ref.exceptAll(nouveau)).count()
            recu = double.faits.agg(F.sum("recu_centimes")).first()[0]
            verifier(ecarts == 0 and recu == octobre["recu_centimes"], "Un rejeu modifie le rapprochement.")
            verifier(double.flux["lignes_brutes"]["versements"] == 2 * man["versements_par_mois"][MOIS], "Rejeu de tout le bordereau du mois.")
            preuve_rejeu = {"rejouees": man["versements_par_mois"][MOIS], "grains_modifies": ecarts,
                            "delta_recu_centimes": recu - octobre["recu_centimes"], "doublons_ecartes": double.flux["doublons_ecartes"]}
        finally:
            double.fermer()
        print("Rejeu vérifié. Contrôle du complément et de la quarantaine.", flush=True)

        corrige = executer(*lire_sources(spark, racine, MOIS, [complement, inconnu]), APRES)
        try:
            point_apres = ligne_demo(corrige.faits)
            verifier((point_apres["attendu_centimes"], point_apres["recu_centimes"], point_apres["statut"], point_apres["nb_versements"]) ==
                     (12_000, 12_000, "Rapprochée", 2), "Le complément tardif doit solder le contrat.")
            gains = corrige.faits.agg(F.sum("recu_centimes"), F.sum("attendu_centimes"), F.sum("a_relancer_centimes")).first()
            verifier(gains[0] - octobre["recu_centimes"] == 3_000 and gains[1] == octobre["attendu_centimes"] and
                     octobre["a_relancer_centimes"] - gains[2] == 3_000, "Le complément est la seule évolution financière du mois.")
            quarantaine = [r.asDict() for r in corrige.quarantaine.orderBy("versement_id").collect()]
            verifier(len(quarantaine) == 1, "Un versement doit être isolé.")
            offre = quarantaine[0]
            verifier((offre["versement_id"], offre["contrat"], offre["verse_centimes"], offre["bordereau"], offre["ligne"], offre["motif"]) ==
                     ("V-ORPHELIN-001", "CT-INCONNU-001", 4_300, "BF-DEMO-ORPHELIN", 1, "Contrat ou période inconnus"),
                     "La quarantaine conserve le motif et la ligne source.")
        finally:
            corrige.fermer()
        p, v, t = lire_sources(spark, racine, MOIS, [complement])
        avant_echeance = executer(p.where(F.col("contrat") == CONTRAT), v.where(F.col("contrat") == CONTRAT), t, date(2026, 11, 19))
        try:
            point_avant = ligne_demo(avant_echeance.faits)
            verifier((point_avant["recu_centimes"], point_avant["statut"], point_avant["a_relancer_centimes"]) ==
                     (9_000, "En attente", 0), "Le solde avant échéance reste en attente et le futur versement est ignoré.")
        finally:
            avant_echeance.fermer()

        scenarios = [
            {"ordre": 1, "scenario": "Rejeu du mois", "preuve": f"{preuve_rejeu['rejouees']:,} lignes relues · 0 écart modifié".replace(",", " "), "resultat": "Réussi"},
            {"ordre": 2, "scenario": "Complément tardif", "preuve": "30 € reçus · le contrat est soldé", "resultat": "Réussi"},
            {"ordre": 3, "scenario": "Contrat inconnu", "preuve": "43 € isolés · bordereau et ligne tracés", "resultat": "Réussi"},
        ]
        bilan = {"moteur": spark.version, "mode": master, "controle_sur_parquet": inclut_parquet, "flux": base.flux,
                 "controle_mensuel": controle, "scenarios": scenarios, "rejeu": preuve_rejeu,
                 "cas_demo": [point_avant, point_initial, point_apres], "lignes_quarantaine": quarantaine}
        persist_json(sortie / "etat-bi.json", fabriquer_bi(spark, base, controle, bilan))
        bilan["duree_secondes"] = round(perf_counter() - debut, 1)
        persist_json(sortie / "evaluation.json", bilan)
        print(f"3 scénarios réussis sous Spark {spark.version}. Exports : {sortie}", flush=True)
    finally:
        if base:
            base.fermer()
        spark.stop()


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--donnees", type=Path, default=PROJET / "donnees")
    cli.add_argument("--sorties", type=Path, default=PROJET / "sorties")
    cli.add_argument("--master", default="local[4]")
    cli.add_argument("--sans-ecriture-parquet", action="store_true", help="Réservé au diagnostic du moteur Hadoop local.")
    args = cli.parse_args()
    args.sorties.mkdir(parents=True, exist_ok=True)
    cible = Path(mkdtemp(prefix="sii-", dir=args.sorties.resolve()))
    recette(args.donnees.resolve(), cible, args.master, not args.sans_ecriture_parquet)
