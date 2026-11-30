"""Génère le corpus reproductible. Les trois sources de base totalisent 1 000 000 lignes."""

import argparse
import csv
import gzip
import io
import json
from contextlib import ExitStack, contextmanager
from datetime import date
from pathlib import Path
from random import Random


MOIS = [f"2025-{m:02d}" for m in (11, 12)] + [f"2026-{m:02d}" for m in range(1, 11)]
ASSUREURS = [f"ASR-{i:02d}" for i in range(1, 7)]
PRODUITS = ["Auto", "Habitation", "Professionnelle"]
PRIMES = 500_000
BAREMES = 36
DOUBLONS = 480
VERSEMENTS = 1_000_000 - PRIMES - BAREMES
CIBLE = MOIS[-1]
DEMO = "CT-DEMO-001"
PRIME_COLS = ("assureur", "contrat", "mois", "nature", "produit", "date_prime", "prime_centimes")
VERSEMENT_COLS = ("assureur", "versement_id", "contrat", "mois", "nature", "date_versement", "verse_centimes", "bordereau", "ligne")
TAUX_COLS = ("assureur", "produit", "debut", "fin_exclue", "taux_pb")


@contextmanager
def csv_gzip(path, cols):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0, compresslevel=5) as gz:
        with io.TextIOWrapper(gz, encoding="utf-8", newline="") as txt:
            writer = csv.writer(txt, lineterminator="\n")
            writer.writerow(cols)
            yield writer


def taux(assureur, produit, second_bareme):
    return 1_200 + 65 * (ASSUREURS.index(assureur) - PRODUITS.index(produit)) + (35 if not second_bareme else 0)


def mois_suivant(mois):
    annee, numero = map(int, mois.split("-"))
    return f"{annee + (numero == 12):04d}-{numero % 12 + 1:02d}"


def versements_cas(dossier, slug, ligne):
    with csv_gzip(dossier / "scenarios" / slug / f"{slug}.csv.gz", VERSEMENT_COLS) as writer:
        writer.writerow(ligne)


def generer(dossier):
    rng = Random(20261130)
    base = dossier / "base"
    with csv_gzip(base / "baremes" / "taux.csv.gz", TAUX_COLS) as writer:
        for assureur in ASSUREURS:
            for produit in PRODUITS:
                writer.writerow((assureur, produit, "2025-11-01", "2026-05-01", taux(assureur, produit, False)))
                writer.writerow((assureur, produit, "2026-05-01", "2026-11-01", taux(assureur, produit, True)))

    initial = (ASSUREURS[0], "V-DEMO-090", DEMO, CIBLE, "Affaire nouvelle", "2026-11-12", 9_000, "BF-DEMO-INITIAL", 1)
    complement = (ASSUREURS[0], "V-DEMO-030", DEMO, CIBLE, "Affaire nouvelle", "2026-12-02", 3_000, "BF-DEMO-COMPLEMENT", 1)
    inconnu = (ASSUREURS[0], "V-ORPHELIN-001", "CT-INCONNU-001", CIBLE, "Affaire nouvelle", "2026-11-13", 4_300, "BF-DEMO-ORPHELIN", 1)
    versements_cas(dossier, "complement", complement)
    versements_cas(dossier, "inconnu", inconnu)
    lignes_versement = {mois: 0 for mois in MOIS}
    lignes_prime = {mois: 0 for mois in MOIS}
    echantillon_doublons = []
    seconds_a_creer = VERSEMENTS - (PRIMES - (PRIMES - 1) // 25) - DOUBLONS
    with ExitStack() as stack:
        primes = {mois: stack.enter_context(csv_gzip(base / "primes" / f"part-{mois}.csv.gz", PRIME_COLS)) for mois in MOIS}
        versements = {mois: stack.enter_context(csv_gzip(base / "versements" / f"part-{mois}.csv.gz", VERSEMENT_COLS)) for mois in MOIS}
        primes[CIBLE].writerow((ASSUREURS[0], DEMO, CIBLE, "Affaire nouvelle", "Auto", "2026-10-10", 100_000))
        versements[CIBLE].writerow(initial)
        lignes_prime[CIBLE] += 1
        lignes_versement[CIBLE] += 1

        def payer(mois, assureur, contrat, nature, id_versement, jour, montant):
            bordereau = f"BF-{mois}-{assureur}"
            ligne = (assureur, id_versement, contrat, mois, nature, f"{mois_suivant(mois)}-{jour:02d}",
                     montant, bordereau, lignes_versement[mois] + 1)
            versements[mois].writerow(ligne)
            lignes_versement[mois] += 1
            if len(echantillon_doublons) < DOUBLONS:
                echantillon_doublons.append(ligne)

        for i in range(1, PRIMES):
            mois = MOIS[i % len(MOIS)]
            assureur = rng.choice(ASSUREURS)
            produit = rng.choice(PRODUITS)
            nature = "Renouvellement" if i % 4 else "Affaire nouvelle"
            # Une même référence peut réapparaître dans un autre mois.
            contrat = f"CT-{i % 150_001:06d}"
            prime = rng.randrange(20_000, 300_001)
            jour_prime = rng.randrange(1, 29)
            primes[mois].writerow((assureur, contrat, mois, nature, produit, f"{mois}-{jour_prime:02d}", prime))
            lignes_prime[mois] += 1
            if i % 25 == 0:
                continue
            attendu = (prime * taux(assureur, produit, mois >= "2026-05") + 5_000) // 10_000
            jour_paiement = rng.randrange(5, 23)
            if seconds_a_creer and i % 23 == 1:
                premier = attendu * 3 // 5
                payer(mois, assureur, contrat, nature, f"V-{i:07d}-1", 7, premier)
                payer(mois, assureur, contrat, nature, f"V-{i:07d}-2", 19, attendu - premier)
                seconds_a_creer -= 1
                continue
            if i % 113 == 0 or (mois == CIBLE and assureur == "ASR-03" and i % 7 == 0):
                montant = attendu * 3 // 4
            elif i % 251 == 0:
                montant = attendu + 900
            else:
                montant = attendu
            payer(mois, assureur, contrat, nature, f"V-{i:07d}-1", jour_paiement, montant)

        assert seconds_a_creer == 0
        for ligne in echantillon_doublons:
            mois = ligne[3]
            versements[mois].writerow(ligne)
            lignes_versement[mois] += 1

    assert sum(lignes_prime.values()) == PRIMES
    assert sum(lignes_versement.values()) == VERSEMENTS
    manifest = {
        "graine": 20261130, "mois": MOIS, "cible": CIBLE, "arrete_initial": "2026-11-30",
        "arrete_apres_complement": "2026-12-03", "sources": {"primes": PRIMES, "versements": VERSEMENTS, "baremes": BAREMES},
        "total": PRIMES + VERSEMENTS + BAREMES, "doublons_exacts_injectes": DOUBLONS,
        "primes_par_mois": lignes_prime, "versements_par_mois": lignes_versement,
        "reference_demo": DEMO, "echeance_demo": f"{mois_suivant(CIBLE)}-20",
    }
    (dossier / "simulation.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return manifest


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--sortie", type=Path, default=Path("donnees"))
    args = cli.parse_args()
    etat = generer(args.sortie)
    print(f"{etat['total']:,} lignes de base, {len(MOIS)} mois, deux fichiers de scénario complémentaires.")
