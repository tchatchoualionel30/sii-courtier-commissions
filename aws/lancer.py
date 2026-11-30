"""Déploie et attend un job Glue dans un bucket et un rôle IAM déjà provisionnés."""

import argparse
import json
from datetime import date
from pathlib import Path
from time import sleep
from uuid import uuid4

import boto3


PROJET = Path(__file__).resolve().parents[1]
FIN = {"SUCCEEDED", "FAILED", "ERROR", "TIMEOUT", "STOPPED", "EXPIRED"}


def lancer(args):
    session = boto3.Session(profile_name=args.profil, region_name=args.region)
    if not session.get_credentials():
        raise SystemExit("Session AWS indisponible. Connectez un profil avant le lancement.")
    session.client("sts").get_caller_identity()
    s3, glue = session.client("s3"), session.client("glue")
    s3.head_bucket(Bucket=args.bucket)
    run = "sii-courtier-" + uuid4().hex[:12]
    cle = f"{args.prefixe.strip('/')}/{run}"
    uri = f"s3://{args.bucket}/{cle}"
    script = f"{cle}/code/pipeline.py"
    base = args.donnees / "base"
    fichiers = sorted(base.glob("*/*.csv.gz"))
    if not fichiers:
        raise SystemExit("Les fichiers de base sont absents. Utilisez le dossier donnees fourni.")
    for origine in fichiers:
        s3.upload_file(str(origine), args.bucket, f"{cle}/entrees/{origine.relative_to(base).as_posix()}")
    s3.upload_file(str(PROJET / "pipeline.py"), args.bucket, script)
    glue.create_job(
        Name=run, Role=args.role, GlueVersion="6.0", WorkerType="G.1X", NumberOfWorkers=2,
        Timeout=15, MaxRetries=0, ExecutionProperty={"MaxConcurrentRuns": 1},
        Command={"Name": "glueetl", "ScriptLocation": f"s3://{args.bucket}/{script}"},
        DefaultArguments={"--job-language": "python", "--job-bookmark-option": "job-bookmark-disable",
                          "--TempDir": f"{uri}/temp/", "--enable-metrics": "true"},
    )
    sortie = f"{uri}/sortie"
    job = glue.start_job_run(JobName=run, Arguments={"--entrees": f"{uri}/entrees", "--sortie": sortie, "--arrete": str(args.arrete)})
    identifiant = job["JobRunId"]
    print(json.dumps({"job": run, "run": identifiant, "sortie": sortie}), flush=True)
    etat_precedent = None
    while True:
        detail = glue.get_job_run(JobName=run, RunId=identifiant)["JobRun"]
        etat = detail["JobRunState"]
        if etat != etat_precedent:
            print(etat, flush=True)
            etat_precedent = etat
        if etat in FIN:
            if etat != "SUCCEEDED":
                raise SystemExit(detail.get("ErrorMessage", etat))
            # La présence du journal indique que le job a fini d'écrire ses tables.
            journal = s3.list_objects_v2(Bucket=args.bucket, Prefix=f"{cle}/sortie/journal/part-").get("Contents", [])
            if len(journal) != 1:
                raise SystemExit("Le manifeste de publication est manquant ou ambigu.")
            print(s3.get_object(Bucket=args.bucket, Key=journal[0]["Key"])["Body"].read().decode("utf-8"))
            return
        sleep(15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", required=True, help="Bucket de démonstration existant.")
    parser.add_argument("--role", required=True, help="ARN du rôle existant que le job Glue utilisera.")
    parser.add_argument("--region", required=True)
    parser.add_argument("--profil")
    parser.add_argument("--prefixe", default="demonstrations")
    parser.add_argument("--donnees", type=Path, default=PROJET / "donnees")
    parser.add_argument("--arrete", type=date.fromisoformat, default=date(2026, 11, 30))
    lancer(parser.parse_args())
