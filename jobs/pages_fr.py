import argparse
from datetime import datetime
from operator import add
from pathlib import Path

from pyspark import SparkContext, StorageLevel

def extraire_vues(lignes):
    for ligne in lignes:
        champs = ligne.split()
        if len(champs) != 4:
            continue

        projet, titre, vues, _ = champs
        if projet in {"fr", "fr.m"} and titre != "-" and ":" not in titre:
            yield titre, int(vues)


def vues_par_nombre_de_mots(page):
    titre, vues = page
    nombre_mots = sum(1 for mot in titre.split("_") if mot)
    return nombre_mots, vues


def main():
    parser = argparse.ArgumentParser(description="Analyse des pages vues de Wikipédia FR")
    parser.add_argument("jour", help="Date au format AAAAMMJJ")
    date = parser.parse_args().jour
    try:
        if len(date) != 8 or not date.isascii() or not date.isdecimal():
            raise ValueError
        datetime.strptime(date, "%Y%m%d")
    except ValueError:
        parser.error("jour doit être une date valide au format AAAAMMJJ")

    dossier = Path(__file__).resolve().parents[1] / "data" / "pageviews" / date
    fichiers = [
        str(dossier / f"pageviews-{date}-{heure:02d}0000.gz")
        for heure in range(24)
    ]

    with SparkContext(appName=f"Pages vues Wikipédia FR {date}") as spark:
        spark.setLogLevel("WARN")
        lignes = spark.textFile(",".join(fichiers))
        vues_par_page = (
            lignes.mapPartitions(extraire_vues)
            .reduceByKey(add)
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        nombre_pages = vues_par_page.count()
        total_vues = vues_par_page.values().sum()
        top_articles = vues_par_page.takeOrdered(10, key=lambda page: (-page[1], page[0]))
        vues_par_groupe = (
            vues_par_page.map(vues_par_nombre_de_mots)
            .reduceByKey(add)
            .collect()
        )

        print(f"Q1 — {nombre_pages} pages distinctes")
        print(f"Q2 — {total_vues} vues au total")
        print("Q3 — Les 10 articles les plus vus")
        for rang, (titre, vues) in enumerate(top_articles, start=1):
            print(f"{rang:2d}. {titre} — {vues} vues")
        print("Q4 — Vues par nombre de mots dans le titre")
        for nombre_mots, vues in sorted(vues_par_groupe):
            print(f"{nombre_mots} mot(s) — {vues} vues")


if __name__ == "__main__":
    main()
