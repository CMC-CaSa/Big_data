"""Support stagiaire 018 : Big Data, un ETL que l'on peut relancer sans danger

Objectif  : charger des données chaque nuit, et pouvoir recommencer après un problème.
Prérequis : supports 002 et 005, bases de SQL.
Lancer    : python support_stagiaire_018_bigdata_etl_fiable.py   (aucune installation)

POURQUOI
--------
Un traitement nocturne échouera un jour. La vraie question est : peut-on le relancer sans
doubler le chiffre d'affaires ? Ce support utilise SQLite, présent dans Python, mais la
méthode est la même avec PostgreSQL, Spark ou BigQuery, orchestrés par Airflow.

ARCHITECTURE : les trois couches d'un lac de données
----------------------------------------------------

    fichier du jour --> [ BRONZE ] ------> [ ARGENT ] ---------> [ OR ]
                        copie exacte,      typé, contrôlé,       agrégé, prêt pour
                        jamais modifiée    sans doublon          Power BI ou un modèle
                                               |
                                               +--> [ REJETS ] + la raison

    Règle d'or : pour un jour donné, on REMPLACE les données, on n'ajoute pas.
                 supprimer(jour) + insérer(jour), dans UNE SEULE transaction.
"""

from __future__ import annotations

import sqlite3

SCHEMA = """
CREATE TABLE bronze (jour TEXT, id TEXT, ville TEXT, montant TEXT);
CREATE TABLE argent (jour TEXT, id TEXT, ville TEXT, montant REAL CHECK (montant > 0), PRIMARY KEY (jour, id));
CREATE TABLE rejets (jour TEXT, id TEXT, raison TEXT);
CREATE TABLE gold   (jour TEXT, ville TEXT, total REAL, ventes INTEGER, PRIMARY KEY (jour, ville));
"""

FICHIER_DU_JOUR = [
    {"id": "v1", "ville": "Casablanca", "montant": "100"},
    {"id": "v2", "ville": "Rabat", "montant": "50.5"},
    {"id": "v2", "ville": "Rabat", "montant": "50.5"},  # doublon
    {"id": "v3", "ville": "Casablanca", "montant": "abc"},  # illisible
    {"id": "v4", "ville": "", "montant": "30"},  # ville manquante
    {"id": "v5", "ville": "Casablanca", "montant": "200"},
]


def raison_du_rejet(ligne: dict, deja_vus: set[str]) -> str | None:
    if ligne["id"] in deja_vus:
        return "doublon"
    if not ligne["ville"]:
        return "ville manquante"
    try:
        return None if float(ligne["montant"]) > 0 else "montant négatif ou nul"
    except ValueError:
        return "montant illisible"


def charger(base: sqlite3.Connection, jour: str, lignes: list[dict]) -> dict[str, int]:
    """Charge un jour entier : tout passe, ou rien ne change."""
    with base:  # ouvre une transaction : validée à la fin, annulée si une erreur arrive
        for table in ("bronze", "argent", "rejets", "gold"):  # noms fixes, écrits dans CE code
            base.execute(f"DELETE FROM {table} WHERE jour = ?", (jour,))

        deja_vus: set[str] = set()
        for ligne in lignes:
            # Les ? protègent des injections SQL. Ne colle jamais une donnée dans la requête.
            base.execute("INSERT INTO bronze VALUES (?, ?, ?, ?)", (jour, ligne["id"], ligne["ville"], ligne["montant"]))
            raison = raison_du_rejet(ligne, deja_vus)
            if raison:
                base.execute("INSERT INTO rejets VALUES (?, ?, ?)", (jour, ligne["id"], raison))
                continue
            deja_vus.add(ligne["id"])
            propre = (jour, ligne["id"], ligne["ville"], float(ligne["montant"]))
            base.execute("INSERT INTO argent VALUES (?, ?, ?, ?)", propre)

        base.execute(
            "INSERT INTO gold SELECT jour, ville, SUM(montant), COUNT(*) FROM argent WHERE jour = ? GROUP BY jour, ville",
            (jour,),
        )
        bilan = {table: base.execute(f"SELECT COUNT(*) FROM {table} WHERE jour = ?", (jour,)).fetchone()[0]
                 for table in ("bronze", "argent", "rejets")}
        # Contrôle final : chaque ligne reçue est soit acceptée, soit rejetée avec une raison.
        if bilan["bronze"] != bilan["argent"] + bilan["rejets"]:
            raise RuntimeError(f"lignes perdues : {bilan}")
    return bilan


# ── EXERCICE ────────────────────────────────────────────────────────────────
def total_de_la_ville(base: sqlite3.Connection, ville: str) -> float:
    """À TOI : le total de TOUS les jours pour une ville, lu dans la table gold.

    0.0 si la ville n'existe pas. Utilise un « ? » dans la requête, jamais une f-string.
    """
    raise NotImplementedError


def verifier_exercice(base: sqlite3.Connection) -> None:
    try:
        assert total_de_la_ville(base, "Casablanca") == 300, "Casablanca doit donner 300"
        assert total_de_la_ville(base, "Atlantide") == 0.0, "ville inconnue : 0.0 (pas None)"
        assert total_de_la_ville(base, "x' OR '1'='1") == 0.0, "ta requête accepte une injection SQL !"
        print("Exercice : réussi !")
    except NotImplementedError:
        print("Exercice : à faire. Complète total_de_la_ville().")
    except (AssertionError, TypeError, sqlite3.Error) as erreur:
        print(f"Exercice : pas encore. {erreur}")


def main() -> None:
    base = sqlite3.connect(":memory:")
    base.executescript(SCHEMA)

    print("1er lancement :", charger(base, "2026-01-05", FICHIER_DU_JOUR))
    premier = base.execute("SELECT * FROM gold ORDER BY ville").fetchall()
    print("2e lancement  :", charger(base, "2026-01-05", FICHIER_DU_JOUR), "(même jour, relancé)")
    assert base.execute("SELECT * FROM gold ORDER BY ville").fetchall() == premier  # rien n'a doublé

    try:  # une ligne sans « id » fait échouer le chargement au milieu
        charger(base, "2026-01-05", [FICHIER_DU_JOUR[0], {"ville": "Fès", "montant": "1"}])
    except KeyError:
        print("3e lancement  : échec au milieu, la transaction est annulée")
    assert base.execute("SELECT * FROM gold ORDER BY ville").fetchall() == premier  # données intactes

    print("\nCouche OR :")
    for _, ville, total, ventes in premier:
        print(f"  {ville:<12} {total:>7.2f} DH  ({ventes} ventes)")
    print("Rejets :", base.execute("SELECT id, raison FROM rejets").fetchall(), "\n")
    verifier_exercice(base)
    base.close()


if __name__ == "__main__":
    main()

# À RETENIR
#   1. Relancer un traitement doit donner le même résultat : teste-le toujours deux fois.
#   2. Garde les données brutes : si une règle était fausse, tu pourras tout recalculer.
#   3. Une ligne rejetée a une raison, et quelqu'un qui la regarde.
# EN ENTRETIEN : « Le traitement de cette nuit a planté à moitié. Que fais-tu ce matin ? »
