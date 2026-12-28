"""Support stagiaire 016 : Big Data, comprendre MapReduce (et donc Spark)

Objectif  : savoir ce que font Hadoop et Spark quand les données ne tiennent pas sur un PC.
Prérequis : dictionnaires et fonctions.
Lancer    : python support_stagiaire_016_bigdata_mapreduce.py   (aucune installation)

POURQUOI
--------
On apprend souvent les commandes Spark sans savoir ce qui se passe derrière. Résultat : un
traitement qui dure des heures à cause d'un seul groupBy. Ici, on simule 3 machines en Python.

ARCHITECTURE
------------

    machine 1 [bloc 1] --> MAP --> COMBINER --+
                                              |   SHUFFLE         +--> REDUCE (clés A...)
    machine 2 [bloc 2] --> MAP --> COMBINER --+-- le réseau ------+
                                              |   (partie LENTE)  +--> REDUCE (clés B...)
    machine 3 [bloc 3] --> MAP --> COMBINER --+

    MAP       : transforme chaque ligne en paires (clé, valeur)
    COMBINER  : résume sur place, pour envoyer moins de données
    SHUFFLE   : envoie toutes les valeurs d'une même clé vers la même machine
    REDUCE    : calcule le résultat de chaque clé

    En Spark : map/filter restent sur place ; groupBy, join et distinct font un shuffle.
"""

from __future__ import annotations

import zlib
from collections import defaultdict
from typing import Callable

# (ville, température), déjà réparti sur 3 machines
BLOCS = [
    [("Casablanca", 20), ("Casablanca", 22), ("Casablanca", 24), ("Rabat", 18)],
    [("Rabat", 20), ("Marrakech", 35)],
    [("Casablanca", 30), ("Marrakech", 37), ("Marrakech", 39)],
]


def machine_de(cle: str, machines: int) -> int:
    """La même clé va toujours sur la même machine. (hash() change à chaque lancement, pas crc32.)"""
    return zlib.crc32(cle.encode()) % machines


def mapreduce(blocs: list[list], mapper: Callable, reducer: Callable, combiner: Callable | None = None,
              machines: int = 2) -> tuple[dict, int]:
    """Renvoie (résultat, nombre de paires envoyées sur le réseau)."""
    envoyees, reception = 0, [defaultdict(list) for _ in range(machines)]
    for bloc in blocs:  # en vrai, tous les blocs sont traités en même temps
        paires = [paire for ligne in bloc for paire in mapper(ligne)]
        if combiner:
            groupes = defaultdict(list)
            for cle, valeur in paires:
                groupes[cle].append(valeur)
            paires = [(cle, combiner(valeurs)) for cle, valeurs in groupes.items()]
        for cle, valeur in paires:  # SHUFFLE
            reception[machine_de(cle, machines)][cle].append(valeur)
            envoyees += 1
    resultat = {cle: reducer(valeurs) for machine in reception for cle, valeurs in machine.items()}
    return dict(sorted(resultat.items())), envoyees


def moyenne(valeurs: list[float]) -> float:
    return sum(valeurs) / len(valeurs)


# ── Pour une moyenne, on transporte (somme, nombre), jamais une moyenne ─────
def additionner(couples: list[tuple[float, int]]) -> tuple[float, int]:
    return sum(somme for somme, _ in couples), sum(nombre for _, nombre in couples)


def moyenne_finale(couples: list[tuple[float, int]]) -> float:
    somme, nombre = additionner(couples)
    return somme / nombre


# ── EXERCICE ────────────────────────────────────────────────────────────────
def maximum_par_ville(blocs: list[list]) -> tuple[dict, int]:
    """À TOI : la température maximale de chaque ville, avec mapreduce() et un combiner.

    Question : pourquoi le combiner max est-il correct, alors que moyenne ne l'était pas ?
    """
    raise NotImplementedError


def verifier_exercice() -> None:
    try:
        resultat, envoyees = maximum_par_ville(BLOCS)
        assert resultat == {"Casablanca": 30, "Marrakech": 39, "Rabat": 20}, "les maximums sont faux"
        assert envoyees == 6, "utilise un combiner : 6 paires suffisent au lieu de 9"
        print("Exercice : réussi !")
    except NotImplementedError:
        print("Exercice : à faire. Complète maximum_par_ville().")
    except (AssertionError, TypeError) as erreur:
        print(f"Exercice : pas encore. {erreur}")


def main() -> None:
    juste, sans = mapreduce(BLOCS, lambda ligne: [ligne], moyenne)
    print(f"Sans combiner          : {juste}   ({sans} paires sur le réseau)")

    faux, _ = mapreduce(BLOCS, lambda ligne: [ligne], moyenne, combiner=moyenne)
    print(f"Moyenne des moyennes   : {faux}   <- FAUX pour Casablanca")

    bon, avec = mapreduce(BLOCS, lambda ligne: [(ligne[0], (ligne[1], 1))], moyenne_finale, combiner=additionner)
    print(f"Combiner (somme, nb)   : {bon}   ({avec} paires)")
    assert bon == juste and faux != juste and (sans, avec) == (9, 6)

    # Avec beaucoup de données, le combiner change tout.
    gros = [[("Casablanca", i % 40) for i in range(10_000)] for _ in range(3)]
    _, lent = mapreduce(gros, lambda ligne: [ligne], max)
    _, rapide = mapreduce(gros, lambda ligne: [ligne], max, combiner=max)
    print(f"\n30 000 lignes d'une même ville : {lent} paires sans combiner, {rapide} avec.")
    print("Remarque : une seule clé = une seule machine qui travaille. C'est le « data skew ».\n")
    assert (lent, rapide) == (30_000, 3)
    verifier_exercice()


if __name__ == "__main__":
    main()

# À RETENIR
#   1. Le réseau (shuffle) coûte plus cher que le calcul : filtre et résume AVANT de grouper.
#   2. Une moyenne de moyennes est fausse dès que les groupes n'ont pas la même taille.
#   3. Quelques Go tiennent sur un PC : pandas ou DuckDB suffisent. Spark se justifie au-delà.
# EN ENTRETIEN : « Ton job Spark est lent, une tâche dure 10 fois plus que les autres. Pourquoi ? »
