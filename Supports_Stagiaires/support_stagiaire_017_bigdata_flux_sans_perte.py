"""Support stagiaire 017 : Big Data, traiter un flux Kafka sans rien perdre

Objectif  : comprendre les offsets, et choisir entre « perdre » et « traiter deux fois ».
Prérequis : supports 002 et 003.
Lancer    : python support_stagiaire_017_bigdata_flux_sans_perte.py   (aucune installation)

POURQUOI
--------
Dans un vrai projet de l'organisation, tuer le programme au mauvais moment faisait perdre 302
messages sur 4000. Aucune erreur dans les logs : il disait « c'est fait » à Kafka AVANT
d'avoir écrit les données.

ARCHITECTURE
------------

    capteurs, sites web --> [ KAFKA : un journal numéroté ] --> [ TON PROGRAMME ] --> stockage
                              0  1  2  3  4  5  6 ...              mémoire (lot)      (HDFS, base)
                                       ^
                                       offset validé : « j'ai fini jusqu'ici »
                                       Après une panne, on repart de là.

    valider PUIS écrire  -->  panne entre les deux  -->  messages PERDUS
    écrire PUIS valider  -->  panne entre les deux  -->  messages lus DEUX FOIS
                                                         + écriture idempotente = résultat juste

    Idempotent : le faire deux fois donne le même résultat que le faire une fois.
"""

from __future__ import annotations


class Panne(Exception):
    """Simule un arrêt brutal : coupure de courant, docker kill, manque de mémoire."""


class FauxKafka:
    """Un journal de messages numérotés, et la position validée par le consommateur."""

    def __init__(self, messages: list[dict]) -> None:
        self.messages = messages
        self.offset_valide = 0  # survit aux pannes, contrairement à la mémoire du programme

    def lire(self, depuis: int, taille: int) -> list[dict]:
        return self.messages[depuis:depuis + taille]

    def valider(self, offset: int) -> None:
        self.offset_valide = offset


class StockageListe:
    """Ajoute à la fin, comme un fichier : relire un message crée un doublon."""

    def __init__(self) -> None:
        self.lignes: list[dict] = []

    def ecrire(self, lot: list[dict]) -> None:
        self.lignes.extend(lot)


class StockageParCle(StockageListe):
    """Idempotent : écrit PAR IDENTIFIANT. Réécrire le même message ne change rien."""

    def ecrire(self, lot: list[dict]) -> None:
        connus = {ligne["id"]: ligne for ligne in self.lignes}
        connus.update({message["id"]: message for message in lot})
        self.lignes = list(connus.values())


def consommer(kafka: FauxKafka, stockage: StockageListe, valider_avant: bool, panne_au_lot: int | None) -> None:
    """Lit par lots de 10. `panne_au_lot` : le programme meurt ENTRE les deux opérations de ce lot."""
    position, numero = kafka.offset_valide, 0
    while lot := kafka.lire(position, 10):
        numero += 1
        position += len(lot)
        if valider_avant:
            kafka.valider(position)
        else:
            stockage.ecrire(lot)
        if numero == panne_au_lot:
            raise Panne
        if valider_avant:
            stockage.ecrire(lot)
        else:
            kafka.valider(position)


def simuler(stockage: StockageListe, valider_avant: bool) -> tuple[int, int]:
    """100 messages, une panne au 4e lot, puis un redémarrage. Renvoie (perdus, doublons)."""
    kafka = FauxKafka([{"id": i, "valeur": i * i} for i in range(100)])
    try:
        consommer(kafka, stockage, valider_avant, panne_au_lot=4)
    except Panne:
        consommer(kafka, stockage, valider_avant, panne_au_lot=None)  # redémarrage
    distincts = {ligne["id"] for ligne in stockage.lignes}
    return 100 - len(distincts), len(stockage.lignes) - len(distincts)


# ── EXERCICE ────────────────────────────────────────────────────────────────
def solde(operations: list[dict]) -> float:
    """À TOI : additionne les montants, sans compter deux fois une opération relue.

    Une opération : {"id": "op1", "montant": 100}. Deux opérations DIFFÉRENTES peuvent avoir
    le même montant : seul l'id dit si c'est la même.
    """
    raise NotImplementedError


def verifier_exercice() -> None:
    depot = {"id": "op1", "montant": 100}
    try:
        assert solde([depot, depot]) == 100, "op1 a été relue : elle compte une seule fois"
        assert solde([depot, {"id": "op2", "montant": 100}]) == 200, "op1 et op2 sont différentes"
        assert solde([]) == 0, "aucune opération : 0"
        print("Exercice : réussi !")
    except NotImplementedError:
        print("Exercice : à faire. Complète solde().")
    except AssertionError as erreur:
        print(f"Exercice : pas encore. {erreur}")


def main() -> None:
    print("100 messages, une panne pendant le 4e lot, puis un redémarrage :\n")
    resultats = []
    for nom, stockage, valider_avant in [
        ("valider puis écrire", StockageListe(), True),
        ("écrire puis valider", StockageListe(), False),
        ("écrire puis valider + idempotent", StockageParCle(), False),
    ]:
        perdus, doublons = simuler(stockage, valider_avant)
        resultats.append((perdus, doublons))
        print(f"  {nom:<34} perdus : {perdus:>2}   doublons : {doublons:>2}")
    assert resultats == [(10, 0), (0, 10), (0, 0)]
    print()
    verifier_exercice()


if __name__ == "__main__":
    main()

# À RETENIR
#   1. Avec Kafka : enable.auto.commit=False, puis commit() APRÈS l'écriture.
#   2. Suppose que tout message peut arriver deux fois, et rends l'écriture idempotente.
#   3. Teste la panne pour de vrai : lance ton programme, tue-le, relance-le, compte.
# EN ENTRETIEN : « at-most-once, at-least-once, exactly-once : quelle différence ? »
