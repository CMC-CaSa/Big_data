"""Support stagiaire 019 : application en industrie, la maintenance prédictive

Objectif  : prévoir une panne de machine, et prouver que cela rapporte de l'argent.
Prérequis : supports 006, 007, 009 et 017.
Installer : pip install numpy pandas scikit-learn
Lancer    : python support_stagiaire_019_industrie_maintenance_predictive.py

LE BESOIN (automobile, aéronautique, agroalimentaire, énergie...)
-----------------------------------------------------------------
Une machine qui casse arrête toute la chaîne. Réparer trop tôt gaspille des pièces. On
veut être prévenu quelques jours AVANT la panne.

ARCHITECTURE : du capteur à la décision
---------------------------------------

    capteurs --> Kafka --> [ fenêtres glissantes ] --> [ modèle ] --> alerte --> technicien
    vibration,   (flux,     moyenne sur 24 h,           risque de        |           |
    température  support     tendance                    panne sous 48 h  |           |
                 017)                                                     v           v
                                                                      coût évité   retour terrain :
                                                                                   vraie panne ?

LES DONNÉES ICI SONT SIMULÉES : 60 machines, une mesure par heure pendant 30 jours. La moitié
s'use puis casse. Dans la vraie vie, les pannes sont bien plus rares et plus bruyantes.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier

HEURES, HORIZON = 720, 48
COUT_PANNE, COUT_INTERVENTION = 50_000, 3_000  # DH : à demander au métier, jamais à deviner
COLONNES = ["vibration_24h", "temperature_24h", "tendance_vibration"]


def simuler_machine(numero: int, hasard: np.random.Generator) -> pd.DataFrame:
    heure = np.arange(HEURES)
    vibration = 2 + hasard.normal(0, 0.3, HEURES)
    temperature = 60 + hasard.normal(0, 2, HEURES)
    panne = int(hasard.integers(400, HEURES)) if numero % 2 else None
    if panne:
        usure = np.clip((heure - (panne - 120)) / 120, 0, None)  # l'usure commence 5 jours avant
        vibration += 2 * usure**2
        temperature += 12 * usure**2
    df = pd.DataFrame({"machine": numero, "heure": heure, "vibration": vibration, "temperature": temperature})
    df["panne_sous_48h"] = ((panne - df["heure"]).between(1, HORIZON) if panne else False)
    return df[df["heure"] < panne] if panne else df  # après la panne, la machine est arrêtée


def ajouter_fenetres(df: pd.DataFrame) -> pd.DataFrame:
    """Résume le PASSÉ de chaque machine. rolling() ne regarde jamais le futur : pas de fuite."""
    df = df.copy()
    par_machine = df.groupby("machine")
    df["vibration_24h"] = par_machine["vibration"].transform(lambda s: s.rolling(24).mean())
    df["temperature_24h"] = par_machine["temperature"].transform(lambda s: s.rolling(24).mean())
    df["tendance_vibration"] = df["vibration_24h"] - df.groupby("machine")["vibration_24h"].shift(24)
    return df.dropna()  # les 2 premiers jours n'ont pas assez d'historique


def bilan_par_machine(test: pd.DataFrame, alerte: np.ndarray) -> dict[str, int]:
    """Le métier ne compte pas des lignes, mais des MACHINES sauvées ou dérangées pour rien."""
    machines = test.assign(alerte=alerte).groupby("machine")
    va_casser = machines["panne_sous_48h"].any()
    prevenue = machines["alerte"].any()
    return {
        "pannes_evitees": int((va_casser & prevenue).sum()),
        "pannes_ratees": int((va_casser & ~prevenue).sum()),
        "interventions_inutiles": int((~va_casser & prevenue).sum()),
    }


def cout_total(bilan: dict[str, int]) -> int:
    interventions = bilan["pannes_evitees"] + bilan["interventions_inutiles"]
    return bilan["pannes_ratees"] * COUT_PANNE + interventions * COUT_INTERVENTION


# ── EXERCICE ────────────────────────────────────────────────────────────────
def alerte_confirmee(risques: list[float], seuil: float, heures_de_suite: int) -> bool:
    """À TOI : True si le risque atteint le seuil pendant `heures_de_suite` heures CONSÉCUTIVES.

    Une seule mesure bizarre ne doit pas faire déplacer un technicien à 3 heures du matin.
    """
    raise NotImplementedError


def verifier_exercice() -> None:
    try:
        assert alerte_confirmee([0.1, 0.9, 0.9, 0.9], 0.8, 3) is True, "3 heures de suite : alerte"
        assert alerte_confirmee([0.9, 0.1, 0.9, 0.9], 0.8, 3) is False, "les heures ne se suivent pas"
        assert alerte_confirmee([], 0.8, 3) is False, "aucune mesure : pas d'alerte"
        print("Exercice : réussi !")
    except NotImplementedError:
        print("Exercice : à faire. Complète alerte_confirmee().")
    except AssertionError as erreur:
        print(f"Exercice : pas encore. {erreur}")


def main() -> None:
    hasard = np.random.default_rng(3)
    donnees = ajouter_fenetres(pd.concat([simuler_machine(n, hasard) for n in range(60)], ignore_index=True))

    # On sépare par MACHINE : sinon le modèle reconnaîtrait des machines déjà vues (support 006).
    train, test = donnees[donnees["machine"] < 40], donnees[donnees["machine"] >= 40]
    assert not set(train["machine"]) & set(test["machine"])

    modele = RandomForestClassifier(n_estimators=60, min_samples_leaf=20, random_state=0, n_jobs=1)
    modele.fit(train[COLONNES], train["panne_sous_48h"])
    risque = modele.predict_proba(test[COLONNES])[:, 1]

    jamais = np.zeros(len(test), dtype=bool)
    print(f"{'stratégie (20 machines)':<30}{'évitées':>9}{'ratées':>8}{'inutiles':>10}{'coût':>13}")
    couts = {}
    for nom, alerte in [
        ("Attendre la panne", jamais),
        ("Réviser toutes les machines", ~jamais),
        ("Règle simple : vibration > 2,6", (test["vibration_24h"] > 2.6).to_numpy()),
        ("Modèle : risque > 80 %", risque > 0.8),
    ]:
        bilan = bilan_par_machine(test, alerte)
        couts[nom] = cout_total(bilan)
        print(f"{nom:<30}{bilan['pannes_evitees']:>9}{bilan['pannes_ratees']:>8}"
              f"{bilan['interventions_inutiles']:>10}{couts[nom]:>10_} DH".replace("_", " "))

    assert couts["Modèle : risque > 80 %"] < couts["Réviser toutes les machines"] < couts["Attendre la panne"]
    print("\nRegarde la règle simple : si elle fait aussi bien, c'est ELLE qu'il faut installer.")
    print("Elle est gratuite, et le technicien la comprend. Le modèle devient utile quand")
    print("plusieurs signaux faibles se combinent.\n")
    verifier_exercice()


if __name__ == "__main__":
    main()

# À RETENIR
#   1. Parle en machines et en dirhams, pas en F1, quand tu présentes au métier.
#   2. Découpe par machine (ou dans le temps), et n'utilise que des informations du passé.
#   3. Le modèle propose, le technicien décide, et sa réponse améliore le modèle suivant.
# EN ENTRETIEN : « Quel projet data aurait le plus de valeur dans notre usine ? »
#                Pars du coût des arrêts, pas de l'algorithme.
