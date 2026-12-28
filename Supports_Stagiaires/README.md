# Supports stagiaires

Des fichiers Python courts, pour passer du code de cours au code attendu en entreprise.
Chaque fichier explique une notion avec un schéma, un exemple qui tourne, un exercice qui se
vérifie tout seul et une question d'entretien. Une carte PDF d'une page résume chaque notion.

## Comment travailler

1. Lis la carte PDF : une page avec le schéma, l'exemple et le vocabulaire.
2. Lance le fichier Python du même nom et compare le résultat avec le code.
3. Complète la fonction marquée **À TOI**, puis relance : le fichier te dit si c'est réussi.
4. Réponds à voix haute à la question d'entretien.

Depuis ce dossier :

```bash
pip install numpy pandas scikit-learn
python support_stagiaire_016_bigdata_mapreduce.py
```

Python 3.9 ou plus récent. Aucun compte ni clé d'API.

## Le parcours complet

Les 20 supports sont répartis dans les dépôts de l'organisation. Suis les numéros.

| N° | Thème | Notion | Où |
|---|---|---|---|
| 001 | Bases pro | Fonctions, types, chemins, `main()` | [mathematics-for-data-science](https://github.com/CMC-CaSa/mathematics-for-data-science) |
| 002 | Bases pro | Exceptions, nouvelles tentatives, logs | [mathematics-for-data-science](https://github.com/CMC-CaSa/mathematics-for-data-science) |
| 003 | Bases pro | Tests, pytest, TDD | [mathematics-for-data-science](https://github.com/CMC-CaSa/mathematics-for-data-science) |
| 004 | Bases pro | Git, secrets, données personnelles | [mathematics-for-data-science](https://github.com/CMC-CaSa/mathematics-for-data-science) |
| 005 | Data et ML | Nettoyer avec pandas | [data-science-labs](https://github.com/CMC-CaSa/data-science-labs) |
| 006 | Data et ML | Pipeline, fuite de données | [data-science-labs](https://github.com/CMC-CaSa/data-science-labs) |
| 007 | Data et ML | Précision, rappel, seuil, coût | [data-science-labs](https://github.com/CMC-CaSa/data-science-labs) |
| 008 | MLOps | Registre de modèles, mise en production, retour arrière | [data-science-labs](https://github.com/CMC-CaSa/data-science-labs) |
| 009 | MLOps | Surveillance, dérive (PSI) | [data-science-labs](https://github.com/CMC-CaSa/data-science-labs) |
| 010 | NLP | Tokens, négation, mots entiers | [nlp-applications](https://github.com/CMC-CaSa/nlp-applications) |
| 011 | NLP | RAG sans bibliothèque | [nlp-applications](https://github.com/CMC-CaSa/nlp-applications) |
| 012 | NLP | API sécurisée, codes HTTP | [nlp-applications](https://github.com/CMC-CaSa/nlp-applications) |
| 013 | LLM | LoRA expliqué avec une matrice | [llm-engineering-projects](https://github.com/CMC-CaSa/llm-engineering-projects) |
| 014 | LLM | Comparer deux modèles équitablement | [llm-engineering-projects](https://github.com/CMC-CaSa/llm-engineering-projects) |
| 015 | LLMOps | Prompts versionnés, budget, cache, contrôles | [llm-engineering-projects](https://github.com/CMC-CaSa/llm-engineering-projects) |
| 016 | Big Data | MapReduce, shuffle, data skew | [Carte PDF](support_stagiaire_016_bigdata_mapreduce.pdf) et [exercice Python](support_stagiaire_016_bigdata_mapreduce.py) |
| 017 | Big Data | Kafka, offsets, idempotence | [Carte PDF](support_stagiaire_017_bigdata_flux_sans_perte.pdf) et [exercice Python](support_stagiaire_017_bigdata_flux_sans_perte.py) |
| 018 | Big Data | ETL relançable, bronze / argent / or | [Carte PDF](support_stagiaire_018_bigdata_etl_fiable.pdf) et [exercice Python](support_stagiaire_018_bigdata_etl_fiable.py) |
| 019 | Industrie | Maintenance prédictive : capteurs, coût des pannes | [Carte PDF](support_stagiaire_019_industrie_maintenance_predictive.pdf) et [exercice Python](support_stagiaire_019_industrie_maintenance_predictive.py) |
| 020 | Industrie | Tri des réclamations clients : NLP et humain | [nlp-applications](https://github.com/CMC-CaSa/nlp-applications) |

Les exemples sont volontairement petits, et les données sont inventées ou simulées. Ils servent à
comprendre le principe, pas à remplacer les outils cités (Spark, Kafka, MLflow, FastAPI).
