# Analyse des réseaux sociaux

Projet académique de détection de groupes d'utilisateurs et de prédiction de relations.

## Organisation

- `data/sample` contient un petit réseau fictif pour les premiers tests.
- `spark` accueillera la préparation des données, K-Means et la prédiction de liens.
- `backend` accueillera l'API Spring Boot et Spring Data.
- `frontend` accueillera l'interface Angular.

## Choix provisoires

Le réseau est non orienté. Chaque ligne du fichier `edges.csv` représente une relation entre deux identifiants distincts. Les caractéristiques de regroupement et la base de données seront choisies à l'étape de conception. K-Means regroupe des profils similaires et ne garantit pas des communautés densément connectées.

L'analyse produira des résultats que le backend devra rendre accessibles à l'interface. Les modalités d'échange seront définies pendant l'intégration.

## Vérifier les données d'exemple

Depuis la racine du projet, exécuter `python3 spark/validate_sample.py`. Le script utilise uniquement la bibliothèque standard Python et vérifie les identifiants, les doublons et les relations invalides.

Ces données sont fictives et servent à vérifier le fonctionnement. Un jeu de données adapté sera sélectionné pour l'analyse et l'évaluation.
