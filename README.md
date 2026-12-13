# Pipeline météo Open-Meteo

## Démarrage de zéro

Prérequis : Docker Desktop avec Compose. Depuis un clone neuf, lancer `docker compose up --build` (`docker-compose up --build` si seul l'exécutable autonome est installé). Ouvrir ensuite <http://localhost:8501>. Le premier démarrage charge automatiquement 35 jours de données horaires dans PostgreSQL, puis le producteur publie les mesures courantes dans Kafka. Les données brutes JSON Lines restent dans le volume `raw_data`. Pour démontrer le flux sans appeler Open-Meteo, lancer `docker compose -f compose.yaml -f compose.simulation.yaml up --build` (voir ci-dessous). `docker compose down` arrête les services sans effacer les volumes.

Pour vérifier : `docker compose exec postgres psql -U weather -d weather -c "SELECT station_id, count(*) FROM measurements GROUP BY station_id;"` puis `docker compose logs -f producer consumer`. Un rechargement manuel est possible avec `docker compose run --rm batch`; les contraintes de clé empêchent les doublons. Les variables sont décrites dans `.env.example`; un vrai `.env` reste local. PostgreSQL utilise `trust` sur le réseau Docker privé de cette démonstration ; aucun port PostgreSQL n'est publié.

## Cadrage

API : [Open-Meteo Forecast](https://open-meteo.com/en/docs) (`https://api.open-meteo.com/v1/forecast`) pour les conditions courantes et [Historical Weather](https://open-meteo.com/en/docs/historical-weather-api) (`https://archive-api.open-meteo.com/v1/archive`) pour les mesures horaires passées. Variables : température à 2 m en °C, humidité relative à 2 m en %, vitesse du vent à 10 m en km/h. Les conditions courantes ont une résolution de 15 minutes en Europe centrale ; leur actualisation réelle dépend du modèle. L'historique utilise `ecmwf_ifs`, actualisé environ toutes les 6 heures selon la documentation. Le producteur interroge toutes les 15 minutes par défaut ; plusieurs appels peuvent donc renvoyer le même horodatage. L'API gratuite est réservée à l'usage non commercial et limitée à 600 appels/minute, 5 000/heure et 10 000/jour ([conditions](https://open-meteo.com/en/terms)). Trois villes françaises fixes, sans données personnelles : Paris, Lyon, Marseille.

Clé naturelle : `(station_id, observed_at)`, avec l'horodatage converti en UTC. La clé Kafka est `station_id` : elle conserve l'ordre des mesures d'une même ville. Redis stocke `weather:latest:<station_id>` (JSON) et `weather:temperature_rank` (sorted set). Un script Lua ne modifie ces deux structures que si la mesure reçue est au moins aussi récente que la dernière. Le classement est une vue des dernières températures, pas un compteur sensible aux rejeux.

Schéma PostgreSQL, également exécuté depuis [`sql/init.sql`](sql/init.sql) :

```sql
CREATE TABLE IF NOT EXISTS measurements (
    station_id TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    humidity_pct DOUBLE PRECISION,
    wind_kmh DOUBLE PRECISION,
    source TEXT NOT NULL CHECK (source IN ('archive', 'current', 'simulation')),
    PRIMARY KEY (station_id, observed_at),
    CHECK (humidity_pct IS NULL OR humidity_pct BETWEEN 0 AND 100),
    CHECK (wind_kmh IS NULL OR wind_kmh >= 0)
);

CREATE TABLE IF NOT EXISTS rejected_measurements (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    source TEXT NOT NULL,
    reason TEXT NOT NULL,
    payload JSONB NOT NULL
);
```

Le lot écrit chaque réponse HTTP d'origine comme une ligne JSON dans `raw/`, normalise les valeurs et reprend après le dernier horodatage **historique** enregistré par station. `INSERT ... ON CONFLICT` rend la relance sans doublon. Le producteur gère un délai maximal, 429 et 5xx avec attente progressive. Le consommateur n'enregistre l'offset Kafka qu'après l'écriture PostgreSQL et la mise à jour Redis ; un rejeu éventuel réécrit la même clé PostgreSQL et le même état Redis. Au démarrage, il reconstruit les dernières valeurs Redis depuis PostgreSQL. Une mesure invalide est publiée dans `weather.rejected` et ignorée sans arrêter le consommateur. Les offsets sont donc au moins une fois, avec effets idempotents.

## Restitution Streamlit

Le tableau de bord est disponible sur <http://localhost:8501>. Le menu **Vue** propose deux écrans :

- **Historique** : choisir une ville et une période. Le graphique de température et le tableau des mesures (température, humidité et vent) sont lus dans PostgreSQL.
- **Valeurs du moment** : voir la dernière mesure de chaque ville, son horodatage UTC et le classement par température. Ces valeurs et ce classement sont lus dans Redis. Actualiser la page pour voir les nouvelles mesures.

![Vue historique du tableau de bord](docs/images/dashboard-history.png)

![Valeurs du moment dans le tableau de bord](docs/images/dashboard-current.png)

## Simulation et contrôle

`docker compose -f compose.yaml -f compose.simulation.yaml up --build` active `SIMULATION=1` pour le producteur et désactive la dépendance au réseau Open-Meteo pour le flux. Le fichier [`fixtures/simulation.jsonl`](fixtures/simulation.jsonl) est rejoué en boucle avec des horodatages UTC récents. Le lot historique, lui, utilise toujours l'API ; si le réseau est indisponible, le dashboard et le flux simulé démarrent quand même. Pour injecter un message invalide : `docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:19092 --topic weather.measurements` puis saisir `{"station_id":"paris","observed_at":"bad"}`. Lire les rejets : `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic weather.rejected --from-beginning`.

## Tests et vérifications

Lancer les tests automatisés avec `docker compose run --rm --no-deps producer pytest -q tests` (ou `docker-compose run --rm --no-deps producer pytest -q tests`). Les 10 cas de test passent ; ils couvrent la normalisation UTC, les valeurs invalides, les nouvelles tentatives HTTP, la conservation de la réponse brute et la reprise incrémentale du lot. Ces tests ne nécessitent pas de services PostgreSQL, Kafka ou Redis actifs.

Pour vérifier le pipeline complet, lancer Compose, ouvrir les deux vues du tableau de bord, relancer le lot avec `docker compose run --rm batch` et contrôler que le nombre de mesures ne double pas. En mode simulation, vérifier que les valeurs du moment évoluent sans appel à Open-Meteo. La commande d'injection ci-dessus permet de vérifier qu'un message invalide arrive dans `weather.rejected` sans arrêter le consommateur.

## Répartition du travail

Travail réalisé en solo.

IA utilisée comme aide pour le code, la documentation et les tests.
