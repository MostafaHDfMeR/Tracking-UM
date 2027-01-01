# Tracking-UM --- Guide technique complet du projet

> **Projet :** Processus décisionnel Big Data pour l'analyse de la
> mobilité urbaine à Casablanca\
> **Dépôt local :** `~/projets/Tracking-UM-complet`\
> **Branche de travail connue :** `ingestion`\
> **Période de référence des données :** du 5 au 11 janvier 2026\
> **État documenté :** 29 décembre 2026\
> **Nature des données :** jeu historique synthétique/rejoué --- ce
> projet ne représente pas une collecte de trafic live actuellement
> active.

------------------------------------------------------------------------

## 1. Présentation générale

Tracking-UM est une plateforme décisionnelle Big Data destinée à
analyser des observations de circulation à Casablanca. Elle suit une
architecture de traitement de données en couches :

1.  **Bronze** : ingestion et conservation des données brutes.
2.  **Silver** : nettoyage, normalisation, validation et agrégation.
3.  **Gold** : enrichissement géospatial, indicateurs analytiques et
    préparation des variables ML.
4.  **Serving** : exposition des résultats dans PostgreSQL.
5.  **Visualisation** : tableaux de bord Superset et monitoring Grafana.

Le projet combine des traitements batch et une architecture capable
d'intégrer un flux Kafka. Les données disponibles dans la démonstration
finale sont historiques et synthétiques. Le terme « realtime »
correspond à des fenêtres horaires agrégées exposées dans Grafana, pas à
une ingestion live en fonctionnement permanent.

### 1.1 Objectifs

-   Construire une chaîne d'ingestion et de traitement Big Data.
-   Organiser les données dans une architecture Bronze/Silver/Gold avec
    Delta Lake.
-   Contrôler la qualité des données avec Great Expectations.
-   Calculer des indicateurs spatiaux et temporels avec Spark SQL.
-   Entraîner un modèle de prédiction du Traffic Time Index (TTI).
-   Suivre les expériences ML avec MLflow.
-   Orchestrer les traitements avec Airflow.
-   Publier les données analytiques dans PostgreSQL.
-   Construire des tableaux de bord avec Superset et Grafana.
-   Prendre en compte la sécurité, la confidentialité et la minimisation
    des données.

### 1.2 Résultats de référence validés

  Indicateur                                                            Résultat
  ---------------------------------------- -------------------------------------
  Observations sources du fichier trafic                                  73 920
  Valeurs de `day_index`                                                   0 à 6
  Valeurs de `hour`                                                       0 à 23
  Cellules géographiques H3 distinctes                                       100
  Lignes dans `gold_cube_serving`                                         16 800
  Fenêtres horaires                                                          168
  Lignes dans `top_zones`                                                     10
  Lignes dans `realtime_metrics`                                             168
  TTI moyen global                                                        2,4145
  Vitesse moyenne                                                     27,21 km/h
  Période Gold                               2026-01-05 00:00 à 2026-01-11 23:00

**Attention à l'interprétation :** les 73 920 correspondent au nombre de
lignes du fichier source et à la somme de `n_obs` dans le Gold publié.
`total_observations` est une somme d'observations agrégées, pas une
preuve d'un nombre d'événements Kafka uniques.

------------------------------------------------------------------------

## 2. Architecture technique

### 2.1 Vue logique

``` text
                    SOURCES DE DONNÉES
             ┌─────────────────────────────┐
             │ Dataset trafic Casablanca  │
             │ Données OSM                │
             │ Événements Kafka (replay)  │
             └──────────────┬──────────────┘
                            │
                   Ingestion / Bronze
                            │
                 ┌──────────▼──────────┐
                 │ Kafka / Connect     │
                 │ MinIO + Delta Lake  │
                 └──────────┬──────────┘
                            │
                      Silver / Spark
                            │
                 Nettoyage + contrôles
                 + agrégation H3/temps
                            │
                   Gold / Spark SQL
                            │
              Enrichissement géospatial
                 + indicateurs + TTI
                            │
                 ┌──────────▼──────────┐
                 │ Spark MLlib          │
                 │ Prédiction du TTI    │
                 └──────────┬──────────┘
                            │
                  MLflow / suivi modèle
                            │
                   Export PostgreSQL
                            │
                 ┌──────────▼──────────┐
                 │ PostgreSQL Serving   │
                 └───────┬───────┬─────┘
                         │       │
                    Superset  Grafana
                    BI        Monitoring
```

### 2.2 Technologies

  -----------------------------------------------------------------------
  Domaine                 Technologie             Rôle
  ----------------------- ----------------------- -----------------------
  Environnement           WSL2 / Ubuntu           Environnement Linux
                                                  sous Windows

  Conteneurs              Docker / Docker Compose Exécution des services

  Langage                 Python 3.11             ETL, orchestration et
                                                  ML

  JVM                     Java 17                 Exécution Spark

  Streaming               Kafka, Zookeeper, Kafka Transport et
                          Connect                 connectivité des
                                                  événements

  Stockage objet          MinIO                   Stockage compatible S3

  Format lakehouse        Delta Lake              Tables
                                                  transactionnelles
                                                  Bronze/Silver/Gold

  Traitement              Apache Spark 3.5.1 /    ETL, agrégations et ML
                          PySpark                 

  Qualité                 Great Expectations      Contrôles qualité
                          1.25.0                  

  Géospatial              H3                      Agrégation par cellules
                                                  géographiques

  ML                      Spark MLlib             Modèle GBT de
                                                  prédiction du TTI

  Tracking ML             MLflow 2.12.1           Expériences, paramètres
                                                  et métriques

  Orchestration           Apache Airflow 2.10.5   DAG et exécution
                                                  planifiée/manuelle

  Base analytique         PostgreSQL              Tables de restitution

  BI                      Apache Superset         Tableaux de bord
                                                  analytiques

  Monitoring              Grafana 11.4.0          KPI et séries
                                                  temporelles
  -----------------------------------------------------------------------

Les versions ci-dessus sont celles relevées dans l'environnement de
travail documenté. Les versions de chaque image Docker et les
dépendances exactes doivent être confirmées dans les fichiers du dépôt
avant une réinstallation complète.

------------------------------------------------------------------------

## 3. Environnement de développement

### 3.1 Machine et environnement

L'environnement utilisé :

-   Windows avec WSL2.
-   Ubuntu dans WSL2.
-   Docker Desktop avec backend WSL2.
-   Python 3.11 dans un environnement virtuel.
-   Java 17.
-   Docker Compose.

La machine de développement dispose de 16 Go de RAM. Pour éviter une
saturation mémoire, les traitements Spark/Airflow ont été limités et
exécutés séquentiellement.

### 3.2 Vérifier l'environnement

Depuis Ubuntu/WSL :

``` bash
python --version
java -version
docker --version
docker compose version
docker ps
```

Activer l'environnement Python du projet :

``` bash
cd ~/projets/Tracking-UM-complet
source .venv/bin/activate
```

Vérifier la configuration Docker :

``` bash
docker compose config -q
docker compose ps
```

`docker compose config -q` vérifie la syntaxe et la résolution de la
configuration sans afficher les valeurs sensibles.

### 3.3 Bonnes pratiques

-   Ne jamais publier le contenu du fichier `.env`.
-   Ne pas copier de mots de passe ou de clés dans le rapport ou les
    captures.
-   Garder `.env` avec des permissions restreintes.
-   Ne pas supprimer les volumes Docker pour résoudre un problème sans
    sauvegarde et analyse.
-   Ne pas lancer tous les profils simultanément sur une machine à
    mémoire limitée.
-   Conserver les logs utiles et les résultats de validation.

------------------------------------------------------------------------

## 4. Organisation du dépôt

Les principaux dossiers et fichiers rencontrés sont :

``` text
Tracking-UM-complet/
├── airflow/
│   └── dags/
│       └── tracking_um_pipeline.py
├── config/
│   └── settings.py
├── data/
│   ├── raw/
│   │   ├── mendeley/
│   │   │   ├── Dataset for traffic analysis in Casablanca, Morocco.xlsx
│   │   │   └── parquet/
│   │   │       ├── traffic.parquet
│   │   │       ├── roads.parquet
│   │   │       ├── population.parquet
│   │   │       ├── stations.parquet
│   │   │       └── land_use.parquet
│   │   └── osm_casa/
│   │       ├── roads.parquet
│   │       ├── railways.parquet
│   │       └── transport.parquet
│   └── processed/
│       └── gold/
│           └── osm_features.parquet
├── ingestion/
│   ├── producer.py
│   ├── load_bronze.py
│   └── verify_bronze.py
├── quality/
│   └── silver_suite.py
├── spark_jobs/
│   ├── common/
│   │   ├── spark_session.py
│   │   └── silver.py
│   ├── silver_batch.py
│   ├── gold_batch.py
│   ├── gold_speed.py
│   ├── gold_cube.py
│   ├── train_tti.py
│   └── export_postgres.py
├── docker-compose.yml
├── Dockerfile (Airflow)
├── requirements.txt
├── .env
└── README.md
```

Cette arborescence est une représentation des fichiers inspectés pendant
le travail. Vérifier l'arborescence réelle avec `find` ou `tree` avant
de la figer dans une documentation de livraison.

Commande utile :

``` bash
cd ~/projets/Tracking-UM-complet
find . -maxdepth 3 -type f \
  -not -path './.git/*' \
  -not -path './.venv/*' \
  | sort
```

Ne pas partager la sortie si elle contient des fichiers ou chemins
privés qui ne doivent pas être publiés.

------------------------------------------------------------------------

## 5. Sources de données

### 5.1 Dataset de trafic Casablanca

Le fichier de trafic est disponible dans :

``` text
data/raw/mendeley/Dataset for traffic analysis in Casablanca, Morocco.xlsx
```

Une version Parquet a été utilisée :

``` text
data/raw/mendeley/parquet/traffic.parquet
```

Contrôle effectué :

``` python
import pandas as pd

path = "data/raw/mendeley/parquet/traffic.parquet"
df = pd.read_parquet(path)

print("Nombre de lignes :", len(df))
for col in ["day_index", "hour"]:
    print(col, df[col].min(), df[col].max())
    print(sorted(df[col].dropna().unique().tolist()))
```

Résultat validé :

-   73 920 lignes.
-   `day_index` de 0 à 6.
-   `hour` de 0 à 23.

### 5.2 Référence temporelle

La configuration utilise :

``` python
REFERENCE_MONDAY = "2026-01-05"
```

La date/heure de chaque observation batch est reconstruite à partir de :

``` python
lundi = F.unix_timestamp(F.lit(s.REFERENCE_MONDAY), "yyyy-MM-dd")
heure = lundi + F.col("day_index") * 86400 + F.col("hour") * 3600
```

Donc :

``` text
event_time = lundi de référence
           + day_index jours
           + hour heures
```

Avec `day_index` de 0 à 6 et `hour` de 0 à 23, la période est du lundi 5
janvier 2026 à 00:00 au dimanche 11 janvier 2026 à 23:00.

### 5.3 Données OpenStreetMap

Les données OSM utilisées comprennent notamment :

-   routes ;
-   voies ferrées ;
-   transports ;
-   caractéristiques géographiques enrichies.

Fichiers Parquet relevés :

``` text
data/raw/osm_casa/roads.parquet
data/raw/osm_casa/railways.parquet
data/raw/osm_casa/transport.parquet
```

Le résultat d'enrichissement utilisé par les traitements Gold est :

``` text
data/processed/gold/osm_features.parquet
```

### 5.4 Données Bronze dans MinIO

Les chemins Delta relevés dans le stockage objet comprennent :

``` text
/data/bronze/osm/railways
/data/bronze/osm/transport
/data/bronze/osm/roads
/data/bronze/kafka/traffic_events
/data/bronze/mendeley/traffic
/data/bronze/mendeley/land_use
/data/bronze/mendeley/stations
/data/bronze/mendeley/roads
/data/bronze/mendeley/population
```

Les chemins exacts peuvent être confirmés dans `config/settings.py` et
dans les jobs d'ingestion.

------------------------------------------------------------------------

## 6. Ingestion et couche Bronze

### 6.1 Objectif

La couche Bronze conserve les données issues des sources avec une
transformation minimale. Elle sert de zone d'atterrissage et de point de
reprise pour les traitements ultérieurs.

### 6.2 Ingestion batch

Le projet possède notamment :

-   `ingestion/load_bronze.py`
-   `ingestion/verify_bronze.py`

**Précaution importante :** `load_bronze.py` exécute son traitement dès
son import et peut écraser des données Bronze. Il ne doit donc pas être
importé comme une simple fonction dans un DAG Airflow. Avant de le
relancer, lire le script et vérifier son mode d'écriture.

### 6.3 Kafka et replay historique

Les composants de l'architecture comprennent :

-   Zookeeper ;
-   Kafka ;
-   Kafka Connect ;
-   un producteur d'événements dans `ingestion/producer.py` ;
-   `spark_jobs/stream_bronze.py` pour le flux Bronze.

Le producteur peut rejouer des événements historiques. Cela permet de
démontrer un chemin de streaming, mais un replay historique ne doit pas
être présenté comme un flux réel de circulation.

Le job `stream_bronze.py` lit les événements Kafka et les écrit dans
Bronze Delta avec un mécanisme de checkpoint.

### 6.4 Vérifications

Pour examiner les services :

``` bash
docker compose ps
docker compose logs --tail=100 kafka
docker compose logs --tail=100 kafka-connect
docker compose logs --tail=100 minio
```

Les services Kafka sont associés aux profils Compose `ingestion` ou
`full`. Vérifier le profil et la configuration avant de les démarrer.

------------------------------------------------------------------------

## 7. Couche Silver : nettoyage, qualité et agrégation

### 7.1 Objectif

La couche Silver harmonise les observations, dérive les variables utiles
et agrège les données par cellule géographique et fenêtre temporelle.

Le code commun se trouve dans :

``` text
spark_jobs/common/silver.py
```

### 7.2 Reconstruction des dates batch

La fonction `observations_mendeley(bronze)` :

-   utilise `REFERENCE_MONDAY` ;
-   transforme `day_index` et `hour` en `event_time` ;
-   sélectionne les points d'origine et de destination ;
-   conserve la commune et les coordonnées nécessaires au traitement ;
-   renomme les champs de distance et de temps de trajet.

### 7.3 Lecture Kafka

La fonction `observations_kafka(bronze)` :

-   filtre les événements dont `event_id` est nul ;
-   conserve `event_time` déjà fourni par l'événement ;
-   normalise les noms de colonnes vers un schéma commun.

### 7.4 Préparation

La fonction `preparer(obs)` :

-   convertit les distances ;
-   convertit les temps de trajet ;
-   calcule la vitesse ;
-   sélectionne les colonnes attendues ;
-   applique `distinct()` pour retirer les doublons exacts.

Le retrait des doublons exacts est adapté au rejeu identique documenté,
mais ne remplace pas une stratégie générale de déduplication par
identifiant d'événement.

### 7.5 Agrégation H3 et fenêtres

La fonction `agreger(obs)` :

1.  calcule la cellule H3 à partir des coordonnées d'origine ;
2.  arrondit l'horodatage au début de la fenêtre ;
3.  agrège les observations par `(h3_index, window_start, commune)` ;
4.  consolide par `(h3_index, window_start)` ;
5.  calcule les moyennes et maxima nécessaires.

La résolution H3 configurée est lue depuis `config.settings`.

La largeur de fenêtre est également configurable via `WINDOW_MINUTES`.
Les résultats publiés sont organisés en fenêtres horaires.

Une fois l'agrégation terminée, les identifiants de points et les
coordonnées individuelles ne sont plus présents dans les tables Silver
agrégées. C'est une mesure de minimisation des données, pas une garantie
globale de conformité RGPD à elle seule.

### 7.6 Great Expectations

Le module :

``` text
quality/silver_suite.py
```

définit les colonnes attendues et les validations d'entrée/sortie. La
fonction `construire_silver()` :

-   prépare les observations ;
-   valide les données d'entrée ;
-   construit l'agrégation Silver ;
-   ajoute `source_system` et `processed_at` ;
-   valide les données de sortie.

Les contrôles doivent être exécutés et leurs résultats conservés comme
preuves de qualité.

### 7.7 Jobs Silver

Job batch :

``` text
spark_jobs/silver_batch.py
```

Job de flux :

``` text
spark_jobs/silver_stream.py
```

Le job de streaming Silver documenté lit la table Delta Bronze issue de
Kafka et utilise un checkpoint. Il ne lit pas directement le topic Kafka
dans ce traitement.

------------------------------------------------------------------------

## 8. Couche Gold : enrichissement et cube décisionnel

### 8.1 Enrichissement batch

``` text
spark_jobs/gold_batch.py
```

Ce job lit Silver batch, lit les caractéristiques OSM préparées et
enrichit les données de trafic.

### 8.2 Enrichissement vitesse

``` text
spark_jobs/gold_speed.py
```

Ce job traite Silver vitesse et applique le même enrichissement
géospatial.

### 8.3 Cube Gold

``` text
spark_jobs/gold_cube.py
```

Le cube rassemble les résultats batch et vitesse :

-   vérifie que les schémas sont compatibles ;
-   contrôle l'unicité des clés `(h3_index, window_start)` ;
-   effectue une jointure externe complète ;
-   applique la priorité batch lorsqu'une même clé existe ;
-   conserve l'origine dans `gold_source`.

Le résultat contient les mesures de trafic, les variables géographiques,
les attributs temporels et les variables destinées au modèle.

### 8.4 Variables Gold importantes

Parmi les colonnes de `gold_cube_serving` :

-   `h3_index`, `window_start`, `commune` ;
-   `n_obs`, `tti_mean`, `tti_max` ;
-   `travel_time_min_mean`, `distance_km_mean`, `speed_kmh_mean` ;
-   `cell_area_km2`, `road_length_m`, `road_density_km_per_km2` ;
-   `transport_stops` ;
-   longueurs de routes par catégorie ;
-   `hour`, `day_of_week`, `is_weekend` ;
-   `tti_lag_1`, `tti_lag_2`, `tti_rolling_mean_3` ;
-   `target_window_start`, `tti_next_hour` ;
-   `gold_source`, `h3_geojson`.

### 8.5 Données géographiques et confidentialité

L'agrégation H3 permet d'exposer des indicateurs par cellule plutôt que
les coordonnées individuelles des trajets. Il faut néanmoins évaluer le
risque de ré-identification, les seuils de petites cellules, les durées
de conservation, les droits d'accès et la finalité du traitement.

------------------------------------------------------------------------

## 9. Machine Learning : prédiction du TTI

### 9.1 Objectif

Le job :

``` text
spark_jobs/train_tti.py
```

entraîne un modèle Spark MLlib pour prédire :

``` text
tti_next_hour
```

### 9.2 Pipeline MLlib

Le pipeline documenté comprend :

-   `StringIndexer` ;
-   `OneHotEncoder` ;
-   `VectorAssembler` ;
-   `GBTRegressor`.

Les variables d'entrée sont préparées à partir des caractéristiques
Gold. Le pipeline assemble les variables catégorielles et numériques
avant l'entraînement du Gradient-Boosted Trees Regressor.

### 9.3 Séparation temporelle

La séparation d'entraînement/test est temporelle :

-   entraînement : jours avant le dimanche 11 janvier 2026 ;
-   test : dimanche 11 janvier 2026 (`day_of_week == 6` dans le code).

Le job contrôle que les ensembles ne sont pas vides et vérifie les
conditions de fuite temporelle prévues par le script.

Une séparation temporelle est plus cohérente qu'un découpage aléatoire
pour une tâche de prédiction future.

### 9.4 MLflow

L'expérience est nommée :

``` text
Tracking-UM-TTI-Gold
```

Les paramètres, métriques et artefacts du modèle sont enregistrés dans
MLflow.

Deux exécutions documentées :

  Métrique          Run précédent   Run le plus récent
  --------------- --------------- --------------------
  RMSE modèle            0,145086             0,147956
  R² modèle              0,891588             0,887257
  RMSE baseline          0,150946             0,150946
  R² baseline            0,882654             0,882654

Le run le plus récent reste meilleur que la baseline : - RMSE inférieur
; - R² supérieur.

Le run précédent est légèrement meilleur que le run le plus récent. Il
ne faut donc pas présenter le dernier run comme le meilleur modèle sans
préciser le critère de sélection.

### 9.5 Interprétation

Le modèle montre une amélioration par rapport à la baseline sur le jeu
de test utilisé. Cela ne prouve pas sa généralisation à d'autres
semaines, saisons ou conditions de trafic. Une validation supplémentaire
sur une période indépendante serait nécessaire avant tout usage
opérationnel.

------------------------------------------------------------------------

## 10. Export et PostgreSQL Serving

### 10.1 Job d'export

``` text
spark_jobs/export_postgres.py
```

Ce job :

-   lit le cube Gold ;
-   prépare les données de restitution ;
-   construit les géométries H3 au format GeoJSON ;
-   calcule les zones les plus congestionnées ;
-   calcule les métriques par fenêtre ;
-   écrit dans des tables de staging PostgreSQL.

Tables staging :

``` text
analytics.gold_cube_serving_staging
analytics.top_zones_staging
analytics.realtime_metrics_staging
```

Le script protège l'écriture staging en exigeant que les noms de tables
se terminent par `_staging`. Il ne publie pas directement dans les
tables finales.

### 10.2 Tables finales

``` text
analytics.gold_cube_serving
analytics.top_zones
analytics.realtime_metrics
```

Rôle :

-   `gold_cube_serving` : données analytiques détaillées par cellule et
    fenêtre.
-   `top_zones` : classement des dix zones les plus congestionnées.
-   `realtime_metrics` : agrégats globaux par fenêtre horaire.

### 10.3 Publication contrôlée du 29 décembre 2026

Une divergence temporelle a été détectée entre les anciennes tables
finales et les nouvelles tables staging :

-   anciennes tables finales : du 5 janvier 2026 à 01:00 au 12 janvier
    2026 à 00:00 ;
-   nouvelles tables staging : du 5 janvier 2026 à 00:00 au 11 janvier
    2026 à 23:00.

Les données de trafic et les prédictions correspondaient après
alignement des fenêtres à une heure d'écart. Les différences restantes
sur les moyennes étaient des écarts flottants inférieurs à la tolérance
numérique utilisée.

La source Parquet a ensuite été contrôlée : - `day_index` : 0--6 ; -
`hour` : 0--23 ; - `REFERENCE_MONDAY` : 2026-01-05.

La nouvelle période staging a donc été retenue.

### 10.4 Sauvegardes créées

Avant la publication, les anciennes données finales ont été sauvegardées
:

``` text
analytics.gold_cube_serving_backup_20261229
analytics.top_zones_backup_20261229
analytics.realtime_metrics_backup_20261229
```

### 10.5 Méthode de publication

La publication a été faite dans une transaction PostgreSQL :

1.  `BEGIN`.
2.  Création des trois tables de sauvegarde par `CREATE TABLE AS`.
3.  `DELETE` des anciennes lignes finales.
4.  `INSERT` depuis les tables staging.
5.  Bloc `DO` de validation automatique des comptes et dates.
6.  `COMMIT`.

Les tables finales n'ont pas été supprimées ou recréées. Cela a conservé
leurs objets PostgreSQL, propriétaires et droits existants.

Résultat confirmé :

  Table                   Lignes finales Début              Fin
  --------------------- ---------------- ------------------ ------------------
  `gold_cube_serving`             16 800 2026-01-05 00:00   2026-01-11 23:00
  `top_zones`                         10 ---                ---
  `realtime_metrics`                 168 2026-01-05 00:00   2026-01-11 23:00

Les trois sauvegardes contiennent respectivement 16 800, 10 et 168
lignes.

### 10.6 Vérification globale après publication

Résultats mesurés :

``` text
total_rows          = 16800
distinct_cells      = 100
avg_tti             = 2.4145
avg_speed_kmh       = 27.21
total_observations  = 73920
total_windows       = 168
data_period         = historical_synthetic_replay
```

**Ne pas supprimer les tables de sauvegarde** sans décision explicite et
nouvelle sauvegarde.

------------------------------------------------------------------------

## 11. Orchestration Airflow

### 11.1 Service

Airflow est exécuté dans Docker Compose, avec un environnement virtuel
dédié aux jobs Spark :

``` text
/opt/airflow/jobs-venv
```

Le Dockerfile Airflow utilise l'image :

``` dockerfile
FROM apache/airflow:2.10.5-python3.11
```

Java 17 est installé dans le conteneur. Les dépendances des jobs sont
installées dans le venv séparé.

### 11.2 DAG

Fichier :

``` text
airflow/dags/tracking_um_pipeline.py
```

Le DAG comprend six tâches :

``` text
silver_batch
    |
gold_batch
    |
gold_speed
    |
gold_cube
    |
train_tti
    |
export_postgres_staging
```

La dépendance réelle est :

``` text
silver_batch >> gold_batch >> gold_speed >> gold_cube
gold_cube >> train_tti >> export_postgres_staging
```

Les tâches sont séquentielles pour limiter la consommation mémoire.

### 11.3 Paramètres documentés

-   Pas de planification automatique dans la configuration utilisée
    (`schedule` nul).
-   `catchup=False`.
-   `max_active_runs=1`.
-   `max_active_tasks=1`.
-   Timeout global de quatre heures.
-   `retries=0`.
-   Exécution manuelle pour la démonstration.

Chaque BashOperator utilise le venv jobs et définit le répertoire de
travail `/opt/project`, ainsi que `PYTHONPATH=/opt/project`.

### 11.4 Ressources Airflow/Spark

Paramètres appliqués dans l'environnement documenté :

``` yaml
AIRFLOW__WEBSERVER__WORKERS: "1"
AIRFLOW__WEBSERVER__WORKER_TIMEOUT: "180"
SPARK_DRIVER_MEMORY: 768m
SPARK_MASTER: local[1]
```

La limite mémoire du conteneur Airflow est de 2 Go. Le DAG a été exécuté
avec succès dans cette configuration.

### 11.5 Vérification

``` bash
docker compose ps airflow
docker compose logs --tail=100 airflow
```

Dans l'interface Airflow : 1. ouvrir le DAG `tracking_um_pipeline` ; 2.
déclencher le DAG manuellement ; 3. vérifier les six tâches ; 4. ouvrir
les logs des tâches en cas d'échec.

Vérifier les erreurs d'import :

``` bash
docker compose exec airflow airflow dags list-import-errors
```

Résultat obtenu pendant la validation :

``` text
No data found
```

### 11.6 Résultat de l'exécution

Les six tâches ont été exécutées avec succès. Les tables staging ont été
alimentées avec : - 16 800 lignes Gold ; - 10 zones ; - 168 fenêtres de
métriques.

Le job MLflow a enregistré une nouvelle exécution de l'expérience
`Tracking-UM-TTI-Gold`.

------------------------------------------------------------------------

## 12. Superset --- Business Intelligence

Superset est connecté à PostgreSQL :

-   hôte PostgreSQL dans le réseau Docker : `postgres:5432` ;
-   base : `serving` ;
-   schéma : `analytics`.

Le dashboard réalisé contient cinq visualisations documentées :

1.  KPI du TTI global.
2.  TTI par commune.
3.  Évolution temporelle du TTI.
4.  Top 10 des zones congestionnées.
5.  Observations par fenêtre horaire.

Des filtres temporels ont été testés sur des sous-périodes de la
semaine. Les KPI ont changé entre les périodes, ce qui confirme que le
filtre agit sur les données.

### Contrôle visuel final

Le dashboard Superset a été vérifié visuellement après la publication
des tables finales. L'utilisateur a confirmé que l'affichage
fonctionnait.

URL locale habituelle :

``` text
http://localhost:8088
```

------------------------------------------------------------------------

## 13. Grafana --- Monitoring

Grafana est exécuté avec l'image documentée :

``` text
grafana/grafana:11.4.0
```

Port local :

``` text
3000
```

Le volume persistant `grafana_data` est conservé.

### 13.1 Source de données PostgreSQL

La source configurée est :

``` text
Tracking-UM-PostgreSQL
```

Paramètres techniques documentés : - hôte : `postgres:5432` ; - base :
`serving` ; - utilisateur : `tum` ; - TLS désactivé dans l'environnement
local ; - version PostgreSQL sélectionnée : 15.

Le test de connexion Grafana a renvoyé :

``` text
Database Connection OK
```

Le mot de passe reste dans la configuration privée et ne doit pas être
copié dans cette documentation.

### 13.2 Dashboard

Le dashboard consolidé contient des panneaux KPI, des séries temporelles
et un classement Top 10.

L'utilisateur a confirmé que le dashboard fonctionnait visuellement
après la publication.

URL locale habituelle :

``` text
http://localhost:3000
```

### 13.3 Limite d'interprétation

La table `realtime_metrics` est construite à partir du Gold historique.
Elle fournit des métriques horaires et une visualisation de type
monitoring, mais ne prouve pas l'existence d'une ingestion live
actuellement active.

------------------------------------------------------------------------

## 14. Configuration et variables d'environnement

Le fichier `.env` contient des variables privées, notamment des
identifiants MinIO, PostgreSQL, Superset et Grafana.

Il ne doit jamais être ajouté au dépôt public.

Exemple de familles de variables utilisées (noms indicatifs relevés dans
la configuration) :

``` text
MINIO_ROOT_USER
MINIO_ROOT_PASSWORD
POSTGRES_USER
POSTGRES_PASSWORD
SUPERSET_SECRET_KEY
GRAFANA_ADMIN_PASSWORD
S3_ENDPOINT
MLFLOW_TRACKING_URI
SPARK_MASTER
SPARK_DRIVER_MEMORY
KAFKA_BOOTSTRAP
```

Le fichier `config/settings.py` charge `.env` si le fichier est présent
et lisible, sans écraser les variables d'environnement déjà définies.

Vérifier les permissions sans afficher le contenu :

``` bash
ls -l .env
stat -c '%a %U %n' .env
```

La permission `600` a été utilisée pour le fichier `.env`.

**Ne jamais utiliser `cat .env`, `env` ou `printenv` dans une capture
destinée à être partagée.** Pour diagnostiquer une variable, afficher
uniquement si elle est définie, jamais sa valeur.

------------------------------------------------------------------------

## 15. Commandes d'exploitation utiles

### 15.1 État des conteneurs

``` bash
docker compose ps
docker ps
```

### 15.2 Logs

``` bash
docker compose logs --tail=100 postgres
docker compose logs --tail=100 airflow
docker compose logs --tail=100 mlflow
docker compose logs --tail=100 superset
docker compose logs --tail=100 grafana
```

### 15.3 PostgreSQL

``` bash
docker compose exec postgres psql -P pager=off -U tum -d serving
```

Lister les tables analytiques :

``` sql
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_schema = 'analytics'
ORDER BY table_name;
```

Compter les lignes :

``` sql
SELECT COUNT(*) FROM analytics.gold_cube_serving;
SELECT COUNT(*) FROM analytics.top_zones;
SELECT COUNT(*) FROM analytics.realtime_metrics;
```

Vérifier la période :

``` sql
SELECT
    MIN(window_start),
    MAX(window_start),
    COUNT(*)
FROM analytics.gold_cube_serving;
```

### 15.4 Airflow

``` bash
docker compose exec airflow airflow dags list
docker compose exec airflow airflow dags list-import-errors
```

### 15.5 Configuration Compose

``` bash
docker compose config -q
```

### 15.6 Ressources

``` bash
docker stats --no-stream
free -h
df -h
```

### 15.7 Ne pas faire sans précaution

-   Ne pas exécuter `docker compose down -v` : cela peut supprimer les
    volumes persistants.
-   Ne pas supprimer `pg_data`, `minio_data`, `mlflow_data`,
    `grafana_data` ou `superset_home`.
-   Ne pas relancer un job qui écrase Bronze/Delta sans vérifier son
    mode d'écriture.
-   Ne pas publier directement vers les tables finales sans sauvegarde
    et validation.
-   Ne pas modifier les horodatages pour faire correspondre les
    dashboards sans remonter à la source.

------------------------------------------------------------------------

## 16. Sécurité, confidentialité et RGPD

Le projet a intégré plusieurs éléments utiles :

-   agrégation des trajets par cellule H3 ;
-   retrait des identifiants de points et coordonnées individuelles de
    la sortie Silver agrégée ;
-   validation des données ;
-   séparation des tables staging et finales ;
-   stockage des secrets dans `.env` ;
-   sauvegardes des tables finales avant publication.

Pour une mise en production, il faudrait compléter ces mesures :

1.  Gestion des rôles et droits selon le principe du moindre privilège.
2.  Rotation des secrets et gestion centralisée des clés.
3.  Clé Fernet persistante pour Airflow ; les logs ont signalé une clé
    de chiffrement vide dans l'environnement de démonstration.
4.  Politique de rétention et suppression des données.
5.  Documentation de la finalité et de la base légale du traitement.
6.  Analyse des risques de ré-identification des cellules H3 peu
    peuplées.
7.  Chiffrement des communications et sauvegardes.
8.  Contrôle d'accès aux dashboards et exports.
9.  Journalisation des accès et opérations sensibles.
10. Vérification de la conformité juridique par les responsables
    compétents.

La présence d'une agrégation géographique ne suffit pas, à elle seule, à
affirmer que le système est entièrement conforme au RGPD ou à la loi
marocaine 09-08.

------------------------------------------------------------------------

## 17. Limites connues et améliorations possibles

### 17.1 Streaming

L'architecture contient Kafka et des jobs de streaming, mais la
démonstration analytique publiée repose sur une semaine historique
synthétique. Une démonstration de flux live nécessiterait un producteur
actif, une consommation continue, des checkpoints suivis et des
métriques de fraîcheur.

### 17.2 Orchestration

Le DAG Airflow a été déclenché manuellement. Pour une exploitation
récurrente, définir une planification, des règles de reprise, des
alertes, des contrôles d'idempotence et une stratégie de publication
atomique.

### 17.3 ML

Le GBT améliore la baseline sur le jeu de test documenté. Il faudrait
ajouter : - validation sur plusieurs semaines ; - comparaison avec
d'autres modèles ; - suivi de dérive des données ; - analyse des erreurs
par commune et tranche horaire ; - versionnement du jeu de données et du
schéma de features.

### 17.4 Lakehouse et catalogue

Delta Lake est utilisé. Les exigences du cours mentionnent aussi les
formats de type Iceberg ; ne pas prétendre qu'Iceberg est déployé si le
dépôt ne le confirme pas.

Un catalogue de métadonnées, un lignage explicite, une classification
des données et une documentation des schémas sont à formaliser si ces
éléments ne sont pas encore implémentés.

### 17.5 Connecteurs d'ingestion

Kafka Connect est présent dans l'architecture. La présence d'un service
Kafka Connect ne prouve pas à elle seule qu'un connecteur Debezium ou
NiFi est configuré et exploité. Documenter précisément le connecteur
réellement utilisé et son rôle. Ne pas revendiquer Debezium/NiFi sans
preuve dans le dépôt et les exécutions.

### 17.6 Disponibilité

L'environnement est un prototype local Docker Compose. Il ne comporte
pas nécessairement la haute disponibilité, la réplication, le
dimensionnement, la supervision de production ou la reprise après
sinistre d'une plateforme déployée en production.

------------------------------------------------------------------------

## 18. Scénario de démonstration pour la soutenance

Ordre conseillé :

1.  Présenter le besoin : analyser la circulation à Casablanca.
2.  Montrer l'architecture générale et les sources.
3.  Montrer MinIO et les couches Bronze/Silver/Gold.
4.  Expliquer le contrôle qualité Great Expectations.
5.  Montrer l'agrégation H3 et les fenêtres temporelles.
6.  Montrer le DAG Airflow et les six tâches réussies.
7.  Ouvrir MLflow et expliquer les métriques du GBT face à la baseline.
8.  Montrer les tables de serving PostgreSQL et leurs comptes.
9.  Présenter Superset : indicateurs et analyses par commune/temps.
10. Présenter Grafana : KPI et séries temporelles.
11. Expliquer la confidentialité, les limites et les perspectives.

### Formulation honnête de la démonstration

> « La plateforme traite un jeu historique synthétique représentant une
> semaine de trafic à Casablanca. Les données sont organisées dans une
> architecture Bronze/Silver/Gold, contrôlées avec Great Expectations,
> enrichies par des caractéristiques géospatiales et exploitées par un
> modèle Spark MLlib. Airflow orchestre les traitements, MLflow conserve
> les expériences, PostgreSQL sert les indicateurs et Superset/Grafana
> assurent la restitution. L'architecture prévoit un chemin Kafka, mais
> les résultats présentés correspondent au replay historique et ne
> doivent pas être interprétés comme du trafic live. »

------------------------------------------------------------------------

## 19. Checklist de livraison

### Environnement

-   [x] WSL2 et Docker fonctionnels.
-   [x] Python 3.11 et Java 17 vérifiés.
-   [x] Configuration Docker Compose valide.
-   [x] Services principaux démarrés.

### Data Engineering

-   [x] Sources Parquet trafic et OSM disponibles.
-   [x] Données Bronze présentes dans MinIO.
-   [x] Silver batch exécuté.
-   [x] Contrôles Great Expectations intégrés.
-   [x] Enrichissements Gold exécutés.
-   [x] Cube Gold construit.
-   [x] Tables Delta présentes.

### Machine Learning

-   [x] Pipeline Spark MLlib exécuté.
-   [x] Séparation temporelle implémentée.
-   [x] Baseline comparée au GBT.
-   [x] Runs et métriques enregistrés dans MLflow.

### Orchestration et Serving

-   [x] DAG Airflow détecté sans erreur d'import.
-   [x] Six tâches exécutées avec succès.
-   [x] Tables staging alimentées.
-   [x] Sauvegardes PostgreSQL créées.
-   [x] Publication transactionnelle effectuée.
-   [x] Comptes et période finale vérifiés.

### Visualisation

-   [x] Connexion PostgreSQL de Superset opérationnelle.
-   [x] Dashboard Superset vérifié visuellement par l'utilisateur.
-   [x] Connexion PostgreSQL Grafana testée.
-   [x] Dashboard Grafana vérifié visuellement par l'utilisateur.

### À documenter ou renforcer

-   [ ] Captures d'écran propres pour le rapport.
-   [ ] Inventaire exact des connecteurs Kafka réellement configurés.
-   [ ] Catalogue de métadonnées et lignage, si exigés.
-   [ ] Politique de rétention et rôles de sécurité.
-   [ ] Clé Fernet persistante Airflow.
-   [ ] Stratégie de reprise et d'alerting.
-   [ ] Validation ML sur une période indépendante.
-   [ ] Démonstration live distincte du replay historique, si demandée.
-   [ ] Vérification des exigences Iceberg/Debezium/NiFi selon le barème
    du professeur.

------------------------------------------------------------------------

## 20. Conclusion

Tracking-UM met en œuvre une chaîne décisionnelle Big Data intégrée,
depuis les sources de mobilité jusqu'aux tableaux de bord. Les
traitements Spark, les couches Delta, les contrôles qualité, le modèle
MLlib, MLflow, Airflow, PostgreSQL, Superset et Grafana ont été exécutés
et vérifiés dans l'environnement local documenté.

La publication PostgreSQL du 29 décembre 2026 a corrigé l'alignement
temporel des tables finales en utilisant la référence source du lundi 5
janvier 2026. Les anciennes données ont été conservées dans trois tables
de sauvegarde.

Le projet constitue un prototype académique fonctionnel. Les prochaines
améliorations portent principalement sur la formalisation du catalogue
et du lignage, la sécurité de production, la validation du modèle sur
des périodes indépendantes et la distinction explicite entre replay
historique et streaming live.

------------------------------------------------------------------------

## Annexe A --- Références de fichiers à consulter

Avant une livraison finale, vérifier les implémentations dans les
fichiers suivants :

``` text
config/settings.py
spark_jobs/common/spark_session.py
spark_jobs/common/silver.py
spark_jobs/silver_batch.py
spark_jobs/silver_stream.py
spark_jobs/stream_bronze.py
spark_jobs/gold_batch.py
spark_jobs/gold_speed.py
spark_jobs/gold_cube.py
spark_jobs/train_tti.py
spark_jobs/export_postgres.py
quality/silver_suite.py
ingestion/producer.py
ingestion/load_bronze.py
airflow/dags/tracking_um_pipeline.py
docker-compose.yml
```

## Annexe B --- Rappel des tables PostgreSQL

  --------------------------------------------------------------------------------------------------
  Table                                           Usage                             Lignes vérifiées
  ----------------------------------------------- --------------------- ----------------------------
  `analytics.gold_cube_serving`                   Cube analytique final                       16 800

  `analytics.top_zones`                           Top 10 des zones                                10

  `analytics.realtime_metrics`                    Indicateurs horaires                           168

  `analytics.gold_cube_serving_staging`           Staging cube                                16 800

  `analytics.top_zones_staging`                   Staging Top 10                                  10

  `analytics.realtime_metrics_staging`            Staging métriques                              168

  `analytics.gold_cube_serving_backup_20261229`   Sauvegarde avant                            16 800
                                                  publication           

  `analytics.top_zones_backup_20261229`           Sauvegarde avant                                10
                                                  publication           

  `analytics.realtime_metrics_backup_20261229`    Sauvegarde avant                               168
                                                  publication           
  --------------------------------------------------------------------------------------------------

> Les tables staging et backup sont conservées à des fins de reprise et
> de traçabilité. Ne pas les supprimer sans procédure de sauvegarde et
> validation.
