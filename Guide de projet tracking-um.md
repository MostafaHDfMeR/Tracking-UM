# Tracking-UM : guide de projet

Plateforme d'anticipation de la mobilité urbaine à Casablanca. Projet du cours Processus Décisionnel Big Data, trinôme, 4 semaines.

Ce fichier est notre référence unique : contexte, architecture, outils, données, installation, organisation du travail. Quelqu'un qui part de zéro doit pouvoir monter tout l'environnement en le suivant dans l'ordre, sans perdre des heures sur des bugs réseau ou des images obsolètes. Quand une commande échoue, on corrige ce fichier dans le même commit pour éviter que le suivant ne refasse la même erreur.

Convention pour les commandes : chaque bloc précise où il se lance. Il y a deux terminaux différents et les mélanger est l'erreur la plus fréquente.

|Terminal|Reconnaissable à|Sert à|
|-|-|-|
|PowerShell (Windows)|`PS C:\...>`|Configurer WSL lui-même (`wsl ...`, `.wslconfig`)|
|Ubuntu (WSL2)|`user@PC:~$`|Tout le reste : `git`, `python`, `docker`, `spark`|

## Sommaire

0. À lire avant de commencer
1. Contexte, problème métier et RGPD
2. Architecture
3. Stack technique
4. Données
5. Installation pas à pas
6. Profils Docker et mémoire
7. Organisation du trinôme (4 semaines)
8. Dépannage
9. Annexe : variante Dev Container (sans terminal Ubuntu)
10. Commandes essentielles pour démarrer cette tâche (Bloc 1 / Setup)

---

## 0. À lire avant de commencer

Six points techniques s'écartent des documents initiaux du cours. À connaître avant de commencer :

1. **Granularité du dataset Mendeley :** D'après sa fiche, il contient 440 trajectoires dont les temps de trajet viennent de l'API Waze, relevés chaque heure pendant une semaine (indice TTI), plus des variables par commune (22 communes). Ça représente environ 74 000 lignes, pas de pas de 15 minutes et pas de traces GPS brutes. Le pas de temps devient donc un paramètre (`WINDOW_MINUTES`, fixé à 60 par défaut) et l'écart avec la fiche de validation (15 minutes) est documenté et justifié dans le rapport. Détails en section 4.2.
2. **MinIO construit depuis les sources :** L'image Docker officielle `minio/minio` n'est plus publiée sur Docker Hub (`pull access denied`). On ne fait donc plus `docker pull minio/minio` : on compile l'image `tum-minio:local` directement depuis notre `docker/minio/Dockerfile` (section 5.6).
3. **Couche de service PostgreSQL :** Superset et Grafana ne savent pas lire du Delta Lake directement sur MinIO. On ajoute un conteneur Postgres où Spark écrit le Gold agrégé (section 2.4).
4. **Spark en mode local :** Spark tourne dans notre environnement virtuel Python (`.venv`), pas en cluster Docker. C'est un compromis RAM indispensable pour faire tenir Kafka, MinIO et Spark sur une machine de 8 à 16 Go. Le code reste portable vers un cluster en changeant simplement `SPARK_MASTER`.
5. **Bbox élargie à l'est :** trois points Mendeley (Echchallalate) sont à l'est de `-7.45`. La limite orientale passe à `-7.38` (`CASA_BBOX`), pour le filtre OSM comme pour les contrôles qualité.
6. **Fichier Mendeley à corriger :** en-têtes sur plusieurs lignes, unités mélangées et aucune date calendaire. On le lit avec notre propre parseur (section 4.2).

---

## 1. Contexte, problème métier et RGPD

### 1.1 Problème

À Casablanca, la charge de trafic varie fortement selon les créneaux horaires, les jours ouvrés et les secteurs : Maârif, Anfa, Aïn Sebaâ, Sidi Bernoussi, abords des gares ONCF et des stations Casa Tramway. Quand l'offre de transport est mal répartie, certains axes saturent pendant que d'autres zones restent sous-utilisées.

Le projet construit une plateforme décisionnelle qui anticipe la congestion et la demande de mobilité par cellule hexagonale Uber H3 et par fenêtre de temps, en croisant deux sources :

* un référentiel routier statique (batch) : OpenStreetMap Maroc via Geofabrik, filtré sur la bounding box de Casablanca ;
* des mesures de trafic (historique batch et flux temps réel) : le jeu Mendeley *"Dataset for traffic analysis in Casablanca, Morocco"*, rejoué en continu dans Kafka pour simuler des capteurs.

### 1.2 Question prédictive et KPIs

**Question :** Quel sera l'indice de congestion et le volume de demande dans chaque hexagone H3 de Casablanca sur les prochaines fenêtres de temps ?

**KPIs suivis :**

* indice moyen de temps de trajet (TTI) par quartier (commune) ;
* taux de saturation par hexagone H3 ;
* top 10 des zones critiques en temps réel ;
* performance du modèle prédictif : RMSE et R².

### 1.3 RGPD et anonymisation spatiale

* Aucune donnée nominative et aucun identifiant de véhicule, d'appareil ou de trace n'est conservé. Si une colonne de ce type apparaît dans une source, elle est supprimée dès l'entrée dans Silver.
* Les positions sont agrégées dans des cellules Uber H3 de résolution 8 (environ 0,74 km²) ou 9 (environ 0,1 km²) et par fenêtre de temps dès Silver, rendant impossible toute reconstitution d'un déplacement individuel.
* Résolution par défaut : `8` (`H3_RESOLUTION`). On ne passe à `9` que si la densité spatiale des données le justifie.
* Accès MinIO cloisonné par comptes de service : lecture/écriture pour Spark et Airflow, lecture seule sur `gold` pour Superset et Grafana.
* Note pour le rapport : les données Mendeley sont déjà des temps de trajet par trajectoire. On applique strictement ces règles d'anonymisation car le flux Kafka simule des remontées capteurs temps réel et l'architecture doit être *Privacy-by-Design*.

---

## 2. Architecture

### 2.1 Pourquoi Lambda, et ses limites

Notre besoin impose deux contraintes :
* **Branche Batch :** entraîner le modèle ML et réaliser la jointure géométrique avec le réseau routier OSM sur un historique consolidé.
* **Branche Speed :** ingérer à faible latence les événements depuis Kafka pour détecter les montées en charge et alerter en temps réel.

Les deux branches convergent dans la couche Gold.

**Limites identifiées (à discuter dans le rapport) :**
* double logique de traitement à maintenir (Spark Batch et Spark Structured Streaming) ;
* empreinte mémoire importante en local sous Docker Compose.

**Solution retenue :** Factoriser tout le nettoyage et le calcul d'index spatial H3 dans un module Python partagé (`spark_jobs/common/`), importé aussi bien par les jobs batch que streaming.

### 2.2 Vue d'ensemble

```
Sources                Ingestion                 Lakehouse Delta (MinIO)                    Restitution
OSM Geofabrik ---+
                 +-(batch)--------------------> Bronze --> Silver --> Gold --> Postgres --> Superset (cartes H3)
Mendeley xlsx ---+                                ^        GE + H3    cube +   (service)    Grafana (temps réel)
                                                  |                  features
Rejeu Kafka --> Kafka --> Connect (JSON brut) ----+                     |
                  |                                                      +--> GBTRegressor --> MLflow
                  +--> Spark Structured Streaming ------------------> gold_speed

Airflow orchestre : contrôles qualité, jobs Spark, réentraînement
```

### 2.3 Les trois couches (Architecture Médaillon)

* **Bronze (`s3a://bronze/`) :** Données brutes au format Delta, sans altération métier, enrichies de deux colonnes techniques : `ingestion_timestamp` et `source_system`. Contient les couches OSM filtrées, le Mendeley converti et les messages Kafka bruts.
* **Silver (`s3a://silver/`) :** Validation bloquante via Great Expectations avant écriture. Nettoyage, déduplication, typage strict, suppression de tout identifiant, calcul de `h3_index` (résolution 8) et jointure avec les attributs routiers OSM (longueur de voirie par type, arrêts de transport).
* **Gold (`s3a://gold/`) :** Grille spatio-temporelle fixe `(h3_index, window_start)`. Deux tables distinctes (`gold_batch` et `gold_speed`) unifiées par une vue SQL `gold_cube`, plus une table de features pour le ML. Séparer `gold_batch` et `gold_speed` évite les conflits d'écriture concurrente Delta sur S3/MinIO.

### 2.4 Couche de service (Postgres)

Superset et Grafana n'ayant pas de connecteur natif Delta Lake, Spark exporte en JDBC les tables agrégées Gold vers PostgreSQL (`gold_cube_serving`, `top_zones`, métriques temps réel). Le même conteneur Postgres héberge aussi la base de métadonnées d'Airflow.

Pour les cartes thermiques sous Superset, on stocke le polygone GeoJSON de chaque hexagone (`h3.h3_to_geo_boundary(h, geo_json=True)`) afin de l'afficher avec la couche deck.gl Polygon (fond de carte via `MAPBOX_API_KEY`).

### 2.5 Modèle prédictif

* **Algorithme :** `GBTRegressor` (Spark MLlib), suivi sous MLflow (hyperparamètres, RMSE, R², artefacts).
* **Cible :** indice de congestion (TTI) à $t+1$ par hexagone H3.
* **Features :** heure, jour de la semaine, indicateur week-end, lags temporels, moyenne glissante, densité routière OSM, nombre d'arrêts de transport, commune.
* **Validation :** découpage strictement temporel (ex. lundi–samedi en train, dimanche en test), jamais aléatoire.

### 2.6 Qualité (Great Expectations)

Validation déclarative à l'entrée de Silver : schéma, non-nullité des colonnes clés (timestamp, TTI, coordonnées/zone), appartenance à la bbox de Casablanca, plage de valeurs TTI cohérente (0,9 à 10 sur ces données). Tout échec bloque l'ingestion vers Silver.

### 2.7 Gouvernance

* **Catalogue :** tables Delta enregistrées dans le catalogue Spark local (metastore Derby).
* **Lignage :** traçabilité assurée par `source_system` et `ingestion_timestamp`.
* **Sécurité :** comptes de service MinIO dédiés avec politiques cloisonnées (lecture seule sur `gold` pour la BI).

---

## 3. Stack technique

|Outil|Version|Rôle dans le projet|
|-|-|-|
|WSL2 + Ubuntu 22.04|WSL2|Environnement Linux sous Windows, plafonné en RAM par `.wslconfig`|
|Docker Desktop + Compose|récent|Conteneurisation de MinIO, Kafka, Connect, MLflow, Postgres, Airflow, Superset, Grafana|
|Python|3.11|Environnement d'exécution compatible PySpark 3.5.1, h3 et geopandas|
|Java|17|JVM requise par PySpark|
|PySpark|3.5.1|Traitement Batch, Structured Streaming, Spark SQL, MLlib|
|delta-spark|3.1.0|Format transactionnel ACID sur MinIO|
|hadoop-aws + aws-java-sdk-bundle|3.3.4 / 1.12.262|Connecteur `s3a://` vers MinIO|
|spark-sql-kafka-0-10|3.5.1|Connecteur Kafka pour Structured Streaming|
|PostgreSQL JDBC|42.7.3|Export des tables Gold vers PostgreSQL|
|h3 (Python)|3.7.7|Indexation spatiale hexagonale (API v3)|
|geopandas + shapely|récent|Manipulation des shapefiles OSM et découpage spatial|
|pandas + openpyxl + pyarrow|pandas < 2.3|Conversion des fichiers Excel Mendeley en Parquet|
|kafka-python|récent|Producteur Python de simulation de flux|
|Apache Kafka + Zookeeper|Confluent 7.5.0|Bus de messages temps réel|
|Kafka Connect|Confluent 7.5.0|Connectivité Kafka (`tum-connect:local`)|
|MinIO|compilé depuis sources|Stockage objet S3 local (`bronze`, `silver`, `gold`)|
|Great Expectations|version figée|Tests de qualité des données avant Silver|
|MLflow|2.12.1|Tracking des runs ML et registre de modèles|
|PostgreSQL|16|Base de service BI et métadonnées Airflow|
|Apache Airflow|2.10.5|Orchestration des pipelines|
|Apache Superset|4.1.1|Tableaux de bord décisionnels et cartes H3|
|Grafana|11.4.0|Monitoring temps réel et alertes|

---

## 4. Données

### 4.1 OpenStreetMap Maroc (Geofabrik)

* **Source :** https://download.geofabrik.de/africa/morocco/morocco-latest-free.shp.zip (les fichiers du Maroc sont dans le dossier `morocco/` ; l'ancienne adresse renvoie `404`).
* **Couches utiles :** `gis_osm_roads_free_1` (voirie), `gis_osm_transport_free_1` (arrêts), `gis_osm_railways_free_1` (voies ferrées).
* **Bbox Casablanca :** longitude `[-7.75, -7.38]`, latitude `[33.45, 33.65]`.
* **Points d'attention :** on calcule la longueur de voirie par hexagone et par type (`fclass`), et on impute une vitesse par défaut lorsque `maxspeed == 0`.

### 4.2 Mendeley : Dataset for traffic analysis in Casablanca, Morocco

* **Source :** https://data.mendeley.com/datasets/8hj76bpzpv (téléchargement manuel).
* **Structure :** 440 trajectoires Waze relevées toutes les heures sur 7 jours, soit 73 920 lignes, plus des variables pour 22 communes. Le classeur contient une feuille de coordonnées (110 points), quatre feuilles par commune et une feuille par jour.
* **En-têtes :** les feuilles journalières ont des lignes de titre, des cellules fusionnées et 24 colonnes horaires. Un `pd.read_excel` direct les lit mal : on utilise `ingestion/mendeley.py`.
* **Coordonnées :** origine et destination ont leurs latitude et longitude. La projection des communes avec `h3.polyfill` est inutile.
* **Unités :** un temps de trajet ≥ 1000 est à diviser par 1000 (`10283` = 10,283 min, 42 174 valeurs). Une distance ≥ 100 est en mètres. Bronze garde les valeurs brutes ; le producteur les convertit et Silver devra appliquer les mêmes règles (`spark_jobs/common/cleaning.py`).
* **Dates :** le fichier donne seulement le jour de la semaine et l'heure. Le rejeu fabrique une semaine à partir de `REFERENCE_MONDAY=2026-01-05`. À signaler dans le rapport.
* **TTI :** on garde la colonne source. Elle ne correspond au rapport temps/distance que sur environ 69 % des lignes, donc on ne la recalcule pas.
* **Adaptation :** granularité horaire (`WINDOW_MINUTES=60`).

### 4.3 Partage des données filtrées

Un seul membre télécharge le shapefile national, le filtre sur la bbox de Casablanca et partage l'archive légère `casa_osm.zip` (via GitHub Release ou Drive). Le dossier `data/` est exclu de Git. L'archive doit avoir été filtrée avec la bbox `-7.38`.

### 4.4 Pipeline par couche

1. **Bronze :** ingestion brute en Delta avec `ingestion_timestamp` et `source_system`.
2. **Silver :** validation Great Expectations -> nettoyage, conversion des unités & suppression des IDs -> calcul `h3_index` (res 8) & `window_start` -> enrichissement OSM.
3. **Gold :** agrégation spatio-temporelle `(h3_index, window_start)` -> tables `gold_batch` et `gold_speed` -> vue `gold_cube` -> export JDBC vers Postgres + table de features ML.

---

## 5. Installation pas à pas

### 5.0 Dimensionnement selon la machine

|RAM de la machine|memory|processors|swap|Usage réaliste|
|-|-|-|-|-|
|16 Go|10GB|6|4GB|Tous les profils, `full` possible pour la démo|
|12 Go|7GB|4|3GB|Un profil à la fois, `ingestion` + `ml` avec `SPARK_DRIVER_MEMORY=1g`|
|8 Go|5GB|4|4GB|Un profil à la fois, Spark en `local[2]` avec `1g`|

Vérifier ses ressources dans **PowerShell (Windows)** :
```powershell
systeminfo | findstr /C:"Total Physical Memory"
$env:NUMBER_OF_PROCESSORS
```

### 5.1 WSL2 et Ubuntu

Terminal : **PowerShell (Windows)** en administrateur.

```powershell
# Vérifier les distributions installées
wsl -l -v

# Installer Ubuntu 22.04 si absent et le définir par défaut
wsl --install -d Ubuntu-22.04
wsl --set-default Ubuntu-22.04

# Configurer les limites RAM/CPU (adapter selon tableau 5.0)
Set-Content -Path "$env:USERPROFILE\.wslconfig" -Value "[wsl2]","memory=10GB","processors=6","swap=4GB"

# Redémarrer WSL pour appliquer la configuration
wsl --shutdown
```

Relancer Docker Desktop, puis vérifier dans **Ubuntu (WSL2)** :
```bash
free -h
nproc
```

### 5.2 Configuration réseau & DNS WSL2 + Docker Desktop (Indispensable)

> **Pourquoi cette étape ?** Par défaut, WSL2 régénère `/etc/resolv.conf` avec `10.255.255.254` et Docker télécharge plusieurs couches en parallèle, ce qui provoque des timeouts (`TLS handshake timeout`, `timeout awaiting response headers` ou `UnknownHostException`) lors des pulls et builds. On verrouille le DNS sur Google/Cloudflare (`8.8.8.8`, `1.1.1.1`).

1. **Dans Ubuntu (WSL2) :** empêcher WSL2 d'écraser `/etc/resolv.conf` et fixer les serveurs DNS :
```bash
# Bloquer la génération automatique du resolv.conf par WSL
sudo tee /etc/wsl.conf > /dev/null << 'EOF'
[network]
generateResolvConf = false
EOF

# Remplacer le DNS interne WSL par 8.8.8.8 et 1.1.1.1
sudo rm -f /etc/resolv.conf
sudo tee /etc/resolv.conf > /dev/null << 'EOF'
nameserver 8.8.8.8
nameserver 1.1.1.1
EOF

# Vérifier que le fichier est bien pris en compte
cat /etc/resolv.conf
```

2. **Dans Docker Desktop (Windows) :**
   * Aller dans **Settings -> General** : cocher *Use the WSL 2 based engine*.
   * Aller dans **Settings -> Resources -> WSL integration** : activer *Ubuntu-22.04*.
   * Aller dans **Settings -> Docker Engine** : ajouter les DNS publics et limiter les téléchargements simultanés à `1` pour éviter les timeouts CDN :
   ```json
   {
     "dns": ["8.8.8.8", "1.1.1.1"],
     "max-concurrent-downloads": 1
   }
   ```
   * Cliquer sur **Apply & restart**.

3. **Vérification dans Ubuntu (WSL2) :**
```bash
docker --version && docker compose version
```

**Repli si les noms ne se résolvent pas.** Certains réseaux bloquent les DNS publics : `getent hosts repo1.maven.org` ne renvoie alors rien, même avec `8.8.8.8` en place. Essayer le résolveur fourni par WSL, qui passe par Windows :

```bash
echo 'nameserver 10.255.255.254' | sudo tee /etc/resolv.conf
getent hosts repo1.maven.org
```

Si Windows lui-même ne résout pas le nom (`nslookup repo1.maven.org` dans PowerShell), changer de réseau.

### 5.3 Dépôt et structure du projet

Le projet doit toujours être cloné dans le système de fichiers Linux (`~/projets/Tracking-UM`), jamais sous `/mnt/c` (performances disque très lentes sous WSL2).

Terminal : **Ubuntu (WSL2)**.

```bash
# Cloner le dépôt dans ~/projets
mkdir -p ~/projets && cd ~/projets
git clone https://github.com/MostafaHdfMEr/Tracking-UM.git
cd Tracking-UM

# Créer l'arborescence si non présente
mkdir -p data/{raw,bronze,silver,gold} ingestion spark_jobs/common quality airflow/dags notebooks docs .github scripts tests
mkdir -p config/connectors config/postgres docker/minio docker/connect/plugins docker/airflow docker/mlflow
```

Configurer les variables d'environnement locales (`.env` est ignoré par Git) :
```bash
cp .env.example .env
# IMPORTANT : éditer .env et mettre un MINIO_ROOT_PASSWORD d'au moins 8 caractères
```

Contenu de référence de `.env.example` :
```env
MINIO_ROOT_USER=tum_admin
MINIO_ROOT_PASSWORD=change-me-8chars
POSTGRES_USER=tum
POSTGRES_PASSWORD=change-me
GRAFANA_ADMIN_PASSWORD=change-me
SUPERSET_SECRET_KEY=change-me-long-random-string
MAPBOX_API_KEY=

S3_ENDPOINT=http://localhost:9000
KAFKA_BOOTSTRAP=localhost:9092
MLFLOW_TRACKING_URI=http://localhost:5000
POSTGRES_HOST=localhost
SPARK_MASTER=local[2]
SPARK_DRIVER_MEMORY=2g
WINDOW_MINUTES=60
H3_RESOLUTION=8
REPLAY_SPEED=3600
KAFKA_TOPIC=traffic_events
BRONZE_PATH=s3a://bronze
CONNECT_URL=http://localhost:8083
REFERENCE_MONDAY=2026-01-05
CASA_BBOX=-7.75,33.45,-7.38,33.65
```

### 5.4 Python 3.11, Java 17 et environnement virtuel

Terminal : **Ubuntu (WSL2)**, dans `~/projets/Tracking-UM`.

```bash
# Installer Python 3.11 et OpenJDK 17
sudo apt-get update
sudo apt-get install -y software-properties-common git curl unzip
sudo add-apt-repository -y ppa:deadsnakes/ppa
sudo apt-get update
sudo apt-get install -y python3.11 python3.11-venv python3.11-dev openjdk-17-jdk-headless

# Créer et activer le venv Python 3.11
python3.11 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

Vérification :
```bash
python --version     # Doit afficher Python 3.11.x
java -version        # Doit afficher openjdk 17
python -c "import pyspark, delta, h3, geopandas, mlflow, great_expectations, kafka; print('env OK')"
python -c "import h3; print(h3.geo_to_h3(33.5731, -7.5898, 8))"
```

### 5.5 VS Code

Depuis **Ubuntu (WSL2)** dans `~/projets/Tracking-UM` :
```bash
code .
```
* Vérifier en bas à gauche que VS Code affiche **`WSL: Ubuntu-22.04`**.
* Ouvrir la palette (`Ctrl+Shift+P`) -> **`Python: Select Interpreter`** -> choisir `.venv/bin/python`.

### 5.6 Stack Docker avec profils mémoire

Terminal : **Ubuntu (WSL2)**, dans `~/projets/Tracking-UM`.

#### 1. Dockerfiles du projet

`docker/minio/Dockerfile` (compilation de MinIO et `mc` depuis les sources Go, car `minio/minio` n'est plus sur Docker Hub) :
```bash
cat > docker/minio/Dockerfile << 'EOF'
FROM golang:1.24-bookworm AS build
RUN go install github.com/minio/minio@latest && go install github.com/minio/mc@latest

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /go/bin/minio /go/bin/mc /usr/local/bin/
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
EOF
```

`docker/connect/Dockerfile` (image officielle Confluent, plus les plugins placés à la main dans `docker/connect/plugins/`, sans appel réseau à `api.hub.confluent.io`) :
```bash
mkdir -p docker/connect/plugins && touch docker/connect/plugins/.gitkeep
cat > docker/connect/Dockerfile << 'EOF'
FROM confluentinc/cp-kafka-connect:7.5.0
COPY plugins/ /usr/share/confluent-hub-components/
EOF
printf 'docker/connect/plugins/*\n!docker/connect/plugins/.gitkeep\n' >> .gitignore   # une seule fois
```

`docker/mlflow/Dockerfile` :
```bash
cat > docker/mlflow/Dockerfile << 'EOF'
FROM python:3.11-slim
RUN pip install --no-cache-dir "numpy<2" "pandas<2.3" mlflow==2.12.1
EOF
```

`docker/airflow/Dockerfile` :
```bash
cat > docker/airflow/Dockerfile << 'EOF'
FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/airflow/jobs-venv \
    && /opt/airflow/jobs-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
EOF
```

`config/postgres/init.sql` :
```bash
cat > config/postgres/init.sql << 'EOF'
CREATE DATABASE airflow;
EOF
```

#### 2. `docker-compose.yml`

```bash
cat > docker-compose.yml << 'EOF'
name: tracking-um

x-s3-credentials: &s3-credentials
  AWS_ACCESS_KEY_ID: ${MINIO_ROOT_USER}
  AWS_SECRET_ACCESS_KEY: ${MINIO_ROOT_PASSWORD}

services:
  # ---------- Toujours actif ----------
  minio:
    build: ./docker/minio
    image: tum-minio:local
    container_name: tum-minio
    command: server /data --console-address ":9001"
    ports: ["9000:9000", "9001:9001"]
    environment:
      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
    volumes: ["minio_data:/data"]
    mem_limit: 512m

  # ---------- Profil ingestion ----------
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    profiles: ["ingestion", "full"]
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      KAFKA_HEAP_OPTS: "-Xmx256M -Xms128M"
    mem_limit: 512m

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    profiles: ["ingestion", "full"]
    depends_on: [zookeeper]
    ports: ["9092:9092"]
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENERS: INTERNAL://0.0.0.0:29092,EXTERNAL://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:29092,EXTERNAL://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_HEAP_OPTS: "-Xmx512M -Xms256M"
    mem_limit: 1g

  kafka-connect:
    build: ./docker/connect
    image: tum-connect:local
    profiles: ["ingestion", "full"]
    depends_on: [kafka]
    ports: ["8083:8083"]
    environment:
      <<: *s3-credentials
      CONNECT_BOOTSTRAP_SERVERS: kafka:29092
      CONNECT_REST_ADVERTISED_HOST_NAME: kafka-connect
      CONNECT_REST_PORT: 8083
      CONNECT_GROUP_ID: tum-connect
      CONNECT_CONFIG_STORAGE_TOPIC: _connect-configs
      CONNECT_OFFSET_STORAGE_TOPIC: _connect-offsets
      CONNECT_STATUS_STORAGE_TOPIC: _connect-status
      CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_STATUS_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_KEY_CONVERTER: org.apache.kafka.connect.storage.StringConverter
      CONNECT_VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE: "false"
      CONNECT_PLUGIN_PATH: /usr/share/java,/usr/share/confluent-hub-components
      KAFKA_HEAP_OPTS: "-Xmx512M -Xms256M"
    mem_limit: 1g

  # ---------- Profil ml (Spark tourne en local dans le venv) ----------
  mlflow:
    build: ./docker/mlflow
    image: tum-mlflow:local
    profiles: ["ml", "full"]
    ports: ["5000:5000"]
    command: >
      mlflow server --host 0.0.0.0 --port 5000
      --backend-store-uri sqlite:////mlflow/mlflow.db
      --default-artifact-root mlflow-artifacts:/
      --artifacts-destination /mlflow/artifacts
      --serve-artifacts
    volumes: ["mlflow_data:/mlflow"]
    mem_limit: 512m

  postgres:
    image: postgres:16-alpine
    profiles: ["ml", "bi", "full"]
    ports: ["5432:5432"]
    environment:
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_DB: serving
    volumes:
      - pg_data:/var/lib/postgresql/data
      - ./config/postgres/init.sql:/docker-entrypoint-initdb.d/init.sql:ro
    mem_limit: 256m

  # ---------- Profil bi ----------
  airflow:
    build:
      context: .
      dockerfile: docker/airflow/Dockerfile
    image: tum-airflow:local
    profiles: ["bi", "full"]
    depends_on: [postgres]
    restart: on-failure
    command: standalone
    ports: ["8080:8080"]
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/airflow
      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
      S3_ENDPOINT: http://minio:9000
      KAFKA_BOOTSTRAP: kafka:29092
      MLFLOW_TRACKING_URI: http://mlflow:5000
      POSTGRES_HOST: postgres
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./:/opt/project
    mem_limit: 2g

  superset:
    image: apache/superset:4.1.1
    profiles: ["bi", "full"]
    depends_on: [postgres]
    ports: ["8088:8088"]
    environment:
      SUPERSET_SECRET_KEY: ${SUPERSET_SECRET_KEY}
      MAPBOX_API_KEY: ${MAPBOX_API_KEY:-}
    volumes: ["superset_home:/app/superset_home"]
    mem_limit: 2g

  grafana:
    image: grafana/grafana:11.4.0
    profiles: ["bi", "full"]
    depends_on: [postgres]
    ports: ["3000:3000"]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: ${GRAFANA_ADMIN_PASSWORD}
    volumes: ["grafana_data:/var/lib/grafana"]
    mem_limit: 256m

volumes:
  minio_data:
  mlflow_data:
  pg_data:
  superset_home:
  grafana_data:
EOF
```

#### 3. Build et démarrage de MinIO

```bash
# Valider la syntaxe du compose
docker compose config -q && echo "compose OK"

# Compiler l'image tum-minio:local (prend quelques minutes la 1ère fois) et démarrer MinIO
docker compose build minio
docker compose up -d minio
docker compose ps
```

Vérification : la console web MinIO est accessible sur `http://localhost:9001` avec les identifiants du fichier `.env`.

### 5.7 Création des buckets MinIO (`bronze`, `silver`, `gold`)

Terminal : **Ubuntu (WSL2)** (exécuter `mc` à l'intérieur du conteneur `minio` car `mc` n'est pas installé sur l'hôte Ubuntu).

```bash
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc mb -p local/bronze local/silver local/gold && mc ls local'
```

Vérification : la commande affiche `bronze/`, `gold/` et `silver/`.

### 5.8 Kafka, Kafka Connect et création du topic `traffic_events`

Terminal : **Ubuntu (WSL2)**, dans `~/projets/Tracking-UM`.

```bash
# 1. Puller les images Confluent séquentiellement (évite les timeouts parallèles)
docker pull confluentinc/cp-zookeeper:7.5.0
docker pull confluentinc/cp-kafka:7.5.0
docker pull confluentinc/cp-kafka-connect:7.5.0

# 2. Construire tum-connect:local sans re-télécharger depuis Docker Hub (--pull=false)
docker build --pull=false -t tum-connect:local docker/connect

# 3. Démarrer le profil ingestion sans rebuild ni re-pull
docker compose --profile ingestion up -d --no-build --pull never

# 4. Créer le topic Kafka traffic_events (attendre ~10s que le broker soit prêt)
docker compose exec kafka kafka-topics \
  --bootstrap-server localhost:29092 \
  --create \
  --if-not-exists \
  --topic traffic_events \
  --partitions 1 \
  --replication-factor 1

# 5. Vérifier que le topic est bien créé et tester le client Python
docker compose exec kafka kafka-topics --bootstrap-server localhost:29092 --list
python -c "from kafka import KafkaProducer; KafkaProducer(bootstrap_servers='localhost:9092'); print('Kafka OK')"
```

Kafka affiche un `WARNING` sur les noms contenant `.` ou `_` : il est sans effet ici. Sans la ligne `Created topic`, le topic existait déjà.

#### Connecteur S3 Sink (archive JSON dans Bronze)

Le Cahier des Charges demande Kafka Connect vers Bronze. *À valider : pas encore testé sur nos machines.*

1. Télécharger le ZIP **10.6.x** depuis https://www.confluent.io/hub/confluentinc/kafka-connect-s3 (navigateur Windows).
2. L'extraire, reconstruire l'image et enregistrer le connecteur :
```bash
S3ZIP=$(find /mnt/c/Users/*/Downloads -maxdepth 1 -name 'confluentinc-kafka-connect-s3-*.zip' 2>/dev/null | head -1)
unzip -o "$S3ZIP" -d docker/connect/plugins/
docker compose --profile ingestion build kafka-connect
docker compose --profile ingestion up -d --no-build kafka-connect
sleep 60
curl -s -X POST -H "Content-Type: application/json" --data @config/connectors/s3-sink-bronze.json http://localhost:8083/connectors
curl -s http://localhost:8083/connectors/s3-sink-bronze/status   # connecteur et tâche RUNNING
```

---

### 5.9 Spark vers MinIO, Kafka et Postgres

La session Spark est centralisée dans `spark_jobs/common/spark_session.py` via la fonction `get_spark()`.

Paquets Maven requis :
* `io.delta:delta-spark_2.12:3.1.0`
* `org.apache.hadoop:hadoop-aws:3.3.4`
* `com.amazonaws:aws-java-sdk-bundle:1.12.262`
* `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`
* `org.postgresql:postgresql:42.7.3`

Test de fumée (MinIO démarré, `.venv` activé) :
```bash
python -m scripts.smoke_s3a     # attendu : PASS  Delta round trip on MinIO, rows = 5
```

Le premier lancement télécharge environ 340 Mo de JAR dans `~/.ivy2`. Les `WARN` `NativeCodeLoader` et `MetricsConfig` sont sans effet. Le niveau de log `WARN` se garde tel quel : il ne change que les messages affichés, pas les résultats.

---

### 5.10 Télécharger, filtrer et vérifier les données

Terminal : **Ubuntu (WSL2)**, venv activé, dans `~/projets/Tracking-UM`.

#### 1. OpenStreetMap Casablanca (filtrage immédiat sur la bbox)

Seul le fichier `.shp.zip` est nécessaire (environ 470 Mo). Inutile de prendre le `.osm.pbf` ou le `.gpkg.zip`.

```bash
mkdir -p data/raw/mendeley
wget -O data/raw/morocco-latest-free.shp.zip https://download.geofabrik.de/africa/morocco/morocco-latest-free.shp.zip
unzip -tq data/raw/morocco-latest-free.shp.zip      # attendu : No errors detected
python -m ingestion.filter_osm                      # lit le ZIP, écrit data/raw/osm_casa/*.parquet

# Supprimer l'archive nationale une fois filtrée
rm data/raw/morocco-latest-free.shp.zip
```

#### 2. Dataset Mendeley (audit et conversion en Parquet)

Télécharger le fichier `.xlsx` depuis https://data.mendeley.com/datasets/8hj76bpzpv, puis le copier (un seul `.xlsx` dans le dossier).

```bash
cp /mnt/c/Users/*/Downloads/"Dataset for traffic analysis in Casablanca, Morocco.xlsx" data/raw/mendeley/
python -m ingestion.convert_mendeley    # traffic (73920, 13) et 4 tables de 22 lignes
python -m ingestion.audit_raw           # aucune ligne ??
```

#### 3. Chargement Bronze et rejeu Kafka

Profil `ingestion` démarré et topic créé (5.8).

```bash
python -m ingestion.load_bronze              # Delta : Mendeley et OSM
python -m ingestion.producer --max-hours 2   # attendu : sent=880
python -m spark_jobs.stream_bronze --once    # Kafka -> Delta
python -m scripts.integration_test           # PASS ; SKIP sans le plugin S3
python -m ingestion.verify_bronze
```

Le test d'intégration ajoute 1 760 messages au topic. Des doublons dans Bronze sont normaux après un nouveau rejeu : Silver dédoublonnera sur `event_id`.

---

### 5.11 Premier démarrage des outils du bloc 3 (BI & Orchestration)

À exécuter uniquement lors du Bloc 3 :
```bash
docker compose --profile bi up -d --build

# Superset : initialisation initiale
docker compose --profile bi exec superset superset db upgrade
docker compose --profile bi exec superset superset fab create-admin --username admin --firstname Admin --lastname Tum --email admin@example.com --password admin
docker compose --profile bi exec superset superset init

# Airflow : récupérer le mot de passe admin généré
docker compose --profile bi exec airflow cat /opt/airflow/standalone_admin_password.txt
```

---

## 6. Profils Docker et mémoire

```bash
docker compose --profile ingestion up -d --no-build --pull never   # Bloc 1
docker compose --profile ml up -d                                  # Bloc 2
docker compose --profile bi up -d                                  # Bloc 3
docker compose --profile full up -d                                # Démo complète (16 Go RAM)
docker compose --profile full down                                 # Arrêt propre (conserve les volumes)
docker stats --no-stream                                           # Suivi RAM en direct
```

|Profil|Services|RAM approximative|Machine recommandée|
|-|-|-|-|
|(toujours)|MinIO|0,3 Go|Toutes|
|ingestion|Zookeeper, Kafka, Connect|2,5 Go|Toutes|
|ml|MLflow, Postgres + Spark local|3 Go (driver 2g)|Toutes (driver 1g sur 8 Go)|
|bi|Postgres, Airflow, Superset, Grafana|4 Go|16 Go de préférence|
|full|Tous les services|9 à 10 Go|16 Go uniquement|

---

## 7. Organisation du trinôme (4 semaines)

* **Bloc 1 (Semaine 1) — Ingestion, Lakehouse & Qualité :** Docker Compose, MinIO + buckets, Kafka + topic `traffic_events`, filtrage OSM/Mendeley, producteur Kafka, tables Bronze & Silver Delta, Great Expectations.
* **Bloc 2 (Semaines 2-3) — Analytics & Machine Learning :** Module partagé `spark_jobs/common/` (nettoyage + H3 res 8), jointure OSM/trafic, `gold_batch` / `gold_speed` / vue `gold_cube`, export Postgres, entraînement `GBTRegressor` sous MLflow.
* **Bloc 3 (Semaine 4) — Orchestration, BI & Gouvernance :** DAGs Airflow, dashboards Superset (cartes H3) et Grafana (temps réel), cloisonnement RGPD MinIO.

---

## 8. Dépannage

|Symptôme|Cause probable|Correction|
|-|-|-|
|`wsl: command not found` ou `Out-File: command not found`|Commande PowerShell exécutée dans Ubuntu (ou inversement)|Vérifier le terminal (`PS C:\...>` vs `user@PC:~$`)|
|`pull access denied` sur `minio/minio`|Image officielle archivée sur Docker Hub|Builder `tum-minio:local` via `docker compose build minio` (5.6)|
|`TLS handshake timeout` ou `timeout awaiting response headers`|Téléchargement parallèle Docker Hub ou DNS WSL2 instable|Fixer `8.8.8.8`/`1.1.1.1` dans `/etc/resolv.conf` + `max-concurrent-downloads: 1` dans Docker Desktop, et puller les images une par une (5.2 & 5.8)|
|`UnknownHostException: api.hub.confluent.io` au build Connect|Domaine Confluent Hub bloqué ou injoignable|Placer le plugin à la main dans `docker/connect/plugins/` et builder avec `--pull=false` (5.8)|
|`invalid argument "never" for "--pull" flag`|`docker build` attend `true` ou `false` (contrairement à `docker compose up`)|Utiliser `docker build --pull=false ...` et `docker compose up --pull never ...`|
|`mc: command not found` dans Ubuntu|`mc` est installé dans le conteneur MinIO, pas sur l'hôte|Exécuter via `docker compose exec minio sh -c 'mc ...'` (5.7)|
|Conteneur tué (code `137`)|Manque de mémoire RAM|Vérifier `docker stats`, lancer un seul profil à la fois, ajuster `mem_limit` ou `.wslconfig`|
|`404 Not Found` sur Geofabrik|Ancienne adresse|Utiliser `.../africa/morocco/morocco-latest-free.shp.zip` (5.10)|
|`repo1.maven.org not found` puis `JAVA_GATEWAY_EXITED`|WSL2 ne résout pas les noms, les JAR ne sont pas téléchargés|Vérifier avec `getent hosts repo1.maven.org`, appliquer le repli DNS (5.2), relancer|
|`WARNING` Kafka sur les métriques (`.` ou `_`)|Avertissement standard|Rien à faire|

---

## 9. Annexe : variante Dev Container (sans terminal Ubuntu)

Alternative si un membre préfère travailler 100 % dans un conteneur VS Code via `.devcontainer/` (`Ctrl+Shift+P` -> *Dev Containers: Reopen in Container*). Dans ce mode, `.env` utilise les noms de services Docker (`S3_ENDPOINT=http://minio:9000`, `KAFKA_BOOTSTRAP=kafka:29092`, `MLFLOW_TRACKING_URI=http://mlflow:5000`, `POSTGRES_HOST=postgres`).

---

## 10. Commandes essentielles pour démarrer cette tâche (Bloc 1 / Setup)

Quand un membre du groupe récupère le projet pour lancer l'environnement et la couche d'ingestion sur sa machine (**Terminal Ubuntu WSL2**, dans `~/projets/Tracking-UM`) :

```bash
# 1. Activer l'environnement virtuel Python 3.11 et vérifier la config locale
source .venv/bin/activate
cp -n .env.example .env   # Penser à mettre un MINIO_ROOT_PASSWORD >= 8 caractères dans .env

# 2. Vérifier le DNS WSL2 (8.8.8.8 et 1.1.1.1, ou le repli de la section 5.2)
cat /etc/resolv.conf

# 3. Construire et démarrer MinIO, puis créer les buckets bronze, silver et gold
docker compose build minio
docker compose up -d minio
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc mb -p local/bronze local/silver local/gold && mc ls local'

# 4. Puller les images Kafka/Zookeeper/Connect une par une et builder tum-connect:local
docker pull confluentinc/cp-zookeeper:7.5.0
docker pull confluentinc/cp-kafka:7.5.0
docker pull confluentinc/cp-kafka-connect:7.5.0
docker build --pull=false -t tum-connect:local docker/connect

# 5. Démarrer le profil ingestion et créer le topic traffic_events
docker compose --profile ingestion up -d --no-build --pull never
docker compose exec kafka kafka-topics \
  --bootstrap-server localhost:29092 \
  --create \
  --if-not-exists \
  --topic traffic_events \
  --partitions 1 \
  --replication-factor 1

# 6. Contrôle final : vérifier que tous les conteneurs tournent et que le topic existe
docker compose ps
docker compose exec kafka kafka-topics --bootstrap-server localhost:29092 --list

# 7. Vérifier l'environnement, puis Spark -> MinIO
python scripts/preflight.py
python -m unittest discover -s tests -t . -v    # 14 tests, après avoir placé le .xlsx (5.10)
python -m scripts.smoke_s3a
```