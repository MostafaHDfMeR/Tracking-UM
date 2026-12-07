# Tracking-UM : guide de projet

Plateforme d'anticipation de la mobilité urbaine à Casablanca. Projet du cours Processus Décisionnel Big Data, trinôme, 4 semaines.

Ce fichier est la référence unique : contexte, architecture, outils, données, installation, organisation du travail. Quelqu'un qui part de zéro doit pouvoir refaire tout l'environnement en le suivant dans l'ordre. Quand une commande échoue, on corrige ce fichier dans le même commit, sinon le prochain refait la même erreur.

Convention pour les commandes : chaque bloc dit où il se lance. Il y a deux terminaux différents et les mélanger est l'erreur la plus fréquente.

|Terminal|Reconnaissable à|Sert à|
|-|-|-|
|PowerShell (Windows)|`PS C:\\...>`|configurer WSL lui-même (`wsl ...`, `.wslconfig`)|
|Ubuntu (WSL2)|`user@PC:\~$`|tout le reste : git, python, docker, spark|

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

\---

## 0\. À lire avant de commencer

Quatre points qui s'écartent des documents du cours. Ils sont à connaître dès le départ.

1. Le jeu Mendeley est plus petit et plus grossier que prévu. D'après sa fiche, il contient 440 trajectoires dont les temps de trajet viennent de l'API Waze, relevés chaque heure pendant une semaine (indice TTI), plus des variables par commune (22 communes). Ça fait de l'ordre de 74 000 lignes, pas de pas de 15 minutes et pas de traces GPS. Le pas de temps devient un paramètre (`WINDOW\_MINUTES`, 60 par défaut) et l'écart avec la fiche de validation (15 minutes) est à faire valider par l'encadrant et à justifier dans le rapport. Détails en 4.2.
2. L'image Docker officielle de MinIO (`minio/minio`) n'est plus publiée sur Docker Hub et le dépôt est archivé. Le `docker-compose.yml` du guide du cours ne marche donc plus tel quel. On construit l'image depuis les sources (5.6).
3. Superset et Grafana ne savent pas lire du Delta sur MinIO. On ajoute un Postgres de service où Spark écrit le Gold agrégé (2.4).
4. Spark tourne en mode local (dans le venv), pas en cluster. C'est un choix de RAM : un cluster Spark en conteneurs ne tient pas sur une machine de 8 Go avec Kafka à côté. Les jobs sont écrits pour passer en cluster en changeant une variable (`SPARK\_MASTER`).

\---

## 1\. Contexte, problème métier et RGPD

### 1.1 Problème

À Casablanca, la charge de trafic varie fortement selon les créneaux horaires, les jours ouvrés et les secteurs : Maârif, Anfa, Aïn Sebaâ, Sidi Bernoussi, abords des gares ONCF et des stations Casa Tramway. Quand l'offre de transport est mal répartie, certains axes saturent pendant que d'autres zones restent sous-utilisées.

Le projet construit une plateforme décisionnelle qui anticipe la congestion et la demande de mobilité par cellule hexagonale H3 et par fenêtre de temps, en croisant deux sources :

* un référentiel routier statique (batch) : OpenStreetMap Maroc via Geofabrik, filtré sur Casablanca ;
* des mesures de trafic (historique batch et flux temps réel) : le jeu Mendeley "Dataset for traffic analysis in Casablanca, Morocco", rejoué en continu dans Kafka pour simuler des capteurs.

### 1.2 Question prédictive et KPIs

Question : quel sera l'indice de congestion et le volume de demande dans chaque hexagone H3 de Casablanca sur les prochaines fenêtres de temps ?

KPIs suivis :

* indice moyen de temps de trajet par quartier (commune) ;
* taux de saturation par hexagone H3 ;
* top 10 des zones critiques en temps réel ;
* performance du modèle : RMSE et R².

### 1.3 RGPD et anonymisation spatiale

* Aucune donnée nominative et aucun identifiant de véhicule, d'appareil ou de trace n'est conservé. Si une colonne de ce type apparaît dans une source, elle est supprimée à l'entrée de Silver.
* Les positions sont agrégées dans des cellules Uber H3 de résolution 8 (environ 0,74 km²) ou 9 (environ 0,1 km²) et par fenêtre de temps dès Silver. Il devient impossible de reconstituer un déplacement individuel.
* Résolution par défaut : 8 (`H3\_RESOLUTION`). On passe à 9 seulement si la densité de données le permet.
* Accès MinIO cloisonné par comptes de service : lecture et écriture pour Spark et Airflow, lecture seule sur Gold pour Superset et Grafana (bloc 3).
* Précision pour le rapport : les données Mendeley sont des temps de trajet par trajectoire, pas des traces individuelles. Les règles sont appliquées quand même, parce que le flux Kafka simule des remontées de capteurs et que la plateforme doit rester conforme si on branche des données réelles.

\---

## 2\. Architecture

### 2.1 Pourquoi Lambda, et ses limites

Le besoin a deux contraintes. D'un côté, l'entraînement du modèle et la jointure géométrique avec le réseau OSM demandent un historique consolidé : c'est la branche Batch. De l'autre, détecter vite une montée en charge et déclencher des alertes de saturation demande une ingestion à faible latence depuis Kafka : c'est la branche Speed. Les deux se rejoignent dans la couche Gold.

Limites à écrire dans le rapport :

* deux logiques de calcul à maintenir (Spark Batch et Spark Structured Streaming) ;
* une consommation de RAM plus élevée en local sous Docker Compose.

Réponse : le nettoyage et le calcul de l'index H3 sont écrits une seule fois dans un module Python partagé (`spark\_jobs/common/`), importé par les jobs batch et streaming.

### 2.2 Vue d'ensemble

```
Sources                Ingestion                 Lakehouse Delta (MinIO)                    Restitution
OSM Geofabrik ---+
                 +-(batch)--------------------> Bronze --> Silver --> Gold --> Postgres --> Superset (cartes H3)
Mendeley xlsx ---+                                ^        GE + H3    cube +   (service)    Grafana (temps réel)
                                                  |                  features
Rejeu Kafka --> Kafka --> Connect (JSON brut) ----+                     |
                  |                                                      +--> GBTRegressor --> MLflow
                  +--> Spark Structured Streaming ------------------> gold\_speed

Airflow orchestre : contrôles qualité, jobs Spark, réentraînement
```

### 2.3 Les trois couches

Bronze (`s3a://bronze/`). Données brutes au format Delta, sans altération, avec deux colonnes techniques : `ingestion\_timestamp` et `source\_system`. On y trouve les couches OSM filtrées, le Mendeley converti et les messages Kafka. Kafka Connect dépose des fichiers JSON dans `bronze/kafka\_raw/` (le connecteur S3 n'écrit pas du Delta) et un job Spark les convertit en table Delta Bronze.

Silver (`s3a://silver/`). Une suite Great Expectations valide chaque lot avant l'écriture et bloque si elle échoue. Ensuite : nettoyage, déduplication, typage, suppression de tout identifiant, conversion des coordonnées en `h3\_index`, jointure avec les attributs routiers OSM (type de voie, densité de voirie, arrêts de transport proches).

Gold (`s3a://gold/`). Grille spatio-temporelle fixe `(h3\_index, window\_start)`. Deux tables, `gold\_batch` et `gold\_speed`, plus une vue `gold\_cube` qui les réunit avec `UNION`. Le cube est exposé en Spark SQL. Une table de features alimente le modèle.

Pourquoi deux tables et pas une seule : sur S3/MinIO, deux applications Spark qui valident des transactions sur la même table Delta n'ont aucune exclusion mutuelle, et des commits concurrents peuvent s'écraser. Chaque branche écrit dans sa propre table, la vue fait la réconciliation.

### 2.4 Couche de service (Postgres)

Superset et Grafana n'ont pas de connecteur Delta. Un Postgres sert de couche de service : Spark y écrit le Gold agrégé en JDBC (`gold\_cube\_serving`, `top\_zones`, métriques de flux). Superset et Grafana le lisent. Le même conteneur héberge la base de métadonnées d'Airflow.

Alternative plus fidèle au cours mais plus lourde : Spark Thrift Server. Écartée pour la RAM. À mentionner dans les limites du rapport.

Pour les cartes thermiques : Superset n'a pas de couche H3 native. On stocke dans la table de service le polygone de chaque hexagone (`h3.h3\_to\_geo\_boundary(h, geo\_json=True)`, converti en JSON `\[\[lon, lat], ...]`) et on utilise la couche deck.gl Polygon. Prévoir la variable `MAPBOX\_API\_KEY` pour le fond de carte.

### 2.5 Modèle prédictif

* Modèle : `GBTRegressor` (Spark MLlib), suivi dans MLflow (hyperparamètres, RMSE, R², version).
* Cible : indice de congestion (TTI) de la fenêtre suivante pour chaque hexagone.
* Features : heure, jour de la semaine, indicateur week-end, valeurs décalées (fenêtres précédentes), moyenne glissante, densité de voirie de l'hexagone, nombre d'arrêts de transport, commune.
* Découpage train/test dans le temps, jamais aléatoire. Avec une semaine de données, par exemple lundi à samedi pour l'entraînement et dimanche pour le test.
* Limite à documenter : une seule semaine ne permet pas d'apprendre une saisonnalité hebdomadaire, donc les R² seront fragiles.

### 2.6 Qualité (Great Expectations)

La suite de validation vérifie à l'entrée de Silver : types, absence de valeurs nulles sur les colonnes critiques (horodatage, TTI, coordonnées ou identifiant de zone), coordonnées dans la bbox de Casablanca, valeurs de TTI dans une plage plausible (bornes à fixer après l'audit du jeu). Une validation en échec bloque l'écriture. Fixer la version de Great Expectations (les API 0.x et 1.x sont différentes) et la noter dans `requirements.txt`.

### 2.7 Gouvernance

* Catalogue : tables Delta déclarées avec `CREATE TABLE ... USING DELTA LOCATION 's3a://...'` dans le catalogue Spark (metastore Derby local). On ne déploie pas de Hive Metastore dédié. Limite : un seul utilisateur à la fois sur le metastore Derby.
* Lignage : colonnes techniques `source\_system` et `ingestion\_timestamp`, plus un tableau de lignage dans le rapport.
* Sécurité : buckets MinIO cloisonnés par comptes de service (bloc 3, avec `mc admin` depuis le conteneur MinIO).

\---

## 3\. Stack technique

|Outil|Version|Rôle dans le projet|
|-|-|-|
|WSL2 + Ubuntu 22.04|WSL2|Environnement Linux sous Windows, plafonné en RAM par `.wslconfig`|
|Docker Desktop + Compose|récent|Isole MinIO, Kafka, Connect, MLflow, Postgres, Airflow, Superset, Grafana|
|Python|3.11|Interpréteur compatible avec les roues précompilées de PySpark, h3 et geopandas|
|Java|17|JVM exigée par Spark|
|PySpark|3.5.1|Batch, Structured Streaming, Spark SQL, MLlib|
|delta-spark|3.1.0|Tables ACID sur Parquet : transactions, schéma, time travel|
|hadoop-aws + aws-java-sdk-bundle|3.3.4 / 1.12.262|Permet à Spark de lire et d'écrire `s3a://` sur MinIO|
|spark-sql-kafka-0-10|3.5.1|Source Kafka de Structured Streaming|
|PostgreSQL JDBC|42.7.3|Écriture du Gold vers Postgres|
|h3 (Python)|3.7.7|Indexe lat/lon en hexagones, fournit le polygone de chaque cellule (API v3)|
|geopandas + shapely|récent|Lecture du shapefile OSM, découpe à la bbox, géométries|
|pandas + openpyxl + pyarrow|pandas < 2.3|Conversion du xlsx Mendeley en Parquet|
|kafka-python|récent|Producteur de rejeu des relevés|
|Apache Kafka + Zookeeper|Confluent 7.5.0|Bus d'événements qui découple le rejeu du traitement Spark|
|Kafka Connect + connecteur S3 sink|Confluent 7.5.0|Archive le topic en JSON dans `bronze/kafka\_raw/`|
|MinIO|construit depuis les sources|Stockage objet compatible S3 : buckets `bronze`, `silver`, `gold`|
|Great Expectations|version figée|Validation déclarative avant Silver|
|MLflow|2.12.1|Suivi des expériences et des modèles|
|PostgreSQL|16|Couche de service et métadonnées Airflow|
|Apache Airflow|2.10.5|Orchestration par DAGs|
|Apache Superset|4.1.1|Cartes thermiques H3 et tableau de bord décisionnel|
|Grafana|11.4.0|Supervision temps réel des flux et alertes|
|python-dotenv|récent|Charge `.env` dans les scripts|

\---

## 4\. Données

### 4.1 OpenStreetMap Maroc (Geofabrik)

Source : https://download.geofabrik.de/africa/morocco-latest-free.shp.zip (fichier national, lourd).

Couches utiles : `gis\_osm\_roads\_free\_1` (voirie), `gis\_osm\_transport\_free\_1` (arrêts), `gis\_osm\_railways\_free\_1` (voies ferrées).

Emprise de Casablanca (bbox) : longitude de -7.75 à -7.45, latitude de 33.45 à 33.65.

Pièges :

* il n'y a pas de couche d'intersections dans le shapefile. On calcule à la place la longueur de voirie par hexagone et par `fclass` ;
* le champ `maxspeed` vaut souvent 0 quand il n'est pas renseigné. Prévoir une vitesse par défaut selon `fclass`.

### 4.2 Mendeley : Dataset for traffic analysis in Casablanca, Morocco

Source : https://data.mendeley.com/datasets/8hj76bpzpv (téléchargement manuel dans le navigateur).

D'après la fiche : 440 trajectoires relevées via l'API Waze, indice TTI toutes les heures pendant une semaine, plus des variables d'environnement bâti pour 22 communes. Rien dans la description n'indique si les trajectoires ont des coordonnées.

Conséquences, à traiter après l'audit du fichier (5.10) :

* pas de pas de 15 minutes dans les mesures réelles : travailler à 60 minutes (`WINDOW\_MINUTES=60`) et documenter l'écart ;
* si les trajectoires ont des coordonnées (origine, destination), on indexe en H3 sur l'origine ou le milieu ;
* sinon, on rattache chaque trajectoire à sa commune et on remplit les hexagones par commune avec `h3.polyfill`. Il faut alors un polygone de commune, à tirer d'OSM ou à construire à la main ;
* une seule semaine : voir la limite du modèle en 2.5.

### 4.3 Filtrer dès le départ et partager

Un seul membre télécharge le fichier national. Il filtre sur la bbox, produit des Parquet légers, et les deux autres récupèrent uniquement ces Parquet. Le dossier `data/` est ignoré par Git : le zip filtré est partagé via une release du dépôt GitHub ou un lien Drive, puis décompressé dans `data/raw/osm\_casa/`.

### 4.4 Prétraitement, couche par couche

Bronze :

1. OSM : lire les shapefiles avec `bbox`, écrire en Parquet puis en Delta, ajouter `ingestion\_timestamp` et `source\_system`.
2. Mendeley : xlsx vers Parquet, une table par feuille, puis Delta.
3. Kafka : fichiers JSON de Connect vers Delta, mêmes colonnes techniques.

Silver :

1. Validation Great Expectations du lot.
2. Normalisation des noms de colonnes, typage, déduplication, conversion des horodatages en UTC puis en heure locale si besoin.
3. Suppression de tout identifiant individuel.
4. Calcul de `h3\_index` et de `window\_start` (arrondi de l'horodatage au pas `WINDOW\_MINUTES`).
5. Jointure avec les attributs routiers par hexagone : longueur de voirie par `fclass`, nombre d'arrêts de transport.

Gold :

1. Agrégation par `(h3\_index, window\_start)` : TTI moyen, nombre de mesures, taux de saturation.
2. `gold\_batch` depuis l'historique, `gold\_speed` depuis Structured Streaming, vue `gold\_cube`.
3. Table de features pour le modèle, export du Gold agrégé vers Postgres.

### 4.5 Rejeu Kafka

Le producteur lit les Parquet Mendeley et publie chaque ligne en JSON dans le topic `traffic\_events`, sans identifiant individuel. Un paramètre `REPLAY\_SPEED` accélère le rejeu : une heure de données peut passer en quelques secondes, ce qui rend la démo faisable. Les horodatages originaux restent dans le message.

\---

## 5\. Installation pas à pas

### 5.0 Choisir la configuration selon la machine

Chacun règle `.wslconfig` selon sa RAM. Règle de base : environ 60 % de la RAM pour WSL, la moitié des processeurs logiques.

|RAM de la machine|memory|processors|swap|Usage réaliste|
|-|-|-|-|-|
|16 Go|10GB|6|4GB|Tous les profils, `full` possible pour la démo|
|12 Go|7GB|4|3GB|Un profil à la fois, `ingestion` + `ml` possible avec `SPARK\_DRIVER\_MEMORY=1g`|
|8 Go|5GB|4|4GB|Un profil à la fois, Spark en `local\[2]` avec `1g`|

Pour connaître sa machine, dans PowerShell :

```powershell
systeminfo | findstr /C:"Total Physical Memory"
$env:NUMBER\_OF\_PROCESSORS
```

Les valeurs de `memory` et `processors` sont des plafonds, pas des réservations. WSL2 n'utilise que ce dont il a besoin. Ce plafond s'applique aussi à Docker Desktop, qui tourne dans la même machine virtuelle.

### 5.1 WSL2 et Ubuntu

Terminal : PowerShell (Windows), en administrateur.

```powershell
wsl -l -v
```

Si Ubuntu-22.04 n'apparaît pas (une liste avec seulement `docker-desktop` est normale), installer :

```powershell
wsl --install -d Ubuntu-22.04
wsl --set-default Ubuntu-22.04
```

Au premier lancement, Ubuntu demande un nom d'utilisateur et un mot de passe Linux. Un redémarrage de Windows peut être demandé. Si l'installation échoue sur la virtualisation, activer SVM Mode (AMD) ou Intel VT-x dans le BIOS.

Contenu pour une machine de 16 Go (adapter avec le tableau 5.0) :

```powerhell
Set-Content -Path "$env:USERPROFILE\.wslconfig" -Value "[wsl2]","memory=10GB","processors=6","swap=4GB"
```

La section `\[experimental]` est facultative : elle rend la mémoire inutilisée à Windows plus vite, et demande une version récente de WSL. Si WSL se plaint, la supprimer.

Appliquer :

```powershell
wsl --shutdown
```

Relancer Docker Desktop ensuite. Vérification, dans Ubuntu (menu Démarrer, "Ubuntu") :

```bash
free -h    # environ 9.7Gi au total pour memory=10GB
nproc      # 6
```

### 5.2 Docker Desktop avec l'intégration WSL

Docker Desktop : Settings, General, "Use the WSL 2 based engine" coché. Settings, Resources, WSL integration : activer Ubuntu-22.04, puis Apply and restart.

Terminal : Ubuntu (WSL2).

```bash
docker --version \&\& docker compose version
docker run --rm hello-world
```

Si `docker: command not found` : l'intégration WSL n'est pas activée pour Ubuntu, ou Docker Desktop n'est pas lancé.

### 5.3 Dépôt et structure

Le projet vit dans le système de fichiers Linux (`\~/projets/Tracking-UM`), jamais sous `/mnt/c`. Si un dossier `Tracking-UM` vide existe côté Windows, le supprimer.

Terminal : Ubuntu (WSL2).

Le membre qui initialise la structure :

```bash
mkdir -p \~/projets \&\& cd \~/projets
git config --global user.name "Prénom Nom"
git config --global user.email "adresse@email"
git clone https://github.com/<compte>/Tracking-UM.git
cd Tracking-UM

mkdir -p data/{raw,bronze,silver,gold} ingestion spark\_jobs/common quality airflow/dags notebooks docs .github
mkdir -p config/connectors config/postgres docker/minio docker/connect docker/airflow docker/mlflow
touch ingestion/.gitkeep spark\_jobs/common/.gitkeep quality/.gitkeep airflow/dags/.gitkeep notebooks/.gitkeep docs/.gitkeep

cat > .gitignore << 'EOF'
data/
.venv/
.env
mlruns/
mlflow.db
\_\_pycache\_\_/
.ipynb\_checkpoints/
metastore\_db/
derby.log
spark-warehouse/
EOF

cat > .gitattributes << 'EOF'
\* text=auto eol=lf
EOF
```

Les deux autres membres font seulement `git clone` puis `git pull` après le premier push.

Arborescence cible :

```
Tracking-UM/
  .github/copilot-instructions.md
  airflow/dags/
  config/connectors/s3-sink-bronze.json
  config/postgres/init.sql
  data/                    (ignoré par Git)
  docker/{minio,connect,airflow,mlflow}/Dockerfile
  docs/avancement.md
  ingestion/
  notebooks/
  quality/
  spark\_jobs/common/
  docker-compose.yml
  requirements.txt
  .env.example
  GUIDE\_PROJET.md
```

Fichier `.env.example` (committé). Chacun en fait une copie `.env` (ignorée) avec ses propres mots de passe :

```bash
cat > .env.example << 'EOF'
MINIO\_ROOT\_USER=tum\_admin
MINIO\_ROOT\_PASSWORD=change-me-8chars
POSTGRES\_USER=tum
POSTGRES\_PASSWORD=change-me
GRAFANA\_ADMIN\_PASSWORD=change-me
SUPERSET\_SECRET\_KEY=change-me-long-random-string
MAPBOX\_API\_KEY=

# Valeurs côté hôte (scripts lancés depuis le venv).
# Les conteneurs reçoivent leurs propres adresses via docker-compose.yml.
S3\_ENDPOINT=http://localhost:9000
KAFKA\_BOOTSTRAP=localhost:9092
MLFLOW\_TRACKING\_URI=http://localhost:5000
POSTGRES\_HOST=localhost
SPARK\_MASTER=local\[2]
SPARK\_DRIVER\_MEMORY=2g
WINDOW\_MINUTES=60
H3\_RESOLUTION=8
REPLAY\_SPEED=3600
EOF
cp .env.example .env    # puis changer les mots de passe dans .env
```

Premier commit (celui qui initialise) :

```bash
git add . \&\& git commit -m "chore: structure initiale" \&\& git push -u origin main
```

Vérification : `git status` propre, et le dépôt GitHub affiche les dossiers.

### 5.4 Python 3.11, Java 17 et environnement virtuel

Terminal : Ubuntu (WSL2), dans `\~/projets/Tracking-UM`.

```bash
cat > requirements.txt << 'EOF'
numpy<2
pandas<2.3
pyarrow
openpyxl
pyspark==3.5.1
delta-spark==3.1.0
h3==3.7.7
geopandas
shapely
kafka-python
great-expectations
mlflow==2.12.1
python-dotenv
ipykernel
EOF

sudo apt-get update
sudo apt-get install -y software-properties-common git curl unzip
sudo add-apt-repository -y ppa:deadsnakes/ppa
sudo apt-get update
sudo apt-get install -y python3.11 python3.11-venv python3.11-dev openjdk-17-jdk-headless

python3.11 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
pip freeze > requirements.lock.txt
```

Pourquoi ces versions : PySpark 3.5.1 est testé jusqu'à Python 3.11. `numpy<2` et `pandas<2.3` évitent des ruptures avec PySpark 3.5.1 et MLflow 2.12.1. Le Python 3.14 de Windows n'est pas utilisé pour ce projet. Great Expectations n'est pas figé à la main : `requirements.lock.txt` garde la version installée, à reporter dans `requirements.txt` après les premiers tests.

Vérification :

```bash
python --version     # 3.11.x
java -version        # openjdk 17
python -c "import pyspark, delta, h3, geopandas, mlflow, great\_expectations, kafka; print('env OK')"
python -c "import h3; print(h3.geo\_to\_h3(33.5731, -7.5898, 8))"    # un identifiant qui commence par 88
```

### 5.5 VS Code

VS Code reste installé sur Windows. Installer l'extension "WSL" (Microsoft), puis, depuis Ubuntu :

Terminal : Ubuntu (WSL2).

```bash
cd \~/projets/Tracking-UM
code .
for e in ms-python.python ms-toolsai.jupyter ms-azuretools.vscode-docker redhat.vscode-yaml github.copilot github.copilot-chat; do code --install-extension $e; done
```

Dans VS Code : `Ctrl+Shift+P`, "Python: Select Interpreter", puis `.venv/bin/python`. Le coin bas gauche doit afficher "WSL: Ubuntu-22.04".

Fichier `.github/copilot-instructions.md`, que Copilot lit à chaque requête :

```markdown
# Tracking-UM
Plateforme Lambda sur Lakehouse Delta (MinIO), prévision de congestion à Casablanca, médaillon Bronze/Silver/Gold.

## Versions figées
Python 3.11, PySpark 3.5.1, delta-spark 3.1.0, h3 3.7.7 (API v3 : h3.geo\_to\_h3, h3.h3\_to\_geo\_boundary, h3.polyfill), versions de requirements.txt pour le reste.

## Règles
- Chemins MinIO : s3a://bronze|silver|gold/...  Endpoint lu dans S3\_ENDPOINT, path-style access, identifiants dans MINIO\_ROOT\_USER et MINIO\_ROOT\_PASSWORD.
- Aucun secret ni adresse en dur : tout vient des variables d'environnement (.env chargé avec python-dotenv).
- Constantes (H3\_RESOLUTION, WINDOW\_MINUTES, bbox Casablanca) dans config/settings.py.
- Spark : SPARK\_MASTER et SPARK\_DRIVER\_MEMORY viennent de l'environnement.
- Le nettoyage et l'indexation H3 vivent dans spark\_jobs/common/, importés par les jobs batch et streaming.
- Batch et Speed écrivent dans des tables Delta séparées (gold\_batch, gold\_speed), vue gold\_cube pour l'union.
- Aucune donnée nominative ni identifiant individuel en Silver et Gold.
```

### 5.6 Stack Docker avec profils mémoire

#### Pourquoi on construit MinIO

D'après les pages que j'ai consultées, MinIO ne publie plus d'images Docker officielles pour l'édition communautaire et le dépôt est archivé. Vérifier d'abord, c'est rapide :

```bash
docker pull minio/minio
```

Si le téléchargement marche, `image: minio/minio:latest` convient et on peut sauter le Dockerfile. Sinon (cas le plus probable), on construit depuis les sources. La première construction prend plusieurs minutes. Un seul membre peut la faire puis partager l'image :

```bash
docker save tum-minio:local | gzip > tum-minio.tar.gz     # celui qui a construit
gunzip -c tum-minio.tar.gz | docker load                  # les autres
```

Les images communautaires de tiers existent, mais on évite de dépendre d'un inconnu pour le stockage.

#### Fichiers

Terminal : Ubuntu (WSL2), dans `\~/projets/Tracking-UM`.

`docker/minio/Dockerfile` (MinIO et son client `mc`, compilés depuis les sources) :

```bash
cat > docker/minio/Dockerfile << 'EOF'
FROM golang:1.24-bookworm AS build
RUN go install github.com/minio/minio@latest \&\& go install github.com/minio/mc@latest

FROM debian:bookworm-slim
RUN apt-get update \&\& apt-get install -y --no-install-recommends ca-certificates curl \\
    \&\& rm -rf /var/lib/apt/lists/\*
COPY --from=build /go/bin/minio /go/bin/mc /usr/local/bin/
EXPOSE 9000 9001
ENTRYPOINT \["minio"]
EOF
```

`docker/connect/Dockerfile` :

```bash
cat > docker/connect/Dockerfile << 'EOF'
FROM confluentinc/cp-kafka-connect:7.5.0
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-s3:latest
EOF
```

`docker/mlflow/Dockerfile` :

```bash
cat > docker/mlflow/Dockerfile << 'EOF'
FROM python:3.11-slim
RUN pip install --no-cache-dir "numpy<2" "pandas<2.3" mlflow==2.12.1
EOF
```

`docker/airflow/Dockerfile` (Java et un venv séparé pour les jobs, pour que les bibliothèques du projet ne cassent pas les dépendances d'Airflow) :

```bash
cat > docker/airflow/Dockerfile << 'EOF'
FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update \&\& apt-get install -y --no-install-recommends openjdk-17-jre-headless \\
    \&\& rm -rf /var/lib/apt/lists/\*
USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/airflow/jobs-venv \\
    \&\& /opt/airflow/jobs-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
EOF
```

`config/postgres/init.sql` (crée la base d'Airflow au premier démarrage de Postgres) :

```bash
cat > config/postgres/init.sql << 'EOF'
CREATE DATABASE airflow;
EOF
```

`docker-compose.yml` :

```bash
cat > docker-compose.yml << 'EOF'
name: tracking-um

x-s3-credentials: \&s3-credentials
  AWS\_ACCESS\_KEY\_ID: ${MINIO\_ROOT\_USER}
  AWS\_SECRET\_ACCESS\_KEY: ${MINIO\_ROOT\_PASSWORD}

services:
  # ---------- Toujours actif ----------
  minio:
    build: ./docker/minio
    image: tum-minio:local
    container\_name: tum-minio
    command: server /data --console-address ":9001"
    ports: \["9000:9000", "9001:9001"]
    environment:
      MINIO\_ROOT\_USER: ${MINIO\_ROOT\_USER}
      MINIO\_ROOT\_PASSWORD: ${MINIO\_ROOT\_PASSWORD}
    volumes: \["minio\_data:/data"]
    mem\_limit: 512m

  # ---------- Profil ingestion ----------
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    profiles: \["ingestion", "full"]
    environment:
      ZOOKEEPER\_CLIENT\_PORT: 2181
      KAFKA\_HEAP\_OPTS: "-Xmx256M -Xms128M"
    mem\_limit: 512m

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    profiles: \["ingestion", "full"]
    depends\_on: \[zookeeper]
    ports: \["9092:9092"]
    environment:
      KAFKA\_BROKER\_ID: 1
      KAFKA\_ZOOKEEPER\_CONNECT: zookeeper:2181
      KAFKA\_LISTENERS: INTERNAL://0.0.0.0:29092,EXTERNAL://0.0.0.0:9092
      KAFKA\_ADVERTISED\_LISTENERS: INTERNAL://kafka:29092,EXTERNAL://localhost:9092
      KAFKA\_LISTENER\_SECURITY\_PROTOCOL\_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA\_INTER\_BROKER\_LISTENER\_NAME: INTERNAL
      KAFKA\_OFFSETS\_TOPIC\_REPLICATION\_FACTOR: 1
      KAFKA\_HEAP\_OPTS: "-Xmx512M -Xms256M"
    mem\_limit: 1g

  kafka-connect:
    build: ./docker/connect
    image: tum-connect:local
    profiles: \["ingestion", "full"]
    depends\_on: \[kafka]
    ports: \["8083:8083"]
    environment:
      <<: \*s3-credentials
      CONNECT\_BOOTSTRAP\_SERVERS: kafka:29092
      CONNECT\_REST\_ADVERTISED\_HOST\_NAME: kafka-connect
      CONNECT\_REST\_PORT: 8083
      CONNECT\_GROUP\_ID: tum-connect
      CONNECT\_CONFIG\_STORAGE\_TOPIC: \_connect-configs
      CONNECT\_OFFSET\_STORAGE\_TOPIC: \_connect-offsets
      CONNECT\_STATUS\_STORAGE\_TOPIC: \_connect-status
      CONNECT\_CONFIG\_STORAGE\_REPLICATION\_FACTOR: 1
      CONNECT\_OFFSET\_STORAGE\_REPLICATION\_FACTOR: 1
      CONNECT\_STATUS\_STORAGE\_REPLICATION\_FACTOR: 1
      CONNECT\_KEY\_CONVERTER: org.apache.kafka.connect.storage.StringConverter
      CONNECT\_VALUE\_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT\_VALUE\_CONVERTER\_SCHEMAS\_ENABLE: "false"
      CONNECT\_PLUGIN\_PATH: /usr/share/java,/usr/share/confluent-hub-components
      KAFKA\_HEAP\_OPTS: "-Xmx512M -Xms256M"
    mem\_limit: 1g

  # ---------- Profil ml (Spark tourne en local dans le venv) ----------
  mlflow:
    build: ./docker/mlflow
    image: tum-mlflow:local
    profiles: \["ml", "full"]
    ports: \["5000:5000"]
    command: >
      mlflow server --host 0.0.0.0 --port 5000
      --backend-store-uri sqlite:////mlflow/mlflow.db
      --default-artifact-root mlflow-artifacts:/
      --artifacts-destination /mlflow/artifacts
      --serve-artifacts
    volumes: \["mlflow\_data:/mlflow"]
    mem\_limit: 512m

  postgres:
    image: postgres:16-alpine
    profiles: \["ml", "bi", "full"]
    ports: \["5432:5432"]
    environment:
      POSTGRES\_USER: ${POSTGRES\_USER}
      POSTGRES\_PASSWORD: ${POSTGRES\_PASSWORD}
      POSTGRES\_DB: serving
    volumes:
      - pg\_data:/var/lib/postgresql/data
      - ./config/postgres/init.sql:/docker-entrypoint-initdb.d/init.sql:ro
    mem\_limit: 256m

  # ---------- Profil bi ----------
  airflow:
    build:
      context: .
      dockerfile: docker/airflow/Dockerfile
    image: tum-airflow:local
    profiles: \["bi", "full"]
    depends\_on: \[postgres]
    restart: on-failure
    command: standalone
    ports: \["8080:8080"]
    environment:
      AIRFLOW\_\_CORE\_\_EXECUTOR: LocalExecutor
      AIRFLOW\_\_CORE\_\_LOAD\_EXAMPLES: "false"
      AIRFLOW\_\_DATABASE\_\_SQL\_ALCHEMY\_CONN: postgresql+psycopg2://${POSTGRES\_USER}:${POSTGRES\_PASSWORD}@postgres:5432/airflow
      MINIO\_ROOT\_USER: ${MINIO\_ROOT\_USER}
      MINIO\_ROOT\_PASSWORD: ${MINIO\_ROOT\_PASSWORD}
      S3\_ENDPOINT: http://minio:9000
      KAFKA\_BOOTSTRAP: kafka:29092
      MLFLOW\_TRACKING\_URI: http://mlflow:5000
      POSTGRES\_HOST: postgres
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./:/opt/project
    mem\_limit: 2g

  superset:
    image: apache/superset:4.1.1
    profiles: \["bi", "full"]
    depends\_on: \[postgres]
    ports: \["8088:8088"]
    environment:
      SUPERSET\_SECRET\_KEY: ${SUPERSET\_SECRET\_KEY}
      MAPBOX\_API\_KEY: ${MAPBOX\_API\_KEY:-}
    volumes: \["superset\_home:/app/superset\_home"]
    mem\_limit: 2g

  grafana:
    image: grafana/grafana:11.4.0
    profiles: \["bi", "full"]
    depends\_on: \[postgres]
    ports: \["3000:3000"]
    environment:
      GF\_SECURITY\_ADMIN\_PASSWORD: ${GRAFANA\_ADMIN\_PASSWORD}
    volumes: \["grafana\_data:/var/lib/grafana"]
    mem\_limit: 256m

volumes:
  minio\_data:
  mlflow\_data:
  pg\_data:
  superset\_home:
  grafana\_data:
EOF
```

Les `mem\_limit` sont des points de départ. Si un conteneur est tué (code 137, voir 8), on monte sa limite après avoir regardé `docker stats`. Si un tag d'image n'existe plus, prendre la dernière version de la même branche (par exemple la dernière 4.1.x pour Superset).

#### Vérification de la syntaxe, construction et démarrage

```bash
docker compose config -q \&\& echo "compose OK"
docker compose build minio          # plusieurs minutes la première fois
docker compose up -d minio
docker compose ps
```

Vérification : la console MinIO répond sur http://localhost:9001 (identifiants du `.env`).

### 5.7 Buckets MinIO

Terminal : Ubuntu (WSL2).

```bash
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO\_ROOT\_USER" "$MINIO\_ROOT\_PASSWORD" \&\& mc mb -p local/bronze local/silver local/gold \&\& mc ls local'
```

Vérification : `mc ls` liste `bronze/`, `silver/`, `gold/`. Sans `mc`, les créer à la main dans la console (Buckets, Create Bucket).

### 5.8 Kafka, topic et Kafka Connect

Terminal : Ubuntu (WSL2).

```bash
docker compose --profile ingestion up -d --build
docker compose --profile ingestion ps

docker compose --profile ingestion exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic traffic\_events --partitions 3 --replication-factor 1
docker compose --profile ingestion exec kafka kafka-topics --bootstrap-server localhost:9092 --list
python -c "from kafka import KafkaProducer; KafkaProducer(bootstrap\_servers='localhost:9092'); print('Kafka OK')"
```

Kafka Connect met une minute à démarrer. Vérifier que le connecteur S3 est chargé :

```bash
curl -s localhost:8083/connector-plugins | grep -i S3SinkConnector
```

Configuration du connecteur, dans `config/connectors/s3-sink-bronze.json` :

```bash
cat > config/connectors/s3-sink-bronze.json << 'EOF'
{
  "name": "s3-sink-bronze",
  "config": {
    "connector.class": "io.confluent.connect.s3.S3SinkConnector",
    "tasks.max": "1",
    "topics": "traffic\_events",
    "s3.bucket.name": "bronze",
    "s3.region": "us-east-1",
    "store.url": "http://minio:9000",
    "storage.class": "io.confluent.connect.s3.storage.S3Storage",
    "format.class": "io.confluent.connect.s3.format.json.JsonFormat",
    "topics.dir": "kafka\_raw",
    "flush.size": "1000",
    "rotate.schedule.interval.ms": "60000",
    "timezone": "UTC",
    "schema.compatibility": "NONE"
  }
}
EOF

curl -s -X POST -H "Content-Type: application/json" --data @config/connectors/s3-sink-bronze.json http://localhost:8083/connectors
curl -s localhost:8083/connectors/s3-sink-bronze/status
```

Vérification : l'état du connecteur et de sa tâche est `RUNNING`. Après avoir publié quelques messages, un fichier JSON apparaît sous `bronze/kafka\_raw/traffic\_events/` au bout d'une minute (rotation planifiée). Cette configuration n'a pas été testée sur nos machines : en cas d'erreur, la trace est dans la réponse de `/status`.

Si les identifiants S3 ne passent pas, vérifier que `AWS\_ACCESS\_KEY\_ID` et `AWS\_SECRET\_ACCESS\_KEY` sont bien définis dans le conteneur Connect (`docker compose exec kafka-connect env | grep AWS`).

### 5.9 Spark vers MinIO, Kafka et Postgres

La session Spark est un module partagé : `spark\_jobs/common/spark\_session.py`, fonction `get\_spark()`, à faire écrire par Copilot avec ces éléments.

Paquets :

* `io.delta:delta-spark\_2.12:3.1.0` (via `configure\_spark\_with\_delta\_pip`)
* `org.apache.hadoop:hadoop-aws:3.3.4`
* `com.amazonaws:aws-java-sdk-bundle:1.12.262`
* `org.apache.spark:spark-sql-kafka-0-10\_2.12:3.5.1`
* `org.postgresql:postgresql:42.7.3`

Configuration :

* extensions Delta : `io.delta.sql.DeltaSparkSessionExtension` et `org.apache.spark.sql.delta.catalog.DeltaCatalog` ;
* S3A : `fs.s3a.endpoint` = `S3\_ENDPOINT`, `fs.s3a.path.style.access=true`, `fs.s3a.connection.ssl.enabled=false`, `fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem`, clés lues dans `MINIO\_ROOT\_USER` et `MINIO\_ROOT\_PASSWORD` ;
* `master` = `SPARK\_MASTER`, `spark.driver.memory` = `SPARK\_DRIVER\_MEMORY`.

Test de fumée (MinIO démarré, venv activé, résultat attendu : 5) :

```bash
python - << 'EOF'
from spark\_jobs.common.spark\_session import get\_spark
spark = get\_spark()
spark.range(5).write.format("delta").mode("overwrite").save("s3a://bronze/\_smoke")
print(spark.read.format("delta").load("s3a://bronze/\_smoke").count())
EOF
```

La première exécution télécharge les jars depuis Maven : compter une à deux minutes. Si l'import `spark\_jobs` échoue, lancer depuis la racine du projet avec `PYTHONPATH=.` et créer un fichier `\_\_init\_\_.py` vide dans `spark\_jobs/` et `spark\_jobs/common/`.

### 5.10 Télécharger, filtrer et vérifier les données

Terminal : Ubuntu (WSL2), venv activé, dans `\~/projets/Tracking-UM`.

OSM : ne décompresser que les trois couches utiles.

```bash
mkdir -p data/raw/osm\_maroc data/raw/osm\_casa data/raw/mendeley
wget -O data/raw/morocco-latest-free.shp.zip https://download.geofabrik.de/africa/morocco-latest-free.shp.zip
unzip data/raw/morocco-latest-free.shp.zip 'gis\_osm\_roads\_free\_1.\*' 'gis\_osm\_transport\_free\_1.\*' 'gis\_osm\_railways\_free\_1.\*' -d data/raw/osm\_maroc/
ls -lh data/raw/osm\_maroc/
```

Vérification : `gis\_osm\_roads\_free\_1.shp` est présent. Filtrer tout de suite sur la bbox, puis supprimer le national :

```bash
python - << 'EOF'
import geopandas as gpd, pathlib
BBOX = (-7.75, 33.45, -7.45, 33.65)   # lon\_min, lat\_min, lon\_max, lat\_max
src, out = pathlib.Path("data/raw/osm\_maroc"), pathlib.Path("data/raw/osm\_casa")
for layer in \["roads", "transport", "railways"]:
    gdf = gpd.read\_file(src / f"gis\_osm\_{layer}\_free\_1.shp", bbox=BBOX)
    gdf.to\_parquet(out / f"{layer}.parquet")
    print(layer, len(gdf), \[round(v, 3) for v in gdf.total\_bounds])
EOF
du -sh data/raw/osm\_casa
rm -rf data/raw/osm\_maroc data/raw/morocco-latest-free.shp.zip
```

Vérification : chaque couche affiche un nombre d'entités supérieur à 0 et des limites proches de la bbox. Zéro entité veut dire une bbox inversée (longitude et latitude). Le dossier `osm\_casa` est le seul à partager avec les autres.

Mendeley : télécharger le jeu depuis https://data.mendeley.com/datasets/8hj76bpzpv (bouton de téléchargement du navigateur) et déposer le ou les fichiers `.xlsx` dans `data/raw/mendeley/`. Depuis Windows, le dossier est accessible via `\\\\wsl$\\Ubuntu-22.04\\home\\<utilisateur>\\projets\\Tracking-UM\\data\\raw\\mendeley`.

Audit, à faire avant toute décision de conception :

```bash
python - << 'EOF'
import glob, pandas as pd
for f in glob.glob("data/raw/mendeley/\*.xlsx"):
    for name, df in pd.read\_excel(f, sheet\_name=None).items():
        print(f, "|", name, df.shape)
        print(df.dtypes.to\_string())
        print(df.head(3).to\_string(), "\\n")
EOF
```

À noter pour la suite : feuilles et colonnes, présence de coordonnées, pas de temps réel des mesures, plages de TTI. Ces éléments décident de l'indexation H3 (4.2) et des bornes Great Expectations.

Conversion en Parquet :

```bash
python - << 'EOF'
import pandas as pd, pathlib
src = pathlib.Path("data/raw/mendeley"); out = src / "parquet"; out.mkdir(exist\_ok=True)
for f in src.glob("\*.xlsx"):
    for sheet, df in pd.read\_excel(f, sheet\_name=None).items():
        df.columns = \[str(c).strip().lower().replace(" ", "\_") for c in df.columns]
        df = df.convert\_dtypes()
        name = f"{f.stem}\_\_{sheet}".replace(" ", "\_").lower()
        df.to\_parquet(out / f"{name}.parquet", index=False)
        print(name, df.shape)
EOF
ls -lh data/raw/mendeley/parquet
```

En cas d'erreur `ArrowInvalid` sur une colonne de types mélangés, convertir cette colonne avec `astype(str)` avant l'écriture.

Partager les extraits filtrés (Terminal Ubuntu) :

```bash
cd data/raw \&\& zip -r casa\_osm.zip osm\_casa \&\& cd ../..
```

Poster `casa\_osm.zip` dans une release du dépôt (ou un lien Drive). Les autres le décompressent dans `data/raw/` avec `unzip casa\_osm.zip`.

### 5.11 Premier démarrage des outils du bloc 3

À faire seulement au bloc 3 (profil `bi`).

```bash
docker compose --profile bi up -d --build

# Superset : initialisation, une seule fois
docker compose --profile bi exec superset superset db upgrade
docker compose --profile bi exec superset superset fab create-admin --username admin --firstname Admin --lastname Tum --email admin@example.com --password admin
docker compose --profile bi exec superset superset init

# Airflow : mot de passe généré au premier démarrage
docker compose --profile bi exec airflow cat /opt/airflow/standalone\_admin\_password.txt
```

Vérification : Superset sur http://localhost:8088, Airflow sur http://localhost:8080 (utilisateur `admin`), Grafana sur http://localhost:3000.

Connexion Superset et Grafana à Postgres : hôte `postgres`, port 5432, base `serving`, utilisateur et mot de passe du `.env`. Dans Superset, l'URI est `postgresql://<user>:<mot\_de\_passe>@postgres:5432/serving`.

Pour lancer un job Spark depuis un DAG Airflow, utiliser un `BashOperator` qui exécute le venv des jobs depuis un dossier inscriptible :

```
cd /tmp \&\& PYTHONPATH=/opt/project /opt/airflow/jobs-venv/bin/python -m spark\_jobs.<nom\_du\_job>
```

\---

## 6\. Profils Docker et mémoire

Commandes (Terminal Ubuntu, dans le dossier du projet) :

```bash
docker compose --profile ingestion up -d      # bloc 1
docker compose --profile ml up -d             # bloc 2
docker compose --profile bi up -d             # bloc 3
docker compose --profile full up -d           # démo de bout en bout
docker compose --profile full down            # tout arrêter (les volumes sont conservés)
docker stats --no-stream                      # mesurer la RAM réelle
```

`docker compose down` sans `--profile` n'arrête que les services sans profil. Pour arrêter un profil précis : `docker compose --profile ml down`.

|Profil|Services|RAM approximative|Où le lancer|
|-|-|-|-|
|(toujours)|MinIO|0,3 Go|partout|
|ingestion|Zookeeper, Kafka, Connect|2,5 Go|partout|
|ml|MLflow, Postgres, plus Spark local (`SPARK\_DRIVER\_MEMORY`)|3 Go avec 2g de driver|partout (1g de driver sur 8 Go)|
|bi|Postgres, Airflow, Superset, Grafana|4 Go|16 Go de préférence|
|full|tout|9 à 10 Go|machine de 16 Go uniquement|

Ces chiffres sont des ordres de grandeur, à confirmer avec `docker stats`.

Sur une machine de 8 Go (WSL à 5 Go) :

* un seul profil à la fois, et fermer le navigateur et les autres applications lourdes ;
* Spark en `local\[2]` avec `SPARK\_DRIVER\_MEMORY=1g` dans le `.env` ;
* pour le bloc 3, lancer seulement ce qui sert : `docker compose --profile bi up -d postgres superset grafana`, puis Airflow à part si la mémoire le permet ;
* la démo live de bout en bout se fait sur la machine de 16 Go.

\---

## 7\. Organisation du trinôme (4 semaines)

Les trois rôles s'exécutent en blocs séquentiels pour éviter les conflits d'intégration et s'adapter à la charge des examens. Chaque bloc commence à partir de `main` après la fusion du précédent.

### 7.1 Les blocs

Bloc 1, semaine 1 : ingestion, lakehouse et qualité (Membre 1).

* Docker Compose, MinIO et buckets, Kafka et Connect.
* Filtrage Geofabrik, conversion Mendeley, audit du jeu.
* Producteur de rejeu Kafka.
* Tables Bronze et Silver Delta, suites Great Expectations.
* Terminé quand : `docker compose --profile ingestion up -d` démarre proprement, le rejeu produit des fichiers dans `bronze/kafka\_raw/`, Bronze et Silver sont lisibles en Delta, et une donnée volontairement invalide est bloquée avant Silver.

Bloc 2, semaines 2 et 3 : analytics et machine learning (Membre 2).

* Module H3 partagé, jointure voirie et trafic, Gold à 15 ou 60 minutes.
* Cube Spark SQL, vue `gold\_cube`, export vers Postgres.
* Feature engineering, entraînement `GBTRegressor` sous MLflow.
* Terminé quand : le cube est interrogeable en Spark SQL, un run MLflow enregistre RMSE et R² avec un découpage temporel, et le Gold agrégé est dans Postgres.

Bloc 3, semaine 4 : orchestration, visualisation et gouvernance (Membre 3).

* DAGs Airflow, cartes thermiques Superset, métriques temps réel Grafana.
* Catalogue des tables, comptes de service MinIO (lecture seule sur Gold pour la BI), documentation RGPD.
* Terminé quand : un DAG relance la chaîne de bout en bout, les tableaux de bord sont actifs et le rapport est prêt.

À attribuer selon les machines : le bloc 2 et la démo demandent le PC le plus puissant.

### 7.2 Calendrier réduit

Si le temps restant est plus court que quatre semaines, on construit d'abord une tranche mince de bout en bout : un jour de données, Kafka, Bronze, Silver, Gold, une carte Superset. Ensuite on enrichit chaque couche. La démo live exige la chaîne complète, cette tranche garantit qu'on l'aura.

### 7.3 Git

* Une branche par bloc : `bloc1-ingestion`, `bloc2-ml`, `bloc3-orchestration`. Pull request vers `main` à la fin du bloc, tag `bloc1-ok`, `bloc2-ok`.
* Messages de commit courts avec un préfixe : `feat:`, `fix:`, `docs:`, `chore:`.
* Aucun secret, aucune donnée, aucun fichier `.env` dans Git.
* En fin de bloc, le membre ajoute une note de passation dans `docs/avancement.md` : ce qui tourne, les ports, les commandes de lancement, les variables d'environnement, les problèmes connus.

### 7.4 Livrables finaux

* Dépôt Git complet : code structuré, `README.md`, `docker-compose.yml` reproductible, scripts de rejeu.
* Rapport technique de 15 à 20 pages : problématique, schéma d'architecture, justification de Lambda et de ses limites, choix techniques, résultats ML, gouvernance et RGPD, limites (granularité horaire, une semaine de données, Spark en local, Derby, couche de service).
* Support de soutenance de 10 à 15 diapositives, démonstration en direct de l'ingestion Kafka aux tableaux de bord Superset et Grafana, et fiche de contribution individuelle.
* Pour la démo : une machine de 16 Go, profil `full` lancé à l'avance, rejeu accéléré, et un enregistrement d'écran de secours.

\---

## 8\. Dépannage

|Symptôme|Cause probable|Correction|
|-|-|-|
|`wsl: command not found` ou `Out-File: command not found`|Commande PowerShell collée dans Ubuntu (ou l'inverse)|Vérifier le prompt, voir le tableau des deux terminaux en haut|
|`docker: command not found` dans Ubuntu|Intégration WSL désactivée ou Docker Desktop arrêté|Settings, Resources, WSL integration, activer Ubuntu-22.04|
|`pull access denied` sur `minio/minio`|Image officielle retirée|Construire `docker/minio/Dockerfile` (5.6)|
|Connect n'arrive pas à joindre Kafka|Mauvaise adresse : `localhost` dans un conteneur désigne le conteneur|Utiliser `kafka:29092` depuis les conteneurs, `localhost:9092` depuis l'hôte|
|Erreur de permission sur `/mlruns` côté client|Racine d'artefacts locale au serveur|Garder `--serve-artifacts` et `mlflow-artifacts:/` dans la commande MLflow|
|Erreurs S3A ou `ClassNotFoundException` dans Spark|Versions de hadoop-aws et aws-sdk incohérentes|Garder 3.3.4 et 1.12.262 avec PySpark 3.5.1|
|Conteneur tué, code 137|Manque de mémoire|`docker stats`, un profil à la fois, relever `mem\_limit` ou `memory` dans `.wslconfig`|
|`bad interpreter` ou `\\r` dans un script|Fins de ligne Windows|Vérifier `.gitattributes`, relancer `git add --renormalize .`|
|Airflow ne démarre pas, base `airflow` introuvable|Volume Postgres créé avant `init.sql`|`docker compose --profile bi exec postgres psql -U <POSTGRES\_USER> -c "CREATE DATABASE airflow;"`|
|Build MinIO très long ou en échec|Compilation Go lourde, réseau|Laisser finir, ou récupérer le `tum-minio.tar.gz` d'un coéquipier|

\---

## 9\. Annexe : variante Dev Container (sans terminal Ubuntu)

Pour ceux qui préfèrent ne jamais ouvrir Ubuntu. Docker Desktop tourne toujours sur WSL2, donc `.wslconfig` reste à régler une fois. Le code s'exécute dans un conteneur qui contient Python 3.11, Java 17 et les bibliothèques, relié au même réseau Docker que MinIO et Kafka.

1. Installer l'extension VS Code "Dev Containers".
2. Ajouter `.devcontainer/Dockerfile` :

```dockerfile
FROM python:3.11-bookworm
RUN apt-get update \&\& apt-get install -y --no-install-recommends openjdk-17-jre-headless git curl unzip \\
    \&\& rm -rf /var/lib/apt/lists/\*
WORKDIR /workspace
```

3. Ajouter `.devcontainer/devcontainer.json` :

```json
{
  "name": "tracking-um",
  "dockerComposeFile": "../docker-compose.yml",
  "service": "dev",
  "workspaceFolder": "/workspace",
  "postCreateCommand": "pip install -r requirements.txt",
  "customizations": {
    "vscode": {
      "extensions": \["ms-python.python", "ms-toolsai.jupyter", "redhat.vscode-yaml", "github.copilot", "github.copilot-chat"]
    }
  }
}
```

4. Ajouter ce service dans `docker-compose.yml` :

```yaml
  dev:
    build: .devcontainer
    volumes: \[".:/workspace:cached"]
    env\_file: .env
    command: sleep infinity
```

5. Dans le `.env`, remplacer les adresses par les noms de services : `S3\_ENDPOINT=http://minio:9000`, `KAFKA\_BOOTSTRAP=kafka:29092`, `MLFLOW\_TRACKING\_URI=http://mlflow:5000`, `POSTGRES\_HOST=postgres`.
6. Dans VS Code : `Ctrl+Shift+P`, "Dev Containers: Reopen in Container". Les commandes `docker compose ...` se lancent depuis un terminal Windows (PowerShell) dans le dossier du projet.

Compromis : les fichiers vivent sur le disque Windows, donc les accès disque sont un peu plus lents que dans Ubuntu. Au volume de données du projet, ça ne se voit pas.

