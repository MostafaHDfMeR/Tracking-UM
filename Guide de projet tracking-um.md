# Tracking-UM : guide de projet

Plateforme d'anticipation de la mobilité urbaine à Casablanca. Projet du cours Processus Décisionnel Big Data, trinôme, 4 semaines.

Ce fichier est notre référence unique : contexte, architecture, données, installation, ingestion, tests et organisation. En le suivant dans l'ordre, on doit pouvoir partir d'un clone neuf et arriver à son bloc sans retomber sur les bugs qu'on a déjà réglés. Quand une commande échoue, on corrige ce fichier dans le même commit pour que le suivant ne refasse pas la même erreur.

Il y a deux terminaux, et les mélanger est l'erreur la plus fréquente.

|Terminal|Reconnaissable à|Sert à|
|-|-|-|
|PowerShell (Windows)|`PS C:\...>`|`wsl ...`, `.wslconfig`, `nslookup`|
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

Quelques points ne collent pas avec les documents du cours, ou changent la façon de démarrer.

1. Le jeu Mendeley est horaire. La fiche de validation parle de fenêtres de 15 minutes, on travaille en 60 (`WINDOW_MINUTES=60`) et on l'explique dans le rapport.
2. L'image `minio/minio` n'est plus publiée sur Docker Hub. On compile `tum-minio:local` depuis `docker/minio/Dockerfile` (5.6).
3. Superset et Grafana ne lisent pas Delta sur MinIO. Spark écrira le Gold agrégé dans Postgres (2.4).
4. Spark tourne en local dans le `.venv`, pas en cluster Docker, pour tenir en RAM.
5. La limite orientale de la bbox est `-7.38` et non `-7.45` : trois points GPS valides d'Echchallalate tombent entre les deux.
6. Le classeur Mendeley ne se lit pas avec un simple `pd.read_excel`, ses unités sont mélangées et il n'a aucune date (4.2).
7. Le code d'ingestion est sur la branche `ingestion`. Tant qu'elle n'est pas fusionnée, `main` ne contient que le set-up (5.3). Les données filtrées sont dans la release `data-v1` (4.3).
8. Le jeu ne mesure pas une demande : les mêmes 440 trajets sont relevés chaque heure, donc le nombre d'observations d'une maille ne bouge pas de la semaine. On prédit la congestion, pas un volume (1.2).
9. MLflow 2.12.1 ne démarre pas avec SQLAlchemy 2.1 et importe `pkg_resources`, retiré des versions récentes de setuptools. `requirements.txt`, `requirements.lock.txt` et `docker/mlflow/Dockerfile` bornent les deux (`sqlalchemy<2.1`, `setuptools<81`). Ne pas retirer ces bornes.

Où on en est (22/12) : Bronze est validé sur une de nos machines. Les 8 tables batch sont chargées, la table Kafka contient les 73 920 événements de la semaine sans doublon ni message illisible, et l'archive JSON de Connect compte 73 920 messages. Silver est validé aussi : `traffic_batch` et `traffic_speed` à 16 800 lignes chacune, identiques entre elles. Les 24 tests passent. Il reste Gold, le modèle et les tableaux de bord. Le bloc 2 commence à la section 7.1.

---

## 1. Contexte, problème métier et RGPD

### 1.1 Problème

À Casablanca, le trafic varie fortement selon l'heure, le jour et le secteur : Maârif, Anfa, Aïn Sebaâ, Sidi Bernoussi, abords des gares ONCF et des stations Casa Tramway. Quand l'offre de transport est mal répartie, certains axes saturent pendant que d'autres zones restent sous-utilisées.

Le projet construit une plateforme décisionnelle qui anticipe la congestion et la demande de mobilité par hexagone Uber H3 et par fenêtre de temps. Elle croise deux sources :

* un référentiel routier statique (batch) : OpenStreetMap Maroc via Geofabrik, filtré sur Casablanca ;
* des mesures de trafic (historique batch et flux temps réel) : le jeu Mendeley *"Dataset for traffic analysis in Casablanca, Morocco"*, rejoué dans Kafka pour simuler des capteurs.

### 1.2 Question prédictive et KPIs

Quel sera l'indice de congestion et le volume de demande dans chaque hexagone H3 de Casablanca sur les prochaines fenêtres de temps ?

KPIs suivis :

* indice moyen de temps de trajet (TTI) par commune ;
* taux de saturation par hexagone H3 ;
* top 10 des zones critiques en temps réel ;
* performance du modèle : RMSE et R².

Le « volume de demande » de la question ne peut pas se calculer avec Mendeley : chaque trajet est relevé une fois par heure, donc `n_obs` reste fixe pour une maille. On prédit la congestion (TTI) et on le signale au prof.

### 1.3 RGPD et anonymisation spatiale

* On ne conserve aucune donnée nominative ni aucun identifiant de véhicule, d'appareil ou de trace. Si une colonne de ce type arrive d'une source, elle saute à l'entrée de Silver.
* Les positions sont agrégées en cellules H3 de résolution 8 (environ 0,74 km²) et par fenêtre de temps dès Silver. On ne passe en résolution 9 que si la densité des données le justifie (`H3_RESOLUTION`).
* Comptes de service MinIO prévus : lecture/écriture pour Spark et Airflow, lecture seule sur `gold` pour Superset et Grafana.
* Les 110 points GPS de Mendeley sont des points artificiels, et `origin_point` / `dest_point` ne sont que leurs numéros. On applique quand même les règles, parce que Kafka simule des capteurs réels et que l'architecture doit rester *Privacy-by-Design*.

---

## 2. Architecture

### 2.1 Pourquoi Lambda, et ses limites

On a deux besoins :

* une branche batch, pour entraîner le modèle et croiser le trafic avec le réseau OSM sur un historique consolidé ;
* une branche speed, pour lire Kafka avec peu de latence et repérer les montées en charge.

Les deux se rejoignent dans Gold. Les limites, à discuter dans le rapport : deux logiques de traitement à maintenir et beaucoup de mémoire en local. Pour ne pas écrire le nettoyage deux fois, les règles communes vivent dans `spark_jobs/common/`.

### 2.2 Vue d'ensemble

```
OSM Geofabrik ---(filter_osm)-------+
                                    +--> load_bronze ----> Bronze --> Silver --> Gold --> Postgres --> Superset / Grafana
Mendeley xlsx ---(convert_mendeley)-+                        ^       GE + H3   |
                                                             |                 +--> GBTRegressor --> MLflow
Mendeley xlsx ---(producer)--> Kafka --+--> Spark Streaming--+
                                       +--> Kafka Connect ---> Bronze (archive JSON)

Airflow orchestre : contrôles qualité, jobs Spark, réentraînement
```

### 2.3 Les trois couches (Architecture Médaillon)

* Bronze (`s3a://bronze/`) : données brutes, avec `ingestion_timestamp` et `source_system`. Tables Delta `mendeley/*`, `osm/*` et `kafka/traffic_events`, plus l'archive JSON `kafka_raw_json/` de Connect.
* Silver (`s3a://silver/`) : deux tables de même schéma, `traffic_batch` (depuis `bronze/mendeley/traffic`) et `traffic_speed` (depuis `bronze/kafka/traffic_events`). Une ligne par `(h3_index, window_start)` avec `commune`, `n_obs`, `tti_mean`, `tti_max`, `travel_time_min_mean`, `distance_km_mean`, `speed_kmh_mean`, `source_system` et `processed_at`. Les unités, les doublons et les deux contrats Great Expectations passent avant l'écriture, et il ne reste ni numéro de point ni coordonnées.
* Gold (`s3a://gold/`) : grille `(h3_index, window_start)`. `gold_batch` et `gold_speed` sont séparées pour éviter les écritures Delta concurrentes. Gold fait aussi la jointure OSM (longueur de voirie par type, arrêts), les lags et la table de features, avec la même fonction pour les deux branches. Comme batch et speed couvrent les mêmes fenêtres, `gold_cube` prend le batch et complète avec le speed là où il manque, sans `UNION ALL`.

Choix faits pour Silver. La maille est celle du point de départ : chaque point GPS sert à la fois d'origine et de destination (440 = 22 communes × 20 paires), donc on couvre les mêmes 100 mailles qu'avec les deux extrémités, sans compter un trajet deux fois. Cinq mailles chevauchent deux communes, on garde la majoritaire. Les moyennes se calculent à partir de sommes, jamais en moyennant des moyennes. Le streaming (`silver_stream`) suit la table Bronze Kafka et recalcule tout à chaque lot : à 74 000 lignes c'est rapide, et un rejeu ne crée pas de doublon.

### 2.4 Couche de service (Postgres)

Spark exportera en JDBC les tables Gold vers PostgreSQL (`gold_cube_serving`, `top_zones`, métriques temps réel). Le même conteneur héberge les métadonnées d'Airflow.

Pour les cartes Superset, on stocke le polygone GeoJSON de chaque hexagone (`h3.h3_to_geo_boundary(h, geo_json=True)`) et on l'affiche avec la couche deck.gl Polygon (fond de carte via `MAPBOX_API_KEY`).

### 2.5 Modèle prédictif

* `GBTRegressor` (Spark MLlib), suivi sous MLflow (hyperparamètres, RMSE, R², artefacts).
* Cible : TTI à $t+1$ par hexagone H3.
* Features : heure, jour, week-end, lags, moyenne glissante, densité routière OSM, nombre d'arrêts, commune.
* Découpage strictement temporel (lundi à samedi en train, dimanche en test), jamais aléatoire.

À savoir avant d'entraîner : reprendre simplement la valeur de l'heure précédente donne déjà R² 0,83 (RMSE 0,24) sur le dimanche. Le GBT doit faire mieux que ça. La trajectoire explique 77 % de la variance du TTI, l'heure seulement 2 %. Ces chiffres sont mesurés par trajectoire. Après l'agrégation H3, la référence est plus haute : R² 0,88 (7.2).

Le TTI vaut environ 2,3 même la nuit, donc `tti > 1` ne veut pas dire « saturé ». Pour le taux de saturation, comparer à la valeur habituelle du trajet ou de l'hexagone.

`n_obs` vaut 4, 8 ou 12 selon la maille et ne change pas de la semaine : ce n'est ni une cible ni une feature de demande.

### 2.6 Qualité (Great Expectations)

Deux contrats dans `quality/silver_suite.py`. À l'entrée : pas de nulls, points dans la bbox, vitesse entre 5 et 120 km/h (une règle d'unité oubliée donne une vitesse absurde), TTI entre 0,9 et 10, et pas de doublons qui se contredisent. À la sortie : colonnes figées, index H3 de résolution 8, clé `(h3_index, window_start)` unique, `n_obs` au moins égal à 1. Un échec lève `QualiteError` et rien n'est écrit. Les messages Kafka illisibles ne bloquent pas : ils restent en Bronze et ne montent pas.

### 2.7 Gouvernance

* Lignage : `source_system` et `ingestion_timestamp`.
* Catalogue : metastore Spark local (Derby). Pour l'instant Bronze est écrit par chemin, sans enregistrement dans le catalogue.
* Sécurité : comptes de service MinIO à créer. L'ingestion utilise encore le compte root, à corriger au bloc 3.

---

## 3. Stack technique

|Outil|Version|Rôle dans le projet|
|-|-|-|
|WSL2 + Ubuntu 22.04|WSL2|Linux sous Windows, RAM plafonnée par `.wslconfig`|
|Docker Desktop + Compose|récent|MinIO, Kafka, Connect, MLflow, Postgres, Airflow, Superset, Grafana|
|Python|3.11|Compatible PySpark 3.5.1, h3 et geopandas|
|Java|17|JVM pour PySpark|
|PySpark|3.5.1|Batch, Structured Streaming, Spark SQL, MLlib|
|delta-spark|3.1.0|Tables ACID sur MinIO|
|hadoop-aws + aws-java-sdk-bundle|3.3.4 / 1.12.262|Connecteur `s3a://`|
|spark-sql-kafka-0-10|3.5.1|Kafka vers Structured Streaming|
|PostgreSQL JDBC|42.7.3|Export Gold vers Postgres|
|h3 (Python)|3.7.7|Index hexagonal (API v3)|
|geopandas + shapely|lock file|Shapefiles OSM|
|pandas + openpyxl + pyarrow|pandas < 2.3|Excel Mendeley vers Parquet|
|kafka-python|lock file|Producteur de rejeu|
|unittest|bibliothèque standard|Tests (`tests/`)|
|Apache Kafka + Zookeeper|Confluent 7.5.0|Bus de messages|
|Kafka Connect|Confluent 7.5.0|Archive JSON (`tum-connect:local`)|
|MinIO|compilé depuis les sources|Stockage S3 local|
|Great Expectations|lock file|Qualité avant Silver|
|MLflow|2.12.1|Suivi des runs ML|
|SQLAlchemy|< 2.1|Base de MLflow (2.1 le fait planter)|
|setuptools|< 81|Fournit `pkg_resources` à MLflow|
|PostgreSQL|16|Base BI et métadonnées Airflow|
|Apache Airflow|2.10.5|Orchestration|
|Apache Superset|4.1.1|Tableaux de bord et cartes H3|
|Grafana|11.4.0|Monitoring temps réel|

« lock file » : la version exacte est dans `requirements.lock.txt`.

---

## 4. Données

### 4.1 OpenStreetMap Maroc (Geofabrik)

Source : https://download.geofabrik.de/africa/morocco/morocco-latest-free.shp.zip (environ 470 Mo). Les fichiers du Maroc sont maintenant dans le dossier `morocco/`, l'ancienne adresse renvoie `404`. Seul le `.shp.zip` sert, pas le `.osm.pbf` ni le `.gpkg.zip`.

On garde trois couches : `gis_osm_roads_free_1` (voirie), `gis_osm_transport_free_1` (arrêts) et `gis_osm_railways_free_1` (voies ferrées), filtrées sur longitude `[-7.75, -7.38]` et latitude `[33.45, 33.65]`.

Avec l'extrait du 9 décembre (celui de la release), on obtient 52 942 routes, 1 955 points de transport et 592 tronçons ferrés. Les bornes des routes et des rails dépassent un peu la bbox : le filtre garde en entier toute ligne qui la touche. C'est normal.

Pour le bloc 2 : calculer la longueur de voirie par hexagone et par type (`fclass`), et mettre une vitesse par défaut quand `maxspeed == 0`.

### 4.2 Mendeley : Dataset for traffic analysis in Casablanca, Morocco

Source : https://data.mendeley.com/datasets/8hj76bpzpv (Rouky et Bousouf, 2023, CC BY 4.0, à citer dans le rapport).

Le classeur contient une feuille `Summary`, une feuille de coordonnées, quatre tables par commune et sept feuilles journalières. Les feuilles journalières ont des lignes de titre, des cellules fusionnées et 24 colonnes horaires, d'où le parseur `ingestion/mendeley.py`. Au total :

* 440 trajectoires sur 22 communes, soit 440 × 7 × 24 = 73 920 lignes ;
* 110 points GPS distincts en origine et destination. On utilise ces points directement, pas besoin de `h3.polyfill` sur les communes ;
* quatre tables de contexte de 22 lignes : `population`, `stations`, `roads`, `land_use`.

Les unités sont mélangées :

|Colonne|Problème|Règle|
|-|-|-|
|`travel_time_raw`|`10283` veut dire 10,283 min (42 174 lignes)|diviser par 1000 si ≥ 1000|
|`distance_raw`|des mètres (`9954`) et des kilomètres (`6.53`)|diviser par 1000 si ≥ 100|

Bronze garde les valeurs brutes, sans retouche. La conversion est dans `spark_jobs/common/cleaning.py` : le producteur Kafka l'utilise déjà et Silver devra l'utiliser aussi. La colonne `tti` reste celle de la source. Elle ne correspond au rapport temps/distance que sur environ 69 % des lignes, donc on ne la recalcule pas. La distance d'une même paire change parfois d'un jour à l'autre (254 paires sur 440).

Il n'y a aucune date, seulement le jour de la semaine et l'heure. Le producteur fabrique une semaine à partir de `REFERENCE_MONDAY` (`2026-01-05` par défaut), qui doit être un lundi. Les `event_time` sont donc synthétiques, à dire dans le rapport.

### 4.3 Partage des données filtrées

`data/` est exclu de Git. Les fichiers utiles (les trois Parquet OSM et le `.xlsx`, environ 7 Mo) sont dans la release `data-v1`, ce qui évite de retélécharger 470 Mo :

```bash
cd ~/projets/Tracking-UM
wget -O /tmp/tracking-um-data.zip https://github.com/MostafaHdfMEr/Tracking-UM/releases/download/data-v1/tracking-um-data.zip
unzip -o /tmp/tracking-um-data.zip
```

Pour publier une nouvelle version, on crée l'archive puis on la joint à une release sur GitHub. Le nom d'utilisateur Windows n'est pas le même que celui d'Ubuntu, il faut donc le chercher :

```bash
ls /mnt/c/Users                        # repérer son nom Windows
WINDL=/mnt/c/Users/LOQ/Downloads       # remplacer LOQ par le sien
sudo apt-get install -y zip
zip -r "$WINDL/tracking-um-data.zip" data/raw/osm_casa data/raw/mendeley/*.xlsx
```

Dans les notes de la release, garder les deux crédits (Mendeley CC BY 4.0, et © contributeurs OpenStreetMap, ODbL).

### 4.4 Pipeline par couche

1. Bronze : chargement brut en Delta avec `ingestion_timestamp` et `source_system`.
2. Silver : unités (`cleaning.py`), dédoublonnage, contrat d'entrée, H3 résolution 8 sur le point de départ, agrégation par `(h3_index, window_start)`, contrat de sortie.
3. Gold : jointure OSM, lags et features, `gold_batch`, `gold_speed`, vue `gold_cube`, export Postgres.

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

# Limites RAM/CPU (adapter avec le tableau 5.0)
Set-Content -Path "$env:USERPROFILE\.wslconfig" -Value "[wsl2]","memory=10GB","processors=6","swap=4GB"

# Redémarrer WSL pour appliquer
wsl --shutdown
```

Relancer Docker Desktop, puis vérifier dans **Ubuntu (WSL2)** :
```bash
free -h
nproc
```

### 5.2 Configuration réseau & DNS WSL2 + Docker Desktop (Indispensable)

WSL2 régénère `/etc/resolv.conf` avec `10.255.255.254` et Docker télécharge plusieurs couches en parallèle. Chez nous ça a donné des `TLS handshake timeout`, des `timeout awaiting response headers` et des `UnknownHostException`. On fixe le DNS sur `8.8.8.8` et `1.1.1.1`.

1. **Dans Ubuntu (WSL2) :**
```bash
# Empêcher WSL de réécrire resolv.conf
# Ajouter sans écraser : le fichier peut déjà contenir systemd=true
grep -q generateResolvConf /etc/wsl.conf 2>/dev/null || printf '\n[network]\ngenerateResolvConf = false\n' | sudo tee -a /etc/wsl.conf

sudo rm -f /etc/resolv.conf
sudo tee /etc/resolv.conf > /dev/null << 'EOF'
nameserver 8.8.8.8
nameserver 1.1.1.1
EOF
cat /etc/resolv.conf
```

2. **Dans Docker Desktop (Windows) :**
   * **Settings -> General** : cocher *Use the WSL 2 based engine*.
   * **Settings -> Resources -> WSL integration** : activer *Ubuntu-22.04*.
   * **Settings -> Docker Engine** : ajouter ceci, puis **Apply & restart**.
   ```json
   {
     "dns": ["8.8.8.8", "1.1.1.1"],
     "max-concurrent-downloads": 1
   }
   ```

3. **Vérification dans Ubuntu (WSL2) :**
```bash
docker --version && docker compose version
getent hosts github.com repo1.maven.org
```

Si `getent` ne renvoie rien alors que `8.8.8.8` est en place, le réseau bloque sûrement les DNS publics. On peut essayer le résolveur de WSL, qui passe par Windows :

```bash
echo 'nameserver 10.255.255.254' | sudo tee /etc/resolv.conf
getent hosts repo1.maven.org
```

Si seul `github.com` bloque, un contournement temporaire par `/etc/hosts` dépanne. D'abord dans **PowerShell** :

```powershell
nslookup github.com
```

Puis dans **Ubuntu**, avec l'adresse affichée par `nslookup` (sous `Name:`, pas celle du serveur DNS) :

```bash
IP=140.82.121.4     # exemple, mettre l'adresse obtenue
echo "$IP github.com" | sudo tee -a /etc/hosts
# une fois le clone ou le push terminé
sudo sed -i '/ github\.com$/d' /etc/hosts
```

L'adresse de GitHub peut changer, donc on ne laisse pas la ligne. Si Windows ne résout pas non plus, changer de réseau.

### 5.3 Dépôt et structure du projet

Cloner dans le système de fichiers Linux (`~/projets/Tracking-UM`), jamais sous `/mnt/c`, qui est très lent sous WSL2.

Terminal : **Ubuntu (WSL2)**.

```bash
mkdir -p ~/projets && cd ~/projets
git clone https://github.com/MostafaHdfMEr/Tracking-UM.git
cd Tracking-UM
git switch ingestion          # tant que ingestion n'est pas fusionnée dans main
mkdir -p data/{raw/mendeley,bronze,silver,gold}
cp .env.example .env          # puis mettre un MINIO_ROOT_PASSWORD d'au moins 8 caractères
```

Contenu de `.env` (jamais commité). Les cinq dernières lignes sont facultatives : `config/settings.py` a les mêmes valeurs par défaut.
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

Qui travaille sur quelle branche :

|Branche|Part de|Contenu|
|-|-|-|
|`main`|set-up|version finale, on y fusionne par pull request|
|`ingestion`|`main`|Bloc 1 : Bronze, puis Silver|
|`ML`|`ingestion`|Bloc 2 : Gold et modèle|
|`BI`|`ML`|Bloc 3 : Airflow, Superset, Grafana|

```bash
# Membre ML, la première fois (la branche existe déjà sur GitHub)
git fetch origin
git switch ML
git pull --no-rebase origin ingestion

# Membre ML, pour récupérer les nouveautés d'ingestion (après avoir commité son travail)
git switch ML
git pull --no-rebase origin ingestion

# Membre BI, quand Gold est poussé
git fetch origin
git switch -c BI origin/ML
git push -u origin BI
```

À la fin, on fusionne `ingestion`, puis `ML`, puis `BI` dans `main`, dans cet ordre.

Avant chaque commit, lire `git status --short` : ni `.env`, ni `data/`, ni `__pycache__` ne doivent apparaître. Les fichiers copiés depuis Windows traînent parfois un jumeau `nom:Zone.Identifier`. `.gitignore` les ignore, et on peut les supprimer avec :

```bash
find . -name '*:Zone.Identifier' -delete
```

### 5.4 Python 3.11, Java 17 et environnement virtuel

Terminal : **Ubuntu (WSL2)**, dans `~/projets/Tracking-UM`.

```bash
sudo apt-get update
sudo apt-get install -y software-properties-common git curl unzip
sudo add-apt-repository -y ppa:deadsnakes/ppa
sudo apt-get update
sudo apt-get install -y python3.11 python3.11-venv python3.11-dev openjdk-17-jdk-headless

python3.11 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt      # en cas de conflit : requirements.lock.txt
```

Vérification :
```bash
python --version     # Python 3.11.x
java -version        # openjdk 17
python -c "import pyspark, delta, h3, geopandas, mlflow, great_expectations, kafka; print('env OK')"
python -c "import h3; print(h3.geo_to_h3(33.5731, -7.5898, 8))"
```

Il faut réactiver le venv (`source .venv/bin/activate`) dans chaque nouveau terminal.

Un venv créé avant le 22/12 peut contenir SQLAlchemy 2.1. Après le `git pull`, relancer `pip install -r requirements.txt`, puis vérifier :
```bash
pip list 2>/dev/null | grep -iE '^(sqlalchemy|setuptools) '   # SQLAlchemy 2.0.x, setuptools < 81
```

### 5.5 VS Code

Depuis **Ubuntu (WSL2)**, dans `~/projets/Tracking-UM` :
```bash
code .
```
* En bas à gauche, VS Code doit afficher **`WSL: Ubuntu-22.04`**.
* `Ctrl+Shift+P`, **Python: Select Interpreter**, choisir `.venv/bin/python`.

### 5.6 Stack Docker avec profils mémoire

Terminal : **Ubuntu (WSL2)**, dans `~/projets/Tracking-UM`.

Tous les fichiers ci-dessous sont déjà dans le dépôt. Pas besoin de relancer les `cat` après un clone, ils sont là pour référence ou pour réparer un fichier abîmé.

#### 1. Dockerfiles du projet

`docker/minio/Dockerfile` compile MinIO et `mc` depuis les sources Go :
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

`docker/connect/Dockerfile` part de l'image Confluent et copie les plugins posés à la main dans `docker/connect/plugins/`, sans appel à `api.hub.confluent.io` :
```bash
cat > docker/connect/Dockerfile << 'EOF'
FROM confluentinc/cp-kafka-connect:7.5.0
COPY plugins/ /usr/share/confluent-hub-components/
EOF
```

`docker/mlflow/Dockerfile` :
```bash
mkdir -p docker/mlflow/wheels && touch docker/mlflow/wheels/.gitkeep
cat > docker/mlflow/Dockerfile << 'EOF'
FROM python:3.11-slim
# wheels/ est vide sur Git. Si pip coupe pendant le build (réseau instable), on télécharge
# les paquets sur l'hôte dans ce dossier et le build les prend sans aller sur PyPI.
COPY wheels/ /tmp/wheels/
# sqlalchemy 2.1 et setuptools 82 cassent le démarrage de MLflow 2.12.1
RUN if ls /tmp/wheels/*.whl >/dev/null 2>&1; then OPTS="--no-index --find-links=/tmp/wheels"; fi \
    && pip install --no-cache-dir $OPTS "numpy<2" "pandas<2.3" mlflow==2.12.1 "sqlalchemy<2.1" "setuptools<81" \
    && rm -rf /tmp/wheels
EOF
```

Si `docker compose build mlflow` coupe sur le réseau (`ReadTimeoutError`), on télécharge les paquets depuis le venv, puis on relance le build. Ils restent hors de Git.

```bash
pip download -d docker/mlflow/wheels --only-binary=:all: "numpy<2" "pandas<2.3" mlflow==2.12.1 "sqlalchemy<2.1" "setuptools<81"
docker compose build mlflow
```

`docker/airflow/Dockerfile` :
```bash
cat > docker/airflow/Dockerfile << 'EOF'
FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
USER airflow
# le lock sert de contraintes : mêmes versions que dans le venv
COPY requirements.txt requirements.lock.txt /tmp/
RUN python -m venv /opt/airflow/jobs-venv \
    && /opt/airflow/jobs-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt -c /tmp/requirements.lock.txt
EOF
```

`docker/superset/Dockerfile` ajoute le pilote PostgreSQL, absent de l'image officielle :
```bash
mkdir -p docker/superset
cat > docker/superset/Dockerfile << 'EOF'
FROM apache/superset:4.1.1
# l'image officielle n'installe pas le pilote PostgreSQL (seulement les images -dev)
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.6
USER superset
EOF
```

`config/postgres/init.sql` :
```bash
cat > config/postgres/init.sql << 'EOF'
CREATE DATABASE airflow;
-- schéma lu par Superset et Grafana (base serving)
CREATE SCHEMA IF NOT EXISTS analytics;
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
    dns: ["8.8.8.8", "1.1.1.1"]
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

  mlflow:
    build: ./docker/mlflow
    image: tum-mlflow:local
    profiles: ["ml", "bi", "full"]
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

      AIRFLOW__WEBSERVER__WORKERS: "1"
      AIRFLOW__WEBSERVER__WORKER_TIMEOUT: "180"

      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
      S3_ENDPOINT: http://minio:9000
      KAFKA_BOOTSTRAP: kafka:29092
      MLFLOW_TRACKING_URI: http://mlflow:5000
      POSTGRES_HOST: postgres
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}

      SPARK_DRIVER_MEMORY: 768m
      SPARK_MASTER: local[1]

    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./:/opt/project
    mem_limit: 2g

  superset:
    build: ./docker/superset
    image: tum-superset:local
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
docker compose config -q && echo "compose OK"
docker compose build minio        # quelques minutes la première fois
docker compose up -d minio
docker compose ps
```

La console MinIO est sur `http://localhost:9001`, avec les identifiants du `.env`.

### 5.7 Création des buckets MinIO (`bronze`, `silver`, `gold`)

`mc` est dans le conteneur, pas sur Ubuntu :

```bash
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc mb -p local/bronze local/silver local/gold && mc ls local'
```

On doit voir `bronze/`, `gold/` et `silver/`. Le message de `mc` qui demande de mettre à jour les identifiants au premier lancement est normal.

### 5.8 Kafka, Kafka Connect et création du topic `traffic_events`

Terminal : **Ubuntu (WSL2)**, dans `~/projets/Tracking-UM`.

```bash
# Images une par une, pour éviter les timeouts
docker pull confluentinc/cp-zookeeper:7.5.0
docker pull confluentinc/cp-kafka:7.5.0
docker pull confluentinc/cp-kafka-connect:7.5.0

# Le contexte de build est docker/connect (à cause du COPY plugins/)
docker build --pull=false -t tum-connect:local docker/connect

docker compose --profile ingestion up -d --no-build --pull never

# Attendre une dizaine de secondes
docker compose exec kafka kafka-topics --bootstrap-server localhost:29092 --create --if-not-exists --topic traffic_events --partitions 1 --replication-factor 1
docker compose exec kafka kafka-topics --bootstrap-server localhost:29092 --list
```

Kafka affiche un `WARNING` à propos des `.` et `_` dans les noms de topics, on peut l'ignorer. S'il n'y a pas de ligne `Created topic`, c'est que le topic existait déjà.

#### Connecteur S3 Sink (archive JSON dans Bronze)

Le Cahier des Charges demande Kafka Connect vers Bronze. Spark écrit déjà la table Delta, le connecteur ajoute une copie JSON brute. Validé : après le rejeu de la semaine complète, l'archive contient les 73 920 messages.

1. Depuis le navigateur Windows, télécharger le ZIP **10.6.x** sur https://www.confluent.io/hub/confluentinc/kafka-connect-s3
2. L'extraire, reconstruire l'image et enregistrer le connecteur :

```bash
S3ZIP=$(find /mnt/c/Users/*/Downloads -maxdepth 1 -name 'confluentinc-kafka-connect-s3-10.6.*.zip' 2>/dev/null | head -1)
echo "$S3ZIP"                                   # doit afficher un chemin
unzip -o "$S3ZIP" -d docker/connect/plugins/

docker compose --profile ingestion build kafka-connect
docker compose --profile ingestion up -d --no-build kafka-connect
sleep 60
curl -s http://localhost:8083/connector-plugins | grep -q S3SinkConnector && echo "plugin OK" || echo "plugin absent"

curl -s -X POST -H "Content-Type: application/json" --data @config/connectors/s3-sink-bronze.json http://localhost:8083/connectors
curl -s http://localhost:8083/connectors/s3-sink-bronze/status     # connecteur et tâche RUNNING
```

Si le POST répond `409 ... already exists`, le connecteur est déjà enregistré : on regarde son statut, ou on le supprime avec `curl -s -X DELETE http://localhost:8083/connectors/s3-sink-bronze` puis on recommence.

Les ZIP du plugin sont dans `.gitignore`, chacun refait cette étape chez lui.

### 5.9 Spark vers MinIO, Kafka et Postgres

La session Spark est définie une seule fois, dans `spark_jobs/common/spark_session.py` (`get_spark()`), avec ces paquets Maven :

* `io.delta:delta-spark_2.12:3.1.0`
* `org.apache.hadoop:hadoop-aws:3.3.4`
* `com.amazonaws:aws-java-sdk-bundle:1.12.262`
* `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`
* `org.postgresql:postgresql:42.7.3`

`get_spark()` force aussi la JVM en UTC. Le JDBC convertit les dates avec le fuseau de la JVM : sur un PC à l'heure de Casablanca, un export écrivait tout avec +1 h dans Postgres. Les scripts qui écrivent dans Postgres passent donc par `get_spark()`.

Test de fumée (MinIO démarré, venv activé) :
```bash
python -m scripts.smoke_s3a     # PASS  Delta round trip on MinIO, rows = 5
```

Le premier lancement télécharge environ 340 Mo de JAR dans `~/.ivy2`, donc il faut un réseau correct. Les `WARN` `NativeCodeLoader`, `MetricsConfig` et `Truncated the string representation` sont sans effet. On laisse le niveau de log sur `WARN` : il ne change que ce qui s'affiche.

### 5.10 Télécharger, filtrer et vérifier les données

Terminal : **Ubuntu (WSL2)**, venv activé, dans `~/projets/Tracking-UM`. Toutes les commandes `python -m` se lancent depuis la racine du dépôt.

#### 1. OpenStreetMap Casablanca (filtrage immédiat sur la bbox)

Avec la release `data-v1` (4.3), les Parquet sont déjà là et on passe au point 2. Pour repartir de Geofabrik :

```bash
wget -O data/raw/morocco-latest-free.shp.zip https://download.geofabrik.de/africa/morocco/morocco-latest-free.shp.zip
unzip -tq data/raw/morocco-latest-free.shp.zip     # No errors detected
python -m ingestion.filter_osm                     # lit le ZIP, écrit data/raw/osm_casa/*.parquet
rm data/raw/morocco-latest-free.shp.zip            # l'archive nationale ne sert plus
```

Les comptes changent un peu d'un extrait Geofabrik à l'autre.

#### 2. Dataset Mendeley (audit et conversion en Parquet)

Sans la release, télécharger le `.xlsx` sur Mendeley puis le copier (un seul `.xlsx` dans le dossier) :

```bash
cp /mnt/c/Users/*/Downloads/"Dataset for traffic analysis in Casablanca, Morocco.xlsx" data/raw/mendeley/
```

Puis, dans tous les cas :

```bash
python -m ingestion.convert_mendeley    # traffic (73920, 13) et 4 tables de 22 lignes
python -m ingestion.audit_raw
```

L'audit doit sortir, sans aucune ligne `??` : 73 920 lignes, 22 communes, 440 trajectoires, 0 null, 0 doublon, 42 174 temps ≥ 1000, 110 points GPS et 0 hors bbox.

#### 3. Chargement Bronze et rejeu Kafka

Il faut le profil `ingestion` démarré et le topic créé (5.8).

Batch :

```bash
python -m ingestion.load_bronze
```

|Table sous `s3a://bronze/`|Lignes attendues|
|-|-|
|`mendeley/traffic`|73 920|
|`mendeley/population`, `stations`, `roads`, `land_use`|22 chacune|
|`osm/roads`, `osm/transport`, `osm/railways`|52 942, 1 955, 592 (avec `data-v1`)|

Toutes les tables ont `ingestion_timestamp` et `source_system`. `load_bronze` écrase les tables, on peut le relancer.

Streaming. Le producteur rejoue la semaine heure par heure, 440 messages par heure. Avec `REPLAY_SPEED=3600`, une heure simulée dure une seconde et la semaine complète (73 920 messages) prend environ 3 minutes.

```bash
python -m ingestion.producer --dry-run          # affiche un message sans rien envoyer
python -m ingestion.producer --max-hours 2      # finit sur sent=880
docker compose exec kafka kafka-get-offsets --bootstrap-server localhost:29092 --topic traffic_events
python -m spark_jobs.stream_bronze --once       # vide le topic vers bronze/kafka/traffic_events, puis s'arrête
```

En continu, avec deux terminaux :

```bash
python -m spark_jobs.stream_bronze      # terminal 1, Ctrl+C pour arrêter
python -m ingestion.producer            # terminal 2, semaine complète
```

Le producteur ajoute à la fin du topic. Si on rejoue, Bronze contient des doublons : c'est voulu, Silver dédoublonne.

Pour la démo, on remet le streaming à zéro (plus bas), on rejoue la semaine complète et on vide le topic avec `stream_bronze --once`. `verify_bronze` doit alors donner 73 920 lignes, 73 920 événements distincts, 73 920 offsets, 0 illisible, du 2026-01-05 00:00 au 2026-01-11 23:00.

#### 4. Vérifier et tester

```bash
python scripts/preflight.py                       # versions, fichiers, .env, ports
python -m unittest discover -s tests -t . -v      # 24 tests, environ 2 min, il faut le .xlsx mais pas Docker
python -m scripts.integration_test                # stack démarrée, ajoute 1 760 messages
python -m ingestion.verify_bronze
```

On utilise `unittest`, `pytest` n'est pas dans `requirements.txt`. Dans `preflight`, un `FAIL` bloque et un `WARN` signale une étape pas encore faite. Le test d'intégration affiche des `PASS`, et un `SKIP` si le plugin S3 n'est pas installé. `verify_bronze` doit montrer `technical_nulls=0` partout et `unparsed` à 0 pour Kafka. `NOT READABLE` veut dire que la table n'a pas été chargée.

Pour compter l'archive JSON de Connect (attendre une minute après l'enregistrement, les fichiers sont écrits toutes les 60 secondes) :

```bash
python - <<'EOF' 2>&1 | grep "archive JSON"
from config import settings as s
from spark_jobs.common.spark_session import get_spark
spark = get_spark("archive-check")
n = spark.read.option("recursiveFileLookup", "true").json(f"{s.BRONZE}/kafka_raw_json/{s.KAFKA_TOPIC}").count()
print("archive JSON :", n, "messages")
EOF
```

Remise à zéro du streaming avant une démo (arrêter `stream_bronze` d'abord) :

```bash
curl -s -X DELETE http://localhost:8083/connectors/s3-sink-bronze      # si le connecteur est enregistré
docker compose exec kafka kafka-topics --bootstrap-server localhost:29092 --delete --topic traffic_events
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc rm -r --force local/bronze/kafka local/bronze/_checkpoints local/bronze/kafka_raw_json local/silver/_checkpoints'
sleep 5
docker compose exec kafka kafka-topics --bootstrap-server localhost:29092 --create --topic traffic_events --partitions 1 --replication-factor 1
```

Ensuite on rejoue, on lance `stream_bronze --once`, on réenregistre le connecteur (5.8) et on relance Silver (point 5). Le topic, la table Kafka et leurs checkpoints se suppriment toujours ensemble.

#### 5. Silver

Bronze doit être chargé, en batch et depuis Kafka. Les deux tables Silver ont le même schéma :

```bash
python -m spark_jobs.silver_batch              # silver/traffic_batch : 16800 lignes
python -m spark_jobs.silver_stream --once      # silver/traffic_speed, depuis bronze/kafka
python -m scripts.verify_silver
```

`verify_silver` doit afficher, pour chaque table, 16 800 lignes, `n_obs` à 73 920, 100 mailles, 168 fenêtres, `colonnes=OK cle_unique=OK`, puis `16800 clés communes, 0 différentes`. La table speed ne couvre que ce qui est dans Kafka : avec deux heures rejouées, elle a 200 lignes. Sans `--once`, `silver_stream` tourne en continu et recalcule toutes les 30 secondes.

Si un contrat Great Expectations échoue, `QualiteError` donne la règle, la colonne et le nombre de lignes en cause, et rien n'est écrit.

#### 6. Recevoir Silver d'un coéquipier (facultatif)

Silver se reconstruit avec les points 1 à 5, et la release `data-v1` ne la contient pas. Ce transfert ne sert que si la reconstruction échoue ou s'il faut exactement les mêmes tables.

Chez celui qui envoie :
```bash
docker compose up -d minio
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && rm -rf /tmp/silver_export && mc mirror local/silver/traffic_batch /tmp/silver_export/traffic_batch && mc mirror local/silver/traffic_speed /tmp/silver_export/traffic_speed'
rm -rf data/silver_export
docker compose cp minio:/tmp/silver_export data/silver_export
tar -czf data/silver_handoff.tgz -C data/silver_export .
sha256sum data/silver_handoff.tgz
```

Chez celui qui reçoit, l'archive posée dans `data/` et les buckets créés (5.7). La dernière commande remplace ses tables Silver locales :
```bash
sha256sum data/silver_handoff.tgz          # comparer avec l'empreinte envoyée
rm -rf data/silver_import && mkdir -p data/silver_import
tar -xzf data/silver_handoff.tgz -C data/silver_import
ls data/silver_import/traffic_batch/_delta_log data/silver_import/traffic_speed/_delta_log
docker compose exec minio rm -rf /tmp/silver_import
docker compose cp data/silver_import minio:/tmp/silver_import
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"; mc rm -r --force local/silver/traffic_batch local/silver/traffic_speed; mc mirror /tmp/silver_import local/silver'
python -m scripts.verify_silver
```
Si un `_delta_log` manque, s'arrêter avant les trois commandes `docker` et redemander l'archive.

### 5.11 Premier démarrage des outils du bloc 3 (BI & Orchestration)

Seulement au bloc 3 (pas encore testé avec Superset et Grafana) :
```bash
docker compose --profile bi up -d --build

# Superset : initialisation
docker compose --profile bi exec superset superset db upgrade
docker compose --profile bi exec superset superset fab create-admin --username admin --firstname Admin --lastname Tum --email admin@example.com --password admin
docker compose --profile bi exec superset superset init

# Airflow : mot de passe admin généré
docker compose --profile bi exec airflow cat /opt/airflow/standalone_admin_password.txt
```

---

## 6. Profils Docker et mémoire

```bash
docker compose --profile ingestion up -d --no-build --pull never   # Bloc 1
docker compose --profile ml up -d                                  # Bloc 2
docker compose --profile bi up -d                                  # Bloc 3
docker compose --profile full up -d                                # Démo complète (16 Go)
docker compose --profile full down                                 # Arrêt propre (volumes conservés)
docker stats --no-stream                                           # RAM en direct
```

|Profil|Services|RAM approximative|Machine recommandée|
|-|-|-|-|
|(toujours)|MinIO|0,3 Go|Toutes|
|ingestion|Zookeeper, Kafka, Connect|2,5 Go|Toutes|
|ml|MLflow, Postgres + Spark local|3 Go (driver 2g)|Toutes (driver 1g sur 8 Go)|
|bi|MLflow, Postgres, Airflow, Superset, Grafana|4,5 Go|16 Go de préférence|
|full|Tous les services|9 à 10 Go|16 Go uniquement|

---

## 7. Organisation du trinôme (4 semaines)

|Bloc|Part de|Travail|Produit|
|-|-|-|-|
|1, semaine 1 : ingestion et qualité|fichiers bruts|Docker, MinIO, Kafka, filtrage OSM, Mendeley, producteur, Bronze, puis Silver avec Great Expectations|Bronze et Silver validés|
|2, semaines 2 et 3 : analytics et ML|Silver|H3 res 8, jointure OSM, `gold_batch`, `gold_speed`, `gold_cube`, export Postgres, `GBTRegressor` + MLflow|Gold et modèle|
|3, semaine 4 : orchestration et BI|Gold|DAGs Airflow, cartes H3 Superset, Grafana, comptes MinIO, RGPD|Chaîne automatisée et tableaux de bord|

Le bloc 1 est terminé : Bronze et Silver sont validés. Le bloc 2 part de `s3a://silver/traffic_batch` et `s3a://silver/traffic_speed`, qui ont le même schéma (2.3).

Décisions prises pour Silver : un trajet est rattaché à la maille de départ, la jointure OSM se fait au début de Gold, et `n_obs` ne mesure pas une demande. Pour le bloc 2, `gold_cube` prend le batch et complète avec le speed là où le batch manque, parce que les deux couvrent les mêmes fenêtres.

### 7.1 Prise en main du bloc 2

Terminal : **Ubuntu (WSL2)**, venv activé, racine du dépôt, branche `ML` (5.3).

1. Installer l'environnement (5.1 à 5.5).
2. Récupérer les données `data-v1` (4.3), puis `python -m ingestion.convert_mendeley` et `python -m ingestion.audit_raw`.
3. Construire MinIO et créer les buckets (5.6 et 5.7).
4. Reconstruire Silver batch, sans Kafka :
```bash
python -m ingestion.load_bronze
python -m spark_jobs.silver_batch       # 16800 lignes
python -m scripts.verify_silver         # traffic_speed NOT READABLE tant que le flux n'est pas rejoué
```
5. Pour `gold_speed`, rejouer la semaine (topic créé comme en 5.8, Kafka Connect inutile) :
```bash
docker pull confluentinc/cp-zookeeper:7.5.0
docker pull confluentinc/cp-kafka:7.5.0
docker compose up -d zookeeper kafka
sleep 20
docker compose exec kafka kafka-topics --bootstrap-server localhost:29092 --create --if-not-exists --topic traffic_events --partitions 1 --replication-factor 1
python -m ingestion.producer --speed 0       # sent=73920
python -m spark_jobs.stream_bronze --once
python -m spark_jobs.silver_stream --once
python -m scripts.verify_silver              # 16800 clés communes, 0 différentes
docker compose stop kafka zookeeper
```
6. Démarrer MLflow et Postgres :
```bash
docker pull postgres:16-alpine
docker compose build mlflow
docker compose --profile ml up -d
curl -s http://localhost:5000/health     # OK
```
7. Vérifier que le client écrit bien dans le serveur :
```bash
python - <<'EOF'
from config import settings as s      # charge .env avant MLflow
import mlflow
mlflow.set_experiment("tum-smoke")
with mlflow.start_run():
    mlflow.log_metric("ok", 1)
print(mlflow.get_tracking_uri())      # http://localhost:5000
EOF
```

La suite (Gold, modèle, restitution) est en 7.3.

### 7.2 Références à battre

Mesurées le 22/12 sur `traffic_batch`, en testant sur le dimanche (2 400 lignes) :

|Prédiction naïve|RMSE|R²|
|-|-|-|
|TTI de l'heure précédente|0,151|0,884|
|TTI de la même heure la veille|0,303|0,529|

Les logger dans MLflow à côté du `GBTRegressor`. Avec un entraînement du lundi au samedi, le modèle n'a jamais vu de dimanche. Les hyperparamètres se règlent sur une partie de l'entraînement, pas sur le dimanche.

### 7.3 Gold, modèle et restitution

Après 7.1 (Silver batch et speed), avec `docker compose --profile ml up -d` et `pip install -r requirements.lock.txt` à jour :

```bash
python -m spark_jobs.build_osm_features   # 100 cellules -> s3a://gold/osm_features
python -m spark_jobs.gold_batch           # 16800 lignes
python -m spark_jobs.gold_speed           # 16800 lignes
python -m spark_jobs.gold_cube            # + cube Spark SQL commune x jour x heure
python -m nbconvert --to notebook --execute notebooks/train_tti.ipynb --output-dir /tmp --output train_tti_execute
python -m spark_jobs.score_tti            # jeu : train 14100, test 2300, sans_reel 100, hors_train 100
python -m spark_jobs.export_postgres      # tables *_staging
python -m spark_jobs.publish_postgres     # tables finales, en une transaction
```

Le notebook s'ouvre aussi dans VS Code (noyau `.venv`). Le DAG `tracking_um_pipeline` enchaîne ces étapes après `silver_batch`. Il a besoin de `traffic_speed` (rejeu Kafka fait une fois) et des couches OSM dans `data/raw/osm_casa`.

Limites à garder pour le rapport : le speed couvre les mêmes fenêtres que le batch, donc `gold_cube` ne montre que des lignes `batch`. Le gain du modèle sur « TTI actuel » est faible, et le test porte sur un seul dimanche, un jour jamais vu à l'entraînement. La vitesse par défaut prévue en 4.1 n'est pas utilisée.

### 7.4 Point de départ du bloc 3

Tout est dans la base `serving`, schéma `analytics` :

|Table|Contenu|
|-|-|
|`gold_cube_serving`|maille x heure, features OSM, contour `h3_geojson`|
|`predictions_tti`|TTI prévu pour la fenêtre suivante, TTI réel, colonne `jeu`|
|`top_zones`|10 mailles au TTI moyen le plus haut sur la semaine|
|`realtime_metrics`|moyennes par fenêtre, sur tout Casablanca (rejeu historique)|
|`cube_trafic`|agrégats commune x jour x heure, colonnes `toutes_*`/`tous_*` à 1 sur les totaux|

Pour les erreurs du modèle, filtrer `jeu = 'test'`. `n_obs` n'est pas une demande. Superset et Grafana utilisent encore le compte `POSTGRES_USER` : créer un rôle en lecture seule fait partie du bloc 3, avec les comptes MinIO, les tableaux de bord exportés dans le dépôt et la documentation RGPD.

Pour la carte H3 (deck.gl Polygon, type de ligne JSON), Superset attend la liste des coordonnées plutôt que le GeoJSON complet (requête testée, rendu pas encore) :

```sql
CREATE VIEW analytics.v_h3_map AS
SELECT h3_index, commune, window_start, tti_mean, n_obs,
       (h3_geojson::json->'coordinates'->0)::text AS polygone
FROM analytics.gold_cube_serving;
```

---

## 8. Dépannage

|Symptôme|Cause probable|Correction|
|-|-|-|
|`wsl: command not found`, `Out-File: command not found`|Commande PowerShell lancée dans Ubuntu, ou l'inverse|Vérifier le terminal (`PS C:\...>` ou `user@PC:~$`)|
|`bash: your-windows-user: No such file or directory`|Texte à remplacer copié tel quel (`<...>` est une redirection pour bash)|Mettre son nom Windows, visible avec `ls /mnt/c/Users`|
|`Could not resolve host: github.com`|DNS WSL2|`/etc/resolv.conf`, puis le contournement `/etc/hosts` (5.2)|
|`repo1.maven.org not found` puis `JAVA_GATEWAY_EXITED`|WSL2 ne résout pas les noms, les JAR ne descendent pas|`getent hosts repo1.maven.org`, repli DNS (5.2), relancer|
|`TLS handshake timeout`, `timeout awaiting response headers`|Téléchargements parallèles ou DNS instable|DNS fixé, `max-concurrent-downloads: 1`, images une par une (5.2 et 5.8)|
|`pull access denied` sur `minio/minio`|Image retirée de Docker Hub|`docker compose build minio` (5.6)|
|`UnknownHostException: api.hub.confluent.io`|Confluent Hub injoignable au build|Poser le plugin à la main dans `docker/connect/plugins/` (5.8)|
|`invalid argument "never" for "--pull" flag`|`docker build` attend `true` ou `false`|`docker build --pull=false`, mais `docker compose up --pull never`|
|`404 Not Found` sur Geofabrik|Ancienne adresse|`.../africa/morocco/morocco-latest-free.shp.zip`|
|`mc: command not found`|`mc` est dans le conteneur|`docker compose exec minio sh -c 'mc ...'` (5.7)|
|`No module named config` ou `ingestion`|Pas à la racine du dépôt, script lancé par son chemin, ou mauvaise branche|`cd ~/projets/Tracking-UM`, `python -m ...`, `git switch ingestion`|
|`pytest: command not found`|pytest n'est pas installé|`python -m unittest discover -s tests -t . -v`|
|`preflight` : `one Mendeley workbook (0 found)`|`data/` n'est pas dans Git|Récupérer `data-v1` (4.3)|
|`UnknownHostException: bronze.localhost` ou `bronze.minio`|Accès S3 en mode virtual-host|Garder `fs.s3a.path.style.access=true` : passer par `get_spark()`|
|`UnknownHostException: minio` depuis Spark|Spark tourne sur Ubuntu, pas dans Docker|`S3_ENDPOINT=http://localhost:9000`|
|`403`, `AccessDenied` sur `s3a://`|`.env` différent des identifiants de MinIO|Aligner, puis `docker compose up -d --force-recreate minio`|
|`NoBrokersAvailable` ou timeout Kafka|Broker arrêté ou mauvaise adresse|Sur Ubuntu `localhost:9092`, entre conteneurs `kafka:29092`|
|`stream_bronze` plante sur les offsets après suppression du topic|Ancien checkpoint|Supprimer `bronze/kafka` et `bronze/_checkpoints` (5.10)|
|Colonnes parsées toutes nulles|Le message ne suit pas le schéma|Lire `raw_value`, comparer avec `SCHEMA` dans `stream_bronze.py`|
|`plugin absent` ou connecteur introuvable|ZIP non extrait ou image pas reconstruite|Refaire les commandes du connecteur (5.8)|
|Tâche du connecteur `FAILED`|Erreur S3 ou de conversion|`docker compose logs --tail 80 kafka-connect`|
|`WARNING` Kafka sur les métriques (`.` ou `_`)|Message standard|Rien à faire|
|`unzip: cannot find or open , .zip or .ZIP`|La variable `ZIP` est vide : le fichier n'est pas dans Téléchargements|`echo "$ZIP"` avant `unzip`, sinon `find /mnt/c/Users -maxdepth 4 -iname 'nom*.zip'`|
|`409 Connector s3-sink-bronze already exists`|Connecteur déjà enregistré|Regarder son statut, ou le supprimer (`curl -s -X DELETE .../connectors/s3-sink-bronze`) puis recommencer|
|`QualiteError : Contrat 'silver_entree' refusé`|Des données sortent du contrat|Lire la ligne `expect_...` : colonne et nombre de lignes en cause. Rien n'a été écrit en Silver|
|`Topic ... is marked for deletion`|La suppression n'est pas finie|Attendre quelques secondes et relancer la création|
|`silver_stream` plante après une remise à zéro de Bronze|Checkpoint Silver périmé|Supprimer `silver/_checkpoints` (inclus dans la remise à zéro, 5.10)|
|`WARN CacheManager: Asked to cache already cached data`|Cache posé deux fois, par nous et par Great Expectations|Rien à faire|
|Conteneur tué (code `137`)|Plus de RAM|`docker stats`, un profil à la fois, `SPARK_DRIVER_MEMORY=1g`|
|MLflow redémarre ou s'arrête avec `ImportError: cannot import name 'FallbackAsyncAdaptedQueuePool'`|SQLAlchemy 2.1|`git pull` pour récupérer le Dockerfile borné, puis `docker compose build mlflow` et `docker compose --profile ml up -d`|
|`ModuleNotFoundError: No module named 'pkg_resources'`|setuptools trop récent|`pip install "setuptools<81"` (venv), ou reconstruire l'image|
|`"/wheels": not found` au build MLflow|Ancien Dockerfile du 22/12|`git pull`, puis `docker compose build mlflow`|
|Build MLflow coupé (`ReadTimeoutError`)|Réseau instable|Télécharger les paquets dans `docker/mlflow/wheels/` (5.6)|
|Dates décalées d'une heure dans Postgres|JVM à l'heure de Casablanca|Récupérer `spark_session.py`, puis relancer l'export|
|`PATH_NOT_FOUND ... gold/osm_features`|Features OSM pas construites|`python -m spark_jobs.build_osm_features`|
|`schema "analytics" does not exist`|Ancien export|`git pull`, relancer `export_postgres`|
|`column ... of relation ... does not exist` à la publication|Anciennes tables finales d'un autre format|`ALTER TABLE analytics.x RENAME TO x_old;` puis republier|
|`RESOURCE_DOES_NOT_EXIST` avec `tracking-um-tti`|Notebook jamais exécuté sur ce serveur MLflow|Lancer le notebook (7.3)|
|`No module named 'nbconvert'` ou `'psycopg2'`|Dépendances pas à jour|`pip install -r requirements.lock.txt`|
|Superset : `No module named 'psycopg2'`|Image officielle sans pilote|`docker compose --profile bi up -d --build superset`|
|`No FileSystem for scheme "mlflow-artifacts"` pendant `mlflow.spark.log_model`|Spark tente l'écriture directe avant que MLflow passe par le serveur|Sans effet si le modèle apparaît dans le run|
|`_delta_log` absent ou `is not a Delta table`|Copie de table incomplète|Reconstruire Silver (7.1) ou redemander l'archive (5.10)|

---

## 9. Annexe : variante Dev Container (sans terminal Ubuntu)

Pour travailler entièrement dans un conteneur VS Code via `.devcontainer/` (`Ctrl+Shift+P`, *Dev Containers: Reopen in Container*). Le dépôt ne contient pas encore ce dossier et on n'a pas testé cette variante. Dans ce mode, `.env` utilise les noms de services Docker (`S3_ENDPOINT=http://minio:9000`, `KAFKA_BOOTSTRAP=kafka:29092`, `MLFLOW_TRACKING_URI=http://mlflow:5000`, `POSTGRES_HOST=postgres`).

---

## 10. Commandes essentielles pour démarrer cette tâche (Bloc 1 / Setup)

Pour un membre qui a fait 5.1, 5.2 et installé Python 3.11 et Java 17 (5.4). Terminal **Ubuntu (WSL2)**.

```bash
# 1. Code
mkdir -p ~/projets && cd ~/projets
git clone https://github.com/MostafaHdfMEr/Tracking-UM.git
cd Tracking-UM
git switch ingestion

# 2. Python et configuration
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp -n .env.example .env        # puis éditer MINIO_ROOT_PASSWORD

# 3. Données
wget -O /tmp/tracking-um-data.zip https://github.com/MostafaHdfMEr/Tracking-UM/releases/download/data-v1/tracking-um-data.zip
unzip -o /tmp/tracking-um-data.zip

# 4. MinIO et buckets
docker compose build minio
docker compose up -d minio
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc mb -p local/bronze local/silver local/gold && mc ls local'

# 5. Kafka et Connect
docker pull confluentinc/cp-zookeeper:7.5.0
docker pull confluentinc/cp-kafka:7.5.0
docker pull confluentinc/cp-kafka-connect:7.5.0
docker build --pull=false -t tum-connect:local docker/connect
docker compose --profile ingestion up -d --no-build --pull never
sleep 15
docker compose exec kafka kafka-topics --bootstrap-server localhost:29092 --create --if-not-exists --topic traffic_events --partitions 1 --replication-factor 1

# 6. Vérifications
python scripts/preflight.py
python -m unittest discover -s tests -t . -v
python -m scripts.smoke_s3a

# 7. Ingestion
python -m ingestion.convert_mendeley
python -m ingestion.audit_raw
python -m ingestion.load_bronze
python -m scripts.integration_test
python -m ingestion.verify_bronze

# 8. Silver (speed ne couvre que ce qui est dans Kafka : rejouer la semaine complète avant, voir 5.10)
python -m spark_jobs.silver_batch
python -m spark_jobs.silver_stream --once
python -m scripts.verify_silver
```
