"""Enrichissement spatial des cellules H3 avec les données OSM de Casablanca.

Les géométries OSM sont initialement en EPSG:4326.
Les longueurs et superficies sont calculées en EPSG:32629 (UTM 29N).
"""
from collections import defaultdict

import h3
import pandas as pd
from shapely import wkb
from shapely.geometry import Polygon
from shapely.ops import transform
from shapely.strtree import STRtree
from pyproj import Transformer

from config import settings as s


CRS_SOURCE = "EPSG:4326"
CRS_METRIQUE = "EPSG:32629"

CLASSES_ROUTIERES = (
    "primary",
    "secondary",
    "tertiary",
    "residential",
)

TRANSFORMER = Transformer.from_crs(
    CRS_SOURCE,
    CRS_METRIQUE,
    always_xy=True,
)


def projeter(geometry):
    """Projette une géométrie longitude/latitude vers une projection métrique."""
    return transform(TRANSFORMER.transform, geometry)


def charger_geometries_osm(path):
    """Charge les géométries WKB d'un fichier Parquet OSM."""
    df = pd.read_parquet(path)

    geometries = []
    classes = []

    for raw, fclass in zip(df["geometry"], df["fclass"]):
        if raw is None:
            continue

        geometry = wkb.loads(bytes(raw))

        if geometry.is_empty:
            continue

        geometries.append(projeter(geometry))
        classes.append(str(fclass) if fclass is not None else "unknown")

    return geometries, classes


def construire_polygone_h3(h3_index):
    """Construit le polygone de la cellule H3 et le projette en mètres."""
    boundary = h3.h3_to_geo_boundary(h3_index, geo_json=True)
    return projeter(Polygon(boundary))


def calculer_features_osm(h3_cells):
    """Calcule les caractéristiques OSM pour chaque cellule H3 demandée.

    Retour :
        DataFrame avec une ligne par cellule H3.
    """
    h3_cells = sorted(set(h3_cells))

    print("Chargement des routes OSM...")
    roads, road_classes = charger_geometries_osm(
        s.OSM_DIR / "roads.parquet"
    )

    print("Construction de l'index spatial...")
    road_tree = STRtree(roads)

    print("Chargement des arrêts OSM...")
    transport_df = pd.read_parquet(s.OSM_DIR / "transport.parquet")

    stops_by_cell = defaultdict(int)

    for raw in transport_df["geometry"]:
        if raw is None:
            continue

        point = wkb.loads(bytes(raw))

        if point.is_empty:
            continue

        cell = h3.geo_to_h3(point.y, point.x, s.H3_RESOLUTION)
        stops_by_cell[cell] += 1

    results = []

    for i, cell_id in enumerate(h3_cells, start=1):
        cell_polygon = construire_polygone_h3(cell_id)
        area_km2 = cell_polygon.area / 1_000_000

        lengths_by_class = defaultdict(float)

        # STRtree retourne les indices des routes candidates
        # qui intersectent la cellule.
        candidates = road_tree.query(cell_polygon)

        for road_idx in candidates:
            road = roads[int(road_idx)]
            road_class = road_classes[int(road_idx)]

            portion = road.intersection(cell_polygon)

            if not portion.is_empty:
                lengths_by_class[road_class] += portion.length

        total_length_m = sum(lengths_by_class.values())

        row = {
            "h3_index": cell_id,
            "cell_area_km2": area_km2,
            "road_length_m": total_length_m,
            "road_density_km_per_km2": (
                total_length_m / 1000 / area_km2
                if area_km2 > 0 else 0.0
            ),
            "transport_stops": stops_by_cell.get(cell_id, 0),
        }

        for road_class in CLASSES_ROUTIERES:
            row[f"road_{road_class}_m"] = lengths_by_class.get(
                road_class, 0.0
            )

        results.append(row)

        if i % 10 == 0 or i == len(h3_cells):
            print(f"Cellules traitées : {i}/{len(h3_cells)}")

    result_df = pd.DataFrame(results)

    if result_df["h3_index"].duplicated().any():
        raise ValueError("Doublons H3 détectés dans les features OSM")

    if result_df.isnull().any().any():
        raise ValueError("Valeurs nulles détectées dans les features OSM")

    return result_df