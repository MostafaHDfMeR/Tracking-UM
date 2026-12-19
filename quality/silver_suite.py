"""Contrats Great Expectations à l'entrée et à la sortie de Silver."""
import os
os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")  # pas d'envoi de statistiques

import great_expectations as gx
import great_expectations.expectations as gxe
from great_expectations.data_context.types.base import ProgressBarsConfig
from config import settings as s

OBS_COLUMNS = ["origin_point", "dest_point", "event_time", "commune",
               "origin_lat", "origin_lon", "dest_lat", "dest_lon",
               "distance_km", "travel_time_min", "tti", "speed_kmh"]
# Liste fermée : toute colonne en plus (identifiant, latitude...) fait échouer la sortie
SILVER_COLUMNS = ["h3_index", "window_start", "commune", "n_obs", "tti_mean", "tti_max",
                  "travel_time_min_mean", "distance_km_mean", "speed_kmh_mean",
                  "source_system", "processed_at"]

class QualiteError(Exception):
    """Un contrat n'est pas respecté : rien n'est écrit en Silver."""

def entree():
    lon_min, lat_min, lon_max, lat_max = s.BBOX
    rules = [gxe.ExpectColumnValuesToNotBeNull(column=c) for c in OBS_COLUMNS]
    bornes = {
        "origin_lat": (lat_min, lat_max), "dest_lat": (lat_min, lat_max),
        "origin_lon": (lon_min, lon_max), "dest_lon": (lon_min, lon_max),
        "distance_km": (0.1, 50), "travel_time_min": (0.5, 120),
        "speed_kmh": (5, 120),   # une règle d'unité oubliée donne une vitesse absurde
        "tti": (0.9, 10),
    }
    rules += [gxe.ExpectColumnValuesToBeBetween(column=c, min_value=a, max_value=b)
              for c, (a, b) in bornes.items()]
    # Les rejeux identiques sont déjà retirés : ce qui reste en double se contredit
    rules.append(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["origin_point", "dest_point", "event_time"]))
    return rules

def sortie():
    rules = [gxe.ExpectTableColumnsToMatchSet(column_set=SILVER_COLUMNS, exact_match=True)]
    rules += [gxe.ExpectColumnValuesToNotBeNull(column=c) for c in SILVER_COLUMNS]
    rules += [
        # un index H3 commence par 8 puis la résolution, 15 caractères au total
        gxe.ExpectColumnValuesToMatchRegex(column="h3_index", regex=f"^8{s.H3_RESOLUTION:x}[0-9a-f]{{13}}$"),
        gxe.ExpectColumnValuesToBeBetween(column="n_obs", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="tti_mean", min_value=0.9, max_value=10),
        gxe.ExpectCompoundColumnsToBeUnique(column_list=["h3_index", "window_start"]),
    ]
    return rules

def valider(df, nom, rules):
    context = gx.get_context(mode="ephemeral")
    context.variables.progress_bars = ProgressBarsConfig(globally=False)
    batch = (context.data_sources.add_spark(name=nom)
             .add_dataframe_asset(name=nom)
             .add_batch_definition_whole_dataframe(nom)
             .get_batch(batch_parameters={"dataframe": df}))
    suite = gx.ExpectationSuite(name=nom)
    for rule in rules:
        suite.add_expectation(rule)
    result = batch.validate(suite)
    if result.success:
        return
    echecs = []
    for r in result.results:
        if not r.success:
            cfg = r.expectation_config
            cible = cfg.kwargs.get("column") or cfg.kwargs.get("column_list") or "table"
            erreur = r.exception_info.get("exception_message") if r.exception_info else None
            echecs.append(f"{cfg.type} {cible} -> {erreur or r.result.get('unexpected_count', r.result)}")
    raise QualiteError(f"Contrat '{nom}' refusé :\n  " + "\n  ".join(echecs))
