"""Clip the Geofabrik Morocco extract to the Casablanca bbox (reads inside the zip)."""
import geopandas as gpd
from config import settings as s

ZIP = s.ROOT / "data/raw/morocco-latest-free.shp.zip"
s.OSM_DIR.mkdir(parents=True, exist_ok=True)
for layer in ("roads", "transport", "railways"):
    gdf = gpd.read_file(f"zip://{ZIP}!gis_osm_{layer}_free_1.shp", bbox=s.BBOX)
    gdf.to_parquet(s.OSM_DIR / f"{layer}.parquet", index=False)
    print(layer, len(gdf))
