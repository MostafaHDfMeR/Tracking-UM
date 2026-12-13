"""Read-only audit of data/raw. Run it before any ingestion."""
import hashlib
import openpyxl
import pandas as pd
from config import settings as s
from ingestion.mendeley import find_workbook, read_traffic
from spark_jobs.common.cleaning import distance_km, travel_time_min

def check(label, value, expected):
    flag = "OK " if value == expected else "?? "
    print(f"{flag}{label}: {value} (expected {expected})")

path = find_workbook(s.MENDELEY_DIR)
print("file  :", path.name)
print("sha256:", hashlib.sha256(path.read_bytes()).hexdigest()[:16])
print("sheets:", openpyxl.load_workbook(path, read_only=True).sheetnames)

df = read_traffic(path)
check("rows", len(df), 73920)
check("communes", df.commune.nunique(), 22)
check("trajectories", len(df[["origin_point", "dest_point"]].drop_duplicates()), 440)
check("null cells", int(df.isna().sum().sum()), 0)
check("duplicate keys", int(df.duplicated(["origin_point", "dest_point", "day_index", "hour"]).sum()), 0)
check("travel_time_raw >= 1000", int((df.travel_time_raw >= 1000).sum()), 42174)
print(df[["distance_raw", "travel_time_raw", "tti"]].describe().loc[["min", "50%", "max"]])

kmh = df.distance_raw.map(distance_km) / df.travel_time_raw.map(travel_time_min) * 60
check("speeds outside 5..120 km/h after unit rules", int((~kmh.between(5, 120)).sum()), 0)

lon_min, lat_min, lon_max, lat_max = s.BBOX
pts = pd.concat([
    df[[f"{p}_point", f"{p}_lat", f"{p}_lon"]].set_axis(["point", "lat", "lon"], axis=1)
    for p in ("origin", "dest")]).drop_duplicates()
outside = pts[~(pts.lat.between(lat_min, lat_max) & pts.lon.between(lon_min, lon_max))]
check("GPS points", len(pts), 110)
check("points outside bbox", len(outside), 0)
print(f"lat {pts.lat.min():.4f}..{pts.lat.max():.4f}  lon {pts.lon.min():.4f}..{pts.lon.max():.4f}")

for layer in ("roads", "transport", "railways"):
    f = s.OSM_DIR / f"{layer}.parquet"
    if not f.exists():
        print(f"?? OSM {layer}: missing, run ingestion.filter_osm")
        continue
    import geopandas as gpd
    g = gpd.read_parquet(f)
    print(f"OSM {layer}: {len(g)} rows, crs={g.crs.to_epsg()}, bounds={[round(float(v), 3) for v in g.total_bounds]}")
    if layer == "roads" and not (g.bounds.minx > -7.45).any():
        print("?? OSM roads stop at -7.45: clipped with the old bbox, run ingestion.filter_osm again")
    print("   columns:", list(g.columns))
    print("   fclass :", g.fclass.value_counts().head(5).to_dict())
