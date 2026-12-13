import re
import openpyxl
import pandas as pd

DAYS = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]
CONTEXT = {"population": "Table 1.", "stations": "Table 2.", "roads": "Table 3.", "land_use": "Table 4."}

def find_workbook(folder):
    files = sorted(folder.glob("*.xlsx"))
    if len(files) != 1:
        raise FileNotFoundError(f"Expected exactly one .xlsx in {folder}, found {len(files)}")
    return files[0]

def _day_sheet(ws, day):
    rows = list(ws.iter_rows(values_only=True))
    header = next((i for i, r in enumerate(rows) if "COMMUNE" in r), None)
    if header is None:
        raise ValueError(f"No COMMUNE header in sheet {ws.title!r}")
    c = rows[header].index("COMMUNE")
    records, commune = [], None
    for row in rows[header + 1:]:
        v = row[c:]
        if len(v) < 59 or not isinstance(v[2], int):
            continue
        commune = str(v[0]).strip() if v[0] else commune  # merged cells: forward fill
        for hour in range(24):
            records.append({
                "day_of_week": day, "day_index": DAYS.index(day), "hour": hour,
                "commune": commune,
                "origin_point": v[2], "origin_lat": float(v[4]), "origin_lon": float(v[5]),
                "dest_point": v[6], "dest_lat": float(v[8]), "dest_lon": float(v[9]),
                "distance_raw": float(v[10]),
                "travel_time_raw": float(v[11 + hour]),
                "tti": float(v[35 + hour]),
            })
    return records

def read_traffic(path):
    """One row per trajectory x day x hour. Values are NOT corrected here."""
    wb = openpyxl.load_workbook(path, data_only=True, read_only=True)
    records = []
    for day in DAYS:
        sheets = [n for n in wb.sheetnames if day in n.lower()]
        if len(sheets) != 1:
            raise ValueError(f"Expected one sheet for {day}, got {sheets}")
        records += _day_sheet(wb[sheets[0]], day)
    return pd.DataFrame(records)

def read_context(path):
    """Commune tables. Names are sanitised because Delta rejects spaces and ()."""
    wb = openpyxl.load_workbook(path, data_only=True, read_only=True)
    tables = {}
    for table, prefix in CONTEXT.items():
        rows = list(next(wb[n] for n in wb.sheetnames if n.startswith(prefix)).iter_rows(values_only=True))
        h = next(i for i, r in enumerate(rows) if "Commune" in r)
        cols = {j: re.sub(r"[^0-9a-z]+", "_", str(v).lower()).strip("_")
                for j, v in enumerate(rows[h]) if v is not None}
        data = [{name: r[j] for j, name in cols.items()} for r in rows[h + 1:] if r[min(cols)]]
        tables[table] = pd.DataFrame(data)
    return tables