"""xlsx -> tidy Parquet (no unit correction: Bronze keeps source values)."""
from config import settings as s
from ingestion.mendeley import find_workbook, read_context, read_traffic

path = find_workbook(s.MENDELEY_DIR)
s.MENDELEY_PARQUET.mkdir(parents=True, exist_ok=True)
tables = {"traffic": read_traffic(path), **read_context(path)}
for name, df in tables.items():
    df.to_parquet(s.MENDELEY_PARQUET / f"{name}.parquet", index=False)
    print(f"{name}: {df.shape}")
