"""Unit rules for the Mendeley workbook. Used by the producer now, by Silver later."""

def travel_time_min(raw: float) -> float:
    # From Tuesday on, most cells lost their decimal separator: 10283 means 10.283 min
    return raw / 1000 if raw >= 1000 else float(raw)

def distance_km(raw: float) -> float:
    # The column says km but mixes metres (9954) and kilometres (6.53)
    return raw / 1000 if raw >= 100 else float(raw)
