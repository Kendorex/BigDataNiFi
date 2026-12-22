import csv
from pathlib import Path


def read_sales(directory="/data"):
    files = sorted(Path(directory).glob("*.csv"))
    if len(files) != 10:
        raise RuntimeError(f"Expected 10 CSV files, got {len(files)}")
    rows = []
    for path in files:
        with path.open(encoding="utf-8-sig", newline="") as stream:
            records = list(csv.DictReader(stream))
        if len(records) != 1000:
            raise RuntimeError(f"Expected 1000 records in {path.name}")
        for number, record in enumerate(records, start=1):
            if None in record or any(value is None for value in record.values()):
                raise ValueError(f"Invalid CSV record: {path.name}:{number}")
            rows.append({**{key: value if value != "" else None for key, value in record.items()},
                         "source_file": path.name, "source_row": number, "event_id": f"{path.name}:{number}"})
    return rows
