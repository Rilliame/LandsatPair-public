"""生成可重复的公开测试坐标；日期为测试设定。"""

from datetime import date, datetime, time, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


points = [
    ("tahoe-1992-clock", -120.0350, 39.0950, "1992-07-04", True),
    ("tahoe-1992-date", -120.0350, 39.0950, "1992-07-05", False),
    ("tahoe-2010-clock", -120.0350, 39.0950, "2010-07-14", True),
    ("tahoe-2010-date", -120.0349, 39.0951, "2010-07-14", False),
    ("tahoe-2020-clock", -120.0350, 39.0950, "2020-07-17", True),
    ("tahoe-2020-date", -120.0349, 39.0951, "2020-07-17", False),
    ("tahoe-2024-clock", -120.0350, 39.0950, "2024-07-20", True),
    ("tahoe-2024-date", -120.0350, 39.0950, "2024-07-21", False),
    ("taupo-2010-date", 175.9250, -38.7850, "2010-02-22", False),
    ("taupo-2024-clock", 175.9250, -38.7850, "2024-02-18", True),
    ("taupo-2024-date", 175.9251, -38.7851, "2024-02-18", False),
    ("pacific-check", -140.5000, 0.0000, "2024-02-18", False),
]
columns = list(zip(*points))
instant = [
    datetime.combine(date.fromisoformat(day), time(18), tzinfo=timezone.utc) if exact else None
    for _, _, _, day, exact in points
]
table = pa.table({
    "record_id": columns[0], "longitude": columns[1], "latitude": columns[2], "date_label": columns[3],
    "sample_timestamp_utc": pa.array(instant, type=pa.timestamp("us", tz="UTC")),
})
path = Path(__file__).with_name("public_observations.parquet")
pq.write_table(table, path)
if not pq.read_table(path).equals(table):
    raise RuntimeError("Public fixture changed on Parquet read-back")
print(f"{path.name}: {table.num_rows} public test records")
