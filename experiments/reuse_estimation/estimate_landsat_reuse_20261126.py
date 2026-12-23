"""Estimate unique Landsat query keys by sampling complete coordinate cells."""

from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, timezone
import json
import math
from pathlib import Path
import random
import sqlite3
import statistics
import sys
from time import perf_counter


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "LandsatPair experiment"))
from extract_samples import OBSERVATION_KINDS, WATER_TYPES, recorded_instant  # noqa: E402


DATABASE = ROOT / "outputs/master_database_20261101_v3/淡水水质总数据库_20261101_v3.sqlite"
WEIGHTS = ROOT / "outputs/外来补数入库_20261112/参数覆盖统计.sqlite"
OUT = ROOT / "tmp/landsat_query_estimate_20261126_v2"
FIRST_DAY, PILOT_LAST, LAST_DAY = "1984-03-01", "2026-11-12", "2026-11-26"
STRATA = ((2, 1000), (10, 1000), (100, 1000), (1000, 500), (10000, 200), (100000, 60),
          (200000, 22), (400000, 22), (700000, 12), (math.inf, 8))
SEED = 20261126
SCOPES = {"all_valid_location_day": 1, "freshwater_valid_location_day": 2, "pilot_eligibility": 4}
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def connect_readonly(path):
    connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    connection.execute("PRAGMA cache_size=-32768")
    return connection


def sample_coordinates(db):
    # The v5 spatial table contains exact counts per four-decimal-degree coordinate cell.
    # The v6 supplement adds 1,488 numeric pH rows, and v7 only changes attribution.
    delta = {
        (lon, lat): count for lon, lat, count in db.execute("""
            SELECT round(longitude,4),round(latitude,4),count(*) FROM supplement_observations
            WHERE source_id IN ('ET_WIRES_2021','NZ_LAWA_RECREATION_20261103')
              AND parameter_code IN ('pH','Alk-Tot') AND coalesce(value_numeric,value_standard) IS NOT NULL
              AND longitude BETWEEN -180 AND 180 AND latitude BETWEEN -90 AND 90
            GROUP BY 1,2
        """)
    }
    reservoirs = [[] for _ in STRATA]
    populations = [0 for _ in STRATA]
    weight_totals = [0 for _ in STRATA]
    randomizer = random.Random(SEED)

    def offer(lon, lat, weight):
        index = next(i for i, (upper, _) in enumerate(STRATA) if weight < upper)
        target = STRATA[index][1]
        populations[index] += 1
        weight_totals[index] += weight
        if len(reservoirs[index]) < target:
            reservoirs[index].append((lon, lat, weight))
        elif (position := randomizer.randrange(populations[index])) < target:
            reservoirs[index][position] = lon, lat, weight

    with closing(connect_readonly(WEIGHTS)) as weights:
        for lon, lat, weight in weights.execute("""
            SELECT longitude,latitude,sum(numeric_n) AS weight FROM spatial
            WHERE code IN ('pH','Alk-Tot') AND longitude BETWEEN -180 AND 180 AND latitude BETWEEN -90 AND 90
            GROUP BY 1,2 HAVING weight>0 ORDER BY 1,2
        """):
            offer(lon, lat, weight + delta.pop((lon, lat), 0))
    for (lon, lat), weight in sorted(delta.items()):
        offer(lon, lat, weight)

    picks = [(index, lon, lat, weight) for index, rows in enumerate(reservoirs) for lon, lat, weight in sorted(rows)]
    db.execute("CREATE TEMP TABLE picks(lon REAL, lat REAL, pick INTEGER, PRIMARY KEY(lon,lat)) WITHOUT ROWID")
    db.executemany("INSERT INTO picks VALUES(?,?,?)", ((lon, lat, key) for key, (_, lon, lat, _) in enumerate(picks)))
    print("Coordinate strata (population, sampled, source rows):", list(zip(populations, map(len, reservoirs), weight_totals)), flush=True)
    return populations, weight_totals, picks


def time_key(day, time_status, upstream_datetime, raw_date, raw_clock):
    absolute = None
    if time_status not in {"date_only", "none", "missing", "unknown"} and (upstream_datetime or raw_date or raw_clock):
        absolute = recorded_instant({"sample_time_status": time_status, "date_label": day,
                                     "upstream_datetime": upstream_datetime, "sample_date_raw": raw_date,
                                     "sample_time_raw": raw_clock})
    if absolute is None:
        return date.fromisoformat(day).toordinal()
    elapsed = absolute.astimezone(timezone.utc) - EPOCH
    return -((elapsed.days * 86400 + elapsed.seconds) * 1_000_000 + elapsed.microseconds)


def consume(db, group_db, positions, coordinate_cells, title, sql):
    print(title, "query plan", [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + sql)], flush=True)
    seen = 0
    current = perf_counter()
    insert = """INSERT INTO groups VALUES (?,?,?) ON CONFLICT(pick,instant)
                DO UPDATE SET scopes=scopes|excluded.scopes WHERE scopes & excluded.scopes != excluded.scopes"""
    cursor = db.execute(sql)
    while chunk := cursor.fetchmany(15000):
        keys = {}
        for coordinate, day, water, kind, reference, time_status, original_datetime, raw_date, raw_clock in chunk:
            try:
                key = time_key(day, time_status, original_datetime, raw_date, raw_clock)
            except ValueError:
                continue
            scope_flags = 1
            if water in WATER_TYPES and not reference:
                scope_flags |= 2
                if kind in OBSERVATION_KINDS and day <= PILOT_LAST:
                    scope_flags |= 4
            counts = positions[coordinate_cells[coordinate]]
            for scope, flag in SCOPES.items():
                if scope_flags & flag:
                    counts[f"{scope}_records"] += 1
                    counts[f"{scope}_{'utc' if key < 0 else 'day'}_records"] += 1
            group = coordinate, key
            keys[group] = keys.get(group, 0) | scope_flags
        group_db.executemany(insert, ((pick, key, scope_flags) for (pick, key), scope_flags in keys.items()))
        seen += len(chunk)
        if perf_counter() - current >= 12:
            group_db.commit()
            print(f"{title}: processed {seen:,} sampled rows with daily dates", flush=True)
            current = perf_counter()
    group_db.commit()
    print(f"{title} done: {seen:,} sampled rows with daily dates", flush=True)


ALL_QUERIES = {
    "supplement": f"""SELECT q.pick,r.date_label,r.water_type,r.observation_kind,
       ifnull(r.scope='reference' OR r.disposition='reference',0),r.sample_time_status,NULL,r.sample_date_raw,r.sample_time_raw
       FROM supplement_observations r NOT INDEXED CROSS JOIN exact_coordinates q ON r.longitude=q.lon AND r.latitude=q.lat
       WHERE r.parameter_code IN ('pH','Alk-Tot') AND r.date_precision='day'
       AND r.date_label BETWEEN '{FIRST_DAY}' AND '{LAST_DAY}' AND coalesce(r.value_numeric,r.value_standard) IS NOT NULL""",
    "initial": f"""SELECT sp.pick,t.date_label,sp.water_type,m.observation_kind,
       ifnull(m.scope='reference' OR m.disposition='reference',0),t.sample_time_status,NULL,t.sample_date_raw,t.sample_time_raw
       FROM observation_records r NOT INDEXED CROSS JOIN initial_sites sp ON sp.site_id=r.site_id
       CROSS JOIN measurement_contexts m ON m.attribute_id=r.measurement_id
       CROSS JOIN import_partitions p ON p.partition_id=r.partition_id
       CROSS JOIN time_contexts t ON t.attribute_id=r.time_id
       CROSS JOIN reported_values v ON v.attribute_id=r.value_id
       WHERE m.parameter_code IN ('pH','Alk-Tot') AND p.confirmed_mirror=0 AND t.date_precision='day'
       AND t.date_label BETWEEN '{FIRST_DAY}' AND '{LAST_DAY}' AND coalesce(v.value_numeric,v.value_standard) IS NOT NULL""",
    "external_v11": f"""SELECT ep.pick,r.date_label,ep.water_type,ep.observation_kind,
       ep.water_reference,ep.time_src,r.obs_datetime,r.sample_date_raw,r.sample_time_raw
       FROM external_v11_rows r NOT INDEXED CROSS JOIN external_sites ep ON ep.context_id=r.context_id
       WHERE r.decision IN (0,3,4) AND r.date_label BETWEEN '{FIRST_DAY}' AND '{LAST_DAY}'
       AND (typeof(r.value_standard) IN ('real','integer') OR CASE WHEN json_valid(trim(r.value_raw))
        THEN json_type(trim(r.value_raw)) IN ('integer','real') ELSE 0 END)""",
}


def prepare_sample_tables(db):
    # Sample whole cells, then group using the unrounded floating-point coordinates inside each cell.
    db.execute("CREATE TEMP TABLE exact_coordinates(pick INTEGER PRIMARY KEY, lon REAL, lat REAL, cell INTEGER, UNIQUE(lon,lat))")
    db.execute("""INSERT OR IGNORE INTO exact_coordinates(lon,lat,cell)
        SELECT s.longitude,s.latitude,q.pick FROM site_contexts s JOIN picks q
        ON round(s.longitude,4)=q.lon AND round(s.latitude,4)=q.lat""")
    db.execute("""INSERT OR IGNORE INTO exact_coordinates(lon,lat,cell)
        SELECT s.longitude,s.latitude,q.pick FROM supplement_observations s JOIN picks q
        ON round(s.longitude,4)=q.lon AND round(s.latitude,4)=q.lat
        WHERE s.parameter_code IN ('pH','Alk-Tot') AND s.date_precision='day'""")
    db.execute("""INSERT OR IGNORE INTO exact_coordinates(lon,lat,cell)
        SELECT c.lon,c.lat,q.pick FROM external_v11_context c JOIN picks q
        ON round(c.lon,4)=q.lon AND round(c.lat,4)=q.lat
        WHERE c.parameter_code IN ('pH','Alk-Tot') AND c.date_precision='day'""")
    db.execute("CREATE TEMP TABLE initial_sites(site_id INTEGER PRIMARY KEY,pick INTEGER,water_type TEXT)")
    db.execute("""INSERT INTO initial_sites SELECT s.attribute_id,q.pick,s.water_type
        FROM site_contexts s JOIN exact_coordinates q ON s.longitude=q.lon AND s.latitude=q.lat""")
    db.execute("""CREATE TEMP TABLE external_sites(context_id INTEGER PRIMARY KEY,pick INTEGER,water_type TEXT,
                  observation_kind TEXT,water_reference INTEGER,time_src TEXT)""")
    db.execute("""INSERT INTO external_sites
         SELECT c.context_id,q.pick,c.water_type,c.observation_kind,
                ifnull(c.water_type IN ('groundwater','estuary','spring','other_or_boundary','river_lake_boundary'),0),c.time_src
         FROM external_v11_context c JOIN exact_coordinates q ON c.lon=q.lon AND c.lat=q.lat
         WHERE c.parameter_code IN ('pH','Alk-Tot') AND c.date_precision='day'
               AND c.observation_kind IS NOT 'full_table_mirror'""")
    print("Selected exact coordinates/site/context keys:", [db.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                                           for t in ("exact_coordinates", "initial_sites", "external_sites")], flush=True)
    return dict(db.execute("SELECT pick,cell FROM exact_coordinates"))


def estimate_metrics(populations, weight_totals, picks, per_site):
    by_stratum = defaultdict(list)
    for index, (stratum, _, _, weight) in enumerate(picks):
        by_stratum[stratum].append((weight, per_site[index]))
    result = {}
    for metric in sorted({key for counter in per_site for key in counter}):
        estimate = unadjusted = variance = 0.0
        sample_numerator = 0
        rates = []
        for sid, group in sorted(by_stratum.items()):
            pop, size = populations[sid], len(group)
            weight_sum = sum(weight for weight, _ in group)
            value_sum = sum(counts[metric] for _, counts in group)
            sample_numerator += value_sum
            ratio = value_sum / weight_sum
            rate = weight_totals[sid] * ratio
            estimate += rate
            unadjusted += pop * value_sum / size
            rates.append(round(rate))
            if size < pop and size > 1:
                residuals = [counts[metric] - ratio * weight for weight, counts in group]
                variance += pop ** 2 * (1 - size / pop) * statistics.variance(residuals) / size
        error = 1.96 * math.sqrt(variance)
        result[metric] = {"estimate": round(estimate), "sampling_interval": [round(estimate-error), round(estimate+error)],
                          "unadjusted": round(unadjusted), "sample": sample_numerator, "by_stratum": rates}
    return result


def main():
    OUT.mkdir(exist_ok=True)
    started = perf_counter()
    grouper = OUT / "sample_keys.sqlite"
    with closing(connect_readonly(DATABASE)) as db, closing(sqlite3.connect(grouper)) as group_db:
        group_db.execute("PRAGMA cache_size=-24576")
        group_db.execute("PRAGMA synchronous=OFF")
        group_db.execute("CREATE TABLE groups(pick INTEGER,instant INTEGER,scopes INTEGER,PRIMARY KEY(pick,instant)) WITHOUT ROWID")
        release = json.loads(db.execute("SELECT content FROM metadata_documents WHERE name='current_database_release'").fetchone()[0])
        assert release["release"] == "20261123_upstream_attribution_v7", release["release"]
        populations, weights, picks = sample_coordinates(db)
        coordinate_cells = prepare_sample_tables(db)
        per_site = [Counter() for _ in picks]
        for title, query in ALL_QUERIES.items():
            consume(db, group_db, per_site, coordinate_cells, title, query)
        for scope, flag in SCOPES.items():
            for coordinate, is_utc, count in group_db.execute(
                "SELECT pick,instant<0,count(*) FROM groups WHERE scopes & ? GROUP BY 1,2", (flag,)
            ):
                pick = coordinate_cells[coordinate]
                per_site[pick][f"{scope}_queries"] += count
                per_site[pick][f"{scope}_{'utc' if is_utc else 'day'}_queries"] += count
        report = {"version": release["release"], "duration_seconds": round(perf_counter()-started, 2),
                  "coordinate_cell_population": sum(populations), "sample_coordinate_cells": len(picks),
                  "sample_exact_coordinate_positions": len(coordinate_cells),
                  "published_coordinate_weight": sum(weights), "seed": SEED,
                  "strata": list(zip(populations, (sum(row[0] == i for row in picks) for i in range(len(STRATA))), weights)),
                  "counts": estimate_metrics(populations, weights, picks, per_site)}
        (OUT / "estimate.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
