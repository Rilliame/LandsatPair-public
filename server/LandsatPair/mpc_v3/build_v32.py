from pathlib import Path
import ast, hashlib
folder=Path(__file__).resolve().parent
source=folder/'landsat_mpc_v31_complete.py'
s=source.read_text(encoding='utf-8-sig')
assert hashlib.sha256(source.read_bytes()).hexdigest()=='4e613b4619afcdce6d08a86ad44339f1491d2524859970a2c13a5274997e0217'
tree=ast.parse(s);modules={}
for n in tree.body:
    if isinstance(n,ast.Expr) and isinstance(n.value,ast.Call) and isinstance(n.value.func,ast.Name) and n.value.func.id=='_load_embedded_module':
        name,code=(ast.literal_eval(x) for x in n.value.args);modules[name]=code
def replace(s,a,b):
    assert s.count(a)==1,a
    return s.replace(a,b)
u=modules['v31_utilities']
u=replace(u,'TIME_RULE = "observation_time_evidence_v1"','TIME_RULE = "observation_time_evidence_v2"')
u=replace(u,'("acquisition_utc", mpc.STAMP), ("time_rule", pa.string()),','("acquisition_utc", mpc.STAMP), ("time_rule", pa.string()), ("window_days", pa.int64()),')
u=replace(u,'    wall = datetime.combine(day, clock.replace(tzinfo=None))\n    width = PRECISION[precision]', '''    wall = datetime.combine(day, clock.replace(tzinfo=None))
    width = PRECISION[precision]
    # Validate evidence before aligning an imprecise clock to its stated unit.
    if precision == "hour":
        aligned = wall.replace(minute=0, second=0, microsecond=0)
    elif precision == "minute":
        aligned = wall.replace(second=0, microsecond=0)
    else:
        aligned = wall.replace(microsecond=0)
    clocks = []
    raw_text = row.get("sample_date_raw")
    if row.get("sample_time_status") == "raw" and isinstance(raw_text, str) and ("T" in raw_text or " " in raw_text.strip()):
        try:
            clocks.append(datetime.fromisoformat(raw_text.strip()).replace(tzinfo=None))
        except ValueError:
            pass
    raw_clock_check = parse_clock(row.get("sample_time_raw"))
    if raw_clock_check is not None:
        clocks.append(datetime.combine(day, raw_clock_check.replace(tzinfo=None)))
    if aligned != wall:
        if not clocks or not all(aligned <= c < aligned + width for c in clocks):
            return (*day_bounds[:3], "unaligned_clock_day_fallback", "day")
        wall = aligned
    elif any(not wall <= c < wall + width for c in clocks):
        return (*day_bounds[:3], "conflicting_clock_day_fallback", "day")''')
u=replace(u,'elif earliest > margin or latest < -margin:', 'elif earliest >= margin or latest < -margin:')
u=replace(u,'"acquisition_utc": instant, "time_rule": TIME_RULE,','"acquisition_utc": instant, "time_rule": TIME_RULE, "window_days": days,')
u=replace(u,'def time_recheck(pair_files, observation_files, output, days=10):','''def input_manifest(paths):
    result, seen_paths, seen_hashes = [], set(), set()
    for path in paths:
        path = Path(path).resolve()
        key = str(path).casefold()
        if key in seen_paths:
            raise ValueError(f"Repeated input file: {path}")
        checksum = mpc.file_sha256(path)
        if checksum in seen_hashes:
            raise ValueError(f"Duplicate input content: {path}")
        seen_paths.add(key)
        seen_hashes.add(checksum)
        result.append({"path":str(path),"sha256":checksum,"bytes":path.stat().st_size})
    return result


def time_recheck(pair_files, observation_files, output, days=10):''')
u=replace(u,'''    stats = Counter()
    with tempfile.TemporaryDirectory(prefix="time-recheck-", dir=output.parent) as temporary:
        tmp = Path(temporary)''','''    if type(days) is not int or days < 0:
        raise ValueError("days must be a nonnegative integer.")
    if output.suffix.lower() == ".parquet":
        raise ValueError("V3.2 time-recheck --output must be a new directory (atomic table + manifest).")
    pair_specs = input_manifest(pair_files)
    obs_specs = input_manifest(observation_files)
    pair_files = [Path(s["path"]) for s in pair_specs]
    observation_files = [Path(s["path"]) for s in obs_specs]
    stats = Counter()
    with tempfile.TemporaryDirectory(prefix="time-recheck-", dir=output.parent) as temporary:
        tmp = Path(temporary)
        ready = tmp / "ready"
        ready.mkdir()''')
u=replace(u,'''            db.execute("CREATE INDEX pairs_request ON pairs(request)")
            db.commit()
            with pq.ParquetWriter(tmp / "result.parquet", TIME_SCHEMA, compression="zstd") as writer:''','''            db.execute("CREATE INDEX pairs_request ON pairs(request)")
            # Unique matched observation and unique candidate pair imply a unique composite key.
            db.execute("CREATE TABLE joined_observations (id TEXT PRIMARY KEY NOT NULL, request TEXT NOT NULL) WITHOUT ROWID")
            db.commit()
            with pq.ParquetWriter(ready / "time_pairs.parquet", TIME_SCHEMA, compression="zstd") as writer:''')
u=replace(u,'''                                stats["observations_joined"] += 1
                                for pair in by_request[req]:''','''                                obs_id = row["record_id"]
                                if not isinstance(obs_id, str) or not obs_id.strip():
                                    raise ValueError("Matched observation lacks a valid record ID.")
                                try:
                                    db.execute("INSERT INTO joined_observations VALUES (?,?)", (obs_id, req))
                                except sqlite3.IntegrityError as error:
                                    raise ValueError(f"Duplicate or conflicting observation ID: {obs_id}") from error
                                stats["observations_joined"] += 1
                                for pair in by_request[req]:''')
u=replace(u,'''                            if out:
                                writer.write_table(pa.Table.from_pylist(out, schema=TIME_SCHEMA))
        with closing(pq.ParquetFile(tmp / "result.parquet")) as check:
            if check.metadata.num_rows != stats["pairs_written"]:
                raise RuntimeError("Time sidecar row count mismatch.")
        (tmp / "result.parquet").rename(output)
    return dict(stats)''','''                            if out:
                                writer.write_table(pa.Table.from_pylist(out, schema=TIME_SCHEMA))
                            db.commit()
        result_path = ready / "time_pairs.parquet"
        with closing(pq.ParquetFile(result_path)) as check:
            if check.metadata.num_rows != stats["pairs_written"] or not check.schema_arrow.equals(TIME_SCHEMA):
                raise RuntimeError("Time sidecar row count or schema mismatch.")
        for spec in pair_specs + obs_specs:
            if mpc.file_sha256(Path(spec["path"])) != spec["sha256"]:
                raise ValueError(f"Time recheck input changed during execution: {spec['path']}")
        contract = {"rule": TIME_RULE, "days":days, "candidate_inputs":pair_specs,
                    "observation_inputs":obs_specs, "unknown_offset_bound_hours":14,
                    "window": "inclusive +/- days; sample time interval half-open",
                    "unique_key":["observation_id","pair_id"]}
        from schedule_v3 import digest
        mpc.save_json(ready / "time_recheck_manifest.json", {
            "run_id":digest(contract)[:24], "contract":contract, "counts":dict(stats),
            "output":{"file":result_path.name,"rows":stats["pairs_written"],
                      "sha256":mpc.file_sha256(result_path)}})
        ready.rename(output)
    return dict(stats)''')
u=replace(u,'''        mpc.save_json(stage / "union_manifest.json", {"run_id": marker["run_id"],
            "tables": stats, "batches": len(parts), "migration": migration,''','''        from v32_support import export_provenance
        mapping = export_provenance(marker, migration, parts, stage)
        mpc.save_json(stage / "union_manifest.json", {"run_id": marker["run_id"],
            "tables": stats, "batches": len(parts), "migration": migration,
            "source_mapping": mapping, "run_settings":marker["settings"],''')
modules['v31_utilities']=u
modules['v32_support']=(folder/'v32_support.py').read_text(encoding='utf-8-sig')
m=modules['landsat_mpc_optimized']
m=replace(m,'''    pending = {schedule(key): key for key in islice(waiting, args.workers)}
    finished, starts = 0, len(jobs)
    last = perf_counter()''','''    submitted_at = {}
    pending = {}
    for key in islice(waiting, args.workers):
        pending[schedule(key)] = key
        submitted_at[key] = perf_counter()
    finished, starts = 0, len(jobs)
    last = last_completion = last_diagnostic = perf_counter()''')
m=replace(m,'''            key = pending.pop(future)
            job = jobs.pop(key)''','''            key = pending.pop(future)
            submitted_at.pop(key)
            last_completion = perf_counter()
            job = jobs.pop(key)''')
m=replace(m,'''                pending[schedule(next_key)] = next_key
        now = perf_counter()''','''                pending[schedule(next_key)] = next_key
                submitted_at[next_key] = perf_counter()
        now = perf_counter()
        stall = getattr(args, "stall_seconds", 0)
        if stall and pending and now - last_completion >= stall and now - last_diagnostic >= stall:
            active = sorted(submitted_at, key=submitted_at.get)
            details = [{"product_id": jobs[key].pairs[0]["product_id"],
                        "seconds_pending":round(now-submitted_at[key],1),
                        "pairs":len(jobs[key].pairs)} for key in active]
            mpc.progress("stall", mpc.json_text({"seconds_without_completion":round(now-last_completion,1),
                "finished":finished,"total":starts,"pending":details}))
            last_diagnostic = now''')
modules['landsat_mpc_optimized']=m
marker='# ===== V3 entry point and configuration ====='
header=s[:s.index('# ===== Embedded module:')].replace('V3.1 standalone','V3.2 standalone').replace('Offline utility and cache tests passed; full matching not production-validated.','Integrity and recovery revision; full matching not production-validated.')
entry=s.split(marker,1)[1].lstrip('\n')
start=entry.index('def snapshot(');end=entry.index('\ndef args_for_queue(',start)
entry=entry[:start]+'''def snapshot(source, target):
    from v32_support import recover_snapshot
    recover_snapshot(source, target)

'''+entry[end:]
entry=replace(entry,'        finished_rows = 0\n','        finished_rows = 0\n        fresh_batches = 0\n        capped = False\n')
entry=replace(entry,'''                    def flush():
                        if group:
                            for manifest in v2.extract(group, None, args, cache, raster, pool):
                                account(manifest)
                            group.clear()''','''                    def flush():
                        nonlocal fresh_batches
                        if group:
                            for manifest in v2.extract(group, None, args, cache, raster, pool):
                                account(manifest)
                                fresh_batches += 1
                            group.clear()''')
entry=replace(entry,'''                        seen.add(name)
                        target = folders / name''','''                        target = folders / name
                        if not target.exists() and args.max_batches is not None and fresh_batches + len(group) >= args.max_batches:
                            capped = True
                            break
                        seen.add(name)''')
entry=replace(entry,'''                        if len(group) >= args.group_batches:
                            flush()''','''                        if len(group) >= args.group_batches or (args.max_batches is not None
                                and fresh_batches + len(group) >= args.max_batches):
                            flush()''')
entry=replace(entry,'''                if actual != seen or finished_rows != remaining:
                    raise RuntimeError("Published V3 batch coverage does not reconcile.")''','''                if actual != seen or finished_rows > remaining or (not capped and finished_rows != remaining):
                    raise RuntimeError("Published V3 batch coverage does not reconcile.")''')
entry=replace(entry,'''            mpc.save_json(args.output / "run_summary.json",
                          {"run_id": run_id,''','''            summary = {"run_id": run_id, "complete": not capped,
                           "new_batches_this_invocation":fresh_batches,
                           "remaining_input_rows":remaining-finished_rows,''')
entry=replace(entry,'''    parser.add_argument("--group-batches", type=int, default=8)''','''    parser.add_argument("--group-batches", type=int, default=8)
    parser.add_argument("--max-batches", type=int, help="At most this many NEW published batches in one queue invocation.")
    parser.add_argument("--stall-seconds", type=int, default=300, help="Log pending products after this long without a completed scene; 0 disables.")''')
entry=replace(entry,'''    refuse_live_v2()
    mpc.load_backend()''','''    if cli.stall_seconds < 0 or (cli.max_batches is not None and (cli.max_batches < 1 or cli.queue == "both")):
        parser.error("--max-batches requires a positive count and one queue; stall seconds must be nonnegative.")
    refuse_live_v2()
    mpc.load_backend()''')
entry=replace(entry,'                           "note": "Inherited band failures remain separate repair tasks."})\n        finally:','                           "note": "Inherited band failures remain separate repair tasks."}\n            mpc.save_json(args.output / "progress_summary.json", summary)\n            if not capped:\n                mpc.save_json(args.output / "run_summary.json", summary)\n        finally:')
entry=replace(entry,'data = HERE / "data_v31"','data = HERE / "data_v32"')
chunks=[header]
for name,code in modules.items():
    assert "'''" not in code
    chunks.append('\n# ===== Embedded module: '+name+' =====\n_load_embedded_module('+repr(name)+', r'+"'''"+code+"''')\n")
chunks.extend(['\n'+marker+'\n',entry])
bundle=''.join(chunks)
target=folder/'landsat_mpc_v32_complete.py'
compile(bundle,str(target),'exec')
for name,code in modules.items():compile(code,name+'.py','exec')
with target.open('x',encoding='utf-8',newline='\n') as f:f.write(bundle)
print('Created',target,'lines',len(bundle.splitlines()),'bytes',target.stat().st_size)
