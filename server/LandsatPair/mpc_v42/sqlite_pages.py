"""Measure exact SQLite B-tree ownership including overflow pages, without dbstat.
Only inspect a quiescent snapshot with no pending WAL. Assert complete page accounting.
"""
import sqlite3
from contextlib import closing
import struct
from pathlib import Path

def btree_pages(path):
    path=Path(path)
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as db:
        roots=[("sqlite_schema",1)]+db.execute(
            "SELECT name,rootpage FROM sqlite_master WHERE rootpage>0 AND type IN ('table','index')").fetchall()
        free=db.execute("PRAGMA freelist_count").fetchone()[0]
        count=db.execute("PRAGMA page_count").fetchone()[0]
        assert db.execute("PRAGMA auto_vacuum").fetchone()[0]==0
    with path.open("rb") as f:
        head=f.read(100)
        assert head[:16]==b"SQLite format 3\x00"
        size=int.from_bytes(head[16:18],"big") or 65536
        if size==1:size=65536
        usable=size-head[20]
        assert path.stat().st_size==count*size
        owned={}
        report={}
        def page(n,name,kind):
            if not 1<=n<=count or n in owned:raise ValueError(f"Invalid/duplicate page {n}")
            owned[n]=name
            report[name][kind]+=1
            f.seek((n-1)*size);return f.read(size)
        def varint(buf,at):
            val=0
            for i in range(9):
                byte=buf[at+i]
                if i==8:return ((val<<8)|byte,at+9)
                val=(val<<7)|(byte&127)
                if byte<128:return val,at+i+1
            raise AssertionError("unreachable")
        def u16(b,o):return int.from_bytes(b[o:o+2],"big")
        def u32(b,o):return int.from_bytes(b[o:o+4],"big")
        def walk(n,name):
            b=page(n,name,"btree_pages");h=100 if n==1 else 0
            t=b[h];assert t in (2,5,10,13),(n,t)
            interior=t in (2,5)
            nc=u16(b,h+3)
            if interior:walk(u32(b,h+8),name)
            for j in range(nc):
                at=u16(b,h+(12 if interior else 8)+2*j)
                if interior:
                    child=u32(b,at);at+=4;walk(child,name)
                if t==5:continue
                payload,at=varint(b,at)
                if t==13:_,at=varint(b,at)
                maximum=usable-35 if t==13 else ((usable-12)*64//255)-23
                minimum=((usable-12)*32//255)-23
                local=payload
                if payload>maximum:
                    k=minimum+(payload-minimum)%(usable-4)
                    local=k if k<=maximum else minimum
                    nxt=u32(b,at+local);remaining=payload-local
                    while remaining>0:
                        over=page(nxt,name,"overflow_pages")
                        nxt=u32(over,0);remaining-=usable-4
                    if nxt:raise ValueError("Unexpected extra overflow page")
                report[name]["payload_bytes"]+=payload
        for name,root in roots:
            report[name]={"btree_pages":0,"overflow_pages":0,"payload_bytes":0}
            walk(root,name)
        if len(owned)+free!=count:
            raise ValueError(f"Page accounting does not reconcile: {len(owned)} + {free} != {count}")
        for v in report.values():
            v["bytes"]=(v["btree_pages"]+v["overflow_pages"])*size
        return {"page_size":size,"page_count":count,"freelist_bytes":free*size,
                "file_bytes":count*size,"objects":report}
