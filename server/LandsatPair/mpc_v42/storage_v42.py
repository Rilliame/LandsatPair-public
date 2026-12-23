"""Lossless V4.2 binary codecs and compact SQLite physical schemas.

The public SQL views retain the old text IDs and the original logical row shape.
Only internal storage keys and encodings change.
"""
import json
import struct
import zlib
import base64
import hashlib
import shutil
from pathlib import Path

BANDS=("SR_B1","SR_B2","SR_B3","SR_B4","SR_B5","SR_B6","SR_B7",
       "ST_B6","ST_B10","QA_PIXEL","QA_RADSAT","SR_CLOUD_QA","SR_QA_AEROSOL",
       "SR_ATMOS_OPACITY","ST_QA")
TIME_FIELDS=("time_diff_hours","abs_time_diff_hours","earliest_possible_delta_hours",
             "latest_possible_delta_hours")
TIME_BASES=("calendar_day_unknown_offset","explicit_utc_offset")

# Preset dictionary learned from a fixed training subset of public STAC scene
# descriptors. No observation coordinates, request IDs or water measurements.
SCENE_DICT_B85 = 'c-rlqZF8GQ635@)r$}jEu7&228F;67eK~JAaW>X%?cF*>5sV%7^mKsY%BAw%uLqEXWsqdAdMvG-N+JXU`uB7*Vt(qGncc=&?tB_fJ~`1Ojh)+Md^NevoN=7@hT-@s3-fNodc*ijJnXVwmcza<z3Szo9`!u8N0sOiEqZ4IB7-w_@jie(up=->iJ)%42qVO!G$1S((5(vw7axMx(ixooy>rwt+p6PtKIi!~^Luk;@ocZvtEKwmv-5xc6#UXZG#lo+=avkD*Y082U=%OaADRaS^Sb|j)Jeuko`l2TlabW%e=qI|THPJ2dgaxts9xpb?wNb<sPjudcz^oa$yvGiq5soGf3Om!#k>CC?fFG;{=R>FI{4S3{yr|1+@#4>5TzhyJR1&I_UCCh&aNlvXnu4WCTYk2)(NBk&XNpDPR7A3kH8_u{4Nn)>JEtVx%P#26x4|8{YZ#U2z+*!WpN%PS2g!d!8dUpreCAUXgbT|)EOmFI>{#2IrwqZ3#W<kRn+@Jd(mV#j3e`rS<R*0A?qc1Jj&L1q;SL!+j`6>{Sqd_@Y68f2S<&<n>d)JlWCmhNt^|LWRo#e;kV0GnU|pRvJ`sRIV!i<Vv8@f#9~V>wp6)gL>F6g+4DE0@OkmM^!fWc;^$W~hd;t5NWYpzd2kbt<1{Qn<_hjuFe#28h9+asec8DRzZNGNZwJPq5Gcig4Q^eYw5%dH4{9e$WB8czBH&@xC9+H00ad;bJ|_;5+~w@w#RZI@JQ>AB;r39j3ddQLCewT_{j3beSI3J0eZ^j#l`TziLOk)K;baE)+2l){!a3A+2<*Sfj5=;MlW~@(vr#<GD>vq&vi7P-uU{ZA`=Asf#Z?w179Sr(V9w1X{aVPY>ZqaEcsBY}=(+3=wo)if%R;4vQ2lp~XAwAa=^<IV##9_7>gS6-A$N-3rdcoz^Ur1VDsk^%I=L-n==;a=uhY^mr9@~la?>OgyXNgc8ORU;e}MF>viQmSi#I-JE*Hy#+2^ph*zbx`dZe^RKh6&=+B$RCgvXKj$29e{tlo5a`M+XRn4RX_EK2;VNm5!y97$Za_uf10|91ZCuf^wnN#a|7a(x|)!>hzpHkt3tX5%3IUox5%6(gC$wS)`1qFx||udJ|g1XGU31XYso@86+~7=?NC8See)Kk?YKs-tNHd%>D0&az~D6BJ)}aKQNQ?hyzhbL%bI^}F|IY_3M7=PAtuF@HMCGDQRafW~wlE5%t2kz$I(<7@(7ES<qy^KKXgrouo;$G;ATSq%H8VH8Jcc%7Te^xv7*C@}3U-0#JS=9A`O1~-@z<y#1>j<3b{?|=JNe*a|V>ub>{@9se&h9?O|sP0jsdxW#z*$Giq4G|4H0&^59MwB(AnVvsMY*{dvtF9h}mR~1_W<@D``DA_fyYHZ^Syf-_?9hX=<Tb6yXNM=B)#UTTlh14N#o@^pHTm-J<YRFPOY(6+g&iZ1Nrep~5K)C4`Okq>81uWt>rycw)ThwFla31y)~>Y1Dq1~Kv5GA{_QERmi&d<5>tk32m%dOAqf`sGfmO7J^3GU=w~<vq%k<+$TEW$x(25gPI>%HUlj`KB<F&Mc=yqDc*`sKMT0<*jBduUAJp!>CX@yd1g;ofuq)XSrieq(3`Rf)~;k4iiDm*w}awTOOu7DDZa4I>|c5sE3is@!tv3+}5#}!SXQpXi1_jv`}8Ev>iwc`q+Yq)|ld|WXZCfz(qGkBt4@aqRr@I)bdXU9a(t4YBQQ#&rWkXIYaCyFf#+F%wIO<4sOJMH7!vIDcDZ_@^>-o8y6u)6#<ZNTdH+q9wH`F9W01{Von*tDTWF`&8apL{sKI6pf~TbBB3ID?WyG^P-aL^UiLu_LtMuJoKKS=)84#W5<<VDOtY?^0g$110=y?YKfRW-tAs)e{xc*wRyf9%<~xK~_+P+W<8v*@9{;MeiD6taszq2m_)K{;~mtq98t{&{<?$dyNRAEp&H<Fg(}cas$JFcBnYnv_%_PhUYn+yB9FySeI@pyrkIKn|JGBhFSwN<fCAQelX0?3Q{kW*aS1UX%kjp1|_aq4>Qi+yngf6eNg5F1!ktW=bAWgWf{@|xWa{2Hc$rCjw@Z#j54-wN9!n~DNyPt<NWM27@U5%cu4+*UIR2#9cV~v`4^;mgt+_bh^mke0klf*WpZv=&|>}tvK5x|FEFjKn}30933mPkwtVFL3vBtw`4`yok@GLG<s;``V9U3Xe}Qa-o%{<_Bk=PtkmWy<{0jno!!Dzy$46YByN=1zmfln3U)=S`{rrn{9(&2Z*xUSz2Dd&c|AP2}JA#{DYjgfZODOLOUP!*1{0ph~DE~s0KdKWV*~a_}wFmhZ6p)3<7ubL-U}%HBpMSyrO#VfC_J!~u%SU^<4OwvRXbBuai>DtgvVC*9ntrhwDLCmD%5wTe^(>**K1(PVPs6JO6~69SqN$)oT7hhZWm<u0ja^!SYza24z?P3pE3oAw(+X_)$g~1mJ~FMqmT!etARA$aR-hVzPb-k+KNDJ^is=B#-=|$)DhKkcnJ1o-R+JuTrxi^ed!ZG3Pb+F}eK@UfeNjXwfw?M(YNiz}p}Z?vp~-G&g;x7VD`1QFFW&7xtpKe@8su)G6;!bMw1P8~(IPM`$>SPkw`k=RQaB8Fh6IFSX}E~yjBL#-S{l?AUa^RkzZ9>KYsa2SLYb_H4$KbHKK8V!phaGRY=vcBfoY9hUV&^0Hm|^zkIXBu<s<V7Z28E%0$V;ZufUdXg;yXOVTV_s8iCI%kmWxUUIE=f+GVon<as`m4u!{2s-JRpi_#<Qvs*NI?1fkC{p=Psw>~Pn0+0oC8ePUTYvvU#p}cRiTU0Z8?$zuTFycmT<Q01{yM;EhTd+sW#R<GZC=6a9VZ4Wwl)w}ht+R2uj*^<YFjm7-eg$&{*?M}5mIk$DdW%J@{57VxC>|zA?Z=Phbft5k1Fs&TbD%@+PwTz5pbcDM#Ryxp0^b-*u)>NVXsp7HdMs37M?Ds)u%jLeRM=6ExLSw>_2{dG;M;(|S_rlcxT}TWtA8Ghf+#a>At}@5m04oJJlqQL1gnLtc;wz{A!|MM!YKB2wU8#aK5DfP<rC&;m>@vNMn=&V$~zkYqIa=ch|>GBT1fRPIm|;K#6S8!+s>$v4<G*_&G-+xIio@~WK>W=cfD8$WNtVxAjyT%9d2tr1#^^3D8#;JDW5`#YSM}|tA%W8OjlM5xfdxYtA#vKJ_Ug_$Ee#QOxKV(?13Goh6GW|^;AlN!?rGHFP{S23cL9fsMc7`r@*!ZIiCVuK5jk*x_sPx3Uv9n`4s5#aq}tA<=e=oz&654J_W83==l`b@}CK-5MAiw!E%shazd{d;;$9w)P6q2sz(Y({IIRZURcGR=2JAf^)cf=BsVD%%40BHMKh~t3FVzlwW)TKPvLDj{)6G?Q<TmzRR`$@W)1?@PAi~nJFQ@P=lK*=H_-~g46WEW{)2h0yFx2qdPq<2ezpoO%~~NsXy&!j3P{9ZFg%1xVS`oxr=ZnZA#1WJHa4esvnlRJ%5JhL*j-xT)?kHMTIK%@dl19'
SCENE_DICT = zlib.decompress(base64.b85decode(SCENE_DICT_B85))
SCENE_DICT_SHA256 = 'e10f518b8a4ba232784e46dbe9e0a9dc5544ec0339c2ac9724f7d77ec621f86e'
assert hashlib.sha256(SCENE_DICT).hexdigest()==SCENE_DICT_SHA256

def codec_manifest():
    return {"format":42,"scene_codec":"zlib-dictionary-or-plain","scene_dictionary_sha256":SCENE_DICT_SHA256,
            "scene_dictionary_b85_zlib":SCENE_DICT_B85,"time_fields":list(TIME_FIELDS),"time_bases":list(TIME_BASES),
            "raw_bands":list(BANDS),"id_encoding":"canonical lowercase hex as bytes; otherwise unchanged text"}

def pack_scene(value):
    raw=json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"),
                   default=lambda v:v.isoformat()).encode()
    plain=zlib.compress(raw,3)
    compressor=zlib.compressobj(6,zlib.DEFLATED,zlib.MAX_WBITS,zdict=SCENE_DICT)
    packed=b"D2"+compressor.compress(raw)+compressor.flush()
    return packed if len(packed)<len(plain) else plain

def id_pack(value):
    if isinstance(value,str) and len(value)%2==0:
        try:
            raw=bytes.fromhex(value)
            if raw.hex()==value:return raw
        except ValueError:pass
    return value

def id_text(value):
    return value.hex() if isinstance(value,bytes) else value

def configure(db, native_id=None):
    db.create_function("id_text",1,id_text,deterministic=True)
    if native_id is not None:
        db.create_function("native_id",3,lambda k,r,c:None if r is None or c is None else native_id(k,r,c),deterministic=True)
    db.execute("PRAGMA foreign_keys=ON")
    return db

def json_pack(value):
    return zlib.compress(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"),
                        default=lambda v:v.isoformat()).encode(),3)

def pack_relation(value):
    """Exact IEEE754 time offsets, binary product ID, variable length version list."""
    fields=set(TIME_FIELDS)|{"product_pair_id","time_basis","other_versions"}
    if set(value)!=fields:return json_pack(value)
    key=id_pack(value["product_pair_id"])
    basis=value["time_basis"]
    versions=value["other_versions"]
    if not isinstance(key,bytes) or len(key)!=12 or not isinstance(basis,str) or not isinstance(versions,list):
        return json_pack(value)
    mask=0;floats=[]
    for i,k in enumerate(TIME_FIELDS):
        v=value[k]
        if v is not None:
            if type(v) is not float:return json_pack(value)
            mask|=1<<i;floats.append(v)
    if basis in TIME_BASES:
        label=bytes([TIME_BASES.index(basis)])
    else:
        raw=basis.encode()
        if len(raw)>255:return json_pack(value)
        label=b'\xff'+bytes([len(raw)])+raw
    tail=b'' if not versions else json.dumps(versions,ensure_ascii=False,separators=(",",":")).encode()
    return b'R2'+key+bytes([mask])+label+struct.pack("<"+"d"*len(floats),*floats)+tail

def pack_raw(value):
    """Two 15-bit masks distinguish absent, known null and uint16 values.
    A lossless JSON fallback handles unusual future bands or out-of-range integers.
    """
    if any(k not in BANDS or (v is not None and (type(v) is not int or not 0<=v<=65535)) for k,v in value.items()):
        return json_pack(value)
    present=nonnull=0;values=[]
    for i,k in enumerate(BANDS):
        if k in value:
            present|=1<<i
            if value[k] is not None:
                nonnull|=1<<i;values.append(value[k])
    return b'P2'+struct.pack("<HH"+"H"*len(values),present,nonnull,*values)

def decode(value):
    if value.startswith(b"D2"):
        decompressor=zlib.decompressobj(zdict=SCENE_DICT)
        raw=decompressor.decompress(value[2:])+decompressor.flush()
        if not decompressor.eof or decompressor.unused_data or decompressor.unconsumed_tail:
            raise ValueError("Invalid dictionary scene payload")
        return json.loads(raw)
    if value.startswith(b'P2'):
        present,nonnull=struct.unpack_from("<HH",value,2)
        if (present>>len(BANDS) or nonnull&~present or len(value)!=6+2*nonnull.bit_count()):
            raise ValueError("Invalid pixel bitmap payload")
        nums=iter(struct.unpack_from("<"+"H"*nonnull.bit_count(),value,6))
        return {k:next(nums) if nonnull&(1<<i) else None for i,k in enumerate(BANDS) if present&(1<<i)}
    if value.startswith(b'R2'):
        key=value[2:14].hex();mask=value[14];tag=value[15];pos=16
        if mask>>len(TIME_FIELDS):raise ValueError("Invalid relation mask")
        if tag==255:
            size=value[pos];pos+=1
            basis=value[pos:pos+size].decode();pos+=size
        else:basis=TIME_BASES[tag]
        n=mask.bit_count()
        floats=iter(struct.unpack_from("<"+"d"*n,value,pos));pos+=8*n
        return {"product_pair_id":key,"time_basis":basis,
                **{k:next(floats) if mask&(1<<i) else None for i,k in enumerate(TIME_FIELDS)},
                "other_versions":json.loads(value[pos:]) if value[pos:] else []}
    return json.loads(zlib.decompress(value))

# These tables hold large descriptions in ordinary rowid B-trees, avoiding
# the ~1 KiB local payload threshold of WITHOUT ROWID index B-trees.
GRAPH_SCHEMA="""
CREATE TABLE IF NOT EXISTS scenes (
 scene_id INTEGER PRIMARY KEY, scene_key TEXT NOT NULL UNIQUE, descriptor BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS requests (
 request_id INTEGER PRIMARY KEY, record_key BLOB NOT NULL, lon REAL NOT NULL, lat REAL NOT NULL);
CREATE TABLE IF NOT EXISTS pair_data (
 pair_key BLOB PRIMARY KEY, batch_id INTEGER NOT NULL REFERENCES batches(batch_id),
 scene_id INTEGER NOT NULL REFERENCES scenes(scene_id),
 request_id INTEGER NOT NULL REFERENCES requests(request_id), relation BLOB NOT NULL) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pairs_scene ON pair_data(scene_id,pair_key);
CREATE INDEX IF NOT EXISTS pairs_batch ON pair_data(batch_id,scene_id,pair_key);
CREATE VIEW IF NOT EXISTS pairs AS SELECT id_text(p.pair_key) AS pair_id,p.batch_id,s.scene_key,
 id_text(r.record_key) AS record_id,r.lon,r.lat,p.relation
 FROM pair_data p JOIN scenes s USING(scene_id) JOIN requests r USING(request_id);
CREATE TABLE IF NOT EXISTS prior_grids (
 scene_key TEXT PRIMARY KEY, grid BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS prior_pixel_data (
 scene_id INTEGER NOT NULL REFERENCES scenes(scene_id),row INTEGER NOT NULL,col INTEGER NOT NULL,raw BLOB NOT NULL,
 PRIMARY KEY(scene_id,row,col)) WITHOUT ROWID;
CREATE VIEW IF NOT EXISTS prior_values AS SELECT s.scene_key,p.row,p.col,p.raw
 FROM prior_pixel_data p JOIN scenes s USING(scene_id);
"""

SPARSE_SCHEMA="""
CREATE TABLE IF NOT EXISTS scene_results (
 scene_id INTEGER PRIMARY KEY,scene_key TEXT NOT NULL UNIQUE,descriptor BLOB NOT NULL,
 cell_count INTEGER NOT NULL,pair_count INTEGER NOT NULL,issue_count INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS pixel_data (
 scene_id INTEGER NOT NULL REFERENCES scene_results(scene_id),row INTEGER NOT NULL,col INTEGER NOT NULL,
 raw BLOB NOT NULL,PRIMARY KEY(scene_id,row,col)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS center_data (
 pair_key BLOB PRIMARY KEY,scene_id INTEGER NOT NULL REFERENCES scene_results(scene_id),
 row INTEGER,col INTEGER,CHECK((row IS NULL)=(col IS NULL))) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS centers_scene ON center_data(scene_id,pair_key);
CREATE VIEW IF NOT EXISTS sparse_pixels AS SELECT s.scene_key,p.row,p.col,
 native_id(s.scene_key,p.row,p.col) AS native_pixel_id,p.raw
 FROM pixel_data p JOIN scene_results s USING(scene_id);
CREATE VIEW IF NOT EXISTS pair_centers AS SELECT id_text(p.pair_key) AS pair_id,s.scene_key,p.row,p.col,
 native_id(s.scene_key,p.row,p.col) AS native_pixel_id
 FROM center_data p JOIN scene_results s USING(scene_id);
CREATE TABLE IF NOT EXISTS pending_scenes (
 scene_key TEXT PRIMARY KEY,descriptor BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS pending_blocks (
 scene_key TEXT NOT NULL REFERENCES pending_scenes(scene_key),band TEXT NOT NULL,
 block_row INTEGER NOT NULL,block_col INTEGER NOT NULL,cells BLOB NOT NULL,
 PRIMARY KEY(scene_key,band,block_row,block_col)) WITHOUT ROWID;
"""

def writer_settings(db):
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("PRAGMA wal_autocheckpoint=1024")
    db.execute("PRAGMA journal_size_limit=16777216")
    return db

def require_space(path,min_free_gib,estimated_bytes=0):
    free=shutil.disk_usage(path).free
    required=int(min_free_gib*1024**3)+max(0,int(estimated_bytes))
    if free<required:
        raise OSError(f"Storage guard: {free/1024**3:.2f} GiB free, need {required/1024**3:.2f} GiB before transaction")

def storage_metrics(data):
    data=Path(data)
    result={}
    for label,paths in (("graph",[data/"graph.sqlite"]),("catalog",[data/"catalog.sqlite"]),
                        ("frozen_pixels",[data/"pixels.sqlite"]),("sparse",list((data/"sparse").glob("pixels-*.sqlite"))),
                        ("writer",[data/"writer.sqlite"])):
        main=side=0
        for path in paths:
            for suffix in ("","-wal","-shm","-journal"):
                try:size=Path(str(path)+suffix).stat().st_size
                except FileNotFoundError:continue
                if suffix:side+=size
                else:main+=size
        result[label]={"main_bytes":main,"transaction_bytes":side}
    result["sqlite_total_bytes"]=sum(v["main_bytes"]+v["transaction_bytes"] for v in result.values())
    result["free_bytes"]=shutil.disk_usage(data).free
    return result
