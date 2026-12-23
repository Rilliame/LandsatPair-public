"""Reproduce the standalone V4 from the pinned V3.2 modules and reviewed V4 sources."""
import ast
import hashlib
import sys
from pathlib import Path
folder=Path(__file__).resolve().parent
base=folder.parent/'mpc_v411'/'landsat_mpc_v411_complete.py'
target=folder/'landsat_mpc_v42_complete.py'
assert hashlib.sha256(base.read_bytes()).hexdigest()=='6ac4a68abd7900ae5b59612416cd52c8696ecf98a71045abcc86c57c3cc29b33'
source=base.read_text(encoding='utf-8-sig')
modules={}
for n in ast.parse(source).body:
    if isinstance(n,ast.Expr) and isinstance(n.value,ast.Call) and isinstance(n.value.func,ast.Name) and n.value.func.id=='_load_embedded_module':
        name,src=(ast.literal_eval(x) for x in n.value.args)
        modules[name]=src
assert len(modules)==12
for name in ("reliability_v41","graph_v4","extract_v4","compat_v4"):
    modules.pop(name)
for name in ('storage_v42','reliability_v41','graph_v4','extract_v4','compat_v4'):
    modules[name]=(folder/(name+'.py')).read_text(encoding='utf-8-sig')
header='''# -*- coding: utf-8 -*-
"""MPC V4.2: reliable global discovery, sparse extraction and versioned offline export.

This standalone file embeds the verified V3.2 scientific and IO backend.
Project inputs and prior outputs remain unchanged; V4.1 owns its own data directory.
No full-scene downloads. Both request queues must be sealed before extraction.
A write stage requires --execute; use --stage status for a read-only query.
"""
import linecache as _bundle_linecache
import sys as _bundle_sys
import types as _bundle_types

def _load_embedded_module(name, source):
    filename = str(__file__) + "::" + name + ".py"
    module = _bundle_types.ModuleType(name)
    module.__file__ = __file__
    module.__package__ = ""
    if name in _bundle_sys.modules:
        raise RuntimeError("Unexpected module already loaded: " + name)
    _bundle_sys.modules[name] = module
    _bundle_linecache.cache[filename] = (len(source), None, source.splitlines(keepends=True), filename)
    try:
        exec(compile(source, filename, "exec", dont_inherit=True), module.__dict__)
    except BaseException:
        _bundle_sys.modules.pop(name, None)
        raise
    return module

'''
chunks=[header]
for name,src in modules.items():
    assert "'''" not in src
    compile(src,name+'.py','exec')
    chunks.append('# ===== '+name+' =====\n_load_embedded_module('+repr(name)+', r'+"'''"+src+"''')\n\n")
entry=(folder/'run_v4.py').read_text(encoding='utf-8-sig')
end='if __name__=="__main__":\n    main()\n'
assert entry.endswith(end)
entry=entry[:-len(end)]+'''if __name__=="__main__":
    if len(sys.argv)>1 and sys.argv[1]=="time-recheck":
        from v31_utilities import utility_main
        utility_main(sys.argv[1:])
    else:
        main()
'''
bundle=''.join(chunks)+'# ===== V4 entry =====\n'+entry
compile(bundle,str(target),'exec')
if len(sys.argv)==3 and sys.argv[1]=='--replace':
    assert hashlib.sha256(target.read_bytes()).hexdigest()==sys.argv[2]
    pending=target.with_suffix('.new')
    with pending.open('x',encoding='utf-8',newline='\n') as f:f.write(bundle)
    pending.replace(target)
elif len(sys.argv)==2 and sys.argv[1]=='--create':
    with target.open('x',encoding='utf-8',newline='\n') as f:f.write(bundle)
else:
    assert len(sys.argv)==1
assert target.read_text(encoding='utf-8')==bundle
print('Verified bundle:',len(bundle.splitlines()),'lines;',target.stat().st_size,'bytes;',hashlib.sha256(target.read_bytes()).hexdigest())
