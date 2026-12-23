"""Exercise the MPC pipeline offline with controlled STAC and raster fixtures."""

from collections import Counter
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime
import importlib.util
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from urllib.parse import urlsplit
from zipfile import ZipFile
import ast

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
SCRIPT = HERE.parents[1] / 'LandsatPair experiment/试跑区/landsat_mpc_pipeline.py'
spec = importlib.util.spec_from_file_location('landsat_mpc_pipeline', SCRIPT)
mpc = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = mpc
spec.loader.exec_module(mpc)


class Crs:
    def to_string(self):
        return 'EPSG:4326'


@dataclass(frozen=True)
class Affine:
    step: int

    def __mul__(self, pos):
        return tuple(component * self.step for component in pos)

    def __invert__(self):
        return self

    def __iter__(self):
        return iter((self.step, 0, 0, 0, self.step, 0))


def item(product, instant, footprint, tier='T1'):
    band_names = list(mpc.SR) + ['QA_PIXEL', 'QA_RADSAT', 'SR_QA_AEROSOL', 'ST_QA']
    return {
        'type': 'Feature', 'id': product, 'stac_version': '1.0.0', 'geometry': footprint,
        'properties': {'platform': 'landsat-8', 'datetime': instant, 'landsat:collection_category': tier,
                       'landsat:wrs_path': 190, 'landsat:wrs_row': 30},
        'assets': {band: {'href': f'https://{mpc.BLOB_HOST}/fixture/{product}_{band}.TIF?expires=fake'}
                   for band in band_names},
    }


FOOTPRINT = (-0.01, -0.01, 20.0, 20.0)
PRODUCT_OLD = 'LC08_L2SP_190030_20241231_20250104_02_T1'
PRODUCT_NEW = 'LC08_L2SP_190030_20241231_20250106_02_T1'
PRODUCT_JAN = 'LC08_L2SP_190030_20250101_20250105_02_T1'
PRODUCT_TIER2 = 'LC08_L2SP_190030_20250101_20250105_02_T2'
PRODUCT_OUTSIDE = 'LC08_L2SP_191030_20250101_20250105_02_T1'
CATALOG = {
    '2024-12': [item(PRODUCT_OLD, '2024-12-31T23:30:00Z', FOOTPRINT),
                item(PRODUCT_NEW, '2024-12-31T23:30:00Z', FOOTPRINT)],
    '2025-01': [item(PRODUCT_JAN, '2025-01-01T01:00:00Z', FOOTPRINT),
                item(PRODUCT_TIER2, '2025-01-01T01:00:00Z', FOOTPRINT, 'T2'),
                item(PRODUCT_OUTSIDE, '2025-01-01T01:00:00Z', (17, 17, 20, 20))],
}
calls = Counter()


class Catalog:
    @classmethod
    def open(cls, *args, **kwargs):
        return cls()

    def search(self, **kwargs):
        month = kwargs['datetime'][0].strftime('%Y-%m')
        calls[f'stac_{month}'] += 1
        pages = ({'features': [scene]} for scene in CATALOG.get(month, []))
        return SimpleNamespace(pages_as_dicts=lambda: pages)


class FakeItem:
    @classmethod
    def from_dict(cls, value):
        return SimpleNamespace(id=value['id'], properties=value['properties'], geometry=value['geometry'],
                               datetime=datetime.fromisoformat(value['properties']['datetime']),
                               assets={band: SimpleNamespace(**asset) for band, asset in value['assets'].items()})


class RasterError(Exception):
    pass


class Raster:
    height, width = 24, 24
    shape = (height, width)
    block_shapes = [(4, 4)]
    mask_flag_enums = [['nodata']]
    nodata = 0
    crs = Crs()

    def __init__(self, band):
        self.band = band
        self.transform = Affine(2 if band == 'ST_QA' else 1)

    def block_window(self, index, block_row, block_col):
        return SimpleNamespace(row_off=block_row * 4, col_off=block_col * 4)

    def read(self, index, *, window, masked):
        calls['reads'] += 1
        band_value = {'QA_PIXEL': 128, 'QA_RADSAT': 0, 'SR_B3': 11000, 'SR_B6': 9000}.get(self.band, 10000)
        pixels = np.full((4, 4), band_value, dtype='uint16')
        if masked:
            mask = np.zeros(pixels.shape, dtype=bool)
            if self.band == 'SR_B1' and window.row_off == window.col_off == 0:
                mask[0, 0] = True
            return np.ma.array(pixels, mask=mask)
        return pixels


@contextmanager
def open_raster(url):
    assert urlsplit(url).query == 'sas=test'
    calls['opens'] += 1
    filename = urlsplit(url).path.rsplit('/', 1)[-1]
    band = filename.split('_T1_', 1)[-1].split('_T2_', 1)[-1].removesuffix('.TIF')
    yield Raster(band)


def install_fixture_backend():
    mpc.Client, mpc.Item = Catalog, FakeItem
    mpc.StacApiIO = mpc.Retry = lambda **kw: kw
    mpc.Point = lambda *coords: coords
    mpc.shape = lambda raw: raw
    mpc.prep = lambda bounds: SimpleNamespace(covers=lambda p: bounds[0] <= p[0] <= bounds[2] and bounds[1] <= p[1] <= bounds[3])
    mpc.rasterio = SimpleNamespace(open=open_raster, Env=lambda **kw: nullcontext())
    mpc.planetary_computer = SimpleNamespace(sign=lambda uri: uri + '?sas=test')
    mpc.transform = lambda src, dst, x, y: (x, y)
    mpc.RasterioIOError = RasterError
    mpc.MaskFlags = SimpleNamespace(nodata='nodata')


def parameters(path, size=3, mode='all'):
    return SimpleNamespace(input=path / 'input.parquet', index=path / 'index.sqlite', output=path / f'out_{size}',
                           mode=mode, search_days=0, batch_size=2, workers=2, cache_mb=8, size=size,
                           missions=('LC08',), include_tier2=False, water_rule='and', min_mndwi=0.0,
                           max_distance_m=None, combine=True)


def read_results(args):
    return {name: pq.read_table(args.output / 'combined' / f'{name}.parquet').to_pylist() for name in mpc.TABLE_NAMES}


def check_multiple_files_and_scene_resume(source):
    import sqlite3

    with TemporaryDirectory(prefix='mpc_resume_', dir=HERE) as pending:
        root = Path(pending)
        # 文件名顺序和传入顺序相反，用于验证显式清单不会被重新排序。
        first, second = root/'z_first.parquet', root/'a_second.parquet'
        pq.write_table(source.slice(0, 2), first, row_group_size=1)
        pq.write_table(source.slice(2), second, row_group_size=1)
        args = parameters(root)
        args.input = [first, second]
        original_read = mpc.read_scene
        original_iter = mpc.iter_input
        reads, opened_inputs = [], []
        interrupt = True

        def tracked_read(bands, pairs, observations, size, cache):
            product = pairs[0]['product_id']
            ids = {pair['record_id'] for pair in pairs}
            reads.append((product, ids))
            if interrupt and 'day_2' in ids and product == PRODUCT_NEW:
                raise RuntimeError('deliberate interruption after finishing the first file')
            return original_read(bands, pairs, observations, size, cache)

        def tracked_iter(files, batch_size, index_only):
            opened_inputs.extend(files)
            yield from original_iter(files, batch_size, index_only)

        mpc.read_scene, mpc.iter_input = tracked_read, tracked_iter
        try:
            try:
                mpc.run(args)
            except RuntimeError as exc:
                assert 'deliberate interruption' in str(exc)
            else:
                raise AssertionError('Expected the second file to fail once')
            assert (args.output/'batches/batch_000001/run_manifest.json').exists()
            assert not (args.output/'batches/batch_000002').exists()
            with closing(sqlite3.connect(args.output/'scene_checkpoints.sqlite')) as db:
                recovery = db.execute('SELECT batch, count(*) FROM scenes GROUP BY batch').fetchall()
                assert recovery == [('batch_000002', 1)], recovery

            interrupt = False
            reads.clear()
            opened_inputs.clear()
            mpc.run(args)
            assert reads == [(PRODUCT_NEW, {'day_2'})], reads
            assert opened_inputs == [second], opened_inputs
            resumed = json.loads((args.output/'batches/batch_000002/run_manifest.json').read_text(encoding='utf-8'))
            assert resumed['raster_metrics']['scene_checkpoints_reused'] == 1
            final = read_results(args)
            assert [r['record_id'] for r in final['observations']] == source.column('record_id').to_pylist()
            assert len(final['native_pixels']) == 45
            with closing(sqlite3.connect(args.output/'scene_checkpoints.sqlite')) as db:
                assert db.execute('SELECT count(*) FROM scenes').fetchone()[0] == 0

            args.input.reverse()
            try:
                mpc.run(args)
            except ValueError as exc:
                assert '输入、索引或科学设置有变化' in str(exc)
            else:
                raise AssertionError('Accepted reordering an existing run')
        finally:
            mpc.read_scene, mpc.iter_input = original_read, original_iter


def main():
    install_fixture_backend()
    with TemporaryDirectory(prefix='mpc_check_', dir=HERE) as pending:
        root = Path(pending)
        exact = '2025-01-01T09:00:00+08:00'
        source = pa.Table.from_pylist([
            dict(record_id='day_1', longitude=1.8, latitude=1.8, date_label='2025-01-01', sample_timestamp_utc=None, ph=7.1),
            dict(record_id='exact', longitude=1.8, latitude=1.8, date_label='2025-01-01', sample_timestamp_utc=exact, ph=7.2),
            dict(record_id='day_2', longitude=1.8, latitude=1.8, date_label='2025-01-01', sample_timestamp_utc=None, ph=7.3),
            dict(record_id='bad_xy', longitude=None, latitude=1.8, date_label='2025-01-01', sample_timestamp_utc=None, ph=7.4),
            dict(record_id='bad_time', longitude=1.8, latitude=1.8, date_label=None, sample_timestamp_utc=None, ph=7.5),
        ])
        pq.write_table(source, root / 'input.parquet')
        prebuild = parameters(root, mode='index')
        mpc.run(prebuild)
        assert calls == {'stac_2024-12': 1, 'stac_2025-01': 1}, calls
        grid3 = parameters(root, mode='match')
        mpc.run(grid3)
        results3 = read_results(grid3)
        assert {name: len(result) for name, result in results3.items()} == {
            'observations': 5, 'candidate_scenes': 5, 'native_pixels': 45, 'selection': 10,
        }
        by_id = {r['record_id']:r for r in results3['observations']}
        assert by_id['bad_xy']['discovery_status']=='invalid_coordinates'
        assert by_id['bad_time']['discovery_status']=='missing_or_invalid_time'
        assert [r['ph'] for r in results3['observations']]==[r['ph'] for r in source.to_pylist()]
        assert {p['product_id'] for p in results3['candidate_scenes']} == {PRODUCT_NEW, PRODUCT_JAN}
        assert len([p for p in results3['candidate_scenes'] if p['other_versions']]) == 2
        assert all(p['qa_radsat']==0 and p['st_qa'] is None for p in results3['native_pixels'])
        assert any(p['dn_sr_b1'] is None for p in results3['native_pixels'])
        runs = sorted((grid3.output/'batches').glob('*/run_manifest.json'))
        second_batch = json.loads(runs[1].read_text(encoding='utf-8'))
        assert second_batch['raster_metrics']['block_cache_hits'] > 0
        assert not second_batch['raster_metrics'].get('cog_opens'), second_batch
        before = calls.copy()
        grid3.workers = 3
        mpc.run(grid3)
        assert calls==before, (calls,before)
        assert json.loads((grid3.output/'run_summary.json').read_text(encoding='utf-8'))['new_batches_this_invocation']==0
        grid5 = parameters(root, size=5, mode='match')
        mpc.run(grid5)
        results5 = read_results(grid5)
        def pixel_identity(p):
            return (p['pair_id'],p['row_offset'],p['col_offset'])
        value_columns = ['longitude','latitude','dn_sr_b1','dn_sr_b7','qa_pixel','qa_radsat','mndwi']
        middle = {pixel_identity(p):[p[k] for k in value_columns] for p in results5['native_pixels']
                  if max(abs(p['row_offset']),abs(p['col_offset']))<=1}
        assert len(results5['native_pixels'])==125
        assert middle=={pixel_identity(p):[p[k] for k in value_columns] for p in results3['native_pixels']}
        assert calls['stac_2024-12']==calls['stac_2025-01']==1
        assert all(d['time_diff_hours']==0.0 for d in results3['candidate_scenes'] if d['record_id']=='exact')
        corrupted = runs[0].parent/'native_pixels.parquet'
        with corrupted.open('ab') as fp:
            fp.write(b'bad-sequence')
        try:
            mpc.run(grid3)
        except ValueError as error:
            assert '校验和不匹配' in str(error)
        else:
            raise AssertionError('Accepted corrupt completed output')
        # A paginated partition that exceeds the configured limit must remain absent from the index.
        too_small = root/'short.sqlite'
        import sqlite3
        with closing(sqlite3.connect(too_small)) as db:
            index = mpc.SceneIndex(db,5,1,True)
            try:
                index.get((36,18,datetime.fromisoformat('2025-01-01T00:00:00+00:00')))
            except RuntimeError:
                assert db.execute('SELECT COUNT(*) FROM tiles').fetchone()[0]==0
            else:
                raise AssertionError('Accepted truncated pagination')

    check_multiple_files_and_scene_resume(source)
    # Guard that the production script has the same platform-independent scientific logic as the pilot.
    with ZipFile(HERE/'Landsat_MPC_pilot_20261126.zip') as bundle:
        name=next(name for name in bundle.namelist() if name.endswith('/landsat_common.py'))
        old_ast=ast.parse(bundle.read(name).decode('utf-8'))
        new_ast=ast.parse(SCRIPT.read_text(encoding='utf-8'))
    names={'search_bounds','make_pairs','decode_qa','pixel_row','screen'}
    def extracts(tree):
        return {n.name:ast.dump(n) for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names}
    assert extracts(old_ast)==extracts(new_ast)
    print('Offline integration checks passed: index, 3×3/5×5, multi-file order, scene recovery, Parquet and corruption.')


if __name__=='__main__':
    main()
