"""Offline handover checks. This script never starts an extraction subprocess."""
import json
import tempfile
from pathlib import Path
from unittest.mock import patch

import run_2019 as app


def truth(value, name):
    if not value:
        raise AssertionError(name)
    print("PASS", name, flush=True)


def simulated():
    with tempfile.TemporaryDirectory() as tmp:
        prior = Path(tmp) / 'prior'
        prior.mkdir()
        control = Path(tmp) / 'ctl'
        control.mkdir()
        (prior / 'run.lock').touch()
        (control / 'launcher.lock').touch()
        (control / 'release.json').write_text('{"enabled":true}')
        state = dict(year=2023, version='5.0_2023_usgs', stage='finished',
                     months={m:'complete' for m in app.PRIOR_MONTHS})
        progress = control / 'progress.json'

        def save(**values):
            progress.write_text(json.dumps(dict(state, **values)))

        with (patch.object(app, 'PRIOR', prior), patch.object(app, 'PRIOR_CONTROL', control),
              patch.object(app, 'prior_processes', return_value=[]) as running):
            for stage in ('run', 'failed', 'finished_with_open_months', 'retry_wait'):
                save(stage=stage)
                truth(app.prior_ready()[0] != 'ready', stage)
            save(months=dict(list(state['months'].items())[:-1]))
            truth(app.prior_ready()[0] != 'ready', 'incomplete year')
            save()
            running.return_value = [123]
            truth(app.prior_ready()[0] != 'ready', 'prior still running')
            running.return_value = []
            try:
                app.prior_ready()
            except ValueError as exc:
                truth('Missing complete exports' in str(exc), 'missing files block launch')
            else:
                raise AssertionError('missing exports accepted')
            with patch.object(app, 'validate_prior_exports', return_value=state['months']):
                truth(app.prior_ready()[0] == 'ready', 'simulated complete handover')
                (control / 'release.json').write_text('{"enabled":false}')
                truth(app.prior_ready()[0] != 'ready', 'maintenance pause')


if __name__ == '__main__':
    simulated()
    truth(app.VERSION == '5.0_2019_usgs' and len(app.MONTHS)==12 and all(m.startswith('2019-') for m in app.MONTHS), 'target year')
    truth(app.OUTPUT != app.PRIOR and app.CONFIG.name == 'gee_2019.json', 'separate production paths')
    print("Live prior PIDs", app.prior_processes(), flush=True)
    ready, _ = app.prior_ready()
    print('Live handover condition', ready, flush=True)
    months = app.manifest_months(app.PRIOR)
    truth(len(months)>=8 and months.issubset(app.PRIOR_MONTHS), '2023 export names')
    with patch.object(app, 'PRIOR_MONTHS', months):
        verified = app.validate_prior_exports(app.PRIOR)
        truth(set(verified)==months, f'validated {len(months)} real 2023 manifests, ledgers and Parquet footers')
    print('HANDOFF_TESTS_PASS', flush=True)
