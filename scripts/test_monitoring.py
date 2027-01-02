"""The dashboard, the alert rules and docs/metrics.md may only name metrics the server exposes."""
from pathlib import Path
import json
import re
import unittest

ROOT = Path(__file__).resolve().parent.parent
MONITORING = ROOT / 'deploy' / 'monitoring'
SERVER = (ROOT / 'crates' / 'server' / 'src' / 'metrics.rs').read_text()


def exposed():
    names = {'brainwire_' + n for n in re.findall(r'metric\(\s*"(\w+)"', SERVER)}
    histogram = 'brainwire_statement_seconds'
    assert histogram in SERVER
    return names | {histogram} | {histogram + s for s in ('_bucket', '_sum', '_count')}


def named(text):
    return set(re.findall(r'\bbrainwire_[a-z0-9_]+', text))


class MonitoringNamesTests(unittest.TestCase):
    def check(self, text, where):
        self.assertTrue(exposed() > {'brainwire_info'}, 'found no metric in metrics.rs')
        unknown = named(text) - exposed()
        self.assertFalse(unknown, f'{where} names metrics the server does not expose: {sorted(unknown)}')

    def test_dashboard(self):
        dashboard = json.loads((MONITORING / 'dashboard.json').read_text())
        exprs = [t['expr'] for p in dashboard['panels'] for t in p.get('targets', [])]
        exprs += [v['definition'] for v in dashboard['templating']['list'] if 'definition' in v]
        self.assertTrue(exprs)
        self.check('\n'.join(exprs), 'dashboard.json')

    def test_alerts(self):
        text = (MONITORING / 'alerts.yml').read_text()
        self.assertIn('alert: BrainwireDown', text)
        self.check(text, 'alerts.yml')

    def test_docs(self):
        self.check((ROOT / 'docs' / 'metrics.md').read_text(), 'docs/metrics.md')


if __name__ == '__main__':
    unittest.main()
