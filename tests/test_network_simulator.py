import sys
from pathlib import Path
import random
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'spark'))
from network_simulator import SCENARIOS, snapshot

class NetworkTests(unittest.TestCase):
    def records(self, scenario, seed=1):
        return list(snapshot(scenario, random.Random(seed), 'a'*32, 1, '2026-11-24T20:00:00+00:00'))

    def test_schema_and_nonnegative(self):
        for scenario in SCENARIOS:
            for seed in range(50):
                rows = self.records(scenario, seed)
                self.assertEqual(len(rows), 12)
                self.assertEqual(len({r['event_id'] for r in rows}), 12)
                self.assertEqual(len({r['timestamp'] for r in rows}), 1)
                for r in rows:
                    self.assertGreaterEqual(r['outflow_lps'], 0)
                    self.assertGreaterEqual(r['inflow_lps']-r['outflow_lps']-r['expected_demand_lps'], 0)
                    self.assertTrue(0 <= r['reservoir_level_pct'] <= 100)

    def test_connected_mass_balance(self):
        for scenario in SCENARIOS:
            rows = self.records(scenario)
            for i in range(11):
                if i % 4 == 3:
                    continue
                gap = rows[i]['outflow_lps'] - rows[i+1]['inflow_lps']
                self.assertEqual(gap, 18 if scenario == 'junction_leak' and i == 5 else 0)

    def test_burst_distinct_from_junction_leak(self):
        for seed in range(50):
            r = self.records('burst', seed)[6]
            self.assertEqual(r['pressure_bar'], 1.1)
            self.assertEqual(r['inflow_lps']-r['outflow_lps']-r['expected_demand_lps'], 40)
            r = self.records('junction_leak', seed)[6]
            self.assertLessEqual(r['inflow_lps']-r['outflow_lps']-r['expected_demand_lps'], 2)
            u = self.records('junction_leak', seed)[5]
            self.assertGreaterEqual(18 / u['outflow_lps'], .1)

    def test_peak_and_reservoir(self):
        self.assertTrue(all(12 <= r['expected_demand_lps'] <= 15 for r in self.records('peak')))
        self.assertEqual([r['reservoir_level_pct'] for r in self.records('low_reservoir')], [80]*4+[15]*4+[80]*4)

if __name__ == '__main__':
    unittest.main()
