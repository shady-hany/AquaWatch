"""Synthetic connected water network. Writes one JSON message per line.
No dependencies beyond the Python standard library. Not a hydraulic solver.
"""
import argparse
from datetime import datetime, timezone
import json
import random
import time
import uuid

SCENARIOS = ('normal', 'leak', 'burst', 'junction_leak', 'peak', 'low_reservoir')
DEMO = ('normal', 'burst', 'normal', 'junction_leak', 'normal', 'peak')


def snapshot(scenario, rng, run_id, tick, timestamp):
    """Three independent chains of four segments, with a shared tick per snapshot."""
    for zone in range(1, 4):
        inflow = rng.randint(118, 125)
        for position in range(4):
            pipe = 4 * (zone - 1) + position + 1
            demand = rng.randint(12, 15) if scenario == 'peak' else rng.randint(5, 8)
            loss = rng.randint(0, 2)
            pressure = round(4.25 - 0.08 * position + rng.uniform(-0.05, 0.05), 2)
            reservoir = 45 if scenario == 'peak' else 80
            if scenario == 'peak':
                pressure = round(pressure - 0.4, 2)
            if scenario == 'low_reservoir' and zone == 2:
                reservoir = 15
            if pipe == 7 and scenario in ('leak', 'burst'):
                loss = 25 if scenario == 'leak' else 40
                pressure = 2.8 if scenario == 'leak' else 1.1
            if pipe == 8 and scenario == 'burst':
                pressure = 2.9
            if pipe == 7 and scenario == 'junction_leak':
                pressure = 2.8
            outflow = inflow - demand - loss
            assert outflow >= 0
            pipe_id = f'PIPE-{pipe:03d}'
            yield dict(event_id=f'net-{run_id}-{tick}-{pipe_id}',
                       timestamp=timestamp, pipe_id=pipe_id,
                       zone_id=f'ZONE-{zone:02d}', station_id=f'STATION-{zone:02d}',
                       inflow_lps=inflow, outflow_lps=outflow,
                       expected_demand_lps=demand, pressure_bar=pressure,
                       reservoir_level_pct=reservoir)
            # A leak at the connecting junction, not within either segment.
            inflow = outflow - (18 if pipe == 6 and scenario == 'junction_leak' else 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scenario', choices=(*SCENARIOS, 'demo'), default='demo')
    parser.add_argument('--phase-seconds', type=int, default=24)
    parser.add_argument('--interval', type=int, default=2)
    parser.add_argument('--seed', type=int, default=None)
    args = parser.parse_args()
    if args.interval <= 0 or args.phase_seconds < args.interval:
        parser.error('phase-seconds must be at least interval, and interval must be positive')
    rng = random.Random(args.seed)
    run_id = uuid.uuid4().hex
    tick = 0
    for scenario in DEMO if args.scenario == 'demo' else (args.scenario,):
        start = time.monotonic()
        while time.monotonic() - start < args.phase_seconds:
            timestamp = datetime.now(timezone.utc).isoformat(timespec='microseconds')
            for row in snapshot(scenario, rng, run_id, tick, timestamp):
                print(json.dumps(row, separators=(',', ':')), flush=True)
            tick += 1
            time.sleep(min(args.interval, max(0, args.phase_seconds - (time.monotonic() - start))))


if __name__ == '__main__':
    main()
