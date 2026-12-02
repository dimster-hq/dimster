"""Tests for the drain disk reads export.py writes for drain-backlog charts.

Loads the script out of dashboard-export-configmap.yaml and swaps its
Prometheus helper for a fake, so nothing needs a live Prometheus.

Run with:  python3 test_drain_disk_reads.py
"""

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(__file__))
from test_snapshot import load_export_namespace  # noqa: E402


def instant_result(value):
    return {'status': 'success', 'data': {'resultType': 'vector', 'result': (
        [{'metric': {}, 'value': [0, str(value)]}] if value is not None else [])}}


class DrainDiskReadsTests(unittest.TestCase):

    def setUp(self):
        self.ns = load_export_namespace()
        self.queries = []
        self.answers = {}

        def fake_instant(_url, expr, time):
            self.queries.append((expr, time))
            return instant_result(self.answers.get(time))
        self.ns['prom_query_instant'] = fake_instant

    def test_query_is_a_counter_difference_over_whole_disks(self):
        q = self.ns['disk_read_query'](75)
        sel = 'node_disk_read_bytes_total{device=~"%s"}' % self.ns['WHOLE_DISK_DEVICES']
        self.assertEqual(q, f'sum({sel}) - sum({sel} offset 75s)')

    def test_whole_disk_devices(self):
        import re
        regex = re.compile(self.ns['WHOLE_DISK_DEVICES'])
        for device in ('nvme0n1', 'nvme12n3', 'sda', 'xvdb', 'vda'):
            self.assertTrue(regex.fullmatch(device), device)
        for device in ('nvme0n1p1', 'sda1', 'dm-0', 'md0', 'loop0'):
            self.assertFalse(regex.fullmatch(device), device)

    def test_evaluates_past_the_drain_end_over_the_whole_drain(self):
        # 10:00:00.5Z to 10:00:07.2Z: evaluate at 10:00:08 + 15s, over 23s.
        start = 1793181600
        self.answers[start + 23] = 5000.0
        read = self.ns['drain_disk_reads']('p', start + 0.5, start + 7.2)
        self.assertEqual(read, 5000)
        self.assertEqual(self.queries[0], (self.ns['disk_read_query'](23), start + 23))

    def test_counter_reset_or_no_data_is_unmeasured(self):
        self.answers[115] = -10.0
        self.assertIsNone(self.ns['drain_disk_reads']('p', 0, 100))
        self.assertIsNone(self.ns['drain_disk_reads']('p', 1000, 1100))

    def test_writes_each_measured_drain_keyed_by_its_window(self):
        start = 1793181600
        self.answers[start + 25] = 1234.0
        windows = [{'start': '2026-10-28T10:00:00Z', 'end': '2026-10-28T10:00:10Z'},
                   {'start': '2026-10-28T11:00:00Z', 'end': '2026-10-28T11:00:10Z'},
                   {'start': 'garbage', 'end': 'garbage'}]
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'drain-disk-reads.json')
            self.ns['write_drain_disk_reads']('p', windows, path)
            with open(path) as f:
                written = json.load(f)
        self.assertEqual(written, {'drains': [{'drainStartTime': '2026-10-28T10:00:00Z',
                                               'drainEndTime': '2026-10-28T10:00:10Z',
                                               'diskReadBytes': 1234}]})


class DrainDeviceStatsTests(unittest.TestCase):

    def setUp(self):
        self.ns = load_export_namespace()
        self.queries = []
        # per counter metric: {(instance, device): delta}
        self.deltas = {}

        def fake_instant(_url, expr, time):
            self.queries.append((expr, time))
            metric = expr.split('{', 1)[0].split('(')[-1]
            series = [{'metric': {'instance': i, 'device': d}, 'value': [time, str(v)]}
                      for (i, d), v in self.deltas.get(metric, {}).items()]
            return {'status': 'success', 'data': {'resultType': 'vector', 'result': series}}
        self.ns['prom_query_instant'] = fake_instant

    def set_device(self, device, **counters):
        for key, metric in self.ns['DEVICE_STATS_COUNTERS'].items():
            if key in counters:
                self.deltas.setdefault(metric, {})[('node:9100', device)] = counters[key]

    def test_device_regex_adds_device_mapper(self):
        import re
        regex = re.compile(self.ns['DEVICE_STATS_DEVICES'])
        for device in ('dm-0', 'dm-12', 'nvme1n1', 'sda'):
            self.assertTrue(regex.fullmatch(device), device)
        for device in ('nvme0n1p1', 'loop0', 'md0'):
            self.assertFalse(regex.fullmatch(device), device)

    def test_derives_rates_and_means_per_device(self):
        # a 100 s drain: 200,000 reads of 64 KiB, 1 ms each, about 2 in flight
        self.set_device('dm-0', readBytes=200000 * 65536, reads=200000, readSeconds=200.0,
                        busySeconds=95.0, queueSeconds=210.0)
        self.set_device('nvme0n1', readBytes=0, reads=0, readSeconds=0, busySeconds=1.0, queueSeconds=1.0)
        stats = self.ns['drain_device_stats']('p', 1000.0, 1100.0)
        self.assertEqual(stats, [{'instance': 'node:9100', 'device': 'dm-0', 'readBytes': 200000 * 65536,
                                  'reads': 200000, 'readIops': 2000.0, 'meanReadKB': 64.0,
                                  'meanReadLatencyMs': 1.0, 'meanQueueDepth': 2.1, 'utilisation': 0.95}])
        # one query per counter, grouped by instance and device, evaluated past the end as for disk reads
        self.assertEqual(len(self.queries), len(self.ns['DEVICE_STATS_COUNTERS']))
        self.assertTrue(all('sum by (instance, device)' in q and t == 1115 for q, t in self.queries))

    def test_counter_reset_drops_the_device(self):
        self.set_device('dm-0', readBytes=-5, reads=10, readSeconds=1, busySeconds=1, queueSeconds=1)
        self.assertEqual(self.ns['drain_device_stats']('p', 0.0, 10.0), [])

    def test_written_beside_the_disk_read_bytes(self):
        self.set_device('dm-0', readBytes=4096 * 10, reads=10, readSeconds=0.01, busySeconds=0.01,
                        queueSeconds=0.01)

        def fake_instant(_url, expr, time):
            if expr.startswith('sum(node_disk_read_bytes_total'):
                return instant_result(40960)
            metric = expr.split('{', 1)[0].split('(')[-1]
            series = [{'metric': {'instance': i, 'device': d}, 'value': [time, str(v)]}
                      for (i, d), v in self.deltas.get(metric, {}).items()]
            return {'status': 'success', 'data': {'resultType': 'vector', 'result': series}}
        self.ns['prom_query_instant'] = fake_instant
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'drain-disk-reads.json')
            self.ns['write_drain_disk_reads']('p', [{'start': '2026-10-28T10:00:00Z',
                                                     'end': '2026-10-28T10:00:10Z'}], path)
            with open(path) as f:
                drain = json.load(f)['drains'][0]
        self.assertEqual(drain['diskReadBytes'], 40960)
        self.assertEqual([x['device'] for x in drain['devices']], ['dm-0'])
        self.assertEqual(drain['devices'][0]['meanReadKB'], 4.0)


if __name__ == '__main__':
    unittest.main()
