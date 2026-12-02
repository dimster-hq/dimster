# Metrics Guide (for agents analysing results)

A working guide to the metrics of a Dimster run: where they live, how to query them, and the traps that give wrong numbers. Written for an AI agent asked to analyse a result set, so it favours exact names and recipes over explanation. User-facing docs: [Results and Charts](../concepts/results-and-charts.md).

## Where the data is

Each run writes a directory under `results/` (named in **local** time, e.g. `results/2026-11-11-08-30-12`). Log lines and JSON timestamps are **UTC**.

| File | What | Use it for |
|---|---|---|
| `*-drain-backlog-*.json` / `*.json` | The engine's result: config, then `scenarioResults[].tests[]` | Drain time, backlog size, client-side latencies |
| `*.csv` (same stem) | One row per test point, flattened | Quick tables (`drain_duration_ms`, `drain_throughput_mbs`, ...) |
| `run-request.json` | The request as sent, workloads embedded as YAML; `metadata.label` | Which config a directory ran |
| `configs/` | `broker.yaml`, `environment.yaml`, workload | The broker properties actually used |
| `resource-metrics.json` | Per test point window: `start`, `end`, per-node and per-pod CPU, disk, network, PSI; plus time series | Window bounds; CPU and network |
| `drain-disk-reads.json` | Per drain: `diskReadBytes` (whole disks) and `devices[]` (per device incl. `dm-*`: `reads`, `readIops`, `meanReadKB`, `meanReadLatencyMs`, `meanQueueDepth`, `utilisation`) | Device reads per drain, without the snapshot |
| `prometheus-snapshot/metrics.om.gz` | Raw scraped samples (OpenMetrics text, gzipped) of every metric a dashboard references, run window ±10 min | Anything else: request timings, broker counters, per-processor metrics |
| `logs/` | Coordinator, worker, broker (`logs/kafka/kafka-0/server.log`) logs | Errors; acceptor connection placement (with the debug log config) |
| `compare-*.csv` (after `dimster compare`, in the result set's root) | Rows per compare label × test point, with `window_start`, `window_end`, `compare_label` | Joining many runs |

Scrape interval is 10 s. A short drain (seconds) has only a sample or two inside it.

## Querying the snapshot

**Option A, PromQL (needs Docker):** `dimster dashboard --snapshot <result-dir>` starts Prometheus (port 9090 if free) and Grafana on the snapshot. Then query the HTTP API with an explicit `time`:

```bash
curl -s localhost:9090/api/v1/query --data-urlencode 'query=<promql>' --data-urlencode 'time=2026-11-11T07:32:00Z'
```

**Option B, parse the file (no Docker).** Each sample line is `name{labels} value timestamp_seconds`:

```python
import gzip, re, collections
LINE = re.compile(r'^([a-zA-Z_:][\w:]*)(\{[^}]*\})?\s+(\S+)\s+(\S+)')
series = collections.defaultdict(list)          # (name, labels) -> [(t, v)]
for l in gzip.open(f'{run}/prometheus-snapshot/metrics.om.gz', 'rt'):
    if l.startswith('#'): continue
    m = LINE.match(l)
    if m: series[(m[1], m[2] or '')].append((float(m[4]), float(m[3])))

def at(name, t, match=lambda labels: True):
    """Sum over matching series of the last sample at or before t."""
    vals = [max((p for p in pts if p[0] <= t), default=None) for (n, lb), pts in series.items()
            if n == name and match(lb)]
    vals = [v for _, v in filter(None, vals)]
    return sum(vals) if vals else None

def delta(name, a, b, match=lambda lb: True):  # growth of a running total over [a, b]
    return at(name, b, match) - at(name, a, match)
```

For a window, take the bounds from `resource-metrics.json` (`windows[].start/end`) or `drain-disk-reads.json`. For a short drain, read counters from just before the start to ~15 s past the end (the scrape after the end), as `drain-disk-reads.json` does; the extra seconds are idle.

List what a snapshot holds: `gzcat metrics.om.gz | grep -v '^#' | sed 's/{.*//; s/ .*//' | sort | uniq -c`.

## Metric kinds and how to window them

- **Yammer meters** (`*persec_count`, plus `meanrate`, `oneminuterate`, ...): use `_count`, a running total. Take deltas over the window. The `*rate` fields are EWMAs; don't use them for windows.
- **Yammer histograms** (`kafka_network_requestmetrics_*timems_mean`, `_99thpercentile`, ...): the mean is since broker start. The **window mean** is `(m2·c2 − m1·c1) / (c2 − c1)`, with `c` from `kafka_network_requestmetrics_requestspersec_count` at the window bounds and `m` the `_mean` at the same instants. Percentiles are reservoir-sampled since start and can't be windowed.
- **node-exporter counters** (`node_*_total`, `*_seconds_total`): counters.
- **Client metrics** (`kafka_consumer_*`, `kafka_producer_*`, from the worker): mostly already rates/averages over the client's 30 s window (`*_rate`, `*_avg`); `*_total` are counters. They exist only while the clients run.

A broker restart resets counters and changes the `instance` label (pod IP). Don't sum or delta across it.

## Broker metrics

All `job="kafka-jmx"`, label `instance` = broker pod IP:9404.

### Fetch request timings

`kafka_network_requestmetrics_<part>_mean{request="FetchConsumer"}` for `<part>` in `totaltimems`, `requestqueuetimems`, `localtimems` (request handler), `remotetimems` (purgatory), `responsequeuetimems`, `responsesendtimems` (network thread, including sendfile/TLS). The request count's label carries the version: `requestspersec_count{request="FetchConsumer, version=19"}`, so match on the prefix `request="FetchConsumer`.

### Network threads

- Idle fraction per network processor: `rate(kafka_server_socketservermetrics_io_wait_time_ns_total{listener!="CONTROLLER"}[1m]) / 1e9` (the time the processor's selector waits for socket I/O). Time blocked in a file read during a send counts as busy. It is wall-clock time, so on a CPU-starved broker a thread waiting to be scheduled counts as idle.
- `kafka_server_socketservermetrics_<attr>{listener, processor}` for `connection_count`, `outgoing_byte_rate`, `outgoing_byte_total`, `request_rate`, `request_total`, `io_wait_ratio`, `io_wait_time_ns_total`, ... Use `listener="SSL"` for client traffic on TLS runs.
- **Trap: in combined mode (broker + controller in one process), Kafka's `kafka_network_processor_idlepercent_value{processor}` and `kafka_network_socketserver_networkprocessoravgidlepercent_value` report the controller's network threads, nearly always idle (~1.0).** Both register those gauges by name, without a listener, and the controller's are registered first. The CONTROLLER listener's processors are numbered 0–2, as are the broker's first listener's (PLAINTEXT 0–2, then SSL 3–5). Use the selector metrics above.
- Connection placement: deploy with `-l run/log4j-configs/debug-network-processors.yaml`, then grep the broker log for `assigned it to processor`.

### Other broker metrics

- Handlers: `kafka_server_requesthandlerpool_brokerrequesthandleravgidlepercent_oneminuterate` (the broker's handlers). In combined mode `requesthandleravgidlepercent` averages in the controller's nearly idle handlers.
- JVM: `jvm_gc_collection_time_ms`, `jvm_heap_memory_used`.
- Not charted on purpose: `kafka_network_requestchannel_value{name="RequestQueueSize"|"ResponseQueueSize"}` report the controller's queues in combined mode (as the processor idle gauges do, above). Use the windowed request and response queue times instead.
- Log size: `kafka_log_log_value{name="Size", topic, partition}` (bytes on disk).

## Disk

node-exporter, label `device`: `node_disk_read_bytes_total`, `node_disk_reads_completed_total`, `node_disk_read_time_seconds_total`, `node_disk_io_time_seconds_total` (busy), `node_disk_io_time_weighted_seconds_total`.

- Mean device read latency = Δread_time ÷ Δreads. Mean queue depth ≈ Δio_time_weighted ÷ window (reads and writes), or Δread_time ÷ window for reads only. Mean I/O size = Δread_bytes ÷ Δreads. `node_disk_io_now` is the I/Os in flight at the scrape (a level).
- **Merges**: `node_disk_reads_merged_total`, `node_disk_writes_merged_total`, requests merged into an adjacent one before reaching the device. Reads asked of the block layer = Δreads_completed + Δreads_merged. Only request-based queues (nvme, sd, virtio) merge: **a bio-based dm device (the delay volumes) always shows 0**, and its I/Os' merges appear on the disk under it. Adjacent reads joined above the block layer (one page-cache read covering contiguous missing pages) are not merges: they show only as a larger mean I/O size.
- **Delay volumes (dm-delay emulation):** use the `dm-*` device. Its delay and limits apply to it; the backing `nvme*` reports the same bytes. `drain-disk-reads.json` `devices[]` has both.
- **Trap: cgroup disk counters (`io.stat`, the report's per-pod disk MB/s, IOPS, cache-hit estimates) count every layer of the device stack: ~2.9x the device on delay volumes.** Use node-exporter device counters instead.
- Page cache: `node_memory_Cached_bytes`. Results evict the topic's cache before each drain (`evict-topic-cache.sh` hook), so a cold drain reads ~the topic size from disk.
- Page-cache thrash (node-exporter's `--collector.vmstat.fields` must include them, which `test_dashboard_queries.py` checks): `node_vmstat_workingset_refault_file` (file pages read again soon after eviction: the cache is too small for what is read), `node_vmstat_workingset_activate_file`, and pages scanned and reclaimed by kswapd or by allocating tasks (direct reclaim, which stalls them): `node_vmstat_pgscan_{kswapd,direct}`, `node_vmstat_pgsteal_{kswapd,direct}`. All counters, node-wide.

## CPU (node)

- `node_pressure_cpu_waiting_seconds_total` (PSI some): the share of time some task waited for a CPU.
- `node_schedstat_waiting_seconds_total{cpu}`: time runnable tasks waited for each CPU. Its rate averaged over the CPUs is the mean number of tasks queued per CPU, so it says how much, where PSI says how often. Node-wide: on a node shared with the workers it counts their threads too. The broker pod's own limit shows as CFS throttling (`container_cpu_cfs_throttled_periods_total`).

## Client metrics

- Fetch: `kafka_consumer_fetch_manager_metrics_{fetch_latency_avg, fetch_rate, fetch_size_avg, records_per_request_avg}`.
- Bytes actually received: `kafka_consumer_fetch_manager_metrics_bytes_consumed_total` (client-level series: `topic=""`), and `kafka_consumer_metrics_incoming_byte_rate` (socket bytes).
- Waiting: `kafka_consumer_metrics_io_wait_ratio` (fraction of the poll loop waiting on the network: ~1 means the consumer waits for the broker).

## Adding a metric

The snapshot keeps **only metric names that some dashboard panel queries** (`write_snapshot` in `run/deploy/kubernetes/base/monitoring/dashboard-export-configmap.yaml`). Prometheus may scrape a metric and the snapshot still won't have it. To add one:

1. If the JMX exporter only picks it up through the catch-all rule, add an explicit rule in `run/deploy/kubernetes/base/monitoring/kafka-jmx-config.yaml` so its name is predictable (names are lowercased).
2. Add a panel querying it in `run/deploy/kubernetes/base/monitoring/grafana-dashboards.yaml` (JSON inside YAML; validate by parsing each `*.json: |` block).
3. Redeploy (`dimster deploy`), then confirm the series exist (`/api/v1/label/__name__/values`) before a long run.

## Known-bad numbers

- The first test point of a result set sometimes has invalid windowed request means (negative, or above the consumer's own fetch latency).
- `NetworkProcessorAvgIdlePercent` and the per-processor `IdlePercent` read ~1.0 in combined mode (see [Network threads](#network-threads)); use the selector io-wait counters.
- Report CPU/disk for the first test point can be 0.
- **A failed consumer orphans its partition for `max.poll.interval.ms` (300 s).** When `poll()` throws, `KafkaConsumerWrapper` logs `Fatal error in BLOCKING consumer poll loop` and ends the loop without closing the consumer. Its group keeps waiting until the poll timeout expires (worker log: `consumer poll timeout has expired`). The drain shows a long period of zero bytes out and zero device reads near its end. Before trusting a drain time, grep the worker log for both lines, and the broker log for `Unexpected error from`.
- **`endedBy: RECORDS` counts duplicates.** The drain ends when the records received reach the records sent. After a rebalance, members re-read uncommitted records, so a drain can end with partitions still unread.
- **Drains run before the `BrokerLagSampler` fix can have lumped sample lists** in the result JSON (`performance.consumed`, `drain.backlogMessagesOverTime`). The drain loop used to fetch broker lag inline, and with busy brokers each fetch took tens of seconds; since then a sample waits at most about 2 s for it. A coordinator log whose `'lag' =` line lacks "waiting up to" is from before the fix. For such a drain's time profile, use the broker's `bytesoutpersec_count`, the `dm-*` read counters, and the per-client `kafka_consumer_fetch_manager_metrics_bytes_consumed_total` in the snapshot.
