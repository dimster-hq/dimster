#!/usr/bin/env bash
# Integration test for dm-delay.sh: builds a small delay volume in a temp
# directory and checks that latency, IOPS and throughput settings take
# effect, that settings survive down/up, and that destroy leaves nothing
# behind. Caps are applied to a private test cgroup (--cgroup), never to the
# cgroups of running containers. Run as root on Linux, or on macOS with
# colima.sh test.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=io-helpers.sh
. "$here/io-helpers.sh"
direct_dd="$(find_gnu_dd)"
tmp="$(mktemp -d /var/tmp/dm-delay-test.XXXXXX)"
export DM_DELAY_STATE_DIR="$tmp/state"
name="dmtest$$"
mnt="$tmp/mnt"
cg="/sys/fs/cgroup/dm-delay-test-$$"
failures=0

dmd() { "$here/dm-delay.sh" "$@"; }

cleanup() {
  docker rm -f "dm-delay-test-node-$$" >/dev/null 2>&1 || true
  dmd destroy "$name" --yes >/dev/null 2>&1 || true
  rmdir "$cg" 2>/dev/null || true
  rm -rf "$tmp"
}
trap cleanup EXIT

pass() { printf 'ok    %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*"; failures=$((failures + 1)); }

# Runs "$@" inside the test cgroup, where the volume's caps apply.
in_cg() {
  # shellcheck disable=SC2016
  bash -c 'echo $$ > "$0/cgroup.procs" && exec "$@"' "$cg" "$@"
}

now_ns() { date +%s%N; }

# Mean 4 KiB direct read latency in microseconds, from one reader.
latency_us() {
  local t0 t1
  t0="$(now_ns)"
  in_cg "$direct_dd" if="$mnt/data" of=/dev/null bs=4k count="$1" iflag=direct status=none
  t1="$(now_ns)"
  echo $(((t1 - t0) / $1 / 1000))
}

# Ops per second of PAR parallel direct readers reading COUNT blocks of BS.
rate() {
  local bs="$1" count="$2" par="$3" t0 t1 i
  local pids=()
  t0="$(now_ns)"
  for ((i = 0; i < par; i++)); do
    in_cg "$direct_dd" if="$mnt/data" of=/dev/null bs="$bs" count="$count" skip=$((i * count)) iflag=direct status=none &
    pids+=("$!")
  done
  wait_for_io "${pids[@]}" || return 1
  t1="$(now_ns)"
  echo $((par * count * 1000000000 / (t1 - t0)))
}

in_range() { [ "$1" -ge "$2" ] && [ "$1" -le "$3" ]; }

devno() { cat "/sys/class/block/$(basename "$(readlink -f "/dev/mapper/dimster-$name")")/dev"; }

dm_sysfs() { echo "/sys/class/block/$(basename "$(readlink -f "/dev/mapper/dimster-$name")")"; }

read_ahead_kb() { cat "$(dm_sysfs)/queue/read_ahead_kb"; }

# Sectors the volume's device has read (field 3 of its stat).
device_read_sectors() { awk '{print $3}' "$(dm_sysfs)/stat"; }

# Sectors the device reads for 1 MiB (2048 sectors) of buffered 4 KiB reads
# of the data file, from a cold cache: the file's pages are dropped first,
# and only its. Readahead ramps up from a small window, so with a large
# read_ahead_kb this reads about twice what is requested.
buffered_read_sectors() {
  local before
  "$direct_dd" if="$mnt/data" iflag=nocache count=0 status=none
  before="$(device_read_sectors)"
  "$direct_dd" if="$mnt/data" of=/dev/null bs=4k count=256 skip=1024 status=none
  echo $(($(device_read_sectors) - before))
}

[ "$(id -u)" -eq 0 ] || { echo "test.sh: run as root (or colima.sh test)" >&2; exit 1; }
mkdir "$cg"

echo "== create"
dmd create "$name" --size 512M --mount "$mnt" >/dev/null
if findmnt -n "$mnt" >/dev/null && [ -b "/dev/mapper/dimster-$name" ]; then pass "volume created and mounted"; else fail "volume not mounted"; fi
"$direct_dd" if=/dev/urandom of="$mnt/data" bs=1M count=128 oflag=direct status=none
sha="$(sha256sum "$mnt/data" | cut -d' ' -f1)"

echo "== latency"
dmd set "$name" --read-ms 5 --cgroup "$cg" >/dev/null
lat="$(latency_us 100)"
if in_range "$lat" 4500 8000; then pass "read-ms 5 gives ${lat} us"; else fail "read-ms 5 gave ${lat} us (want 4500-8000)"; fi
dmd set "$name" --profile none >/dev/null
lat="$(latency_us 500)"
if in_range "$lat" 0 999; then pass "profile none gives ${lat} us"; else fail "profile none gave ${lat} us (want < 1000)"; fi

echo "== IOPS cap"
dmd set "$name" --riops 200 >/dev/null
iops="$(rate 4k 60 16)"
if in_range "$iops" 150 230; then pass "riops 200 gives ${iops} IOPS"; else fail "riops 200 gave ${iops} IOPS (want 150-230)"; fi

echo "== throughput cap"
dmd set "$name" --riops 0 --rbps 20M >/dev/null
ops="$(rate 1M 16 4)"
if in_range "$ops" 15 23; then pass "rbps 20M gives ${ops} MiB/s"; else fail "rbps 20M gave ${ops} MiB/s (want 15-23)"; fi

echo "== profile and reads-only"
dmd set "$name" --profile gp3 --reads-only >/dev/null
table="$(dmsetup table "dimster-$name")"
# reads 1 ms, writes 0 ms: "... delay <dev> 0 1 <dev> 0 0"
if [[ "$table" =~ delay\ [0-9:]+\ 0\ 1\ [0-9:]+\ 0\ 0$ ]]; then pass "gp3 --reads-only table: $table"; else fail "gp3 --reads-only table: $table"; fi
if grep -q "^$(devno) rbps=131072000 wbps=max riops=3000 wiops=max" "$cg/io.max"; then pass "gp3 --reads-only caps in io.max"; else fail "io.max: $(cat "$cg/io.max")"; fi
out="$(dmd check "$name")"
if grep -q 'read latency' <<<"$out" && ! ls -d /sys/fs/cgroup/dm-delay-check-* >/dev/null 2>&1; then
  pass "check reports measurements and removes its cgroup"
else
  fail "check: $out"
fi

echo "== readahead"
orig_ra="$(read_ahead_kb)"
dmd set "$name" --profile none --read-ahead-kb 16 >/dev/null
if [ "$(read_ahead_kb)" = 16 ]; then pass "read-ahead-kb 16 is set on the device"; else fail "read_ahead_kb is $(read_ahead_kb), want 16"; fi
dmd set "$name" --profile gp3 >/dev/null
if [ "$(read_ahead_kb)" = 16 ]; then pass "read-ahead-kb survives a table reload"; else fail "after --profile gp3 read_ahead_kb is $(read_ahead_kb), want 16"; fi
dmd set "$name" --profile none --read-ahead-kb 0 >/dev/null
sectors="$(buffered_read_sectors)"
if in_range "$sectors" 1 2200; then pass "read-ahead-kb 0 reads ${sectors} sectors for 2048 requested"; else fail "read-ahead-kb 0 read ${sectors} sectors (want 1-2200)"; fi
dmd set "$name" --read-ahead-kb 1024 >/dev/null
sectors="$(buffered_read_sectors)"
if [ "$sectors" -ge 3072 ]; then pass "read-ahead-kb 1024 reads ${sectors} sectors for 2048 requested"; else fail "read-ahead-kb 1024 read ${sectors} sectors (want >= 3072)"; fi
dmd set "$name" --read-ahead-kb default >/dev/null
# captured first: grep -q exits at the match, failing the pipe under pipefail
out="$(dmd status "$name")"
if [ "$(read_ahead_kb)" = "$orig_ra" ] && grep -q "read_ahead_kb: $orig_ra (kernel default)" <<<"$out"; then
  pass "read-ahead-kb default restores ${orig_ra} KB"
else
  fail "after default read_ahead_kb is $(read_ahead_kb), want $orig_ra"
fi
dmd set "$name" --profile gp3 --reads-only >/dev/null

echo "== node-mount"
if command -v docker >/dev/null 2>&1; then
  node="dm-delay-test-node-$$"
  docker run -d --rm --privileged --name "$node" busybox:1.36 sleep 600 >/dev/null
  dmd node-mount "$name" --container "$node" --path /mnt/vol >/dev/null
  docker exec "$node" sh -c 'echo from-node > /mnt/vol/node-file'
  if [ "$(cat "$mnt/node-file" 2>/dev/null)" = from-node ]; then pass "node-mount shares the volume with the container"; else fail "file written in the container is not on the volume"; fi
  if dmd down "$name" >/dev/null 2>&1; then
    fail "down succeeded while node-mounted"; dmd up "$name" >/dev/null
  elif findmnt -n "$mnt" >/dev/null && grep -q "riops=3000" "$cg/io.max"; then
    pass "down refuses while node-mounted and leaves the volume as it was"
  else
    fail "a refused down left the volume unmounted or uncapped"
  fi
  dmd node-umount "$name" --container "$node" --path /mnt/vol >/dev/null
  if ! docker exec "$node" grep -q ' /mnt/vol ' /proc/mounts; then pass "node-umount unmounts in the container"; else fail "still mounted in the container"; fi
  docker rm -f "$node" >/dev/null
else
  echo "skip  node-mount (no docker CLI)"
fi

echo "== down and up"
dmd set "$name" --read-ahead-kb 16 >/dev/null
dmd down "$name" >/dev/null
if ! findmnt -n "$mnt" >/dev/null && ! [ -e "/dev/mapper/dimster-$name" ]; then pass "down unmounts and removes the device"; else fail "down left the volume attached"; fi
if ! grep -q "riops=3000" "$cg/io.max" 2>/dev/null; then pass "down clears the caps"; else fail "down left caps: $(cat "$cg/io.max")"; fi
dmd up "$name" >/dev/null
if [ "$(sha256sum "$mnt/data" | cut -d' ' -f1)" = "$sha" ]; then pass "data survives down/up"; else fail "data changed across down/up"; fi
if grep -q "^$(devno) rbps=131072000 wbps=max riops=3000 wiops=max" "$cg/io.max"; then pass "up re-applies the caps"; else fail "after up io.max: $(cat "$cg/io.max")"; fi
if [ "$(read_ahead_kb)" = 16 ]; then pass "up re-applies read-ahead-kb"; else fail "after up read_ahead_kb is $(read_ahead_kb), want 16"; fi

echo "== pv-yaml"
yaml="$(dmd pv-yaml "$name" --node test-node --size 1Gi --count 2)"
if [ "$(grep -c '^kind: PersistentVolume$' <<<"$yaml")" -eq 2 ] && [ -d "$mnt/pv-1" ] && grep -q "path: $mnt/pv-0" <<<"$yaml"; then pass "pv-yaml prints 2 PVs and creates their directories"; else fail "pv-yaml output"; fi

echo "== space check"
avail_g=$(($(df --output=avail -B1 "$DM_DELAY_STATE_DIR" | tail -1) / 1024 ** 3))
if ! dmd create "${name}big" --size "$((avail_g + 1))G" --mount "$tmp/mnt-big" >/dev/null 2>&1 && ! [ -e "$DM_DELAY_STATE_DIR/${name}big.img" ]; then
  pass "create refuses a size its filesystem cannot hold"
else
  dmd destroy "${name}big" --yes >/dev/null 2>&1 || true
  fail "create accepted $((avail_g + 1))G with ${avail_g}G free"
fi

echo "== destroy"
backing="$DM_DELAY_STATE_DIR/$name.img"
dmd destroy "$name" --yes >/dev/null
if ! [ -e "/dev/mapper/dimster-$name" ] && [ -z "$(losetup -j "$backing")" ] && ! [ -e "$backing" ] && ! [ -e "$DM_DELAY_STATE_DIR/$name.env" ]; then
  pass "destroy removes device, loop, backing file and state"
else
  fail "destroy left something behind"
fi

if [ "$failures" -eq 0 ]; then echo "PASS"; else echo "$failures FAILED"; exit 1; fi
