# Jring

A single-producer / single-consumer shared-memory ring for Java, built on the
Foreign Function & Memory API. The repo is Jring; the Java package is
`io.ipcring`.

The producer writes fields directly into a shared `mmap` through a generated
flyweight view; the consumer reads the same bytes through the same view. There
is no `byte[]`, no encode/decode step and no per-message allocation on the fast
path.

```java
@Flyweight(id = 1)
public interface Quote {
    long sequence();
    long sentNanos();
    int symbolId();
    double bid();
    double ask();
}
```

The annotation processor turns that interface into `QuoteFlyweight`: a layout,
byte offsets, absolute getters/setters and a schema hash.

## Build and test

```sh
./build.sh
./scripts/test-ipc.sh
```

Requires Linux, JDK 25+, and a tmpfs (`/dev/shm`). `test-ipc.sh` runs the
in-process self-test plus two real two-JVM round-trips (variable and fixed
stride): 500,000 records each, every field validated, `invalid=0`, `gaps=0`.

## Using it

```java
// producer JVM
IpcRing ring = IpcRing.create(path, 1 << 20, 4096, QuoteFlyweight.SCHEMA_HASH);
RingProducer producer = ring.producer();
producer.awaitConsumer(5_000_000_000L);
long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
QuoteFlyweight quote = new QuoteFlyweight();
quote.wrap(ring.segment(), payload);
quote.setSequence(1);
producer.commit();

// consumer JVM
IpcRing ring = IpcRing.open(path, IpcRing.Role.CONSUMER,
        QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(5), WaitMode.PARK);
RingConsumer consumer = ring.consumer();
while (consumer.awaitNext(1_000_000_000L)) {
    QuoteFlyweight quote = new QuoteFlyweight();
    quote.wrap(ring.segment(), consumer.payloadOffset());
    long sequence = quote.sequence();
}
```

## Performance

Two JVMs pinned to separate cores of a 4-vCPU AMD Ryzen 3 4300U, 64 MiB shared
mapping, 48-byte quote written and validated field by field on both sides,
JDK 25, bounds checks disabled on both rings, 150M-message measured bursts,
8 runs per configuration (median, range):

| Ring | Throughput |
|---|---:|
| Jring, fixed stride | **64.58M msg/s** (63.92–66.22M) |
| Jring, variable length | 63.18M msg/s (61.64–63.75M) |
| Agrona 2.7.2 `OneToOneRingBuffer` | 60.16M msg/s (59.90–61.32M) |

Latency on a 1 MiB ring, every message timestamped:

| Scenario | Ring | p50 | p99 | p99.9 | max |
|---|---|---|---|---|---|
| **max rate** (n=3) | Jring fixed | **1.02 µs** | **2.05 µs** | 1.03 ms | 6.05 ms |
| | Agrona | 1.02 µs | 275 µs | 3.15 ms | 6.13 ms |
| paced 20M/s (n=3) | Jring fixed | 4.10 µs | **4.19 ms** | 7.34 ms | 7.74 ms |
| | Agrona | 4.10 µs | 34.60 ms | 37.75 ms | 38.31 ms |
| paced 10M/s (n=1) | Jring fixed | 6.14 µs | 3.15 ms | 7.34 ms | 7.78 ms |
| | Agrona | 6.14 µs | 26.21 ms | 29.36 ms | 29.92 ms |
| paced 1M/s (n=1) | Jring fixed | 76.80 µs | 104 µs | 2.10 ms | 2.79 ms |
| | Agrona | 76.80 µs | 2.10 ms | 4.19 ms | 4.79 ms |

How to read this honestly:

- At max rate the producer never waits, so this is the closest to true
  transit: **p50 1.02 µs** (the host's HPET timer floor, i.e. at or below the
  measurement resolution), **p99 ~2 µs**, with rare stalls in the p99.9/max.
  The producer stamps a 256-message batch with one clock read, so treat these
  percentiles as approximate.
- At paced rates the p50 is **the harness's 64-message pacing quantum**
  (64 ÷ rate), identical for both rings. It is not ring latency.
- The paced p99/p99.9/max are host scheduling and queueing tails on a shared
  4-vCPU VM, not ring cost, and they are not what this repository claims.
- n=3 medians for the two top rows; n=1 for the 1M/10M rows. A p99 from a
  single run on this host should be treated as illustrative only.

Caveats, because they matter: this is one shared 4-vCPU host, one payload size,
and the Agrona row is its ring wrapped over a mapping this project wrote
(Agrona ships no IPC wrapper). The throughput lead is single-digit; the tail
lead is large. None of it has been reproduced on a second machine.

## How jprof was used

The profiler is [jprof](https://github.com/davidtos/JProf) — a Linux
Java + eBPF profiler with JVMTI frame attribution, per-thread PMU counters,
off-CPU/futex tracking and `perf c2c` integration. It was the profiler used
throughout this work. This section is deliberately specific about what it
contributed and what it did not.

### The capture

Both JVMs were launched with the JVMTI agent so kernel samples resolve to Java
frames, and recorded as one two-PID session while the measured burst was
running:

```sh
jprof record --pids <producer-pid>,<consumer-pid> \
  --duration 6 --sample-hz 999 --db session.db
```

`jprof c2c --pids ...` was run separately for cache-line contention.

### What jprof showed

Per-process PMU, same 6 s window (fixed vs variable layout):

| Layout | process | cycles | instructions | IPC | branch misses |
|---|---|---:|---:|---:|---:|
| fixed stride | producer | 23.88B | 76.37B | **3.20** | 0.61M |
| fixed stride | consumer | 23.94B | 58.31B | **2.44** | 15.13M |
| variable | producer | 23.83B | 72.83B | 3.06 | 1.13M |
| variable | consumer | 23.86B | 54.79B | **2.30** | 16.75M |

Normalising by the messages processed in the window gives roughly **147
instructions per message in both layouts**, but **~60.4 cycles/msg for fixed
stride versus ~64.5 for variable**. Same instruction count, higher IPC. That is
the memory-level-parallelism explanation: fixed stride removes the
header → length → next-offset dependency, so the consumer stalls less. jprof
*confirmed* that mechanism; it did not invent the change.

It also made two things visible that a throughput number hides:

- **31% of consumer CPU samples were `clock_gettime`**, reached through the
  benchmark's `netDone`/deadline check — not ring code. That kept it out of the
  hot-path claim, and it is left in place because it acts as backoff.
- **All off-CPU samples were JVM-internal futex waits** (JIT/GC threads). In a
  spin run the application threads never park, so an empty producer→consumer
  handoff table is the correct result, not missing data.

### What jprof ruled out

- **False sharing / data-line contention.** `jprof c2c` reported
  `mappings_resolved=0` on this AMD host: every row was a JIT-code line, not a
  ring data line. So c2c could not adjudicate the contention question at all.
  That is a profiler limitation on this hardware, not a clean bill of health,
  and it is reported here as such.
- **`llc_misses`.** Unavailable on this AMD host (`perf_event_open` returns
  ENOENT). The `dtlb_*` counters are available, but on this machine
  `dtlb_loads` is a sub-event, not a denominator for all loads, so its ratio is
  not a TLB hit rate.

### What jprof did not do

It did not find the two changes that made this fast. Both came from reading the
protocol and from paired wall-clock runs:

1. **Release store instead of a volatile store.** The unsafe publish path used
   `Unsafe.putLongVolatile`, a full-fence store, for every commit. A record
   publication only needs a release store. Worth ~3.5%.
2. **Fixed-stride slots.** Every record occupies the same slot, so the consumer
   advances by a constant instead of reading each record's length first. Worth
   ~3.1% on its own, ~5.7% combined with the release store.

jprof's role was attribution and falsification — confirming the cycle/instruction
split and ruling out contention and LLC misses — not discovery. Claiming
otherwise would be dishonest.

### Operational notes

- `jprof record` needs `CAP_BPF`/`CAP_PERFMON`/`CAP_SYS_PTRACE`. A rebuild of
  the binary clears them; re-apply with `setcap`.
- `jprof doctor` can report PMU and c2c as available while `record` still fails
  on its first BPF load, because those probes use `perf_event_open`. That is a
  real readiness gap, not something to paper over.
- The benchmark harness and profiling scripts are intentionally not in this
  repository; it is the ring library only.

## The pieces

| File | Purpose |
|---|---|
| `IpcRing` | Creates/opens the mapping, validates the schema, owns the locks. |
| `RingProducer` | `claim` / `commit` / `abort`; one release store publishes a record. |
| `RingConsumer` | `next` / `awaitNext` (spin or futex park) / `read(handler, limit)` batch. |
| `RingLayout` | The 512-byte header and the 8-byte per-record header (`seq`/`len`/`type`). |
| `Futex` | FFM downcall for a blocking consumer. |
| `flyweight/` | `@Flyweight` annotations and the processor that generates views. |
| `RawMemory` | Optional unchecked access (`-Dipcring.unsafeAccess=true`). |

## Fast path

Two record layouts share the same header:

- **variable** (default): the consumer reads each record's length to find the
  next one.
- **fixed stride** (`IpcRing.createFixed(...)`): every record occupies the same
  slot, so the consumer advances by a constant and the next line load can be
  issued before the current record is parsed. It requires one maximum record
  size for the whole ring.

## Scope

SPSC only. There is no MPSC/MPMC, no fragmentation, and no flow control; those
are different designs. The ring is deliberately small: mapping, header, claim,
commit, batch read, park. If you need multiple producers or a larger messaging
stack, Agrona/Aeron are the mature options.
