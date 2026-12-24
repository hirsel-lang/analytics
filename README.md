# Hirsel analytics

`hirsel.ai/analytics@3.0.0` captures typed events in per-task buffers and writes
flat Parquet files through `hirsel.ai/parquet`. Read completed files with
DuckDB, PyArrow or `hirsel.ai/parquet`.

## Capture and drain

Declare a record with a derived codec and pass its witness at startup.

```hirsel
type Request: codec {
    tenant: u64,
    latency_us: i64,
    cached: Option[bool],
    finished: analytics.Micros,
}

fn tenant(row: Request) -> u64 { row.tenant }

fn record(c: Clock, directory: Dir, seed: u64) -> analytics.Stats waits {
    let config = analytics.spec("requests", seed, tenant)
    let (take owner, take output) =
        result.unwrap(analytics.new(take config, c, std.codec.of()))
    let mut table = take owner
    {
        let mut h = result.unwrap(analytics.handle(mut table))
        analytics.emit(mut h, Request(tenant: 7, latency_us: 140, cached: Some(true),
            finished: analytics.Micros(unix_micros: 1700000000000000)))
    }
    analytics.stop(take table, 3000)
    analytics.drain(take output, scoped fn(key: String, take body: Bytes)
        -> (analytics.Put, Bytes) waits {
        analytics.sink.to_dir(directory, key, take body)
    })
}
```

A serving program moves each `Handle` into its emitting task and runs the
`Drain` in a writer task with enough room for the writer and sink.
`analytics.handle_bytes` prices the precharged handle, `table_bytes` prices the
transport after schema planning, and `drain_bytes` gives the writer's suggested
grant before any separate sink grants. An archive binding to this package
covers the directory and S3 sinks and their dependencies. Declare the ceiling
`[Dir, Clock, Random, Net, Tasks, Secret, Cred]`. Each program supplies only
the capabilities used by its entry point.

Use a distinct seed for each writer sharing a destination prefix. The drain
writes `<name>/dt=YYYY-MM-DD/hour=HH/<seed>-<seq>.parquet`, with both numbers
formatted as sixteen lower-case hex digits. A file holds only rows from its
named UTC hour. A timestamp outside UTC years 0000–9999 counts as lost at
publication.

`emit` reads the monotonic clock against the startup wall-clock anchor. Use
`emit_at` to supply a signed UTC microsecond timestamp and avoid that read.
Both append without waiting or admitting storage. A steady-state call whose
row fits the current batch and is below the flush age makes zero channel
events. Rotation happens at most once per call, with at most two channel events
from polling the return queue and offering a full batch. A local spare avoids
the poll. A full or aged batch can rotate, and `flush(mut h)` forces a rotation
of a nonempty batch. When no spare returns, the producer thins its own buffer.
A key function must be total, non-allocating and non-waiting. A failure inside
that function propagates to its caller. Use `analytics.hash` for a borrowed
string hash.

A handle flushes itself through `flush` or its finalizer, including when its
task is cancelled. `stop` consumes the table and signals the drain to finish
already sent buffers up to the grace deadline. Flush or drop active handles
before stopping to include their rows. Once the drain closes the receiver, a
late handle's next flush counts its stranded rows and weight in
`handle_stats`. `watch` and `stats` read totals that reached the drain. A
callback controls how long its own sink operation waits.

## Schemas and files

Capture supports fixed-width `bool`, signed and unsigned 8–64-bit integers,
`f32`, `f64`, `Micros`, and `Option` of these types. `Micros` is recognized by
its one-field `unix_micros: i64` shape. Use the codec derived for the row type.
Reserved names beginning with `_`, other nested records and unsupported field
types return a schema refusal. The planner recognizes `String` and `Bytes`
columns, including optional values. Opening a producer with either returns
`BoundedCodecUnavailable` on the pinned toolchain because its whole-value
encoder cannot check an encoded length or write within a declared cap.

Each integer field is a signed or unsigned 64-bit column, `f32` widens to
DOUBLE and `Micros` is a UTC microsecond timestamp. `hirsel.ai/parquet` writes
the files. `compression` defaults to `Zstd(3)`. To choose another
`parquet.Compression`, such as `Uncompressed`, depend on `hirsel.ai/parquet@2`
directly.

`analytics.sink.to_dir` creates the partition directories and atomically
replaces the final basename, so a reused seed replaces the earlier file of the
same name. It refuses a partition reached through a symbolic link.
`analytics.sink.to_object` uses conditional PUT. On `Exists` it binds the size
and strong ETag from HEAD, sends `If-Match` on every range and checks a
streamed SHA-256 digest before acknowledging. An uncertain PUT is retried until
the drain deadline. If it is still unresolved then, its rows count as lost
although the object may exist. Keep the dataset prefix immutable.

## Query sampled rows

`_sample_interval` is the inverse admission probability. The table samples
within each handle and window. Keys that hash to the same sampler slot share a
budget. Thinning independently keeps each frame with probability one half and
doubles the retained weight. A dropped frame at the weight cap or after a
failed publication contributes to `lost_rows` and `lost_weight`. Interpret
estimates with these loss counters.

```sql
SELECT tenant,
       SUM(_sample_interval) AS requests,
       SUM(CAST(latency_us AS HUGEINT) * _sample_interval) AS total_latency_us
FROM read_parquet('requests/dt=*/*/*.parquet', hive_partitioning = true,
                  union_by_name = true)
GROUP BY tenant;
```

Add nullable columns under new names as the dataset evolves. Keep the type and
meaning of an existing name stable.

## Verification

```sh
hirsel test . --all --locked --rerun --test-timeout 300 -j 2 --grant Tasks --grant Fs \
    --filter /schema_laws/ --filter /sample/ --filter /analytics/ \
    --filter /sink_laws/dir_sink --filter /sink_laws/object_sink --filter /sink_laws/acknowledged_files
hirsel test . --all --locked --rerun --test-timeout 300 --grant Tasks --grant Fs \
    --fixture fixtures=fixtures \
    --exact hirsel.ai/analytics@3/sink_laws/pinned_parquet_ranges_match_full_read
```

The PyArrow fixture law runs alone because a bound fixture replaces every test `Dir`.

`tools/bench` times capture and drain with this checkout's sources:

```sh
hirsel run tools/bench --release
```

The interop job in [laws.yml](.github/workflows/laws.yml) packs the package,
binds the archive to a copy of `tools/interop` with `hirsel add`, emits the
fixture natively and checks it with the pinned readers:

```sh
python -m pip install --require-hashes -r tools/interop/requirements.txt
python -I tools/interop/verify.py interop-out
```

The fixture captures typed rows through a fresh consumer of the packed
package. Both readers check its values, schema, UTC partition and weighted SQL.
A second capture sends 22,000 events over thirty hours, some three hours late
and some twice, into more files than the process may hold handles. The third
sends them to a 512 KB volume at `interop-out/full`, which fills. `verify.py`
derives every row from the same formulas and checks that each acknowledged file
is whole and that stored and lost rows add up to those sent.

The disk law fails each operation of a small capture in turn, then cuts power.
Every acknowledged file must still be present and complete.

`hirsel.ai/parquet` carries the format-level and interop checks for the files
themselves.

The range law uploads `fixtures/events.parquet` to a simulated S3 bucket.
PyArrow wrote four uncompressed groups with a 1 KiB payload per row between
the projected columns. The law checks typed results against the full read,
then matches each staged span to a conditional GET, its Content-Range and
the returned bytes. Each query repeats on a warm cache without another GET.

| Predicate | Rows | Cold GETs | Body bytes |
|---|---:|---:|---:|
| `id < 3` | 3 | 5 | 1,874 |
| `value = 7` | 4 | 11 | 3,680 |
| `id >= 0` | 128 | 11 | 3,680 |
| `id >= 128` | 0 | 3 | 1,272 |
