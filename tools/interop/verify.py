"""Check an analytics capture with DuckDB and PyArrow."""

import collections
import datetime as dt
import sys
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)


def check_range_fixture():
    path = Path(__file__).resolve().parents[2] / "fixtures/events.parquet"
    file = pq.ParquetFile(path)
    assert file.num_row_groups == 4 and file.metadata.serialized_size == 1260
    rows = file.read().to_pylist()
    assert rows == [
        {"id": i, "payload": bytes([i]) * 1024, "value": i % 32}
        for i in range(128)
    ]
    for n in range(4):
        group = file.metadata.row_group(n)
        assert group.num_rows == 32
        assert [group.column(i).total_compressed_size for i in range(3)] == [301, 32919, 301]
    print("range fixture: full read matches the typed rows and projected chunk sizes")


def check_typed_capture(root):
    expected_path = root / "typed/dt=1969-12-31/hour=23"
    (path,) = list(expected_path.glob("*.parquet"))
    assert path.name == "000000000000000f-0000000000000000.parquet"
    timestamp = pa.timestamp("us", tz="UTC")
    names_and_types = [
        ("_time", timestamp), ("_sample_interval", pa.uint64()),
        *((name, pa.int64()) for name in ("tiny", "narrow", "small", "signed")),
        *((name, pa.uint64()) for name in ("byte", "count", "code", "large")),
        ("ratio", pa.float64()), ("value", pa.float64()), ("flag", pa.bool_()),
        ("when", timestamp), ("optional", pa.uint64()),
    ]
    parquet = pq.ParquetFile(path)
    assert parquet.schema_arrow.remove_metadata() == pa.schema([
        pa.field(name, kind, nullable=name == "optional") for name, kind in names_and_types
    ])
    expected = [
        (EPOCH + dt.timedelta(microseconds=-100 + i), 1, -7 + i, -32760, -200001,
         -9000000000, 255, 65000, 4000000000, 2**64 - 1 - i, 0.25 + i, i * 0.5,
         i % 2 == 0, EPOCH + dt.timedelta(microseconds=-1 - i), None if i == 1 else i)
        for i in range(3)
    ]
    columns = [name for name, _ in names_and_types]
    assert [tuple(row[name] for name in columns) for row in parquet.read().to_pylist()] == expected
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    assert con.from_parquet(str(path), hive_partitioning=False).fetchall() == expected
    assert con.execute(
        "SELECT dt, hour, SUM(_sample_interval), SUM(tiny * _sample_interval) "
        "FROM read_parquet(?, hive_partitioning=true) GROUP BY dt, hour", [str(path)]
    ).fetchall() == [(dt.date(1969, 12, 31), 23, 3, -18)]
    footer = parquet.metadata.metadata
    assert footer[b"analytics.rows"] == b"3" and footer[b"analytics.weight"] == b"3"
    print("typed capture: derived fixed-width values, UTC partition and weighted SQL agree")


def sent_events():
    """The rows tools/interop/main.hirsel emits, from the same formulas."""
    start = int(dt.datetime(2024, 2, 29, 1, tzinfo=dt.timezone.utc).timestamp()) * 1_000_000
    order = [*range(20000), *range(0, 20000, 10)]
    return collections.Counter(
        (start + i * 5_400_000 - (i % 100 == 99) * 10_800_000_000, i, (i + 1) * 6364136223846793005 % 2**64) for i in order
    )


def stored_events(root):
    """Each file's rows by both readers, checked against the hour in its path."""
    con = duckdb.connect()
    stored = collections.Counter()
    paths = sorted((root / "events").glob("dt=*/hour=*/*.parquet"))
    for path in paths:
        table = pq.read_table(path, partitioning=None)
        assert table["_sample_interval"].unique().to_pylist() == [1]
        columns = [table["_time"].cast(pa.int64()), table["id"], table["noise"]]
        rows = list(zip(*(column.to_pylist() for column in columns)))
        assert con.execute(
            "SELECT epoch_us(_time), id, noise FROM read_parquet(?, hive_partitioning=false)",
            [str(path)],
        ).fetchall() == rows
        for micros, number, noise in rows:
            when = EPOCH + dt.timedelta(microseconds=micros)
            assert path.parts[-3:-1] == (f"dt={when:%Y-%m-%d}", f"hour={when:%H}")
            stored[micros, number, noise] += 1
    return stored, len(paths)


def check_events(root):
    sent = sent_events()
    whole, short = (
        tuple(map(int, line.split())) for line in (root / "stats").read_text().splitlines()
    )
    stored, files = stored_events(root)
    assert stored == sent
    assert whole == (22000, 0, files)
    print(f"events: {files} files hold every late and repeated row once per send")

    stored, files = stored_events(root / "full")
    rows, lost, acknowledged = short
    assert files == acknowledged > 0 and lost > 0
    assert stored <= sent and stored.total() == rows == 22000 - lost
    left = [p for p in (root / "full").rglob("*") if p.is_file() and p.suffix != ".parquet"]
    assert left == []
    print(f"full disk: {files} acknowledged files are whole and {lost} rows are counted lost")


if __name__ == "__main__":
    check_range_fixture()
    check_typed_capture(Path(sys.argv[1]))
    check_events(Path(sys.argv[1]))
