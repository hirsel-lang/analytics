"""Check an analytics capture with DuckDB and PyArrow."""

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


if __name__ == "__main__":
    check_range_fixture()
    check_typed_capture(Path(sys.argv[1]))
