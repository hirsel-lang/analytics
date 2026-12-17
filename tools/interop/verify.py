"""Check the packed Hirsel writer with two readers and an independent page walk."""

import datetime as dt
import math
import struct
import sys
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import zstandard as zstd
from thrift.Thrift import TType
from thrift.protocol.TCompactProtocol import TCompactProtocol
from thrift.transport.TTransport import TMemoryBuffer

EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
FIELDS = (
    ("event_us", "event_alt", pa.timestamp("us", tz="UTC"), "TIMESTAMP WITH TIME ZONE"),
    ("u", "u_alt", pa.uint64(), "UBIGINT"),
    ("i", "i_alt", pa.int64(), "BIGINT"),
    ("x", "x_alt", pa.float64(), "DOUBLE"),
    ("truth", "truth_alt", pa.bool_(), "BOOLEAN"),
    ("label", "label_alt", pa.string(), "VARCHAR"),
    ("blob", "blob_alt", pa.binary(), "BLOB"),
)
SCHEMA = pa.schema(
    [pa.field(name, kind, nullable=index == 1)
     for required, optional, kind, _ in FIELDS
     for index, name in enumerate((required, optional))]
    + [pa.field("all_null", pa.int64())]
)


def reference(i):
    special = (-0.0, 0.0, math.inf, -math.inf, math.nan)
    real = special[i] if i < len(special) else (i / 2 if i < 65 else 0.0)
    values = (
        EPOCH + dt.timedelta(microseconds=i - 100),
        2**64 - 1 - i,
        i,
        real,
        i % 3 == 0,
        "" if i % 3 == 0 else "海",
        bytes([i]) * 18000,
    )
    out = {"all_null": None}
    for (name, optional, _, _), value in zip(FIELDS, values, strict=True):
        out[name] = value
        out[optional] = None if i % 2 else (b"\x00\xff" if name == "blob" else value)
    return out


def assert_value(actual, expected, context):
    if isinstance(expected, float) and math.isnan(expected):
        assert isinstance(actual, float) and math.isnan(actual), context
    elif isinstance(expected, float) and expected == 0.0:
        assert actual == 0.0, context
        assert math.copysign(1, actual) == math.copysign(1, expected), context
    else:
        assert actual == expected, context


def read_value(protocol, kind):
    match kind:
        case TType.BOOL:
            return protocol.readBool()
        case TType.BYTE:
            return protocol.readByte()
        case TType.I16:
            return protocol.readI16()
        case TType.I32:
            return protocol.readI32()
        case TType.I64:
            return protocol.readI64()
        case TType.STRING:
            return protocol.readBinary()
        case TType.STRUCT:
            return read_struct(protocol)
        case TType.LIST:
            element, count = protocol.readListBegin()
            values = [read_value(protocol, element) for _ in range(count)]
            protocol.readListEnd()
            return values
        case _:
            raise AssertionError(f"unexpected Thrift type {kind}")


def read_struct(protocol):
    protocol.readStructBegin()
    fields = {}
    while True:
        _, kind, tag = protocol.readFieldBegin()
        if kind == TType.STOP:
            break
        assert tag not in fields
        fields[tag] = read_value(protocol, kind)
        protocol.readFieldEnd()
    protocol.readStructEnd()
    return fields


def decode_struct(data):
    transport = TMemoryBuffer(data)
    obj = read_struct(TCompactProtocol(transport))
    return obj, transport.cstringio_buf.tell()


def check_pages(path, compressed):
    data = path.read_bytes()
    assert data[:4] == data[-4:] == b"PAR1"
    footer_len = struct.unpack_from("<I", data, len(data) - 8)[0]
    footer_at = len(data) - 8 - footer_len
    assert footer_at > 4
    footer, used = decode_struct(data[footer_at:-8])
    assert used == footer_len
    assert footer[1] == 1 and footer[3] == 130
    assert footer[7] == [{1: {}}] * len(SCHEMA), "missing TYPE_ORDER"
    position = 4
    for group_index, group in enumerate(footer[4]):
        assert group[3] == 65
        uncompressed_group = compressed_group = 0
        for field, chunk in zip(SCHEMA, group[1], strict=True):
            column = chunk[3]
            assert column[3] == [field.name.encode()]
            assert column[4] == (6 if compressed else 0)
            assert column[5] == 65
            assert position == column.get(11, column[9])
            start = position
            uncompressed_chunk = page_rows = pages = 0
            while position < start + column[7]:
                header, header_len = decode_struct(data[position:position + 128])
                end = position + header_len + header[3]
                assert end <= footer_at
                payload = data[position + header_len:end]
                if compressed:
                    frame = zstd.get_frame_parameters(payload)
                    assert frame.has_checksum, (path, group_index, field.name)
                    assert frame.window_size <= 1 << 18, (path, group_index, field.name)
                    payload = zstd.ZstdDecompressor().decompress(payload)
                assert len(payload) == header[2]
                uncompressed_chunk += header_len + len(payload)
                if header[1] == 2:
                    assert position == start == column[11] < column[9]
                    assert header[7][1] > 0 and header[7][2] == 0
                else:
                    assert header[1] == 0 and 5 in header
                    assert header[5][2] == (8 if 11 in column else 0)
                    assert header[5][3] == header[5][4] == 3
                    if pages == 0:
                        assert position == column[9]
                    page_rows += header[5][1]
                    pages += 1
                position = end
            assert page_rows == 65
            assert position - start == column[7]
            assert uncompressed_chunk == column[6]
            uncompressed_group += uncompressed_chunk
            compressed_group += column[7]

            if field.name == "blob":
                assert pages >= 2 and 11 not in column, "large unique values need multiple PLAIN pages"
            if field.name in {"label", "blob_alt"}:
                assert 11 in column, "repeated and singleton values must use a dictionary"
            stats = column[12]
            if group_index == 1 and field.name == "x":
                assert stats[6] == struct.pack("<d", -0.0)
                assert stats[5] == struct.pack("<d", 0.0)
            if field.name == "all_null":
                assert stats == {3: 65}
        assert group[2] == uncompressed_group and group[6] == compressed_group
    assert position == footer_at


def check_reader_stats(path, metadata, rows, connection, compressed):
    reader_rows = connection.execute(
        "SELECT row_group_id, path_in_schema, stats_null_count, "
        "stats_min_value, stats_max_value, compression, encodings "
        "FROM parquet_metadata(?) ORDER BY row_group_id, column_id", [str(path)]
    ).fetchall()
    assert len(reader_rows) == 2 * len(SCHEMA)
    for g in range(2):
        for i, field in enumerate(SCHEMA):
            col = metadata.row_group(g).column(i)
            stats = col.statistics
            values = [r[field.name] for r in rows[g * 65:(g + 1) * 65]]
            nulls = values.count(None)
            expected_codec = "ZSTD" if compressed else "UNCOMPRESSED"
            dg, name, dn, dmin, dmax, codec, enc = reader_rows[g * len(SCHEMA) + i]
            assert (dg, name, dn, codec) == (g, field.name, nulls, expected_codec)
            assert stats.null_count == nulls and col.compression == expected_codec
            assert ("RLE_DICTIONARY" in enc) == ("RLE_DICTIONARY" in col.encodings)
            ordered = [v for v in values if v is not None
                       and not (isinstance(v, float) and math.isnan(v))]
            if not ordered or field.name == "blob":
                assert not stats.has_min_max
                assert dmin is None and dmax is None
                continue
            low, high = min(ordered), max(ordered)
            if isinstance(low, float):
                low = -0.0 if low == 0.0 else low
                high = 0.0 if high == 0.0 else high
            assert_value(stats.min, low, (path, g, field.name, "min"))
            assert_value(stats.max, high, (path, g, field.name, "max"))
            for raw, expected in ((dmin, low), (dmax, high)):
                # DuckDB's finite numeric statistics omit infinite bounds.
                if isinstance(expected, float) and math.isinf(expected):
                    assert raw is None
                    continue
                assert raw is not None
                cast = connection.execute(
                    f"SELECT CAST(? AS {duck_type(field.name)})", [raw]
                ).fetchone()[0]
                assert_value(cast, expected, (path, g, field.name, "DuckDB bound"))


def duck_type(name):
    return next((kind for required, optional, _, kind in FIELDS if name in (required, optional)),
                "BIGINT")


def verify(path, compressed):
    expected = [reference(i) for i in range(130)]
    parquet = pq.ParquetFile(path)
    assert parquet.schema_arrow.remove_metadata() == SCHEMA
    assert parquet.metadata.metadata[b"analytics.fixture"] == b"flat"
    assert parquet.metadata.num_row_groups == 2 and parquet.metadata.num_rows == len(expected)
    arrow = parquet.read().to_pylist()
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    relation = connection.from_parquet(str(path))
    assert relation.columns == SCHEMA.names
    assert list(map(str, relation.types)) == [duck_type(name) for name in SCHEMA.names]
    duck = [dict(zip(SCHEMA.names, row, strict=True)) for row in relation.fetchall()]
    assert len(arrow) == len(duck) == len(expected)
    for source in (arrow, duck):
        for index, (actual, goal) in enumerate(zip(source, expected, strict=True)):
            for name in SCHEMA.names:
                assert_value(actual[name], goal[name], (path, index, name))

    check_reader_stats(path, parquet.metadata, expected, connection, compressed)
    dataset = ds.dataset(path, format="parquet")
    expressions = [
        ("i BETWEEN 67 AND 95", (ds.field("i") >= 67) & (ds.field("i") <= 95),
         lambda r: 67 <= r["i"] <= 95),
        ("label = ''", ds.field("label") == "", lambda r: r["label"] == ""),
        ("x_alt IS NULL", ds.field("x_alt").is_null(), lambda r: r["x_alt"] is None),
        ("u > 18446744073709551600", ds.field("u") > pa.scalar(18446744073709551600, pa.uint64()),
         lambda r: r["u"] > 18446744073709551600),
        ("event_us < TIMESTAMPTZ '1970-01-01 00:00:00+00'", ds.field("event_us") < EPOCH,
         lambda r: r["event_us"] < EPOCH),
    ]
    for sql, expression, oracle in expressions:
        ids = [r["i"] for r in expected if oracle(r)]
        assert dataset.to_table(columns=["i"], filter=expression)["i"].to_pylist() == ids
        assert [row[0] for row in relation.filter(sql).project("i").order("i").fetchall()] == ids
    fragment = next(dataset.get_fragments())
    groups = fragment.split_by_row_group(filter=expressions[0][1])
    assert [item.row_groups[0].id for item in groups] == [1], "range filter did not prune group 0"
    check_pages(path, compressed)
    print(f"{path.name}: 130 rows, 2 groups, values, statistics, pages and predicates agree")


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


def data_page_payload(path, column_index, compressed):
    data = path.read_bytes()
    parquet = pq.ParquetFile(path)
    column = parquet.metadata.row_group(0).column(column_index)
    position = column.data_page_offset
    header, used = decode_struct(data[position:position + 128])
    assert header[1] == 0
    payload = data[position + used:position + used + header[3]]
    if compressed:
        payload = zstd.ZstdDecompressor().decompress(payload)
    assert len(payload) == header[2]
    return header, payload


def check_hybrid(path, compressed):
    expected = [{"run": (i // 512) % 2,
                 "run_alt": None if i % 16 == 15 else (i // 512) % 2}
                for i in range(1024)]
    parquet = pq.ParquetFile(path)
    assert parquet.metadata.num_row_groups == 1 and parquet.metadata.num_rows == 1024
    assert parquet.read().to_pylist() == expected
    connection = duckdb.connect()
    rows = connection.execute("SELECT run, run_alt FROM read_parquet(?)", [str(path)]).fetchall()
    assert rows == [(row["run"], row["run_alt"]) for row in expected]
    for column_index in range(2):
        column = parquet.metadata.row_group(0).column(column_index)
        assert column.compression == ("ZSTD" if compressed else "UNCOMPRESSED")
        assert "RLE_DICTIONARY" in column.encodings
    _, payload = data_page_payload(path, 0, compressed)
    assert payload == b"\x01\x80\x08\x00\x80\x08\x01"
    print(f"{path.name}: 1024 rows decode in both readers and the required column uses two repeated runs")


def check_zstd_levels(root):
    expected = [{"value": i // 4} for i in range(8)]
    for level in range(1, 20):
        path = root / f"zstd-level-{level}.parquet"
        parquet = pq.ParquetFile(path)
        assert parquet.metadata.num_row_groups == 1 and parquet.metadata.num_rows == 8
        assert parquet.metadata.row_group(0).column(0).compression == "ZSTD"
        assert parquet.read().to_pylist() == expected
        connection = duckdb.connect()
        assert connection.execute("SELECT value FROM read_parquet(?)", [str(path)]).fetchall() == [
            (row["value"],) for row in expected
        ]
    print("zstd levels 1..19: every nonempty group decodes in DuckDB and PyArrow")


if __name__ == "__main__":
    root = Path(sys.argv[1])
    files = {path.name for path in root.glob("*.parquet")}
    assert files == {
        "plain.parquet", "zstd.parquet", "zstd-wide-input.parquet", "hybrid.parquet",
        "hybrid-zstd.parquet", *{f"zstd-level-{level}.parquet" for level in range(1, 20)}
    }, files
    verify(root / "plain.parquet", compressed=False)
    verify(root / "zstd.parquet", compressed=True)
    verify(root / "zstd-wide-input.parquet", compressed=True)
    check_hybrid(root / "hybrid.parquet", compressed=False)
    check_hybrid(root / "hybrid-zstd.parquet", compressed=True)
    check_zstd_levels(root)
    check_typed_capture(root)
