"""Writes the pyarrow fixtures: files arrow-rs cannot produce.

    uv run --no-project --with pyarrow==26.0.1 python test/fixtures/pyarrow/gen.py test/fixtures/pyarrow

`bundle exec rake fixtures:pyarrow` runs exactly that and then rewrites
README.md from the files. The pyarrow version is pinned because another
release may encode the same values into different bytes.

Each file has one column, `c`. All but `ts_int96` and `map_dup_keys` matter
for their embedded `ARROW:schema`: it names an Arrow type (dictionary, large,
view, null) that a reader honouring it must support, while the Parquet schema
underneath is an ordinary one. parket ignores the embedded schema, so these
must read as plain strings, integers and nils.
"""

import sys

import pyarrow as pa
import pyarrow.parquet as pq

out = sys.argv[1]

# name -> (array, extra write_table arguments)
FIXTURES = {
    # What pandas writes for a categorical column.
    "dictionary_string": (pa.array(["a", "b", "a", None]).dictionary_encode(), {}),
    "dictionary_int": (pa.array([1, 2, 1, None]).dictionary_encode(), {}),
    "large_string": (pa.array(["a", None, "ccc"], pa.large_string()), {}),
    "string_view": (pa.array(["a", None, "ccc"], pa.string_view()), {}),
    # INT96 is the legacy Impala/Spark timestamp: nanoseconds of the day plus
    # a Julian day. Rows: 2023-11-14 22:13:20.000000001, null, the epoch, and
    # one nanosecond before it.
    "ts_int96": (
        pa.array([1_700_000_000_000_000_001, None, 0, -1], pa.timestamp("ns")),
        {"use_deprecated_int96_timestamps": True},
    ),
    # One map holding the key "k" twice; the last value wins.
    "map_dup_keys": (pa.array([[("k", "a"), ("k", "b")]], pa.map_(pa.string(), pa.string())), {}),
    "null_type": (pa.array([None, None], pa.null()), {}),
}

for name, (array, options) in FIXTURES.items():
    table = pa.table({"c": array})
    path = f"{out}/{name}.parquet"
    pq.write_table(table, path, **options)
    # pyarrow restores most of the embedded schema but reads an integer
    # dictionary back as plain integers, so compare values, not types.
    read = pq.read_table(path).column("c")
    if not read.equals(table.column("c").cast(read.type)):
        sys.exit(f"{path} does not read back as written")
    print(f"{name}.parquet: {table.schema.field('c').type}")
