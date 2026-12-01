"""Reads Parquet files with DuckDB and pyarrow and prints what each saw as JSON.

For the interop tests, which compare what parket wrote, or what its reader
returned, with what two other engines read. test/interop_helper.rb is the
Ruby side: it runs this file under uv with both engines pinned, and with
`python -I`, so that no file of the working directory can stand in for a
module of the standard library.

By hand, with the versions that test/interop_helper.rb pins:

    uv run --no-project --python 3.12 --with duckdb==X --with pyarrow==Y \\
      python -I test/interop/read.py [options] FILE...

    --column NAME   only this top-level column; may be repeated
    --offset N      skip the first N rows (default 0)
    --limit N       at most N rows of values; 0 for none (default: all)
    --where SQL     a DuckDB predicate: report how many row groups a scan
                    with it reads; may be repeated
    --time-zone Z   the time zone of the DuckDB session (default Asia/Taipei)
    --request FILE  read the request from FILE, or from stdin for "-", as
                    JSON, in place of the options above:
                    {"time_zone": Z, "files": [{"path": P, "columns": [NAME],
                    "offset": N, "limit": N, "where": [SQL]}],
                    "datasets": [{"path": DIRECTORY, "columns": [NAME],
                    "limit": N, "where": [SQL]}]}
                    Everything but "path" may be left out. One process then
                    reads any number of files, each with its own options,
                    and any number of datasets: directories of files in the
                    hive layout, `payments/month=2026-03/part0.parquet`,
                    read as one table.

Exit status: 0 with the document; 64 for a request this script does not
understand and 70 for a failure of its own, each with the reason on stderr.
Any other status means that Python did not get as far as this script, which
is how the Ruby side tells a missing engine from a broken reader.

Output, one JSON document on stdout:

    {"versions": {"python": V, "duckdb": V, "pyarrow": V},
     "time_zone": Z,
     "files": [{"path": P, "duckdb": ENGINE, "pyarrow": ENGINE}],
     "datasets": [{"path": P, "duckdb": DATASET, "pyarrow": DATASET}]}

ENGINE is {"error": TEXT} if the engine could not read the file, with the
class and the first line of its message. Otherwise:

    num_rows, num_row_groups, created_by, format_version
        from the footer, as the engine reports them: format_version is an
        integer in DuckDB and a string such as "1.0" in pyarrow.
    columns
        one object per top-level column, or per selected one, in file order:
        name      the engine's name for it (DuckDB renames a repeated name)
        type      the engine's type, as it prints it: "DECIMAL(12,2)",
                  "timestamp[us, tz=UTC]"
        nullable  whether the file declares the column OPTIONAL. DuckDB's
                  DESCRIBE says YES for every column, so for DuckDB this is
                  the repetition that its parquet_schema() reports.
        kind      how the values are rendered, see below; null for a type
                  this script has no exact rendering of (lists, maps,
                  structs, intervals)
        unit      for the kinds time and timestamp: "s", "ms", "us" or "ns",
                  the unit of the engine's type and of the integers in
                  `values`. It need not be the unit of the file: DuckDB
                  reads a millisecond column as microseconds.
    values
        one array per column of `columns`, each with one entry per row from
        `offset` on, `limit` at most. An array is null for a column whose
        kind is null.
    metadata
        the key-value metadata of the footer as an object, "ARROW:schema"
        included if the file has it. Both engines give "" for a key that
        has no value.
    row_groups
        [{"num_rows": N, "columns": [CHUNK]}], with one CHUNK per leaf of
        the selected columns: path, physical_type, num_values, compression,
        encodings (an array), null_count, distinct_count, and
        - min and max, rendered like a value of the column, or null where
          the engine reports none. pyarrow reports none for the FLOAT and
          DOUBLE chunks of a file that arrow-rs 60 wrote, whose footer
          declares an order for them that pyarrow 26 does not know;
        - in DuckDB also min_text and max_text, the text DuckDB prints for
          them, and min_exact and max_exact. Its min and max are that text
          read back as a value of the column, so they are null as well
          where DuckDB prints a bound that it does not read: the first day
          of its calendar, and a bound inside a list or a struct. It prints
          no bound for a FLOAT or DOUBLE chunk whose bound is an infinity.
        Everything is as the engine names it. The path of a leaf inside a
        list or a struct is joined by "." in pyarrow and by ", " in DuckDB,
        and pyarrow's name for the LZ4_RAW codec is "LZ4".
    prune (DuckDB only)
        one object per predicate: {"where": SQL, "row_groups_scanned": N,
        "row_groups_total": N, "rows_scanned": N, "bytes_read": N,
        "rows_matched": N, "row_numbers": [N], "plan": NAME}. See `pruned`
        for where the numbers come from.

DATASET is {"error": TEXT} as well, or what the engine made of every file
under the directory, read as one table with the keys of the directory
names as columns:

    files
        [{"path": P, "num_rows": N, "num_row_groups": N}], the files in the
        order of their paths, which are relative to the directory.
    num_rows
        of all the files.
    columns
        as for a file, the columns of the files first and then those of the
        directory names, each with "partition": true or false. Without
        "nullable": a directory name is not declared. pyarrow reads a
        UUID column of a dataset as its sixteen bytes, where it reads that
        of a file as a UUID.
    values
        one array per column, the rows of the first file first, each file
        in its own order, `limit` rows at most.
    prune (DuckDB only)
        as for a file, with "files_read" and "files_total" besides, with
        "row_groups_to_scan", the row groups of the files that DuckDB did
        not rule out by their directory names, where "row_groups_total"
        counts those of every file, and with "row_numbers" as an object of
        path to the rows of that file.

How a value is rendered, by kind. The point of each is that nothing is
rounded and nothing depends on a time zone or a locale. A null is null.

    boolean    true or false
    integer    a JSON integer, of any size
    float      16 hexadecimal digits: the IEEE 754 double, most significant
               byte first, so that -0.0, the infinities and the last digit
               all survive. A float32 or float16 is widened first, which is
               exact. Every NaN is "7ff8000000000000".
    decimal    a string in plain notation with exactly `scale` digits after
               the point: "-0.01", "42" at scale 0
    string     the string
    binary     lowercase hexadecimal, two digits per byte
    uuid       the 36 characters, lowercase
    date       days since 1970-01-01, an integer
    time       an integer count of `unit` since midnight
    timestamp  an integer count of `unit` since 1970-01-01 00:00:00: since
               that instant in UTC for a column of instants, and of the
               wall-clock reading for one without a zone
    null       null (a column of the Null type)

DuckDB has no value for four integers, which it reads as infinities: a
timestamp of i64::MAX or i64::MIN + 1 and a date of i32::MAX or
i32::MIN + 1. Those are rendered as the strings "infinity" and "-infinity",
and never as null, which is what DuckDB's own epoch functions return for
them.
"""

import argparse
import json
import os
import re
import struct
import sys
import traceback

import duckdb
import pyarrow as pa
import pyarrow.dataset as pa_dataset
import pyarrow.parquet as pq

# Away from UTC on purpose. A mistake that moves an instant by the offset of
# the session, in a query or in this script, then shows as a wrong number
# instead of passing because the offset happened to be zero.
DEFAULT_TIME_ZONE = "Asia/Taipei"

NAN = "7ff8000000000000"


def float_hex(value):
    if value is None:
        return None
    if value != value:
        return NAN
    return struct.pack(">d", value).hex()


def decimal_text(unscaled, scale):
    """Plain notation from the unscaled integer, by integer arithmetic alone.

    Not through Python's Decimal arithmetic, whose default context rounds to
    28 digits, and not through its str() or Arrow's cast to string, which
    both switch to scientific notation ("1E-10").
    """
    digits = str(abs(unscaled)).rjust(scale + 1, "0")
    sign = "-" if unscaled < 0 else ""
    if scale == 0:
        return sign + digits
    return f"{sign}{digits[:-scale]}.{digits[-scale:]}"


def quoted(text):
    return "'" + text.replace("'", "''") + "'"


def identifier(name):
    return '"' + name.replace('"', '""') + '"'


def first_line(error):
    lines = str(error).strip().splitlines()
    return f"{type(error).__name__}: {lines[0] if lines else ''}"


def selection(names, wanted, path):
    """The positions of the wanted top-level columns, in file order.

    +names+ are the names in the file. A name the file has twice selects
    both columns.
    """
    if wanted is None:
        return list(range(len(names)))
    missing = [name for name in wanted if name not in names]
    if missing:
        raise ValueError(f"no column {missing[0]!r} in {path}; it has {names!r}")
    return [position for position, name in enumerate(names) if name in wanted]


# --------------------------------------------------------------------------
# DuckDB
# --------------------------------------------------------------------------

DUCKDB_INTEGERS = {
    "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT",
    "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
}

# DuckDB type -> (unit, the function that counts in that unit).
DUCKDB_TIMESTAMPS = {
    "TIMESTAMP_S": ("s", "epoch"),
    "TIMESTAMP_MS": ("ms", "epoch_ms"),
    "TIMESTAMP": ("us", "epoch_us"),
    "TIMESTAMP_NS": ("ns", "epoch_ns"),
    "TIMESTAMP WITH TIME ZONE": ("us", "epoch_us"),
    "TIMESTAMPTZ_NS": ("ns", "epoch_ns"),
}

DUCKDB_TIMES = {
    "TIME": ("us", "epoch_us"),
    "TIME WITH TIME ZONE": ("us", "epoch_us"),
    "TIME_NS": ("ns", "epoch_ns"),
}

PLAIN_DECIMAL = re.compile(r"-?[0-9]+(\.[0-9]+)?\Z")
# What DuckDB prints for a decimal whose scale is its precision, which has
# no digit before the point: ".5" and "-.5".
BARE_FRACTION = re.compile(r"\A(-?)(\.[0-9]+)\Z")
INFINITIES = ("infinity", "-infinity")


def count_or_infinity(text):
    if text is None or text in INFINITIES:
        return text
    return int(text)


def checked_decimal(scale):
    def check(text):
        if text is None:
            return None
        text = BARE_FRACTION.sub(r"\g<1>0\g<2>", text)
        # DuckDB prints a decimal in plain notation at its scale. Should a
        # release print it another way, that must not pass as a value.
        fraction = text.partition(".")[2]
        if not PLAIN_DECIMAL.match(text) or len(fraction) != scale:
            raise ValueError(f"DuckDB printed a decimal of scale {scale} as {text!r}")
        return text

    return check


def duckdb_rendering(type_name, column):
    """(kind, unit, SQL expression, conversion in Python or None)."""
    if type_name == "BOOLEAN":
        return "boolean", None, column, None
    if type_name in DUCKDB_INTEGERS:
        return "integer", None, column, None
    if type_name in ("FLOAT", "DOUBLE"):
        # A FLOAT comes back as a Python float either way; the cast only
        # says that the widening is meant.
        return "float", None, f"{column}::DOUBLE", float_hex
    if type_name.startswith("DECIMAL("):
        scale = int(type_name[:-1].split(",")[1])
        return "decimal", None, f"{column}::VARCHAR", checked_decimal(scale)
    if type_name == "VARCHAR":
        return "string", None, column, None
    if type_name == "BLOB":
        return "binary", None, column, lambda value: None if value is None else bytes(value).hex()
    if type_name == "UUID":
        return "uuid", None, f"{column}::VARCHAR", None
    if type_name == "DATE":
        # The date arithmetic of DuckDB is exact over the whole int32 range.
        # Its infinities are named, because epoch functions give NULL for
        # them, and a NULL here would read as a null in the file.
        days = f"datediff('day', DATE '1970-01-01', {column})"
        return "date", None, f"CASE WHEN isinf({column}) THEN {column}::VARCHAR ELSE {days}::VARCHAR END", count_or_infinity
    if type_name in DUCKDB_TIMESTAMPS:
        unit, function = DUCKDB_TIMESTAMPS[type_name]
        # epoch_us and its kin count from the instant for a zoned type and
        # from the wall-clock reading for a zoneless one: the integer of the
        # file, whatever the session's zone. The text of the value is only
        # consulted to tell an infinity, which prints as itself in any zone.
        text = f"{column}::VARCHAR"
        return ("timestamp", unit,
                f"CASE WHEN {text} IN ('infinity', '-infinity') THEN {text} ELSE {function}({column})::VARCHAR END",
                count_or_infinity)
    if type_name in DUCKDB_TIMES:
        unit, function = DUCKDB_TIMES[type_name]
        return "time", unit, f"{function}({column})", None
    if type_name == '"NULL"':
        return "null", None, column, None
    return None, None, None, None


def duckdb_top_level(con, source):
    """[(name, repetition, first leaf, leaf count)] for each top-level column.

    parquet_schema() lists the schema elements depth first, each group with
    the number of its children, the root first. The names are the file's
    own: DESCRIBE renames the second `a` to `a_1`.
    """
    rows = con.execute(f"SELECT name, type, repetition_type, num_children FROM parquet_schema({source})").fetchall()
    position = 1
    leaf = 0

    def walk():
        nonlocal position, leaf
        _name, physical, _repetition, children = rows[position]
        position += 1
        if physical is not None:
            leaf += 1
            return
        for _ in range(children or 0):
            walk()

    found = []
    for _ in range(rows[0][3] or 0):
        name, _physical, repetition, _children = rows[position]
        first = leaf
        walk()
        found.append((name, repetition, first, leaf - first))
    return found


def scan_nodes(node):
    if isinstance(node, dict):
        if node.get("type") == "TABLE_SCAN":
            yield node
        for value in node.values():
            yield from scan_nodes(value)
    elif isinstance(node, list):
        for value in node:
            yield from scan_nodes(value)


def alone(source, *options):
    """The table that is one file and nothing else.

    DuckDB reads `month=2026-03` in the path of a file as a column of it
    unless told not to, also where one file is asked for.
    """
    return f"read_parquet({', '.join([source, 'hive_partitioning = false', *options])})"


def profiled(con, table, where):
    """DuckDB's profile of a scan of +table+ with the predicate +where+.

    Taken with EXPLAIN (ANALYZE, FORMAT JSON), which runs the query. Returns
    the table scans of the plan and the bytes the query read from the files.

    The query is SELECT *, not SELECT count(*). DuckDB answers a count from
    the statistics alone when they decide every row group, without a scan,
    and the profile of that is {"result": "error"}: a predicate that falls
    on row-group boundaries would have no number to report.
    """
    query = f"SELECT * FROM {table} WHERE {where}"
    profile = json.loads(con.execute(f"EXPLAIN (ANALYZE, FORMAT JSON) {query}").fetchall()[0][1])
    if "operator" not in profile and "children" not in profile:
        raise ValueError(f"DuckDB's profile of the scan has no plan in it: {json.dumps(profile)[:200]}")
    return list(scan_nodes(profile)), profile.get("io", {}).get("total_bytes_read")


def pruned(con, source, where, total):
    """How many row groups a scan with the predicate +where+ reads.

    The numbers are those of DuckDB's own profile of the query, see
    `profiled`: the table scan reports `row_groups_scanned` and
    `rows_scanned`, the rows of the row groups it did not skip, and the
    profile as a whole the bytes that were read from the file, which is
    `bytes_read`. The plan's text is not looked at.

    A predicate that the statistics of the file rule out altogether is
    planned as an empty result with no scan at all. That is reported as 0
    scanned with "plan": "EMPTY_RESULT"; otherwise "plan" is "TABLE_SCAN".

    `row_numbers` are the rows that match, counted from 0 in the order of
    the file, from a query of its own, and `rows_matched` is how many they
    are. A predicate that matches nothing by mistake reads no row group
    either, and would look like pruning: assert the rows together with the
    row groups.

    That DuckDB counts a row group as not scanned is its word. A test that
    wants more than that overwrites the pages of the row groups a predicate
    does not need: a scan that reads them all the same then fails.
    """
    scans, bytes_read = profiled(con, alone(source), where)
    for scan in scans:
        if scan.get("total_row_groups_to_scan") != total:
            raise ValueError(f"the scan reports {scan.get('total_row_groups_to_scan')!r} row groups to scan, the footer has {total}")
    numbers = [number for number, in con.execute(
        f"SELECT file_row_number FROM {alone(source, 'file_row_number = true')} WHERE {where} "
        "ORDER BY file_row_number").fetchall()]
    return {
        "where": where,
        "row_groups_scanned": sum(scan["row_groups_scanned"] for scan in scans),
        "row_groups_total": total,
        "rows_scanned": sum(scan["rows_scanned"] for scan in scans),
        "bytes_read": bytes_read,
        "rows_matched": len(numbers),
        "row_numbers": numbers,
        "plan": "TABLE_SCAN" if scans else "EMPTY_RESULT",
    }


def duckdb_bounds(con, source, leaves):
    """{(row group, leaf): [min, max]} of the chunks of the leaf columns +leaves+.

    +leaves+ is {leaf: the DuckDB type of the column that the leaf is}.
    DuckDB reports the bounds of a chunk as text. Here that text is read
    back as a value of the column and rendered as the values of the column
    are, so that a bound can be compared with them. A text that DuckDB does
    not read back gives null. One query per type, not per column: a file
    may have a thousand columns.
    """
    by_type = {}
    for leaf, type_name in leaves.items():
        by_type.setdefault(type_name, []).append(leaf)
    bounds = {}
    for type_name, of_type in by_type.items():
        _kind, _unit, low, conversion = duckdb_rendering(type_name, "low")
        _kind, _unit, high, _conversion = duckdb_rendering(type_name, "high")
        convert = conversion or (lambda value: value)
        for group, leaf, smallest, largest in con.execute(
                f"SELECT row_group_id, column_id, {low}, {high} FROM (SELECT row_group_id, column_id, "
                f"TRY_CAST(stats_min_value AS {type_name}) AS low, TRY_CAST(stats_max_value AS {type_name}) AS high "
                f"FROM parquet_metadata({source}) WHERE column_id IN ({', '.join(map(str, of_type))}))").fetchall():
            bounds[(group, leaf)] = [convert(smallest), convert(largest)]
    return bounds


def with_duckdb(con, request):
    path = request["path"]
    # A literal, not a bound parameter: EXPLAIN takes none. DuckDB expands
    # glob characters in it, so a path with * ? or [ in it is not for here.
    source = quoted(path)
    described = con.execute(f"DESCRIBE SELECT * FROM {alone(source)}").fetchall()
    top_level = duckdb_top_level(con, source)
    if len(top_level) != len(described):
        raise ValueError(f"DESCRIBE has {len(described)} columns and parquet_schema() {len(top_level)}")
    names = [name for name, _repetition, _first, _count in top_level]
    chosen = selection(names, request.get("columns"), path)

    columns, expressions, conversions = [], [], []
    for index in chosen:
        name, type_name = described[index][0], described[index][1]
        kind, unit, expression, conversion = duckdb_rendering(type_name, identifier(name))
        column = {"name": name, "type": type_name, "nullable": top_level[index][1] == "OPTIONAL", "kind": kind}
        if unit:
            column["unit"] = unit
        columns.append(column)
        expressions.append(expression)
        conversions.append(conversion)

    num_rows, num_row_groups, created_by, format_version = con.execute(
        f"SELECT num_rows, num_row_groups, created_by, format_version FROM parquet_file_metadata({source})").fetchall()[0]

    offset, limit = request["offset"], request.get("limit")
    values = [None if expression is None else [] for expression in expressions]
    rendered = [position for position, expression in enumerate(expressions) if expression is not None]
    if rendered and limit != 0:
        # File order: DuckDB keeps it for a scan without ORDER BY while
        # preserve_insertion_order is on, which main() sets.
        window = f" LIMIT {limit}" if limit is not None else ""
        window += f" OFFSET {offset}" if offset else ""
        rows = con.execute(
            f"SELECT {', '.join(expressions[position] for position in rendered)} FROM {alone(source)}{window}").fetchall()
        for position, column in zip(rendered, zip(*rows)):
            conversion = conversions[position]
            values[position] = list(column) if conversion is None else [conversion(value) for value in column]

    metadata = {}
    for key, value in con.execute(f"SELECT key, value FROM parquet_kv_metadata({source})").fetchall():
        key = bytes(key).decode("utf-8")
        if key in metadata:
            raise ValueError(f"the key {key!r} occurs twice in the key-value metadata")
        metadata[key] = None if value is None else bytes(value).decode("utf-8")

    wanted_leaves = set()
    bounded = {}
    for index, column in zip(chosen, columns):
        _name, _repetition, first, count = top_level[index]
        wanted_leaves.update(range(first, first + count))
        # A column that is its own leaf: the bounds of its chunks are
        # values of the column.
        if count == 1 and column["kind"] not in (None, "null"):
            bounded[first] = column["type"]
    bounds = duckdb_bounds(con, source, bounded)
    row_groups = [{"num_rows": None, "columns": []} for _ in range(num_row_groups)]
    for (group, leaf, group_rows, leaf_path, physical, num_values, low, high, low_exact, high_exact, nulls, distinct,
         compression, encodings) in con.execute(
            "SELECT row_group_id, column_id, row_group_num_rows, path_in_schema, type, num_values, "
            "stats_min_value, stats_max_value, min_is_exact, max_is_exact, stats_null_count, stats_distinct_count, "
            f"compression, encodings FROM parquet_metadata({source}) ORDER BY row_group_id, column_id").fetchall():
        row_groups[group]["num_rows"] = group_rows
        if leaf in wanted_leaves:
            smallest, largest = bounds.get((group, leaf), [None, None])
            row_groups[group]["columns"].append({
                "path": leaf_path, "physical_type": physical, "num_values": num_values,
                "compression": compression, "encodings": [name.strip() for name in encodings.split(",")],
                "null_count": nulls, "distinct_count": distinct, "min": smallest, "max": largest,
                "min_text": low, "max_text": high, "min_exact": low_exact, "max_exact": high_exact,
            })

    return {
        "num_rows": num_rows, "num_row_groups": num_row_groups, "created_by": created_by,
        "format_version": format_version, "columns": columns, "values": values, "metadata": metadata,
        "row_groups": row_groups,
        "prune": [pruned(con, source, where, num_row_groups) for where in request.get("where") or []],
    }


def relative(path, root):
    """A path under +root+ as the tests name it: from the root, with slashes."""
    return os.path.relpath(path, root).replace(os.sep, "/")


def dataset_pruned(con, pattern, root, where, files):
    """What a scan of a dataset with the predicate +where+ reads.

    As `pruned`, over every file under the directory. DuckDB first rules
    out the files whose directory names the predicate excludes, and names
    how many are left as "Total Files Read"; the row groups it then
    reports as to scan are those of the files that are left.
    """
    scans, bytes_read = profiled(con, f"read_parquet({pattern}, hive_partitioning = true)", where)
    numbers = {}
    for name, number in con.execute(
            f"SELECT filename, file_row_number FROM read_parquet({pattern}, hive_partitioning = true, filename = true, "
            f"file_row_number = true) WHERE {where} ORDER BY filename, file_row_number").fetchall():
        numbers.setdefault(relative(name, root), []).append(number)
    return {
        "where": where,
        "files_read": sum(int(scan["extra_info"]["Total Files Read"]) for scan in scans),
        "files_total": len(files),
        "row_groups_scanned": sum(scan["row_groups_scanned"] for scan in scans),
        "row_groups_to_scan": sum(scan["total_row_groups_to_scan"] for scan in scans),
        "row_groups_total": sum(file["num_row_groups"] for file in files),
        "rows_scanned": sum(scan["rows_scanned"] for scan in scans),
        "bytes_read": bytes_read,
        "rows_matched": sum(len(rows) for rows in numbers.values()),
        "row_numbers": numbers,
        "plan": "TABLE_SCAN" if scans else "EMPTY_RESULT",
    }


def dataset_with_duckdb(con, request):
    root = request["path"]
    # Every file below the directory, as DuckDB's own documentation reads
    # a hive layout. A literal, as in `with_duckdb`.
    pattern = quoted(os.path.join(root, "**", "*.parquet"))
    table = f"read_parquet({pattern}, hive_partitioning = true, filename = true, file_row_number = true)"
    found = sorted(con.execute(f"SELECT file_name, num_rows, num_row_groups FROM parquet_file_metadata({pattern})").fetchall())
    if not found:
        raise ValueError(f"no file matches {pattern}")
    files = [{"path": relative(name, root), "num_rows": rows, "num_row_groups": groups} for name, rows, groups in found]
    described = con.execute(f"DESCRIBE SELECT * FROM read_parquet({pattern}, hive_partitioning = true)").fetchall()
    stored = {name for name, _repetition, _first, _count in duckdb_top_level(con, quoted(found[0][0]))}
    names = [row[0] for row in described]
    chosen = selection(names, request.get("columns"), root)

    columns, expressions, conversions = [], [], []
    for index in chosen:
        name, type_name = described[index][0], described[index][1]
        kind, unit, expression, conversion = duckdb_rendering(type_name, identifier(name))
        column = {"name": name, "type": type_name, "kind": kind, "partition": name not in stored}
        if unit:
            column["unit"] = unit
        columns.append(column)
        expressions.append(expression)
        conversions.append(conversion)

    limit = request.get("limit")
    values = [None if expression is None else [] for expression in expressions]
    rendered = [position for position, expression in enumerate(expressions) if expression is not None]
    if rendered and limit != 0:
        # In the order of the files and, within one, of its rows: said
        # here, because DuckDB reads the files of a glob side by side.
        window = f" LIMIT {limit}" if limit is not None else ""
        rows = con.execute(
            f"SELECT {', '.join(expressions[position] for position in rendered)} FROM {table} "
            f"ORDER BY filename, file_row_number{window}").fetchall()
        for position, column in zip(rendered, zip(*rows)):
            conversion = conversions[position]
            values[position] = list(column) if conversion is None else [conversion(value) for value in column]

    return {
        "files": files, "num_rows": sum(file["num_rows"] for file in files), "columns": columns, "values": values,
        "prune": [dataset_pruned(con, pattern, root, where, files) for where in request.get("where") or []],
    }


# --------------------------------------------------------------------------
# pyarrow
# --------------------------------------------------------------------------

def storage(column):
    """The storage arrays of a column of an extension type."""
    return pa.chunked_array([chunk.storage for chunk in column.chunks], type=column.type.storage_type)


def uuid_text(raw):
    if raw is None:
        return None
    digits = bytes(raw).hex()
    return f"{digits[:8]}-{digits[8:12]}-{digits[12:16]}-{digits[16:20]}-{digits[20:]}"


def unscaled_of(value):
    """The unscaled integer of a Python Decimal at its own exponent."""
    sign, digits, exponent = value.as_tuple()
    magnitude = int("".join(map(str, digits)))
    return -magnitude if sign else magnitude, -exponent


def pyarrow_decimal(scale):
    def render(value):
        if value is None:
            return None
        unscaled, digits = unscaled_of(value)
        if digits > scale:
            raise ValueError(f"pyarrow returned {value!r} for a decimal of scale {scale}")
        return decimal_text(unscaled * 10 ** (scale - digits), scale)

    return render


def pyarrow_kind(data_type):
    """(kind, unit) of an Arrow type, or (None, None)."""
    types = pa.types
    if types.is_dictionary(data_type):
        return pyarrow_kind(data_type.value_type)
    if isinstance(data_type, pa.BaseExtensionType):
        if data_type.extension_name == "arrow.uuid":
            return "uuid", None
        return pyarrow_kind(data_type.storage_type)
    if types.is_boolean(data_type):
        return "boolean", None
    if types.is_integer(data_type):
        return "integer", None
    if types.is_floating(data_type):
        return "float", None
    if types.is_decimal(data_type):
        return "decimal", None
    if types.is_string(data_type) or types.is_large_string(data_type) or types.is_string_view(data_type):
        return "string", None
    if (types.is_binary(data_type) or types.is_large_binary(data_type) or types.is_fixed_size_binary(data_type)
            or types.is_binary_view(data_type)):
        return "binary", None
    if types.is_date32(data_type):
        return "date", None
    if types.is_time(data_type) or types.is_timestamp(data_type):
        return ("time" if types.is_time(data_type) else "timestamp"), data_type.unit
    if types.is_null(data_type):
        return "null", None
    return None, None


def pyarrow_values(column, kind):
    data_type = column.type
    if pa.types.is_dictionary(data_type):
        column = column.cast(data_type.value_type)
        data_type = column.type
    if isinstance(data_type, pa.BaseExtensionType):
        column = storage(column)
        data_type = column.type
    if kind == "float":
        return [float_hex(value) for value in column.to_pylist()]
    if kind == "decimal":
        return list(map(pyarrow_decimal(data_type.scale), column.to_pylist()))
    if kind == "binary":
        return [None if value is None else bytes(value).hex() for value in column.to_pylist()]
    if kind == "uuid":
        return [uuid_text(value) for value in column.to_pylist()]
    if kind == "date":
        return column.cast(pa.int32()).to_pylist()
    if kind == "time":
        return column.cast(pa.int32() if pa.types.is_time32(data_type) else pa.int64()).to_pylist()
    if kind == "timestamp":
        # The stored integer. Not to_pylist() of the timestamps, whose
        # datetime objects stop at the year 9999 and at microseconds.
        return column.cast(pa.int64()).to_pylist()
    return column.to_pylist()


def leaf_count(data_type):
    types = pa.types
    if isinstance(data_type, pa.BaseExtensionType):
        return leaf_count(data_type.storage_type)
    if types.is_struct(data_type):
        return sum(leaf_count(data_type.field(index).type) for index in range(data_type.num_fields))
    if types.is_map(data_type):
        return leaf_count(data_type.key_type) + leaf_count(data_type.item_type)
    if (types.is_list(data_type) or types.is_large_list(data_type) or types.is_fixed_size_list(data_type)
            or types.is_list_view(data_type) or types.is_large_list_view(data_type)):
        return leaf_count(data_type.value_type)
    return 1


UNSIGNED = ("UINT_8", "UINT_16", "UINT_32", "UINT_64")
# The annotations, logical or converted, of the byte arrays that Arrow reads
# as strings. ENUM and BSON are binary to it, and so are their statistics
# here.
TEXT = ("STRING", "UTF8", "JSON")


def signed(raw):
    """The integer whose big-endian two's complement form is +raw+."""
    return int.from_bytes(raw, "big", signed=True)


def pyarrow_statistic(raw, leaf):
    """A minimum or maximum, rendered as a value of its column is.

    From the physical value (`min_raw`), and what the Parquet schema says
    of the leaf: the logical value that pyarrow builds from it is a
    datetime or a Decimal, with the limits that `pyarrow_values` avoids.
    """
    if raw is None:
        return None
    physical, logical, converted = leaf.physical_type, leaf.logical_type.type, leaf.converted_type
    if physical == "BOOLEAN":
        return bool(raw)
    if physical in ("INT32", "INT64"):
        if logical == "DECIMAL":
            return decimal_text(raw, leaf.scale)
        if converted in UNSIGNED:
            # The physical value is the signed reading of the same bits.
            return raw % (1 << (32 if physical == "INT32" else 64))
        return raw
    if physical in ("FLOAT", "DOUBLE"):
        return float_hex(raw)
    raw = bytes(raw)
    if logical == "DECIMAL":
        return decimal_text(signed(raw), leaf.scale)
    if logical == "UUID":
        return uuid_text(raw)
    if logical == "FLOAT16":
        return float_hex(struct.unpack("<e", raw)[0])
    if logical in TEXT or converted in TEXT:
        return raw.decode("utf-8")
    return raw.hex()


def with_pyarrow(request):
    path = request["path"]
    file = pq.ParquetFile(path)
    footer = file.metadata
    schema = file.schema_arrow
    chosen = selection(schema.names, request.get("columns"), path)

    columns = []
    for index in chosen:
        field = schema.field(index)
        kind, unit = pyarrow_kind(field.type)
        column = {"name": field.name, "type": str(field.type), "nullable": field.nullable, "kind": kind}
        if unit:
            column["unit"] = unit
        columns.append(column)

    offset, limit = request["offset"], request.get("limit")
    end = footer.num_rows if limit is None else min(footer.num_rows, offset + limit)
    if limit == 0 or offset >= end:
        values = [None if column["kind"] is None else [] for column in columns]
    else:
        # Only the row groups the rows are in, so that a few rows of a
        # large file cost a few row groups. Every column of them is read:
        # pyarrow selects by name, which cannot tell two columns of one
        # name apart and takes a dot in a name for a path.
        groups, start, first_row = [], 0, None
        for group in range(footer.num_row_groups):
            rows = footer.row_group(group).num_rows
            if start < end and start + rows > offset:
                if first_row is None:
                    first_row = start
                groups.append(group)
            start += rows
        table = file.read_row_groups(groups).slice(offset - first_row, end - offset)
        values = [None if column["kind"] is None else pyarrow_values(table.column(index), column["kind"])
                  for index, column in zip(chosen, columns)]

    metadata = {key.decode("utf-8"): value.decode("utf-8") for key, value in (footer.metadata or {}).items()}

    wanted_leaves, leaf = [], 0
    for index in range(len(schema.names)):
        count = leaf_count(schema.field(index).type)
        if index in chosen:
            wanted_leaves.extend(range(leaf, leaf + count))
        leaf += count
    if leaf != footer.num_columns:
        raise ValueError(f"counted {leaf} leaf columns in the Arrow schema, the footer has {footer.num_columns}")
    row_groups = []
    for group in range(footer.num_row_groups):
        row_group = footer.row_group(group)
        chunks = []
        for leaf in wanted_leaves:
            chunk = row_group.column(leaf)
            statistics = chunk.statistics
            bounds = statistics is not None and statistics.has_min_max
            described = file.schema.column(leaf)
            chunks.append({
                "path": chunk.path_in_schema, "physical_type": chunk.physical_type, "num_values": chunk.num_values,
                "compression": chunk.compression, "encodings": list(chunk.encodings),
                "null_count": statistics.null_count if statistics is not None and statistics.has_null_count else None,
                "distinct_count": (statistics.distinct_count
                                   if statistics is not None and statistics.has_distinct_count else None),
                "min": pyarrow_statistic(statistics.min_raw, described) if bounds else None,
                "max": pyarrow_statistic(statistics.max_raw, described) if bounds else None,
            })
        row_groups.append({"num_rows": row_group.num_rows, "columns": chunks})

    return {
        "num_rows": footer.num_rows, "num_row_groups": footer.num_row_groups, "created_by": footer.created_by,
        "format_version": footer.format_version, "columns": columns, "values": values, "metadata": metadata,
        "row_groups": row_groups,
    }


def dataset_with_pyarrow(request):
    root = request["path"]
    dataset = pa_dataset.dataset(root, format="parquet", partitioning="hive")
    fragments = sorted(dataset.get_fragments(), key=lambda fragment: fragment.path)
    if not fragments:
        raise ValueError(f"no file under {root}")
    schema = dataset.schema
    stored = set(fragments[0].physical_schema.names)
    chosen = selection(schema.names, request.get("columns"), root)

    columns = []
    for index in chosen:
        field = schema.field(index)
        kind, unit = pyarrow_kind(field.type)
        column = {"name": field.name, "type": str(field.type), "kind": kind, "partition": field.name not in stored}
        if unit:
            column["unit"] = unit
        columns.append(column)

    files = [{"path": relative(fragment.path, root), "num_rows": fragment.metadata.num_rows,
              "num_row_groups": fragment.metadata.num_row_groups} for fragment in fragments]
    limit = request.get("limit")
    if limit == 0:
        values = [None if column["kind"] is None else [] for column in columns]
    else:
        # A file at a time, in the order of the paths: the table of each
        # has the columns of the dataset, those of its directory names
        # filled in.
        table = pa.concat_tables([fragment.to_table(schema=schema) for fragment in fragments])
        if limit is not None:
            table = table.slice(0, limit)
        values = [None if column["kind"] is None else pyarrow_values(table.column(index), column["kind"])
                  for index, column in zip(chosen, columns)]

    return {"files": files, "num_rows": sum(file["num_rows"] for file in files), "columns": columns, "values": values}


# --------------------------------------------------------------------------

def attempt(read):
    try:
        return read()
    except Exception as error:  # noqa: BLE001 - whatever an engine raises is the answer for that engine
        return {"error": first_line(error)}


USAGE, FAILURE = 64, 70


def refuse(message):
    print(f"read.py: {message}", file=sys.stderr)
    sys.exit(USAGE)


class Arguments(argparse.ArgumentParser):
    # argparse leaves with status 2, which is also one of uv's own.
    def error(self, message):
        refuse(message)


def checked(request):
    """A request for one file, with nothing in it that is not understood."""
    if isinstance(request, str):
        request = {"path": request}
    if not isinstance(request, dict) or not isinstance(request.get("path"), str):
        refuse(f"a file is a path or {{path, columns, offset, limit, where}}, got {request!r}")
    unknown = set(request) - {"path", "columns", "offset", "limit", "where"}
    if unknown:
        refuse(f"a file is {{path, columns, offset, limit, where}}, got {sorted(unknown)!r} as well")
    request = dict(request)
    for name in ("offset", "limit"):
        value = request.get(name)
        if value is not None and (not isinstance(value, int) or isinstance(value, bool) or value < 0):
            refuse(f"{name} is a count of rows, got {value!r}")
    request["offset"] = request.get("offset") or 0
    for name in ("columns", "where"):
        value = request.get(name)
        if isinstance(value, str):
            request[name] = value = [value]
        if value is not None and not (isinstance(value, list) and all(isinstance(item, str) for item in value)):
            refuse(f"{name} is a list of strings, got {value!r}")
    return request


def checked_dataset(request):
    """A request for one dataset: a directory, and what `checked` takes but an offset."""
    if isinstance(request, str):
        request = {"path": request}
    if not isinstance(request, dict) or not isinstance(request.get("path"), str):
        refuse(f"a dataset is a directory or {{path, columns, limit, where}}, got {request!r}")
    unknown = set(request) - {"path", "columns", "limit", "where"}
    if unknown:
        refuse(f"a dataset is {{path, columns, limit, where}}, got {sorted(unknown)!r} as well")
    if not os.path.isdir(request["path"]):
        refuse(f"a dataset is a directory, and {request['path']!r} is none")
    return checked(request)


def arguments():
    parser = Arguments(description="Read Parquet files with DuckDB and pyarrow; print JSON.")
    parser.add_argument("files", nargs="*")
    parser.add_argument("--column", action="append", dest="columns")
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--where", action="append")
    parser.add_argument("--time-zone")
    parser.add_argument("--request")
    return parser.parse_args()


def main():
    options = arguments()
    if options.request is not None:
        if options.files or options.columns or options.where or options.offset or options.limit is not None:
            refuse("--request replaces the files and their options")
        # Bytes, so that the encoding is the document's own and not the
        # locale's.
        with (sys.stdin.buffer if options.request == "-" else open(options.request, "rb")) as source:
            request = json.loads(source.read())
        if (not isinstance(request, dict) or not isinstance(request.get("files", []), list)
                or not isinstance(request.get("datasets", []), list)):
            refuse("a request is {time_zone, files: [...], datasets: [...]}")
        files = request.get("files", [])
        datasets = request.get("datasets", [])
        time_zone = options.time_zone or request.get("time_zone") or DEFAULT_TIME_ZONE
    else:
        files = [{"path": path, "columns": options.columns, "offset": options.offset, "limit": options.limit,
                  "where": options.where} for path in options.files]
        datasets = []
        time_zone = options.time_zone or DEFAULT_TIME_ZONE
    files = [checked(file) for file in files]
    datasets = [checked_dataset(dataset) for dataset in datasets]

    # The document is the only thing on stdout: whatever else a library
    # prints there goes to stderr instead.
    out = os.fdopen(os.dup(sys.stdout.fileno()), "w", encoding="utf-8")
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())

    con = duckdb.connect()
    con.execute(f"SET TimeZone = {quoted(time_zone)}")
    con.execute("SET preserve_insertion_order = true")

    document = {
        "versions": {"python": ".".join(map(str, sys.version_info[:3])), "duckdb": duckdb.__version__,
                     "pyarrow": pa.__version__},
        "time_zone": con.execute("SELECT current_setting('TimeZone')").fetchall()[0][0],
        "files": [{"path": file["path"],
                   "duckdb": attempt(lambda: with_duckdb(con, file)),
                   "pyarrow": attempt(lambda: with_pyarrow(file))} for file in files],
        "datasets": [{"path": dataset["path"],
                      "duckdb": attempt(lambda: dataset_with_duckdb(con, dataset)),
                      "pyarrow": attempt(lambda: dataset_with_pyarrow(dataset))} for dataset in datasets],
    }
    # allow_nan=False: a NaN or an infinity that reached this point was not
    # rendered, and must not be written as a token no JSON parser has to
    # accept.
    json.dump(document, out, allow_nan=False)
    out.write("\n")
    out.close()


if __name__ == "__main__":
    try:
        main()
    except Exception:  # noqa: BLE001 - reported, with a status of its own
        traceback.print_exc()
        sys.exit(FAILURE)
