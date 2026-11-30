"""Reads Parquet files with DuckDB and pyarrow and prints what each saw as JSON.

For the interop tests, which compare what parket wrote with what two other
engines read. test/interop_helper.rb is the Ruby side: it runs this file
under uv with both engines pinned, and with `python -I`, so that no file of
the working directory can stand in for a module of the standard library.

Not written yet: until it is, it says so and fails.
"""

import sys

sys.exit("test/interop/read.py: not implemented yet")
