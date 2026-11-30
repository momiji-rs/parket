# frozen_string_literal: true

# The Ruby side of the interop tests: runs test/interop/read.py under uv,
# with DuckDB and pyarrow pinned, on the files a test class wrote, and hands
# back what each engine read. Without uv the tests that need it skip, unless
# PARKET_INTEROP=require makes that a failure.
#
# Not written yet. No test requires this file until it is, and `rake test`
# does not load it: its name does not end in _test.rb.
