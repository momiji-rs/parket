# frozen_string_literal: true

require "test_helper"
require "interop_helper"
require "fileutils"
require "tmpdir"

# Issue #1, as far as the writer has come: a week of payments, in the
# order they were paid, written with the six columns of the issue over
# five row groups, and read by DuckDB and pyarrow. Both have to see the
# types the issue names and the values that were given, to the cent and
# to the microsecond, and DuckDB has to skip the row groups that the
# statistics rule out for one day of `paid_at`.
#
# The partitioned layout of the issue (`month=2026-03/part0.parquet`) is
# a later step, and so is everything else the engines can be asked about
# a file: this is the thin test that the six columns work end to end.
class WriteAcceptanceTest < Minitest::Test
  include InteropHelper

  SCHEMA = { id: "int64 not null", user_id: "int32 not null", state: :string, amount: "decimal(12, 2)",
             currency: :string, paid_at: "timestamp(us, UTC)" }.freeze

  # A payment every thirty seconds from the first of March: 20,000 of
  # them end on the seventh, and fill four row groups and most of a
  # fifth.
  ROWS = 20_000
  GROUP_ROWS = 4096
  FIRST = Time.utc(2026, 3, 1).to_i
  STEP = 30

  # The third of March, in DuckDB's words: its session is not in UTC, so
  # the literals say which instant they mean.
  ONE_DAY = "paid_at >= TIMESTAMPTZ '2026-03-03 00:00:00+00' AND paid_at < TIMESTAMPTZ '2026-03-04 00:00:00+00'"

  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "part0.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  # What `pluck(:id, :user_id, :state, :amount, :currency, :paid_at)`
  # returns for a payment: Integers, Strings, a BigDecimal and a Time,
  # with a NULL here and there where the table allows one. The Time is in
  # UTC or at an offset by turns: it is the instant that counts.
  def payment(index)
    seconds = FIRST + (index * STEP)
    micros = (index * 7919) % 1_000_000
    cents = 100 + ((index * 104_729) % 5_000_000)
    [index + 1, (index * 7919) % 60_000, (%w[paid refunded failed pending][index % 4] unless (index % 97).zero?),
     (BigDecimal("#{cents / 100}.#{format("%02d", cents % 100)}") unless (index % 101).zero?), %w[TWD USD JPY][index % 3],
     index.even? ? Time.at(seconds, micros, :usec, in: "UTC") : Time.at(seconds, micros, :usec, in: "+08:00")]
  end

  def test_the_payments_of_the_issue_read_in_duckdb_and_pyarrow
    rows = Array.new(ROWS) { |index| payment(index) }
    file = Parket.write(@out, schema: SCHEMA, row_group_rows: GROUP_ROWS, metadata: { "export_version" => "3" }) do |w|
      rows.each_slice(10_000) { |batch| w.append_rows(batch) }
      w.metadata["watermark"] = rows.last.last.getutc.strftime("%FT%T.%6NZ")
    end
    groups = rows.each_slice(GROUP_ROWS).to_a

    # What the issue asks of the file itself: one statistic per row
    # group to prune by, and the metadata of the export.
    assert_equal [ROWS, 5], [file.num_rows, file.num_row_groups]
    assert_equal groups.map(&:size), file.row_groups.map(&:num_rows)
    assert_equal(groups.map { |group| [group.first.last, group.last.last] },
                 file.row_groups.map { |group| group["paid_at"].statistics.then { |found| [found.min, found.max] } })
    assert_equal({ "export_version" => "3", "watermark" => "2026-03-07T22:39:30.372081Z" }, file.metadata)
    Parket.open(@out) { |f| assert_equal rows, f.each_row(as: :array).to_a }

    read, = interop_read({ path: @out, where: [ONE_DAY] })
    duckdb, pyarrow = read.values_at("duckdb", "pyarrow")

    # The types, in each engine's words.
    assert_equal({ "id" => "BIGINT", "user_id" => "INTEGER", "state" => "VARCHAR", "amount" => "DECIMAL(12,2)",
                   "currency" => "VARCHAR", "paid_at" => "TIMESTAMP WITH TIME ZONE" }, InteropHelper.types(duckdb))
    assert_equal({ "id" => "int64", "user_id" => "int32", "state" => "string", "amount" => "decimal128(12, 2)",
                   "currency" => "string", "paid_at" => "timestamp[us, tz=UTC]" }, InteropHelper.types(pyarrow))
    { "duckdb" => duckdb, "pyarrow" => pyarrow }.each do |name, engine|
      assert_equal file.schema.to_h { |field| [field.name, InteropHelper.type_names(field)[name == "duckdb" ? 0 : 1]] },
                   InteropHelper.types(engine), name
      assert_equal({ "id" => false, "user_id" => false, "state" => true, "amount" => true, "currency" => true,
                     "paid_at" => true }, InteropHelper.nullability(engine), name)
      assert_equal [ROWS, 5], engine.values_at("num_rows", "num_row_groups"), name
      assert_equal file.metadata, engine.fetch("metadata"), name

      # The values, exactly: an amount as its digits, a time as its
      # count of microseconds.
      values = InteropHelper.values(engine)
      described = InteropHelper.described(engine)
      file.schema.each_with_index do |field, position|
        given = rows.map { |row| row[position] }

        assert_equal InteropHelper.expected(given, field, described.fetch(field.name)), values.fetch(field.name),
                     "#{field.name} in #{name}"
      end
    end
    # And as they look, for the first three payments.
    [duckdb, pyarrow].each do |engine|
      assert_equal [nil, "1048.29", "2095.58"], InteropHelper.values(engine)["amount"].first(3)
      assert_equal [FIRST * 1_000_000, ((FIRST + 30) * 1_000_000) + 7919, ((FIRST + 60) * 1_000_000) + 15_838],
                   InteropHelper.values(engine)["paid_at"].first(3)
    end

    # One day of a week of payments is in two of the five row groups,
    # and DuckDB reads no other.
    day = (Time.utc(2026, 3, 3).to_i...Time.utc(2026, 3, 4).to_i)
    matching = rows.each_index.select { |index| day.cover?(rows[index].last.to_i) }
    pruned, = duckdb.fetch("prune")

    assert_equal ONE_DAY, pruned.fetch("where")
    assert_equal 2880, matching.size
    assert_equal [1, 2], matching.map { |index| index / GROUP_ROWS }.uniq
    assert_equal [5, 2, 2880], pruned.values_at("row_groups_total", "row_groups_scanned", "rows_matched")
    assert_operator pruned.fetch("row_groups_scanned"), :<, pruned.fetch("row_groups_total")
  end
end
