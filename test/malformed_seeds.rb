# frozen_string_literal: true

require "bigdecimal"
require "date"
require "stringio"
require "parket"

# Files of parket's own writer, for test/malformed_test.rb to damage and
# read beside the fixtures: what a reader of parket meets most is what a
# writer of parket wrote, and no fixture is that. arrow-rs wrote the
# generated ones with its own defaults, pyarrow and parquet-ruby theirs;
# these have the pages, the encodings and the footer that Parket.write
# decides on: data pages of version 1 with a page index beside them, the
# encoding picked per row group and column (DELTA_BINARY_PACKED for the
# integers that rise, a dictionary for the strings that repeat, PLAIN for
# the rest), no Arrow schema among the key-value metadata, and
# `IEEE_754_TOTAL_ORDER` for the floats.
#
# They are written when they are asked for, by the writer under test, and
# are small, like the fixtures: a mutation then lands on a page header, a
# length or a footer field more often than in the middle of values.
# What is in them is a function of nothing but this file, so they are the
# same bytes in every process of a run, which the mutations count on.
#
# The test that reads them starts child processes, and they write the
# files as well: that is why this is a file of its own.
module MalformedSeeds
  PAYMENTS = { id: "int64 not null", user_id: "int32 not null", state: :string, amount: "decimal(12, 2)", currency: :string,
               paid_at: "timestamp(us, UTC)" }.freeze

  # Every type the writer has, each in a column that takes nulls.
  TYPES = %w[boolean int8 int16 int32 int64 uint8 uint16 uint32 uint64 float32 float64 string binary date uuid].freeze +
          ["timestamp(ms, UTC)", "timestamp(us)", "timestamp(ns, UTC)", "decimal(9, 2)", "decimal(18, 4)", "decimal(38, 10)", "time(ms)",
           "time(us)", "time(ns)", "fixed_binary(3)", "fixed_binary(100)"].freeze

  class << self
    # { name => the bytes of the file }, in an order that is the same
    # every time. Each name starts with "written/".
    def files
      @files ||= {
        "written/payments" => write(PAYMENTS, rows(300) { |index| payment(index) }, row_group_rows: 100,
                                                                                   metadata: { "export_version" => "3" }),
        "written/all_types" => write(TYPES.to_h { |type| [type, type] }, rows(60) { |index| typed(index) }, row_group_rows: 40),
        # Nothing but PLAIN pages, as they are: a flipped bit is a value.
        "written/plain" => write(PAYMENTS, rows(120) { |index| payment(index) }, dictionary: false, delta: false,
                                                                                compression: :uncompressed),
        "written/dictionaries" => write(PAYMENTS, rows(200) { |index| payment(index % 9) }, dictionary: true, compression: :snappy),
        "written/gzip" => write(PAYMENTS, rows(150) { |index| payment(index) }, compression: :gzip, row_group_rows: 64),
        "written/brotli" => write(PAYMENTS, rows(150) { |index| payment(index) }, compression: :brotli),
        "written/lz4_raw" => write(PAYMENTS, rows(150) { |index| payment(index) }, compression: :lz4_raw, statistics: false),
        # Twenty row groups of five rows, and values that the statistics
        # hold a cut bound of, or none.
        "written/row_groups" => write({ id: "int32 not null", text: :string, blob: :binary, wide: "fixed_binary(100)" },
                                      rows(100) { |index| [index, "#{"a long prefix " * 6}#{index}", index.to_s.b * 40, (index % 256).chr * 100] },
                                      row_group_rows: 5),
        "written/nulls" => write({ a: :int64, b: :string, c: "float64 not null", d: "decimal(38, 0)" },
                                 rows(90) { |index| [nil, (index % 3).zero? ? "x" : nil, index / 4.0, nil] }, row_group_rows: 30),
        "written/empty" => write(PAYMENTS, [], metadata: { "rows" => "none" })
      }.freeze
    end

    private

    def write(schema, rows, **options)
      io = StringIO.new("".b)
      Parket.write(io, schema:, threads: 0, **options) { |w| w.append_rows(rows) }
      io.string.freeze
    end

    def rows(count, &row)
      Array.new(count, &row)
    end

    def payment(index)
      cents = (index * 104_729) % 5_000_000
      [5_000_000_000 + index, (index * 7919) % 60_000, (%w[paid refunded failed pending][index % 4] unless (index % 17).zero?),
       (BigDecimal("#{cents / 100}.#{format("%02d", cents % 100)}") unless (index % 13).zero?), %w[TWD USD JPY][index % 3],
       Time.at(1_772_323_200 + (index * 10), (index * 7919) % 1_000_000, :usec, in: "UTC")]
    end

    # A row of TYPES, with a null in one column of it or another.
    def typed(index)
      instant = 1_767_225_600 + (index * 61)
      row = [index.even?, (index % 256) - 128, index * 500, index * -70_000, index * 5_000_000_000, index % 256, index * 1000,
             index * 70_000_000, (2**64) - 1 - index, index / 8.0, index.odd? ? -index * 1e300 : Float::NAN, "name-#{index % 7}",
             [index].pack("N") * (index % 4), Date.new(2026, 1, 1) + index, format("%08x-0000-4000-8000-%012x", index, index * 11),
             Time.at(instant, index % 1000, :millisecond, in: "UTC"), Time.at(instant, index, :usec, in: "UTC"),
             Time.at(instant, index * 1_000_003, :nsec, in: "UTC"), BigDecimal("#{index}.#{format("%02d", index % 100)}"),
             BigDecimal("-#{index * 7}.#{format("%04d", index)}"), BigDecimal("#{index}e20") + BigDecimal("0.#{format("%010d", index)}"),
             index * 1_000_000_000, index * 1_000_000, index * 1001, [index, 0, 255].pack("C*"), (index % 256).chr * 100]
      row[index % row.size] = nil
      row
    end
  end
end
