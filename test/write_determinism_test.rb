# frozen_string_literal: true

require "test_helper"
require "digest"
require "fileutils"
require "tmpdir"

# What a file holds is decided by its rows and its options. Not by how
# the rows were appended, one at a time, in bulk or as columns; not by
# how many threads encoded them; and not by which of them finished first.
# So the same rows give the same file, byte for byte, every time.
class WriteDeterminismTest < Minitest::Test
  THREADS = [0, 1, 4, 8].freeze

  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  # The rows as columns; no rows are still as many columns.
  COLUMNS = ->(w, rows) { Array.new(w.schema.size) { |index| rows.map { |row| row[index] } } }

  # The rows as Hashes, by the names of the columns as Strings or, with
  # +symbols+, as Symbols.
  HASHES = lambda do |w, rows, symbols|
    keys = symbols ? w.schema.names.map(&:to_sym) : w.schema.names
    rows.map { |row| keys.zip(row).to_h }
  end

  # Every way of appending rows, given as Arrays in the order of the
  # schema: as they are, as Hashes of either kind of key, and as columns.
  SHAPES = {
    "<<" => ->(w, rows) { rows.each { |row| w << row } },
    "append_rows" => ->(w, rows) { w.append_rows(rows) },
    "<< of Hashes with Symbol keys" => ->(w, rows) { HASHES.call(w, rows, true).each { |row| w << row } },
    "<< of Hashes with String keys" => ->(w, rows) { HASHES.call(w, rows, false).each { |row| w << row } },
    "append_rows of Hashes with Symbol keys" => ->(w, rows) { w.append_rows(HASHES.call(w, rows, true)) },
    "append_rows of Hashes with String keys" => ->(w, rows) { w.append_rows(HASHES.call(w, rows, false)) },
    "append_rows of Hashes without their nils, in slices of 7" => lambda { |w, rows|
      HASHES.call(w, rows, true).map(&:compact).each_slice(7) { |slice| w.append_rows(slice) }
    },
    "append_rows of Arrays and Hashes by turns" => lambda { |w, rows|
      hashes = [HASHES.call(w, rows, true), HASHES.call(w, rows, false)]
      w.append_rows(rows.each_index.map { |index| (index % 3).zero? ? rows[index] : hashes[index % 2][index] })
    },
    "append_rows in slices of 7" => ->(w, rows) { rows.each_slice(7) { |slice| w.append_rows(slice) } },
    "append_rows in slices of 1000" => ->(w, rows) { rows.each_slice(1000) { |slice| w.append_rows(slice) } },
    "append_batch of Arrays" => ->(w, rows) { w.append_batch(COLUMNS.call(w, rows)) },
    "append_batch of a Hash" => ->(w, rows) { w.append_batch(w.schema.names.zip(COLUMNS.call(w, rows)).to_h) },
    "append_batch in slices of 13" => lambda { |w, rows|
      rows.each_slice(13) { |slice| w.append_batch(COLUMNS.call(w, slice)) }
    },
    "<< and append_rows and append_batch in turn" => lambda { |w, rows|
      rows.each_slice(50).with_index do |slice, turn|
        case turn % 5
        when 0 then slice.each { |row| w << row }
        when 1 then w.append_rows(slice)
        when 2 then w.append_rows(HASHES.call(w, slice, turn.even?))
        when 3 then HASHES.call(w, slice, turn.even?).each { |row| w << row }
        else w.append_batch(COLUMNS.call(w, slice))
        end
      end
    }
  }.freeze

  # Writes +rows+ in every shape and with every number of threads, and
  # returns the digest all the files have, or fails naming the ones that
  # differ from the first.
  def one_file(schema, rows, shapes: SHAPES, **options)
    digests = shapes.flat_map do |shape, append|
      THREADS.map do |threads|
        file = Parket.write(@out, schema:, threads:, **options) { |w| append.call(w, rows) }

        assert_equal rows.size, file.num_rows
        ["#{shape}, #{threads} threads", Digest::SHA256.file(@out).hexdigest]
      end
    end
    odd = digests.reject { |_, digest| digest == digests[0][1] }.map(&:first)

    assert_empty odd, "these wrote another file than #{digests[0][0]}"
    digests[0][1]
  end

  def read_rows
    Parket.open(@out) { |f| f.each_row(as: :array).to_a }
  end

  # Every type the writer takes values for, nulls among them, in row
  # groups that the threads finish in an order of their own.
  def test_the_same_rows_give_the_same_bytes
    schema = { id: "int64 not null", small: :int8, n: :int32, big: :uint64, x: :float64, f: :float32, flag: :boolean,
               name: :string, cat: "string not null", blob: :binary, at: "time(us)", uuid: :uuid,
               code: "fixed_binary(3) not null" }
    rows = Array.new(5000) do |index|
      [index, (index % 200) - 100, (index % 7).zero? ? nil : index * 3, (index % 11).zero? ? nil : (2**63) + index,
       index * 0.25, (index % 5).zero? ? nil : index / 8.0, (index % 3).zero? ? nil : index.even?,
       (index % 13).zero? ? nil : "name-#{index}", %w[red green blue][index % 3], (index % 251).chr * (index % 17),
       (index % 9).zero? ? nil : (index * 104_729) % 86_400_000_000 * 1000,
       (index % 4).zero? ? nil : format("%08x-0000-4000-8000-%012x", index % 50, index % 50), [index % 256, 0, 255].pack("C*")]
    end
    one_file(schema, rows, row_group_rows: 700)

    assert_equal rows.map { |row| row[0, 9] + [row[9].b] + row[10, 2] + [row[12].b] }, read_rows
    Parket.open(@out) { |f| assert_equal [700] * 7 + [100], f.row_groups.map(&:num_rows) }
    # What is said of single columns is an option like any other.
    chosen = one_file(schema, rows, row_group_rows: 700, dictionary: { id: true, "uuid" => false, cat: :auto })

    refute_equal chosen, one_file(schema, rows, row_group_rows: 700, shapes: SHAPES.slice("append_rows"))
  end

  # Packed numbers are the same numbers: a column as the Integers and
  # Floats of an Array, as the buffer a reader makes of it, and as the
  # buffer Parket::Buffer.for makes of the bytes, by turns and all three
  # in one file. Times of day among them, which an Array holds in
  # nanoseconds and a buffer in the unit of the column.
  def test_values_and_buffers_of_either_kind_give_the_same_bytes
    schema = { id: "int64 not null", n: :int32, x: :float64, flag: :boolean, day: :date, at: "time(ms)", exact: "time(ns)" }
    rows = Array.new(5000) do |index|
      [index, (index % 7).zero? ? nil : index - 2500, index * 0.5, (index % 5).zero? ? nil : index.odd?,
       Date.new(2026, 1, 1) + (index % 300), (index % 11).zero? ? nil : (index * 7919) % 86_400_000 * 1_000_000,
       (index * 1_299_709) % 86_400_000_000_000]
    end
    expected = one_file(schema, rows, row_group_rows: 700, shapes: SHAPES.slice("append_rows", "append_batch of Arrays"))
    seed = File.join(@dir, "seed.parquet")
    FileUtils.cp(@out, seed)
    packs = { id: "q<", n: "l<", x: "E", flag: "C", day: "l<", at: "l<", exact: "q<" }
    types = { id: :int64, n: :int32, x: :float64, flag: :uint8, day: :int32, at: :int32, exact: :int64 }
    Parket.open(seed) do |f|
      read = ->(_w, slice, from) { f.schema.names.map { |name| f.column(name, offset: from, limit: slice.size).to_buffer } }
      made = lambda do |_w, slice, from|
        f.schema.names.map do |name|
          # The numbers of the file, as Column#to_buffer unpacks them.
          numbers = f.column(name, offset: from, limit: slice.size).to_buffer.to_a
          validity = [numbers.map { |number| number.nil? ? "0" : "1" }.join].pack("b*")
          Parket::Buffer.for(types.fetch(name.to_sym), numbers.map { |number| number || 0 }.pack("#{packs.fetch(name.to_sym)}*"),
                             validity: numbers.include?(nil) ? validity : nil)
        end
      end
      given = ->(w, slice, _from) { COLUMNS.call(w, slice) }
      shapes = {
        "buffers of a reader" => ->(w, all) { w.append_batch(read.call(w, all, 0)) },
        "buffers of Buffer.for" => ->(w, all) { w.append_batch(made.call(w, all, 0)) },
        "buffers of Buffer.for in slices of 999" => lambda { |w, all|
          all.each_slice(999).with_index { |slice, turn| w.append_batch(made.call(w, slice, turn * 999)) }
        },
        "all three by turns" => lambda { |w, all|
          all.each_slice(333).with_index do |slice, turn|
            w.append_batch([given, read, made][turn % 3].call(w, slice, turn * 333))
          end
        },
        "all three in one batch" => lambda { |w, all|
          columns = [given.call(w, all, 0), read.call(w, all, 0), made.call(w, all, 0)]
          w.append_batch(Array.new(w.schema.size) { |column| columns[column % 3][column] })
        }
      }

      assert_equal expected, one_file(schema, rows, shapes:, row_group_rows: 700)
    end
    assert_equal rows, read_rows
  end

  # Rows of many columns that are Hashes are converted fewer at a time
  # than a chunk has, which is nothing to the file: seventy columns, in
  # pieces of 468 rows, and three hundred, in pieces of 109, with row
  # groups and hand-offs that end inside a piece.
  def test_hashes_of_many_columns_give_the_same_bytes
    shapes = SHAPES.slice("append_rows", "append_rows of Hashes with Symbol keys", "append_rows of Hashes with String keys",
                          "append_rows of Hashes without their nils, in slices of 7",
                          "append_rows of Arrays and Hashes by turns", "<< of Hashes with Symbol keys", "append_batch of Arrays")
    { 70 => 2600, 300 => 700 }.each do |width, count|
      schema = Array.new(width) { |column| ["c#{column}", (column % 9).zero? ? "string" : "int64"] }.to_h
      rows = Array.new(count) do |index|
        Array.new(width) do |column|
          next nil if ((index + column) % 23).zero?

          (column % 9).zero? ? "v#{index % 50}-#{column}" : (index * 1000) + column
        end
      end
      one_file(schema, rows, shapes:, row_group_rows: 1100)

      assert_equal rows, read_rows, width
      with_write_tuning(handoff_rows: 500, grid_rows: 200) do
        one_file(schema, rows, shapes: shapes.slice("append_rows", "append_rows of Hashes with String keys"), row_group_rows: 900)
      end
    end
  end

  # The columns whose values are read by asking Ruby: dates, timestamps
  # and decimals. A Time is the same instant in whatever zone it comes,
  # an amount the same number as a BigDecimal and as the Integer it is,
  # and a BigDecimal the same by either way of reading it.
  def test_dates_times_and_decimals_give_the_same_bytes
    schema = { id: "int64 not null", day: :date, at: "timestamp(us, UTC)", wall: "timestamp(ms)",
               exact: "timestamp(ns, UTC) not null", cents: "decimal(9, 2)", amount: "decimal(18, 4) not null",
               rate: "decimal(38, 10)" }
    row = lambda do |index, local|
      instant = 1_767_225_600 + (index * 37)
      [index, (index % 7).zero? ? nil : Date.new(2026, 1, 1) + (index % 400),
       (index % 11).zero? ? nil : Time.at(instant, index % 1_000_000, :usec, in: local ? "+08:00" : "UTC"),
       (index % 5).zero? ? nil : Time.at(instant, index % 1000, :millisecond).utc,
       Time.at(instant, index * 7 % 1_000_000_000, :nsec, in: local ? "-03:30" : "UTC"),
       (index % 3).zero? ? nil : BigDecimal("#{index % 9_999_999}.#{format("%02d", index % 100)}"),
       local && (index % 4).zero? ? index * 5 : BigDecimal(index * 5),
       (index % 13).zero? ? nil : BigDecimal("#{index}e15") + BigDecimal("0.#{format("%010d", index)}")]
    end
    rows = Array.new(5000) { |index| row.call(index, false) }
    digests = %i[to_s exponent].map do |route|
      with_write_tuning(decimal_route: route) { one_file(schema, rows, row_group_rows: 700) }
    end

    assert_equal digests[0], digests[1]
    assert_equal rows, read_rows
    elsewhere = Array.new(5000) { |index| row.call(index, true) }

    assert_equal digests[0], one_file(schema, elsewhere, row_group_rows: 700,
                                                         shapes: SHAPES.slice("<<", "append_rows", "append_batch of Arrays",
                                                                              "append_rows of Hashes with Symbol keys"))
    # And a date and a timestamp as the buffer of their column.
    seed = File.join(@dir, "seed.parquet")
    FileUtils.cp(@out, seed)
    Parket.open(seed) do |f|
      packed = %w[day at wall exact]
      mixed = lambda do |w, given|
        w.append_batch(f.schema.names.each_with_index.map do |name, index|
          packed.include?(name) ? f.column(name).to_buffer : given.map { |cells| cells[index] }
        end)
      end

      assert_equal digests[0], one_file(schema, rows, shapes: { "buffers of dates and timestamps" => mixed },
                                                      row_group_rows: 700)
    end
  end

  # Values of 100 KB are handed off by their bytes, on the grid of rows,
  # and values of 3 MiB as soon as a column holds 8 MiB of them: where
  # that is must not depend on how the rows arrive. The row groups of the
  # long values take their threads longest, and are not the last.
  def test_long_values_give_the_same_bytes
    schema = { id: "int64 not null", text: :string, blob: :binary }
    long = Array.new(8) { |index| (97 + index).chr * (100 * 1024) }
    huge = Array.new(3) { |index| (65 + index).chr * (3 << 20) }
    rows = Array.new(1500) do |index|
      text = case index
             when 0...130 then long[index % 8]
             when 400...407 then huge[index % 3]
             else "short-#{index}"
             end
      [index, (index % 19).zero? ? nil : text, index < 60 ? long[index % 8].b : "b#{index}".b]
    end
    one_file(schema, rows, row_group_rows: 500, compression: :snappy)

    assert_equal rows, read_rows
  end

  # The same with what the test run may have tuned put aside, and then
  # with every wait a writer has forced on it: hand-offs of a few rows,
  # no room for rows that are not encoded yet, one row group at a time,
  # a sink that is slower than the encoders, threads for the smallest
  # file, and no thread to be had at all. And with what a writer decides
  # by the size of things decided the other way: no bytes that row
  # groups may hold before another is opened, room without end for long
  # values that wait, no file that is small enough to start no thread,
  # and none that is not.
  def test_the_settings_of_a_test_run_change_no_byte
    schema = { id: "int64 not null", name: :string, x: :float64 }
    rows = Array.new(3000) { |index| [index, (index % 9).zero? ? nil : "name-#{index % 400}", index * 0.5] }
    shapes = SHAPES.slice("<<", "append_rows", "append_rows of Hashes with String keys", "<< of Hashes with Symbol keys",
                          "append_batch in slices of 13")
    plain = { queue_bytes: 8 << 20, open_groups: 4, sink_delay: 0, inline_close: true, spawn: true, open_bytes: 0,
              long_queue_bytes: 0, small_bytes: 64 << 10 }
    reference = with_write_tuning(**plain) { one_file(schema, rows, shapes:, row_group_rows: 400) }
    [{ queue_bytes: 1 }, { open_groups: 1 }, { sink_delay: 1 }, { inline_close: false }, { spawn: false },
     { queue_bytes: 1, open_groups: 1, inline_close: false }, { open_groups: 0 }, { open_bytes: 1 },
     { open_bytes: 1, open_groups: 0, sink_delay: 1 }, { long_queue_bytes: 1 << 40, queue_bytes: 1 << 40 },
     { small_bytes: 0 }, { small_bytes: 1 << 40 }].each do |settings|
      digest = with_write_tuning(**plain, **settings) { one_file(schema, rows, shapes:, row_group_rows: 400) }

      assert_equal reference, digest, settings.inspect
    end
  end

  # A table of many columns that are written with dictionaries, which a
  # writer without threads encodes a column at a time once it has
  # gathered some megabytes of rows, or here some kilobytes: the same
  # bytes as a hand-off at a time, and as on threads.
  def test_a_wide_table_gives_the_same_bytes_however_its_rows_are_gathered
    schema = Array.new(80) { |column| ["c#{column}", column.even? ? :int32 : :string] }.to_h
    rows = Array.new(2500) do |row|
      Array.new(80) { |column| column.even? ? (row * (column + 1)) % 50 : "v#{(row + column) % 30}" }
    end
    shapes = SHAPES.slice("append_rows", "append_batch in slices of 13")
    [{}, { dictionary: true }, { dictionary: false }].each do |options|
      digests = [0, 20_000, 32 << 20, 1 << 40].map do |gather|
        with_write_tuning(handoff_rows: 100, gather_bytes: gather) do
          one_file(schema, rows, shapes:, row_group_rows: 1000, **options)
        end
      end

      assert_equal [digests[0]], digests.uniq, options.inspect
    end
    Parket.write(@out, schema:, threads: 0, row_group_rows: 1000) { |w| w.append_rows(rows) }

    assert_equal rows, read_rows
  end

  # A file of less than a hand-off is written by the thread that closes
  # it, and a file of many by threads: the same bytes.
  def test_a_file_of_one_hand_off_is_the_same_with_and_without_threads
    schema = { id: "int64 not null", name: :string }
    [0, 1, 5, 4096, 16_384, 16_385].each do |count|
      rows = Array.new(count) { |index| [index, "name-#{index}"] }
      one_file(schema, rows, shapes: SHAPES.slice("<<", "append_rows", "append_batch of Arrays",
                                                  "append_rows of Hashes with Symbol keys", "<< of Hashes with String keys"))
    end
  end

  # Columns given as buffers are the columns given as Arrays.
  def test_buffers_give_the_bytes_that_arrays_give
    schema = { id: "int64 not null", n: :int32, small: :int16, x: :float64, f: :float32, flag: :boolean, u: :uint8 }
    rows = Array.new(40_000) do |index|
      [index, (index % 7).zero? ? nil : index * 3, (index % 300) - 150, index * 0.25,
       (index % 5).zero? ? nil : index / 8.0, (index % 3).zero? ? nil : index.even?, index % 256]
    end
    arrays = one_file(schema, rows, shapes: SHAPES.slice("append_rows"), row_group_rows: 9000)
    seed = File.join(@dir, "seed.parquet")
    FileUtils.cp(@out, seed)
    Parket.open(seed) do |f|
      buffers = f.schema.names.map { |name| f.column(name).to_buffer }
      shapes = {
        "append_batch of buffers" => ->(w, _rows) { w.append_batch(buffers) },
        "append_batch of a Hash of buffers" => ->(w, _rows) { w.append_batch(f.schema.names.zip(buffers).to_h) },
        "append_batch of buffers and Arrays" => lambda { |w, given|
          w.append_batch(buffers.each_with_index.map { |buffer, index| index.odd? ? buffer : given.map { |row| row[index] } })
        },
        "append_batch of the buffers of each row group" => lambda { |w, _rows|
          f.row_groups.each_index do |group|
            w.append_batch(f.schema.names.map { |name| f.column(name, row_groups: group).to_buffer })
          end
        }
      }

      assert_equal arrays, one_file(schema, rows, shapes:, row_group_rows: 9000)
    end
    assert_equal rows, read_rows
  end
end
