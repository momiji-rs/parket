# frozen_string_literal: true

require "test_helper"
require "handmade"
require "stringio"
require "timeout"

# A long row group is cut into pieces, so that several threads decode it
# at once. Cutting must show in nothing but the time a scan takes: the
# same values, in the same batches, and the same error after the same
# rows as when the calling thread reads the row group whole, which is
# what `threads: 0` does and what every test here compares with.
#
# No fixture has a row group long enough to be cut, so most tests set the
# length of a piece through `Parket._tuning(task_rows:)`, which takes it
# as given. A piece is a whole number of batches all the same, so these
# tests read in small batches: a row scan, which decodes thousands of
# rows at a time, would leave every fixture whole. What parket decides
# for itself is tested at the end, on files that are built when the
# tests run.
class ParallelTest < Minitest::Test
  CATS = %w[alpha beta gamma delta epsilon].freeze

  # See ConcurrencyTest#with_tuning. `task_rows` is the length of a piece,
  # rounded up to whole batches.
  def with_tuning(**settings)
    previous = Parket.__send__(:_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  # The decode threads that are none of this test's, for a test that counts
  # those of its own scan in this process: it counts from here. A scan that
  # an earlier test left unfinished (an Enumerator that was not read to its
  # end), on a reader that it did not close either, keeps its threads until
  # the GC frees its cursor. So this collects first and gives those threads
  # a moment to end; what is left belongs to a cursor that something still
  # refers to. Where every scan is on threads (`rake test:threaded`) some
  # earlier test has always left one.
  def idle_workers
    GC.start
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    sleep 0.001 while Parket.__send__(:_live_workers).positive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    Parket.__send__(:_live_workers)
  end

  # The decode threads that scans in this process have started so far. A
  # test that asks how many threads a scan started, or whether it started
  # any, takes the difference across the scan: unlike the count of the
  # live ones it does not matter when that is read, and a thread that has
  # already ended still counts. No other scan may start in between, which
  # holds here: the tests run one at a time, and a scan that an earlier
  # test left unfinished started its threads when it began.
  def started_workers = Parket.__send__(:_started_workers)

  # A `to_buffer` read decodes this many rows at a time.
  def with_buffer_rows(rows)
    previous = Parket.__send__(:_buffer_rows, rows)
    yield
  ensure
    Parket.__send__(:_buffer_rows, previous) if previous
  end

  # Yields with every scan on threads and every row group that has two
  # pieces' worth of rows cut into pieces of +task_rows+, once with room
  # to decode ahead and once with every batch waiting for the one before.
  def in_pieces(task_rows)
    [64 << 20, 1].each do |readahead_bytes|
      with_tuning(inline_bytes: 0, task_rows:, readahead_bytes:) do
        yield "pieces of #{task_rows}, read-ahead #{readahead_bytes}"
      end
    end
  end

  # run_ruby for a script that a broken pipeline leaves waiting for ever.
  def run_ruby_or_give_up(script, *arguments) = run_ruby_within(120, script, *arguments)

  # What a read gives, or how it fails, as one value to compare. As text,
  # because NaN is not equal to itself and 0.0 is equal to -0.0.
  def outcome
    yield.inspect
  rescue Parket::Error => e
    "#{e.class}: #{e.message}"
  end

  # --- rg8.parquet: 1000 rows in eight row groups of 125 ---------------

  RG8 = "rg8.parquet"
  RG8_NAMES = %w[id n x s g d sparse flag].freeze

  def rg8_row(row)
    [row,
     row % 7 == 3 ? nil : (row * 3) - 1000,
     row % 11 == 5 ? nil : row * 0.25,
     row % 5 == 4 ? nil : "row-#{row}",
     "g#{row / 125}",
     (row % 13).zero? ? nil : Date.new(1970, 1, 1) + row,
     (row / 125).odd? ? row : nil,
     row.even?]
  end

  def rg8_rows(rows) = rows.map { |row| rg8_row(row) }

  def open_gen(name, threads:, &) = Parket.open(fixture("gen", name), threads:, &)

  # The rows of a scan that reads +size+ rows at a time.
  def rows_by(reader, size, **options)
    reader.each_batch(size:, as: :array, **options).flat_map(&:transpose)
  end

  # Pieces of one batch and of several; of 1, 5 and 60 rows, and of 63,
  # which leaves a row group of 125 one row short of two.
  def test_nullable_columns_in_several_row_groups
    expected = rg8_rows(0...1000)

    [[1, 1], [16, 1], [5, 5], [20, 5], [60, 20], [63, 7]].each do |task_rows, size|
      in_pieces(task_rows) do |pieces|
        [2, 4, 8].each do |threads|
          open_gen(RG8, threads:) do |f|
            assert_equal expected, rows_by(f, size), "#{pieces}, by #{size}, threads: #{threads}"
            assert_equal expected.map { |row| RG8_NAMES.zip(row).to_h },
                         f.each_batch(size:).flat_map { |columns| columns.values.transpose.map { |row| RG8_NAMES.zip(row).to_h } },
                         "#{pieces}, by #{size}, threads: #{threads}"
          end
        end
      end
    end
  end

  # Batches of 50 start at 0, 50 and 100 in every row group, however the
  # 125 rows of one are cut: a piece is a whole number of batches.
  def test_batches_keep_their_shape
    starts = (0...8).flat_map { |group| [0, 50, 100].map { |row| (group * 125) + row } }

    [1, 50, 51, 62].each do |task_rows|
      in_pieces(task_rows) do |pieces|
        [2, 4].each do |threads|
          open_gen(RG8, threads:) do |f|
            batches = f.each_batch(size: 50, columns: ["id"]).map { |columns| columns["id"] }

            assert_equal starts, batches.map(&:first), "#{pieces}, threads: #{threads}"
            assert_equal [50, 50, 25] * 8, batches.map(&:size), "#{pieces}, threads: #{threads}"
            assert_equal (0...1000).to_a, batches.flatten, "#{pieces}, threads: #{threads}"
            assert_equal 24, f.each_batch(size: 50).size
          end
        end
      end
    end
  end

  # `offset:` and `limit:` leave part of a row group, which is then cut
  # from its first row on: rows 385...485 of the file, in pieces of 21.
  def test_an_offset_and_a_limit_land_inside_the_pieces
    in_pieces(16) do |pieces|
      open_gen(RG8, threads: 4) do |f|
        batches = f.each_batch(size: 7, as: :array, row_groups: [3], offset: 10, limit: 100).to_a

        assert_equal rg8_rows(385...485), batches.flat_map(&:transpose), pieces
        assert_equal ([7] * 14) + [2], batches.map { |columns| columns.first.size }, pieces
        assert_equal rg8_rows([*640...750, *0...65]), rows_by(f, 3, row_groups: [5, 0, 2], offset: 15, limit: 175), pieces
        assert_equal rg8_rows(999...1000), rows_by(f, 1, offset: 999), pieces
        assert_empty rows_by(f, 1, offset: 1000), pieces
      end
    end
  end

  SIZES = [1, 7, 50, 125, 8192].freeze
  COLUMNS = [nil, %w[s id], %w[flag], %w[sparse x n], %w[d g]].freeze
  WINDOWS = [[0, nil], [3, nil], [0, 1], [130, 500], [124, 2], [999, nil], [61, 64]].freeze
  GROUPS = [nil, [5, 0, 2]].freeze

  # 2800 scans: every shape, batch size, selection of columns and of row
  # groups, offset and limit, in pieces of two lengths.
  def test_every_combination_of_options_reads_as_without_threads
    combinations = %i[hash array].product(SIZES, COLUMNS, WINDOWS, GROUPS)
    whole = open_gen(RG8, threads: 0) do |f|
      combinations.to_h do |as, size, columns, (offset, limit), row_groups|
        options = { as:, columns:, row_groups:, offset:, limit: }
        [options.merge(size:), [f.each_batch(size:, **options).to_a, f.each_row(**options).to_a]]
      end
    end

    assert_equal 700, whole.size
    [[1, 2], [16, 4]].each do |task_rows, threads|
      with_tuning(inline_bytes: 0, task_rows:) do
        open_gen(RG8, threads:) do |f|
          whole.each do |options, (batches, rows)|
            assert_equal batches, f.each_batch(**options).to_a, "#{options}, pieces of #{task_rows}"
            assert_equal rows, f.each_row(**options.except(:size)).to_a, "#{options}, pieces of #{task_rows}"
          end
        end
      end
    end
  end

  # --- dict.parquet: 600 rows in three row groups of 200 ---------------

  # Four data pages of 50 rows to a chunk, behind one dictionary page in
  # three of the columns. A piece that starts after the first page has
  # to find the dictionary all the same, and `fallback` stops using its
  # dictionary part of the way through each chunk.
  def dict_row(row)
    [row % 10 == 9 ? nil : CATS[row % 5], format("code-%02d", row % 50), format("value-%04d", row), "p#{row}"]
  end

  def test_dictionary_encoded_columns
    expected = (0...600).map { |row| dict_row(row) }

    # 50 and 100 start every piece on a page, the others inside one.
    [[1, 1], [16, 8], [50, 10], [70, 10], [100, 25]].each do |task_rows, size|
      in_pieces(task_rows) do |pieces|
        [2, 4].each do |threads|
          open_gen("dict.parquet", threads:) do |f|
            assert_equal expected, rows_by(f, size), "#{pieces}, by #{size}, threads: #{threads}"
            assert_equal expected.map(&:first), rows_by(f, size, columns: ["cat"]).flatten(1),
                         "#{pieces}, by #{size}, threads: #{threads}"
            assert_equal expected.rotate(200).first(400).map { |row| [row[2]] },
                         rows_by(f, size, columns: ["fallback"], row_groups: [1, 2, 0], limit: 400),
                         "#{pieces}, by #{size}, threads: #{threads}"
          end
        end
      end
    end
  end

  # Runs the block with the dictionary hint switched on or off; see
  # DictionaryTest.
  def with_hint(enabled)
    previous = Parket.__send__(:_dictionary_hint, enabled)
    yield
  ensure
    Parket.__send__(:_dictionary_hint, previous) unless previous.nil?
  end

  # How many String objects the cells of +values+ are.
  def objects(values) = values.compact.uniq(&:object_id).size

  # `cat` and `code` are read as keys into their dictionaries, with one
  # String kept per value; see DictionaryTest. Every piece decodes the
  # dictionary page of its row group for itself, so the Strings of one
  # piece have to serve the next, whose dictionary is another array of
  # the same values. Cut or whole, a column is as many Strings.
  def test_pieces_share_the_strings_of_their_dictionary
    expected = (0...600).map { |row| dict_row(row) }
    whole = open_gen("dict.parquet", threads: 0) { |f| f.each_batch(as: :array, size: 8).to_a }

    assert_equal [5, 50, 600, 600], whole.transpose.map { |cells| objects(cells.flatten(1)) }
    [[8, 8], [16, 8], [50, 10], [70, 10]].each do |task_rows, size|
      in_pieces(task_rows) do |pieces|
        [2, 4, 8].each do |threads|
          open_gen("dict.parquet", threads:) do |f|
            batches = f.each_batch(as: :array, size:).to_a
            codes = f.each_batch(as: :array, size:, columns: ["code"], offset: 130, limit: 400).to_a
            plain = with_hint(false) { f.each_batch(as: :array, size:).to_a }

            assert_equal expected, batches.flat_map(&:transpose), "#{pieces}, by #{size}, threads: #{threads}"
            assert_equal plain, batches, "#{pieces}, by #{size}, threads: #{threads}"
            assert_equal [5, 50, 600, 600], batches.transpose.map { |cells| objects(cells.flatten(1)) },
                         "#{pieces}, by #{size}, threads: #{threads}"
            assert_equal [540, 600, 600, 600], plain.transpose.map { |cells| objects(cells.flatten(1)) },
                         "#{pieces}, by #{size}, threads: #{threads}"
            assert_equal expected[130, 400].map { |row| row[1] }, codes.flat_map(&:first),
                         "#{pieces}, by #{size}, threads: #{threads}"
            assert_equal 50, objects(codes.flat_map(&:first)), "#{pieces}, by #{size}, threads: #{threads}"
          end
        end
      end
    end
  end

  # A cache with room for two of the five values of `cat`: the cells of
  # the other three get a String each, 120, 120 and 60 of them, whichever
  # piece they are in.
  def test_pieces_with_a_dictionary_larger_than_its_cache
    expected = (0...600).map { |row| dict_row(row)[0] }
    previous = Parket.__send__(:_dictionary_cache, 2)
    in_pieces(16) do |pieces|
      [0, 4].each do |threads|
        open_gen("dict.parquet", threads:) do |f|
          cells = f.each_batch(as: :array, size: 8, columns: ["cat"]).flat_map(&:first)

          assert_equal expected, cells, "#{pieces}, threads: #{threads}"
          assert_equal 302, objects(cells), "#{pieces}, threads: #{threads}"
        end
      end
    end
  ensure
    Parket.__send__(:_dictionary_cache, previous) if previous
  end

  # --- v2_zstd.parquet: 23 rows in v2 pages of five --------------------

  # DELTA_BINARY_PACKED in `id`, DELTA_BYTE_ARRAY in `s` and RLE in
  # `flag`: encodings whose values cannot be skipped without decoding
  # the ones before.
  def v2_row(row)
    [row, (row % 3).zero? ? nil : "s#{row}", CATS[row % 5], row % 7 == 6 ? nil : row.even?]
  end

  def test_v2_pages_and_delta_encodings
    expected = (0...23).map { |row| v2_row(row) }

    # Pieces of 5 and 10 start on a page, the others inside one.
    [[1, 1], [2, 1], [5, 1], [7, 1], [11, 1], [4, 2], [9, 3], [10, 5]].each do |task_rows, size|
      in_pieces(task_rows) do |pieces|
        [2, 4].each do |threads|
          open_gen("v2_zstd.parquet", threads:) do |f|
            assert_equal expected, rows_by(f, size, columns: %w[id s cat flag]), "#{pieces}, by #{size}, threads: #{threads}"
            assert_equal expected.map { |row| row.values_at(1, 3) }, rows_by(f, size, columns: %w[s flag]),
                         "#{pieces}, by #{size}, threads: #{threads}"
            assert_equal expected[9, 11].map { |row| [row.first] }, rows_by(f, size, columns: ["id"], offset: 9, limit: 11),
                         "#{pieces}, by #{size}, threads: #{threads}"
          end
        end
      end
    end
  end

  # `tags` is a list. With it selected the row group stays whole, and
  # reads as it always did.
  def test_a_repeated_column_is_read_whole
    tags = (0...23).map { |row| row % 4 == 3 ? nil : Array.new(row % 4) { |k| "t#{row}-#{k}" } }

    in_pieces(2) do |pieces|
      open_gen("v2_zstd.parquet", threads: 4) do |f|
        assert_equal (0...23).map { |row| v2_row(row) + [tags[row]] }, rows_by(f, 1), pieces
        assert_equal tags, rows_by(f, 2, columns: ["tags"]).flatten(1), pieces
      end
    end
  end

  # --- nested_rg.parquet: 60 rows in four row groups of 15 -------------

  POINTLESS = [5, 6, 7, 35, 39, 40, 58].freeze

  # A struct is not repeated, so its row groups are cut, and the three
  # leaves of every piece have to line up again, nulls included.
  def test_a_struct_column
    expected = (0...60).map do |row|
      [row, POINTLESS.include?(row) ? nil : { "x" => row * 0.5, "y" => -row.to_f, "label" => CATS[row % 5] }]
    end

    [[1, 1], [4, 2], [7, 1]].each do |task_rows, size|
      in_pieces(task_rows) do |pieces|
        open_gen("nested_rg.parquet", threads: 4) do |f|
          assert_equal expected, rows_by(f, size, columns: %w[id point]), "#{pieces}, by #{size}"
          assert_equal expected[20, 30].map { |row| [row.last] }, rows_by(f, size, columns: ["point"], offset: 20, limit: 30),
                       "#{pieces}, by #{size}"
        end
      end
    end
  end

  # --- every fixture ---------------------------------------------------

  FIXTURES = Dir[File.join(FixtureHelper::FIXTURE_ROOT, "{gen,pyarrow,parquet-ruby}", "*.parquet")].freeze
  # Two scans of every file and a buffer of every column, twice over.
  READS = 2558

  # Every checked-in file in pieces of one row and of two, as batches of
  # all its columns and as the buffer of each: all the types there are,
  # the files of other writers, and the columns that cannot be read.
  def test_every_fixture_reads_as_without_threads
    assert_equal 40, FIXTURES.size

    reads = 0
    with_buffer_rows(1) do
      FIXTURES.each do |path|
        whole = Parket.open(path, threads: 0) { |f| fixture_reads(f) }
        [1, 2].each do |task_rows|
          with_tuning(inline_bytes: 0, task_rows:) do
            cut = Parket.open(path, threads: 3) { |f| fixture_reads(f) }

            assert_equal whole, cut, "#{path}, pieces of #{task_rows}"
            reads += cut.size
          end
        end
      end
    end

    assert_equal READS, reads
  end

  def fixture_reads(reader)
    reads = { "batches of 1" => outcome { reader.each_batch(size: 1, as: :array).to_a },
              "batches of 2" => outcome { reader.each_batch(size: 2, as: :array, offset: 1).to_a } }
    reader.schema.names.uniq.each do |name|
      reads["buffer #{name}"] = outcome do
        buffer = reader.column(name).to_buffer
        [buffer.type, buffer.to_s, buffer.validity, buffer.null_count]
      end
    end
    reads
  end

  # --- buffers ---------------------------------------------------------

  def test_buffers_are_packed_from_the_pieces_in_order
    whole = open_gen(RG8, threads: 0) do |f|
      %w[id n x d sparse flag].to_h { |name| [name, f.column(name).to_buffer] }
    end

    assert_equal (0...1000).to_a, whole["id"].to_a
    assert_equal rg8_rows(0...1000).map { |row| row[1] }, whole["n"].to_a
    with_buffer_rows(7) do
      [1, 16, 60].each do |task_rows|
        in_pieces(task_rows) do |pieces|
          open_gen(RG8, threads: 4) do |f|
            whole.each do |name, buffer|
              cut = f.column(name).to_buffer

              assert_equal [buffer.to_s, buffer.validity, buffer.null_count, buffer.size, buffer.type],
                           [cut.to_s, cut.validity, cut.null_count, cut.size, cut.type], "#{name}, #{pieces}"
            end
            assert_equal whole["x"].to_a[130, 500], f.column("x", offset: 130, limit: 500).to_buffer.to_a, pieces
            assert_equal whole["sparse"].to_a[625, 125] + whole["sparse"].to_a[0, 125],
                         f.column("sparse", row_groups: [5, 0]).to_buffer.to_a, pieces
          end
        end
      end
    end
  end

  # --- broken files ----------------------------------------------------

  # The third data page of `plain` in row group 0 of dict.parquet, which
  # holds rows 100...150, starts at byte 2474 with its header; its
  # compressed values start at byte 2493.
  DAMAGE = {
    2474 => "Required field type_ is missing",
    2495 => "snappy: corrupt input (expected valid offset but got offset 2; dst position: 0)",
    2507 => "encountered non UTF-8 data: invalid utf-8 sequence of 1 bytes from index 1"
  }.freeze

  def damaged_dict(at)
    bytes = File.binread(fixture("gen", "dict.parquet"))
    bytes.setbyte(at, bytes.getbyte(at) ^ 0xFF)
    bytes
  end

  # With pieces of 60, the damaged page is read by the second piece and
  # the third starts inside it; with 110, the first piece reads it and
  # the second starts inside it; with 150, the second piece skips it by
  # its header. Whichever thread finds the damage first, the scan fails
  # when the block has had the ten batches before it, and not earlier.
  def test_an_error_in_a_later_piece_is_raised_at_its_place
    DAMAGE.each do |at, message|
      bytes = damaged_dict(at)
      [[0, 0], [2, 60], [4, 60], [4, 110], [4, 150], [8, 10]].each do |threads, task_rows|
        in_pieces(task_rows) do |pieces|
          Parket.open(StringIO.new(bytes), threads:) do |f|
            firsts = []
            error = assert_raises(Parket::FormatError, "byte #{at}, threads: #{threads}, #{pieces}") do
              f.each_batch(size: 10, columns: %w[plain code], row_groups: [0]) do |columns|
                sleep 0.02 if firsts.empty?
                firsts << columns["plain"].first
              end
            end

            assert_equal message, error.message, "byte #{at}, threads: #{threads}, #{pieces}"
            assert_equal (0...100).step(10).map { |row| "p#{row}" }, firsts, "byte #{at}, threads: #{threads}, #{pieces}"
            # The other row groups, and the other columns of this one, still read.
            assert_equal (200...600).map { |row| dict_row(row) }, f.each_row(as: :array, offset: 200).to_a
            assert_equal (0...200).map { |row| format("code-%02d", row % 50) }, f.column("code", limit: 200).to_a
          end
        end
      end
    end
  end

  # One byte flipped, at every third position of the pages of
  # dict.parquet and at every position of those of v2_zstd.parquet: page
  # headers, levels, dictionaries, compressed values. Whatever a read
  # makes of the file whole, values or an error after so many batches,
  # it makes of it in pieces.
  def test_damage_anywhere_reads_as_without_threads
    { "dict.parquet" => [(4...9000).step(3), nil, 10, 60], "v2_zstd.parquet" => [4...1100, %w[id s cat flag], 2, 4] }
      .each do |name, (positions, columns, size, task_rows)|
      pristine = File.binread(fixture("gen", name))
      failed = 0
      positions.each do |at|
        bytes = pristine.dup
        bytes.setbyte(at, bytes.getbyte(at) ^ 0xFF)
        whole = damage_outcome(bytes, 0, columns, size)
        failed += 1 if whole.last
        with_tuning(inline_bytes: 0, task_rows:) do
          assert_equal whole, damage_outcome(bytes, 3, columns, size), "#{name}, byte #{at}"
        end
      end

      # Most positions do fail: the sweep is not one of healthy files.
      assert_operator failed, :>, positions.size / 2, name
    end
  end

  # A flipped byte makes a count absurd, and a page with an absurd count
  # fails wherever it is read. A count that is off by a little is another
  # kind of damage: the page still decodes, to a few rows more or fewer
  # than it should. So every byte of the pages of v2_zstd.parquet is also
  # set one higher, one lower, to twice its value and to 1.
  def test_damage_by_a_little_reads_as_without_threads
    pristine = File.binread(fixture("gen", "v2_zstd.parquet"))
    differed = 0
    (4...1100).each do |at|
      byte = pristine.getbyte(at)
      [byte + 1, byte - 1, byte * 2, 1].map { |changed| changed & 0xFF }.uniq.each do |changed|
        next if changed == byte

        bytes = pristine.dup
        bytes.setbyte(at, changed)
        whole = damage_outcome(bytes, 0, %w[id s cat flag], 2)
        differed += 1 unless whole == [V2_BATCHES, nil]
        with_tuning(inline_bytes: 0, task_rows: 4) do
          assert_equal whole, damage_outcome(bytes, 3, %w[id s cat flag], 2), "byte #{at} set to #{changed}"
        end
      end
    end

    # Most changes do show: the sweep is not one of healthy files.
    assert_operator differed, :>, 2000
  end

  V2_BATCHES = (0...23).each_slice(2).map do |rows|
    [rows, rows.map { |row| (row % 3).zero? ? nil : "s#{row}" }, rows.map { |row| CATS[row % 5] },
     rows.map { |row| row % 7 == 6 ? nil : row.even? }]
  end.inspect.freeze

  # Two changes that the sweep above makes, spelled out, because each
  # used to read differently in pieces. A version 2 page states its rows
  # and its values, and a reader that skips the page went by the one
  # where a reader that decodes it goes by the other.
  def test_a_page_that_misstates_its_rows_or_its_values
    pristine = File.binread(fixture("gen", "v2_zstd.parquet"))
    # Byte 48 is the row count of the first page of `id`: 5 rows, as 0x0a.
    # The page still holds 5, and so the file reads as if nothing were
    # wrong, in pieces too.
    rows = pristine.dup
    rows.setbyte(48, 0x02)
    # Byte 284 is the value count of a page of `s`, 5 as well. With 7 the
    # page runs out of values, the same way after the same rows.
    values = pristine.dup
    values.setbyte(284, 0x0e)

    assert_equal [0x0a, 0x0a], [pristine.getbyte(48), pristine.getbyte(284)]
    assert_equal [V2_BATCHES, nil], damage_outcome(rows, 0, %w[id s cat flag], 2)
    whole = damage_outcome(values, 0, %w[flag s cat], 7)

    assert_equal "Parket::FormatError: StructArrayReader out of sync in read_records, expected 4 read, got 2", whole.last
    [[2, 4], [4, 2], [7, 2], [1, 3]].each do |task_rows, threads|
      in_pieces(task_rows) do |pieces|
        assert_equal [V2_BATCHES, nil], damage_outcome(rows, threads, %w[id s cat flag], 2), pieces
        assert_equal whole, damage_outcome(values, threads, %w[flag s cat], 7), pieces
      end
    end
  end

  # What a scan of the column "v" of +bytes+ gives, or how it ends, for
  # each way of reading a column; `size` rows at a time.
  def reads_of_v(bytes, threads, size, **options)
    Parket.open(StringIO.new(bytes), threads:) do |f|
      seen = []
      batches = outcome { f.each_batch(size:, **options) { |columns| seen.concat(columns["v"]) } && seen }
      { "each_batch" => [seen, batches], "to_a" => outcome { f.column("v", **options).to_a },
        "to_buffer" => with_buffer_rows(size) { outcome { f.column("v", **options).to_buffer.to_a } } }
    end
  end

  # Eight version 2 pages of ten rows whose value is the row index, with
  # one header wrong, read whole and in pieces of 4, 8 and 12 rows: pieces
  # that end on a page, inside one, and inside the damaged one.
  #
  # A page that states four values too many has room for them in the
  # padding of its definition levels, and decodes to four nulls that the
  # file does not hold; one that states four too few leaves four values
  # unread. Either way every row after it moves, and the row group does
  # not hold the 80 rows it declares. A piece that skipped such a page by
  # the rows its header states used to start four rows off, so that the
  # pieces came to 80 rows after all, some of them twice.
  def test_pages_whose_headers_miscount_read_the_same_in_pieces
    more = Handmade.v2_pages(8, 10, stated: { 3 => { values: 14 } })
    fewer = Handmade.v2_pages(8, 10, optional: false, stated: { 3 => { values: 6 } })
    moved = Handmade.v2_pages(8, 10, optional: false, stated: { 3 => { rows: 6 }, 4 => { rows: 14 } })
    too_many = "Parket::FormatError: row group 0 holds more than the 80 rows its metadata declares"
    too_few = "Parket::FormatError: row group 0 holds 76 rows but its metadata declares 80"
    shifted = [*0...30, *30...40, nil, nil, nil, nil, *40...76]
    expected = {
      more => { "each_batch" => [shifted, too_many], "to_a" => too_many, "to_buffer" => too_many },
      fewer => { "each_batch" => [[*0...36, *40...80], too_few], "to_a" => too_few, "to_buffer" => too_few },
      # The rows that two headers disagree about are all there.
      moved => { "each_batch" => [[*0...80], [*0...80].inspect], "to_a" => [*0...80].inspect, "to_buffer" => [*0...80].inspect }
    }

    expected.each_with_index do |(bytes, reads), file|
      assert_equal reads, reads_of_v(bytes, 0, 4), "file #{file}, whole"
      [4, 8, 12].each do |task_rows|
        in_pieces(task_rows) do |pieces|
          [2, 4].each do |threads|
            assert_equal reads, reads_of_v(bytes, threads, 4), "file #{file}, #{pieces}, threads: #{threads}"
          end
        end
      end
    end
  end

  # `offset:` skips pages as a piece does. Rows 45...52 of the three
  # files above: where a page before them miscounts, they are the rows a
  # read of the whole row group counts to, and not the ones the headers
  # add up to.
  def test_an_offset_past_a_page_that_miscounts
    more = Handmade.v2_pages(8, 10, stated: { 3 => { values: 14 } })
    fewer = Handmade.v2_pages(8, 10, optional: false, stated: { 3 => { values: 6 } })
    moved = Handmade.v2_pages(8, 10, optional: false, stated: { 3 => { rows: 6 }, 4 => { rows: 14 } })

    { more => [*41...48], fewer => [*49...56], moved => [*45...52] }.each do |bytes, rows|
      [0, 4].each do |threads|
        with_tuning(inline_bytes: 0) do
          assert_equal({ "each_batch" => [rows, rows.inspect], "to_a" => rows.inspect, "to_buffer" => rows.inspect },
                       reads_of_v(bytes, threads, 4, offset: 45, limit: 7), "threads: #{threads}")
        end
      end
    end
  end

  # The last piece of a row group reads on past its rows, to fail as the
  # reader of the whole row group does if the pages do not end there.
  # arrow-rs words some of its errors with the number of rows it was
  # asked for, so the piece has to ask as that reader does: for a batch
  # at a time, and not for the rows it has left and one more.
  #
  # The last of eight pages of ten rows states 14 values and has levels
  # for its ten, as one run that ends with them. Read seven rows at a
  # time, the last batch finds three rows where the header promises
  # seven.
  def test_the_last_piece_asks_for_rows_as_the_whole_row_group_does
    bytes = Handmade.v2_pages(8, 10, exact: true, stated: { 7 => { values: 14 } })
    message = "Parket::FormatError: insufficient definition levels read from column - expected 7, got 3"
    # `to_a` decodes the 80 rows in one batch, and is asked for four more.
    at_once = "Parket::FormatError: insufficient definition levels read from column - expected 4, got 0"
    reads = { "each_batch" => [[*0...77], message], "to_a" => at_once, "to_buffer" => message }

    assert_equal reads, reads_of_v(bytes, 0, 7)
    [[2, 7], [4, 7], [4, 14], [3, 21]].each do |threads, task_rows|
      in_pieces(task_rows) do |pieces|
        assert_equal reads, reads_of_v(bytes, threads, 7), "#{pieces}, threads: #{threads}"
      end
    end
  end

  # The batches a scan of +bytes+ yields, and the error that ends it.
  def damage_outcome(bytes, threads, columns, size)
    batches = []
    Parket.open(StringIO.new(bytes), threads:) do |f|
      f.each_batch(size:, as: :array, columns:) { |batch| batches << batch }
    end
    [batches.inspect, nil]
  rescue Parket::Error => e
    [batches.inspect, "#{e.class}: #{e.message}"]
  end

  # Byte 139 of data.parquet is the file's row count and byte 265 that of
  # its only row group: 0x06, three rows. See error_test.
  def miscounted(byte)
    bytes = File.binread(fixture("parquet-ruby", "data.parquet"))
    bytes.setbyte(139, byte)
    bytes.setbyte(265, byte)
    StringIO.new(bytes)
  end

  # 0x04 declares two rows where the pages hold three. Read whole, the
  # row group gives itself away by not ending; its last piece has to look
  # for a row past its own to do the same.
  def test_a_row_group_with_more_rows_than_it_declares
    message = "row group 0 holds more than the 2 rows its metadata declares"

    [[0, 0], [2, 1], [4, 1]].each do |threads, task_rows|
      in_pieces(task_rows) do |pieces|
        Parket.open(miscounted(0x04), threads:) do |f|
          seen = []
          error = assert_raises(Parket::FormatError, "threads: #{threads}, #{pieces}") do
            f.each_batch(size: 1, columns: ["id"]) { |columns| seen << columns["id"] }
          end

          assert_equal message, error.message, "threads: #{threads}, #{pieces}"
          assert_equal [[1], [2]], seen, "threads: #{threads}, #{pieces}"
          with_buffer_rows(1) do
            assert_equal message, assert_raises(Parket::FormatError) { f.column("id").to_buffer }.message
          end
          # Part of the row group is still read as it was asked for.
          assert_equal [[[1], ["name_1"]]], f.each_batch(size: 1, as: :array, limit: 1).to_a
        end
      end
    end
  end

  # 0x08 declares four rows. The piece that holds the fourth finds none.
  def test_a_row_group_with_fewer_rows_than_it_declares
    message = "row group 0 holds 3 rows but its metadata declares 4"

    [[0, 0], [2, 1], [4, 1], [4, 2]].each do |threads, task_rows|
      in_pieces(task_rows) do |pieces|
        with_buffer_rows(1) do
          Parket.open(miscounted(0x08), threads:) do |f|
            seen = []
            error = assert_raises(Parket::FormatError, "threads: #{threads}, #{pieces}") do
              f.each_batch(size: 1, columns: ["id"]) { |columns| seen << columns["id"] }
            end

            assert_equal message, error.message, "threads: #{threads}, #{pieces}"
            assert_equal [[1], [2], [3]], seen, "threads: #{threads}, #{pieces}"
            assert_equal message, assert_raises(Parket::FormatError) { f.column("id").to_buffer }.message
          end
        end
      end
    end
  end

  # --- which row groups are cut ----------------------------------------

  # ARGV: handmade.rb and a fixture directory. Prints, for one scan after
  # another, how many decode threads it put to work. A scan has a thread
  # for each of its tasks, up to `threads:`.
  #
  # That is the number of threads the scan started, and not the number
  # alive when its first batch arrived, which is what this used to print,
  # with a pause of 30 ms before every batch to keep the threads from
  # being done by then. A thread is gone once it has nothing left to
  # decode, however far the scan has got, so that count was a race with
  # the block that took it: the scan of 23 rows in one batch had 30 ms to
  # be counted in, and the ones in pieces of two batches had 60.
  THREADS_AT_WORK = <<~'RUBY'
    require "parket"
    require "stringio"
    require ARGV[0]

    # One REQUIRED INT32 column "n", the row index, in one row group, as
    # uncompressed PLAIN pages of +page_rows+ rows.
    def flat(rows, page_rows)
      t = Handmade::Thrift
      pages = (0...rows).each_slice(page_rows).map { |part| Handmade.__send__(:page, part.size, part.pack("l<*")) }.join
      schema = [Handmade.__send__(:group, "schema", 1, nil), Handmade.__send__(:leaf, "n", Handmade::INT32)]
      chunk = Handmade.__send__(:chunk, Handmade::INT32, ["n"], rows, 4, pages)
      row_group = t.struct([[1, *t.list(t::STRUCT, [chunk])], [2, *t.i64(pages.bytesize)], [3, *t.i64(rows)]])
      footer = t.struct([[1, *t.i32(1)], [2, *t.list(t::STRUCT, schema)], [3, *t.i64(rows)],
                         [4, *t.list(t::STRUCT, [row_group])], [6, *t.string("handmade")]])
      "PAR1".b << pages << footer << [footer.bytesize].pack("V") << "PAR1"
    end

    def tuned(**settings)
      previous = Parket.__send__(:_tuning, **settings)
      yield
    ensure
      Parket.__send__(:_tuning, **previous)
    end

    def threads_at_work(source, threads, **options)
      source = StringIO.new(source) unless source.start_with?("/")
      before = Parket.__send__(:_started_workers)
      Parket.open(source, threads:) { |f| f.each_batch(**options) { break } }
      Parket.__send__(:_started_workers) - before
    end

    def report(label, source, threads, **options)
      at_work = threads_at_work(source, threads, **options)
      sum, sizes = Parket.open(StringIO.new(source), threads:) do |f|
        batches = f.each_batch(**options).map { |columns| columns["n"] }
        [batches.sum(&:sum), batches.map(&:size).tally]
      end
      # Not Hash#inspect, which Ruby 3.4 changed: this prints as 3.4 does.
      sizes = sizes.map { |size, count| "#{size} => #{count}" }
      puts "#{label}: #{at_work} at work, sum #{sum}, batches {#{sizes.join(", ")}}"
    end

    # Whatever a run of the suite was started with: 0 leaves the length of
    # a piece to parket.
    Parket.__send__(:_tuning, task_rows: 0)

    case ARGV[2]
    when "pages"
      report "300,000 rows in pages of 20,000", flat(300_000, 20_000), 4
      report "the same on 2 threads", flat(300_000, 20_000), 2
      report "the same on 1 thread", flat(300_000, 20_000), 1
      report "the same in batches of 65,536", flat(300_000, 20_000), 4, size: 65_536
      report "262,144 rows", flat(262_144, 20_000), 4
      report "262,143 rows", flat(262_143, 20_000), 4
      report "300,000 rows in one page", flat(300_000, 300_000), 4
      report "300,000 rows in pages of 2,000", flat(300_000, 2_000), 4
      report "300,000 rows in pages of 100,000", flat(300_000, 100_000), 4
      report "600,000 rows in pages of 100,000", flat(600_000, 100_000), 4
      report "2,097,153 rows in pages of 20,000", flat(2_097_153, 20_000), 16
    when "fixtures"
      v2 = File.join(ARGV[1], "v2_zstd.parquet")
      nested = File.join(ARGV[1], "nested_rg.parquet")
      tuned(inline_bytes: 0, task_rows: 4) do
        puts "23 rows, flat columns: #{threads_at_work(v2, 8, size: 2, columns: %w[id s cat flag])} at work"
        puts "23 rows with a list: #{threads_at_work(v2, 8, size: 2)} at work"
        puts "4 x 15 rows, a struct: #{threads_at_work(nested, 16, size: 2, columns: %w[id point])} at work"
        puts "4 x 15 rows, a map: #{threads_at_work(nested, 16, size: 2, columns: %w[id attrs])} at work"
        puts "23 rows on 1 thread: #{threads_at_work(v2, 1, size: 2, columns: %w[id])} at work"
        puts "23 rows in batches of 8192: #{threads_at_work(v2, 8, columns: %w[id])} at work"
      end
      tuned(inline_bytes: 0) do
        puts "23 rows, as parket cuts them: #{threads_at_work(v2, 8, size: 2, columns: %w[id])} at work"
      end
    end
  RUBY

  def threads_at_work(part)
    output, status = run_ruby_or_give_up(THREADS_AT_WORK, File.expand_path("handmade.rb", __dir__),
                                         File.join(FixtureHelper::FIXTURE_ROOT, "gen"), part)

    assert_predicate status, :success?, output
    output
  end

  # What parket does when nothing tells it how long a piece is to be. A
  # piece is at least 131,072 rows and four batches; a row group has to
  # have two pieces' worth of rows; and its pages have to be neither so
  # long that every piece would decompress most of the row group, nor so
  # short that reading their headers is the larger part of the work.
  def test_the_row_groups_parket_cuts_by_itself
    assert_equal <<~TEXT, threads_at_work("pages")
      300,000 rows in pages of 20,000: 3 at work, sum 44999850000, batches {8192 => 36, 5088 => 1}
      the same on 2 threads: 2 at work, sum 44999850000, batches {8192 => 36, 5088 => 1}
      the same on 1 thread: 1 at work, sum 44999850000, batches {8192 => 36, 5088 => 1}
      the same in batches of 65,536: 1 at work, sum 44999850000, batches {65536 => 4, 37856 => 1}
      262,144 rows: 2 at work, sum 34359607296, batches {8192 => 32}
      262,143 rows: 1 at work, sum 34359345153, batches {8192 => 31, 8191 => 1}
      300,000 rows in one page: 1 at work, sum 44999850000, batches {8192 => 36, 5088 => 1}
      300,000 rows in pages of 2,000: 1 at work, sum 44999850000, batches {8192 => 36, 5088 => 1}
      300,000 rows in pages of 100,000: 1 at work, sum 44999850000, batches {8192 => 36, 5088 => 1}
      600,000 rows in pages of 100,000: 3 at work, sum 179999700000, batches {8192 => 73, 1984 => 1}
      2,097,153 rows in pages of 20,000: 9 at work, sum 2199024304128, batches {8192 => 256, 1 => 1}
    TEXT
  end

  # The same for version 2 pages, with what parket ships with and no
  # setting of a test: 600,120 rows in thirty pages, which four threads
  # read in five pieces. Page 3 states four values more than its rows in
  # one file and four fewer in the other, and each file has to fail for
  # four threads as it does for none; see
  # test_pages_whose_headers_miscount_read_the_same_in_pieces.
  def test_a_row_group_parket_cuts_by_itself_with_a_page_that_miscounts
    rows = 30 * 20_004
    intact = Handmade.v2_pages(30, 20_004)
    more = Handmade.v2_pages(30, 20_004, stated: { 3 => { values: 20_008 } })
    fewer = Handmade.v2_pages(30, 20_004, optional: false, stated: { 3 => { values: 20_000 } })
    too_many = "Parket::FormatError: row group 0 holds more than the 600120 rows its metadata declares"
    too_few = "Parket::FormatError: row group 0 holds 600116 rows but its metadata declares 600120"

    with_tuning(task_rows: 0, inline_bytes: 128 * 1024, delay_ms: 0) do
      # The threads the scan started, and not the ones alive at its first
      # batch: nothing but a pause before every batch kept those from
      # being done by then. See started_workers.
      before = started_workers
      Parket.open(StringIO.new(intact), threads: 4) { |f| f.each_batch { break } }

      assert_equal 4, started_workers - before
      [0, 1, 2, 4].each do |threads|
        Parket.open(StringIO.new(intact), threads:) { |f| assert_equal rows * (rows - 1) / 2, f.column("v").to_a.sum }
        # The batch that would be one too many is not yielded; the one
        # that comes up short is.
        { more => [598_016, too_many], fewer => [600_116, too_few] }.each do |bytes, (yielded, message)|
          Parket.open(StringIO.new(bytes), threads:) do |f|
            seen = 0
            assert_equal message, outcome { f.each_batch { |columns| seen += columns["v"].size } }, "threads: #{threads}"
            assert_equal yielded, seen, "threads: #{threads}"
            assert_equal message, outcome { f.column("v").to_a }, "threads: #{threads}"
            assert_equal message, outcome { f.column("v").to_buffer }, "threads: #{threads}"
          end
        end
      end
    end
  end

  # --- pages that are neither data nor a dictionary ---------------------

  # 192 rows of one INT32 column `v`, the row index, in twelve pages of
  # sixteen rows, with an index page of +body+ after the sixth.
  def with_an_index_page(body)
    pages = (0...192).each_slice(16).map { |rows| Handmade.data_page(16, rows.pack("l<*")) }
    pages.insert(6, Handmade.index_page(body))
    Handmade.file(192, roots: 1, schema: [Handmade.element("v", type: Handmade::INT32)],
                       leaves: [{ type: Handmade::INT32, path: ["v"], pages: pages.join }])
  end

  ODD_PAGE = "Parket::FormatError: a column chunk holds a page that is neither a data page nor a dictionary " \
             "page, which parket does not read"

  # The format has a kind of page that no writer is known to produce, the
  # index page. arrow-rs steps over one whole when it reads the pages in
  # turn, and over its header only when it looks ahead to skip rows, so
  # that it then takes the body for the next page. With a body that reads
  # as a page, a scan with `offset:` returned values that no scan of the
  # whole column ever saw, and a scan in pieces returned rows twice; with
  # other bodies the whole column read and a part of it failed. Now such
  # a chunk is refused, by every way of reading the rows at or after the
  # page, in the same words.
  def test_a_chunk_with_an_index_page_is_refused_however_it_is_read
    bodies = { "a data page" => Handmade.data_page(16, (1000...1016).to_a.pack("l<*")),
               "bytes" => "\xAB".b * 8, "nothing" => "".b }

    bodies.each do |name, body|
      bytes = with_an_index_page(body)
      [{}, { task_rows: 32, inline_bytes: 0 }].each do |tuning|
        with_tuning(**tuning) do
          [0, 1, 4].each do |threads|
            Parket.open(StringIO.new(bytes), threads:) do |f|
              scans = { "the column" => -> { f.column("v").to_a },
                        "from row 100" => -> { f.column("v", offset: 100, limit: 5).to_a },
                        "rows from 112" => -> { f.each_row(offset: 112, limit: 5).to_a },
                        "a buffer from row 150" => -> { f.column("v", offset: 150, limit: 4).to_buffer.to_a },
                        "batches" => -> { f.each_batch(size: 32, limit: 160).to_a },
                        "all batches" => -> { f.each_batch(size: 32).to_a } }
              scans.each do |scan, read|
                assert_equal ODD_PAGE, outcome(&read), "#{scan} of #{name}, threads: #{threads}, #{tuning}"
              end
              # The rows before the page are read as ever.
              assert_equal [90, 91, 92, 93, 94], f.column("v", offset: 90, limit: 5).to_a
              assert_equal (0...96).to_a, f.each_row(as: :array, limit: 96).to_a.flatten
            end
          end
        end
      end
    end
  end

  # A repeated column asks whether a page ends a row, which arrow-rs
  # answers by looking ahead.
  def test_a_list_chunk_with_an_index_page_is_refused
    h = Handmade
    page = ->(rows) { h.data_page(rows.size, h.v1_levels([0] * rows.size, 1) + h.v1_levels([1] * rows.size, 1) + rows.pack("l<*")) }
    pages = page.call([1, 2, 3]) + h.index_page("\xAB".b * 8) + page.call([4, 5, 6])
    bytes = h.file(6, roots: 1, schema: [h.element("l", type: h::INT32, repetition: h::REPEATED)],
                      leaves: [{ type: h::INT32, path: ["l"], pages: }])

    [0, 4].each do |threads|
      Parket.open(StringIO.new(bytes), threads:) do |f|
        assert_equal ODD_PAGE, outcome { f.column("l").to_a }
        assert_equal ODD_PAGE, outcome { f.each_row(offset: 4).to_a }
        assert_equal ODD_PAGE, outcome { f.each_batch(size: 2).to_a }
      end
    end
  end

  # --- the look at a row group before it is cut -------------------------

  def sample_reads = Parket.__send__(:_sample_reads)

  # A file of +leaves+ INT32 columns that declares 300,000 rows, enough
  # to be cut, in one row group. Every column chunk is the same bytes:
  # +headers+ page headers of +kind+, which have no page behind them, and
  # then the header of one data page.
  def headers_only(kind, headers, leaves)
    chain = (Handmade.public_send(:"empty_#{kind}_page") * headers) + Handmade.data_page(300_000, "".b)
    schema = Array.new(leaves) { |index| Handmade.element("c#{index}", type: Handmade::INT32) }
    columns = Array.new(leaves) do |index|
      { type: Handmade::INT32, path: ["c#{index}"] }.merge(index.zero? ? { pages: chain } : { like: 0 })
    end
    Handmade.file(300_000, roots: leaves, schema:, leaves: columns)
  end

  # Before parket cuts a row group it reads the headers of its first
  # pages, on the calling thread. Those reads are counted here: a file
  # may hold any number of headers that are not of data pages, and a
  # look that went through all of them, for every column, held every
  # Ruby thread for 18 seconds over a file of 150 kilobytes, which then
  # failed in a millisecond.
  def test_the_look_at_a_row_group_reads_a_few_headers_whatever_it_holds
    with_tuning(task_rows: 0, inline_bytes: 128 * 1024) do
      # A chunk has one dictionary page at most: the second ends the look.
      # Pages of a kind that arrow-rs reads past never get to parket, and
      # the look ends when its 18 reads are used up.
      { "dictionary" => 2, "index" => 18 }.each do |kind, reads|
        bytes = headers_only(kind, 5000, 200)
        before = sample_reads
        Parket.open(StringIO.new(bytes), threads: 4) do |f|
          assert_raises(Parket::FormatError, kind) { f.each_batch { nil } }
        end

        assert_equal reads, sample_reads - before, kind
      end
    end
  end

  # 600 columns of 300,000 rows in fifteen pages each. The look takes
  # every third column, 200 of them, and reads the fifteen headers of
  # each: a footer may list a quarter of a million columns. Up to 256
  # columns it takes them all.
  def test_the_look_at_a_row_group_takes_some_of_many_columns
    pages = (0...300_000).each_slice(20_000).map { |rows| Handmade.data_page(rows.size, rows.pack("l<*")) }.join
    schema = Array.new(600) { |index| Handmade.element("c#{index}", type: Handmade::INT32) }
    leaves = Array.new(600) do |index|
      { type: Handmade::INT32, path: ["c#{index}"] }.merge(index.zero? ? { pages: } : { like: 0 })
    end
    bytes = Handmade.file(300_000, roots: 600, schema:, leaves:)

    with_tuning(task_rows: 0, inline_bytes: 128 * 1024, delay_ms: 30) do
      idle = idle_workers
      Parket.open(StringIO.new(bytes), threads: 4) do |f|
        before = sample_reads
        first, at_work = f.each_batch(as: :array) { |columns| break [columns, Parket.__send__(:_live_workers) - idle] }

        assert_equal 200 * 15, sample_reads - before
        assert_equal [600, [(0...8192).to_a]], [first.size, first.uniq]
        assert_equal 3, at_work

        before = sample_reads
        some = f.each_batch(as: :array, columns: Array.new(256) { |index| "c#{index * 2}" }) { |columns| break columns }

        assert_equal 256 * 15, sample_reads - before
        assert_equal [256, [(0...8192).to_a]], [some.size, some.uniq]
      end
    end
  end

  # A file of 256 INT32 columns that declares 300,000 rows in one row
  # group. Every column chunk is the same bytes: the header of a
  # dictionary page and of seventeen data pages, none with a page behind
  # it, each padded to just under 64 KiB with a field that no reader
  # knows, of the Thrift type and bytes +padding+.
  def long_headers(padding)
    t = Handmade::Thrift
    data = t.struct([[1, *t.i32(0)], [2, *t.i32(0)], [3, *t.i32(0)],
                     [5, *t.nested([[1, *t.i32(16)], [2, *t.i32(0)], [3, *t.i32(3)], [4, *t.i32(3)]])], [20, *padding]])
    dictionary = t.struct([[1, *t.i32(2)], [2, *t.i32(0)], [3, *t.i32(0)],
                           [7, *t.nested([[1, *t.i32(0)], [2, *t.i32(0)]])], [20, *padding]])
    schema = Array.new(256) { |index| Handmade.element("c#{index}", type: Handmade::INT32) }
    columns = Array.new(256) do |index|
      { type: Handmade::INT32, path: ["c#{index}"] }.merge(index.zero? ? { pages: dictionary + (data * 17) } : { like: 0 })
    end
    Handmade.file(300_000, roots: 256, schema:, leaves: columns)
  end

  # A page header has no bounded size, and arrow-rs goes through the
  # fields of one that it does not know a byte at a time. A file of a
  # megabyte whose 256 column chunks all point at eighteen headers of
  # 64 KiB each held the calling thread, and every Ruby thread with it,
  # for 1.9 seconds per scan, at the default settings: the look read
  # 4,608 such headers, 295 MiB of them, before the scan failed. The
  # looks of one scan now share an allowance of the bytes they parse,
  # about two million, which is spent after 33 of these headers.
  def test_the_look_at_a_row_group_parses_a_bounded_number_of_bytes
    t = Handmade::Thrift
    paddings = { "a list of bytes" => t.list(3, ["\x01".b * 65_000]).then { |type, value| [type, "\xF3".b + t.varint(65_000) + value[1..]] },
                 "a struct of booleans" => [t::STRUCT, ("\x11".b * 65_000) + "\0".b] }

    paddings.each do |name, padding|
      bytes = long_headers(padding)
      assert_operator bytes.bytesize, :<, 1_300_000
      with_tuning(task_rows: 0, inline_bytes: 128 * 1024) do
        before = sample_reads
        Parket.open(StringIO.new(bytes), threads: 4) do |f|
          assert_raises(Parket::FormatError, name) { f.each_batch { nil } }
        end

        assert_equal 33, sample_reads - before, name
      end
    end
  end

  # A scan that starts in the middle of a row group of lists decodes the
  # rows before its first, which costs what they hold and not what the
  # scan yields. That is what decides whether it is worth a thread: such
  # a scan used to be taken for a small one and decoded all of the row
  # group on the calling thread, with the GVL held (11 ms for the last
  # ten rows of 125,000).
  def test_rows_that_are_decoded_to_be_dropped_count_as_work
    path = fixture("gen", "nested_rg.parquet")
    sizes = Parket.open(path) { |f| f.row_groups[0].columns.to_h { |chunk| [chunk.path, chunk.compressed_size] } }
    assert_equal [121, 254], sizes.values_at("id", "nums.list.element")

    # More than a fifteenth of the chunk of `nums`, and less than all of it.
    #
    # Whether a scan went to a thread is read from the count of the threads
    # ever started, which a scan has moved or has not, whenever it is read.
    # The count of the live ones, read in the block of the first batch,
    # raced with the thread it was after: these scans have one batch, and
    # their thread is gone as soon as it has found that out, whatever the
    # block is doing. A pause before every batch gave the block 30 ms to
    # get there, and under `rake test:gc` on a busy machine it once did
    # not: "expected 1 and saw 0", of a scan that had been on a thread.
    with_tuning(inline_bytes: 127) do
      Parket.open(path, threads: 2) do |f|
        at_work = lambda do |**options|
          before = started_workers
          first = f.each_batch(as: :array, row_groups: [0], **options) { |columns| break columns }
          [first, started_workers - before]
        end

        assert_equal [[[[120, 121, 122, 123, 124], [130], []]], 1], at_work.call(columns: ["nums"], offset: 12)
        assert_equal [[[[130]]], 1], at_work.call(columns: ["nums"], offset: 13, limit: 1)
        # Not repeated: the rows before are passed over, and cost nothing.
        assert_equal [[[14]], 0], at_work.call(columns: ["id"], offset: 14)
        # From its first row a scan of one row is as small as it looks.
        assert_equal [[[[0, 1, 2]]], 0], at_work.call(columns: ["nums"], limit: 1)
      end
    end
  end

  # In pieces of four rows: six of them for 23 rows, and four for each of
  # the four row groups of 15. A list or a map keeps a row group whole,
  # and so does a single thread, which has nobody to share with.
  def test_only_columns_that_are_not_repeated_are_cut
    assert_equal <<~TEXT, threads_at_work("fixtures")
      23 rows, flat columns: 6 at work
      23 rows with a list: 1 at work
      4 x 15 rows, a struct: 16 at work
      4 x 15 rows, a map: 4 at work
      23 rows on 1 thread: 1 at work
      23 rows in batches of 8192: 1 at work
      23 rows, as parket cuts them: 1 at work
    TEXT
  end
end
