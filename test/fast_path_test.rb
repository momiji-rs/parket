# frozen_string_literal: true

require "test_helper"
require "stringio"
require "timeout"
require "tmpdir"
require_relative "handmade"

# The conversions and the pipeline settings that were tuned by measurement
# have shortcuts of their own: numbers that need no call into Ruby are
# converted a chunk at a time without a branch, nulls are laid over them
# from the validity bits afterwards, a row scan decodes a wide table in
# longer batches, and the decode threads of a scan share a read-ahead that
# grows with their number. None of it may show in what a scan yields.
#
# The fixtures are too short to reach the edges of these: a chunk is 256
# cells, and the first number that takes an object is 2^62. So the files
# here are written when the tests run, with the values the tests name.
class FastPathTest < Minitest::Test
  # Files of plain, uncompressed columns, written byte by byte.
  module Plain
    T = Handmade::Thrift
    INT32 = 1
    INT64 = 2
    FLOAT = 4
    DOUBLE = 5
    PACK = { INT32 => "l<*", INT64 => "q<*", FLOAT => "e*", DOUBLE => "E*" }.freeze

    module_function

    # +columns+ is a list of [name, physical type, optional]. +groups+ is a
    # list of row groups, each a list of one Array of values per column,
    # with nil for a null. Every column chunk is cut into pages of
    # +page_rows+ rows. +short+ is [column, page]: that page of the first
    # row group loses its last value, and still says it holds them all.
    def file(columns, groups, page_rows: 1 << 30, short: nil)
      body = "PAR1".b
      row_groups = groups.map.with_index do |group, group_index|
        chunks = columns.each_with_index.map do |(name, type, optional), index|
          pages = group.fetch(index).each_slice(page_rows).map.with_index do |values, page_index|
            cut = group_index.zero? && short == [index, page_index]
            page(values, type, optional, cut)
          end.join
          offset = body.bytesize
          body << pages
          Handmade.__send__(:chunk, type, [name], group.fetch(index).size, offset, pages)
        end
        rows = group.first.size
        T.struct([[1, *T.list(T::STRUCT, chunks)], [2, *T.i64(1)], [3, *T.i64(rows)]])
      end
      schema = [Handmade.__send__(:group, "schema", columns.size, nil)]
      columns.each do |name, type, optional|
        schema << T.struct([[1, *T.i32(type)], [3, *T.i32(optional ? 1 : 0)], [4, *T.string(name)]])
      end
      footer = T.struct([[1, *T.i32(1)], [2, *T.list(T::STRUCT, schema)], [3, *T.i64(groups.sum { |group| group.first.size })],
                         [4, *T.list(T::STRUCT, row_groups)], [6, *T.string("handmade")]])
      body << footer << [footer.bytesize].pack("V") << "PAR1"
    end

    def page(values, type, optional, cut)
      payload = values.compact.pack(PACK.fetch(type))
      payload = payload[0...-1] if cut
      payload = levels(values) + payload if optional
      Handmade.__send__(:page, values.size, payload)
    end

    # The definition levels of an OPTIONAL column: 1 for a value and 0 for
    # a null, a bit each, in one bit-packed run.
    def levels(values)
      bytes = values.each_slice(8).map { |eight| eight.each_with_index.sum { |value, bit| value.nil? ? 0 : 1 << bit } }
      run = T.varint((bytes.size << 1) | 1) + bytes.pack("C*")
      [run.bytesize].pack("V") + run
    end
  end

  def with_tuning(**settings)
    previous = Parket.__send__(:_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  # Every way a scan converts a column, each as the Array of its cells:
  # whole batches, where a chunk is 256 consecutive cells; short batches;
  # rows, where the cells of a column lie a row apart; a column on its
  # own; and a slice that starts in the middle of a chunk. On the calling
  # thread and on decode threads.
  def every_reading(bytes, column = "n")
    [0, 4].each do |threads|
      with_tuning(inline_bytes: 0) do
        Parket.open(StringIO.new(bytes), threads:) do |f|
          yield f.each_batch.flat_map { |columns| columns.fetch(column) }, "batches, threads: #{threads}"
          yield f.each_batch(size: 100, as: :array, columns: [column]).flat_map(&:first), "batches of 100, threads: #{threads}"
          yield f.each_row.map { |row| row.fetch(column) }, "hash rows, threads: #{threads}"
          yield f.each_row(as: :array, columns: [column]).map(&:first), "array rows, threads: #{threads}"
          yield f.column(column).to_a, "to_a, threads: #{threads}"
        end
      end
    end
  end

  def bits(float) = [float].pack("E").unpack1("Q<")
  def double(bits) = [bits].pack("Q<").unpack1("E")

  # --- integers ---------------------------------------------------------

  # Rows 0...1100 of an INT64 column: the row index less 350, except for
  # the six values that sit on either side of the fixnum range and at the
  # ends of the type. The first two chunks of a batch each hold some that
  # take a Bignum; the three after them hold none.
  EDGES = { 3 => 4_611_686_018_427_387_903, 4 => 4_611_686_018_427_387_904, 5 => -4_611_686_018_427_387_904,
            6 => -4_611_686_018_427_387_905, 300 => 9_223_372_036_854_775_807,
            301 => -9_223_372_036_854_775_808 }.freeze
  INT64S = Array.new(1100) { |row| EDGES.fetch(row, row - 350) }.freeze

  def test_int64_cells_on_both_sides_of_the_fixnum_range
    bytes = Plain.file([["n", Plain::INT64, false]], [[INT64S]])
    every_reading(bytes) do |cells, how|
      assert_equal INT64S, cells, how
      assert_equal [-350, -349, -348, 4_611_686_018_427_387_903, 4_611_686_018_427_387_904,
                    -4_611_686_018_427_387_904, -4_611_686_018_427_387_905, -343], cells.first(8), how
      assert_equal [9_223_372_036_854_775_807, -9_223_372_036_854_775_808, -48], cells[300, 3], how
      assert_equal [161, 162, 417, 418, 673, 674, 749], cells.values_at(511, 512, 767, 768, 1023, 1024, 1099), how
    end
  end

  # A null in every row whose index is 2 or 4 more than a multiple of 5,
  # also right where a Bignum would be (row 4) and next to one (row 302).
  NULLABLE_INT64S = Array.new(1100) { |row| [2, 4].include?(row % 5) ? nil : EDGES.fetch(row, row - 350) }.freeze

  def test_nullable_int64_cells_keep_their_nulls_and_their_bignums
    bytes = Plain.file([["n", Plain::INT64, true]], [[NULLABLE_INT64S]])
    every_reading(bytes) do |cells, how|
      assert_equal NULLABLE_INT64S, cells, how
      assert_equal [-350, -349, nil, 4_611_686_018_427_387_903, nil, -4_611_686_018_427_387_904,
                    -4_611_686_018_427_387_905, nil, -342, nil], cells.first(10), how
      assert_equal [9_223_372_036_854_775_807, -9_223_372_036_854_775_808, nil, -47, nil], cells[300, 5], how
      assert_equal 440, cells.count(nil), how
      # Around the ends of the chunks of a batch.
      assert_equal [-95, -94, nil, -92, nil], cells[255, 5], how
      assert_equal [160, 161, nil, 163, nil], cells[510, 5], how
      assert_equal [nil, 673, nil, 675, 676], cells[1022, 5], how
    end
  end

  def test_a_slice_of_a_nullable_column_starts_at_the_right_validity_bit
    bytes = Plain.file([["n", Plain::INT64, true]], [[NULLABLE_INT64S]], page_rows: 300)
    [0, 4].each do |threads|
      Parket.open(StringIO.new(bytes), threads:) do |f|
        with_tuning(inline_bytes: 0) do
          [[1, 1099], [7, 600], [255, 258], [299, 302], [513, 587]].each do |offset, limit|
            cells = f.each_batch(offset:, limit:, size: 257).flat_map { |columns| columns.fetch("n") }

            assert_equal NULLABLE_INT64S[offset, limit], cells, "offset: #{offset}, limit: #{limit}, threads: #{threads}"
          end
          assert_equal [nil, 4_611_686_018_427_387_903, nil], f.column("n", offset: 2, limit: 3).to_a
          assert_equal [nil, -47, nil], f.column("n", offset: 302, limit: 3).to_a
        end
      end
    end
  end

  # Row 0 and every seventh row after it are null. The values are the
  # row index times 2,000,003 less a billion, which runs over most of
  # the range of an int32.
  NULLABLE_INT32S = Array.new(1100) { |row| (row % 7).zero? ? nil : (row * 2_000_003) - 1_000_000_000 }.freeze

  def test_nullable_int32_cells
    bytes = Plain.file([["n", Plain::INT32, true]], [[NULLABLE_INT32S]])
    every_reading(bytes) do |cells, how|
      assert_equal NULLABLE_INT32S, cells, how
      assert_equal [nil, -997_999_997, -995_999_994, -993_999_991], cells.first(4), how
      assert_equal [-489_999_235, -487_999_232, 24_001_536, nil, 1_048_003_072], cells.values_at(255, 256, 512, 1022, 1024), how
      assert_equal 158, cells.count(nil), how
      assert_equal [1_196_003_294, nil], cells.last(2), how
    end
  end

  def test_several_row_groups_of_nullable_numbers_in_short_pages
    groups = [NULLABLE_INT64S[0, 400], NULLABLE_INT64S[400, 300], NULLABLE_INT64S[700, 400]]
    bytes = Plain.file([["n", Plain::INT64, true]], groups.map { |values| [values] }, page_rows: 90)
    every_reading(bytes) { |cells, how| assert_equal NULLABLE_INT64S, cells, how }
  end

  # --- floats -----------------------------------------------------------

  # The doubles around the edges of what Ruby holds without an object, as
  # their bits, with whether Ruby does so. Read back, each has to be the
  # same bits, and the same kind of Float as Ruby makes of those bits.
  DOUBLES = [
    [0x0000_0000_0000_0000, true],  # 0.0
    [0x8000_0000_0000_0000, false], # -0.0
    [0x3000_0000_0000_0000, false], # 1.7272337110188890e-77, whose place 0.0 takes
    [0x3000_0000_0000_0001, true],  # 1.7272337110188893e-77
    [0x2FFF_FFFF_FFFF_FFFF, false], # the double just below
    [0x4FFF_FFFF_FFFF_FFFF, true],  # 2.3158417847463237e+77
    [0x5000_0000_0000_0000, false], # 2.315841784746324e+77
    [0xB000_0000_0000_0000, true],  # -1.7272337110188890e-77
    [0xAFFF_FFFF_FFFF_FFFF, false],
    [0xCFFF_FFFF_FFFF_FFFF, true],  # -2.3158417847463237e+77
    [0xD000_0000_0000_0000, false],
    [0x3FF0_0000_0000_0000, true],  # 1.0
    [0xBFF0_0000_0000_0000, true],  # -1.0
    [0x3FB9_9999_9999_999A, true],  # 0.1
    [0x7FF0_0000_0000_0000, false], # Infinity
    [0xFFF0_0000_0000_0000, false], # -Infinity
    [0x7FF8_0000_0000_0000, false], # NaN
    [0x0000_0000_0000_0001, false], # 5.0e-324
    [0x7FEF_FFFF_FFFF_FFFF, false]  # 1.7976931348623157e+308
  ].freeze

  # Whether +float+ is held in the reference itself: a second Float of the
  # same bits is then the same object, and otherwise another one.
  def immediate?(float) = float.equal?(double(bits(float)))

  def test_the_table_of_doubles_says_what_ruby_does
    assert_equal DOUBLES.map(&:last), DOUBLES.map { |pattern, _| immediate?(double(pattern)) }
    assert_equal [0.0, -0.0, 1.727233711018889e-77, 1.7272337110188893e-77, 1.7272337110188887e-77,
                  2.3158417847463237e+77, 2.315841784746324e+77, -1.727233711018889e-77].map { |float| bits(float) },
                 DOUBLES.first(8).map(&:first)
  end

  # 3100 rows, or twelve chunks of a batch and a bit. The first chunk
  # holds the table over and over. Each of the eleven after it holds
  # doubles that need no object and, in its row 100, one of those that do,
  # a different one each time: converting a chunk without a call into
  # Ruby is only right if every double that needs one is found out. The
  # rest is the table again.
  def doubles
    plain = DOUBLES.select(&:last)
    heavy = DOUBLES.reject(&:last)
    Array.new(3100) do |row|
      chunk, at = row.divmod(256)
      if chunk.zero? || chunk > heavy.size
        DOUBLES[row % DOUBLES.size]
      elsif at == 100
        heavy[chunk - 1]
      else
        plain[row % plain.size]
      end
    end
  end

  # The rows that hold the one double of their chunk that needs an object.
  LONE = [356, 612, 868, 1124, 1380, 1636, 1892, 2148, 2404, 2660, 2916].freeze
  LONE_BITS = [0x8000_0000_0000_0000, 0x3000_0000_0000_0000, 0x2FFF_FFFF_FFFF_FFFF, 0x5000_0000_0000_0000,
               0xAFFF_FFFF_FFFF_FFFF, 0xD000_0000_0000_0000, 0x7FF0_0000_0000_0000, 0xFFF0_0000_0000_0000,
               0x7FF8_0000_0000_0000, 0x0000_0000_0000_0001, 0x7FEF_FFFF_FFFF_FFFF].freeze

  def test_float64_cells_on_both_sides_of_what_needs_no_object
    expected = doubles
    bytes = Plain.file([["n", Plain::DOUBLE, false]], [[expected.map { |pattern, _| double(pattern) }]])
    every_reading(bytes) do |cells, how|
      assert_equal expected.map(&:first), cells.map { |cell| bits(cell) }, how
      assert_equal expected.map(&:last), cells.map { |cell| immediate?(cell) }, how
      assert_equal "-0.0", cells[1].to_s, how
      assert_equal [1.727233711018889e-77, 1.7272337110188893e-77, 2.3158417847463237e+77, 2.315841784746324e+77],
                   cells.values_at(2, 3, 5, 6), how
      assert_predicate cells[16], :nan?, how
      assert_equal LONE_BITS, cells.values_at(*LONE).map { |cell| bits(cell) }, how
      assert_equal ["-0.0", "1.727233711018889e-77", "1.7272337110188887e-77", "2.315841784746324e+77"],
                   cells.values_at(356, 612, 868, 1124).map(&:to_s), how
      assert_equal ["-1.7272337110188887e-77", "-2.315841784746324e+77", "Infinity", "-Infinity", "NaN", "5.0e-324",
                    "1.7976931348623157e+308"], cells.values_at(1380, 1636, 1892, 2148, 2404, 2660, 2916).map(&:to_s), how
      assert_equal [true] * 6, cells.values_at(355, 357, 611, 613, 2659, 2661).map { |cell| immediate?(cell) }, how
    end
  end

  # Every fourth row is null, which none of the rows of `LONE` is.
  def test_nullable_float64_cells
    expected = doubles.each_with_index.map { |pair, row| row % 4 == 3 ? nil : pair }
    values = expected.map { |pattern, _| pattern && double(pattern) }
    bytes = Plain.file([["n", Plain::DOUBLE, true]], [[values]])
    every_reading(bytes) do |cells, how|
      assert_equal(expected.map { |pattern, _| pattern }, cells.map { |cell| cell && bits(cell) }, how)
      assert_equal(expected.map { |_, plain| plain }, cells.map { |cell| cell && immediate?(cell) }, how)
      assert_equal 775, cells.count(nil), how
      assert_equal ["0.0", "-0.0", "1.727233711018889e-77", nil, "1.7272337110188887e-77"], cells.first(5).map { |cell| cell&.to_s }, how
      assert_equal LONE_BITS, cells.values_at(*LONE).map { |cell| bits(cell) }, how
      assert_equal [nil] * 6, cells.values_at(255, 259, 355, 359, 2663, 3099), how
    end
  end

  # Single precision: every finite value needs no object once it is
  # widened, which is exact, and the infinities and NaN do.
  FLOATS = [[0.0, true], [-0.0, false], [1.5, true], [0.10000000149011612, true], [3.4028234663852886e+38, true],
            [-3.4028234663852886e+38, true], [1.401298464324817e-45, true], [Float::INFINITY, false],
            [-Float::INFINITY, false]].freeze

  def test_float32_cells
    expected = Array.new(700) { |row| (256...512).cover?(row) ? FLOATS[2 + (row % 5)] : FLOATS[row % FLOATS.size] }
    with_nulls = expected.each_with_index.map { |pair, row| (row % 4) == 1 ? nil : pair }
    [[expected, false], [with_nulls, true]].each do |rows, optional|
      bytes = Plain.file([["n", Plain::FLOAT, optional]], [[rows.map { |value, _| value }]])
      every_reading(bytes) do |cells, how|
        assert_equal(rows.map { |value, _| value && bits(value) }, cells.map { |cell| cell && bits(cell) }, how)
        assert_equal(rows.map { |_, plain| plain }, cells.map { |cell| cell && immediate?(cell) }, how)
      end
    end
  end

  # --- how many rows a row scan decodes at a time ------------------------

  # 20,000 rows of +width+ int32 columns in pages of 1000 rows. The page
  # of the first column that holds rows 15,000...16,000 is a byte short,
  # so its last value cannot be read.
  def damaged_table(width)
    columns = Array.new(width) { |index| [format("c%03d", index), Plain::INT32, false] }
    values = (0...20_000).to_a
    Plain.file(columns, [Array.new(width) { values }], page_rows: 1000, short: [0, 15])
  end

  # A scan fails where the batch that reads the last value of the damaged
  # page is decoded, which is the one with row 15,999, and has yielded the
  # rows of the batches before it: that is the one place where the batches
  # of a row scan show. Up to 32 columns are decoded 8192 rows at a time,
  # and more of them 262,144 cells at a time: 6553 rows of 40 columns and
  # 1310 rows of 200.
  def test_a_row_scan_fails_after_the_batches_before_the_damage
    { 1 => 8192, 8 => 8192, 32 => 8192, 40 => 13_106, 200 => 15_720 }.each do |width, expected|
      bytes = damaged_table(width)
      [0, 4].each do |threads|
        with_tuning(inline_bytes: 0) do
          Parket.open(StringIO.new(bytes), threads:) do |f|
            %i[hash array].each do |as|
              rows = 0
              error = assert_raises(Parket::FormatError) { f.each_row(as:) { rows += 1 } }

              assert_equal expected, rows, "#{width} columns, as: #{as}, threads: #{threads}"
              assert_equal "truncated file: Not enough bytes to decode", error.message
            end
            # Batches the caller asked for fail where the caller put them.
            batches = 0
            assert_raises(Parket::FormatError) { f.each_batch(size: 7000, columns: ["c000"]) { batches += 1 } }

            assert_equal 2, batches, "#{width} columns, threads: #{threads}"
          end
        end
      end
    end
  end

  def test_a_wide_row_scan_yields_every_row
    columns = Array.new(40) { |index| [format("c%03d", index), Plain::INT32, index.odd?] }
    values = Array.new(40) { |index| Array.new(20_000) { |row| index.odd? && (row % 3).zero? ? nil : (row * 40) + index } }
    bytes = Plain.file(columns, [values], page_rows: 1000)
    [0, 4].each do |threads|
      with_tuning(inline_bytes: 0) do
        Parket.open(StringIO.new(bytes), threads:) do |f|
          rows = f.each_row(as: :array).to_a

          assert_equal 20_000, rows.size
          assert_equal [0, nil, 2, nil, 4, nil], rows.first.first(6)
          assert_equal [40, 41, 42, 43], rows[1].first(4)
          assert_equal [524_200, 524_201, 524_202], rows[13_105].first(3)
          assert_equal [524_240, 524_241, 524_242], rows[13_106].first(3)
          assert_equal [799_998, 799_999], rows.last.last(2)
          assert_equal({ "c000" => 262_120, "c001" => 262_121, "c039" => 262_159 },
                       f.each_row(columns: %w[c000 c001 c039], offset: 6553).first)
          assert_equal({ "c000" => 262_080, "c001" => nil, "c039" => nil },
                       f.each_row(columns: %w[c000 c001 c039], offset: 6552).first)
        end
      end
    end
  end

  # --- read-ahead and wake-ups ------------------------------------------

  def run_ruby_or_give_up(script, *arguments)
    child = start_ruby(script, *arguments, pgroup: true)
    Timeout.timeout(60) { finish_ruby(child) }
  rescue Timeout::Error
    Process.kill("KILL", -child.pid)
    child.close
    flunk "the script was still running after a minute"
  end

  # ARGV: a file of one row group of 2,000,000 int64 values, which decode
  # to 16 MB, and a file of four row groups of 600,000 each, which decode
  # to 19 MB. Prints whether decode threads are still alive a while after
  # the first batch arrived, with the block keeping the scan from taking
  # another: a thread that has decoded all there is to decode is gone by
  # then, and one that waits for room is not.
  READ_AHEAD = <<~'RUBY'
    require "parket"

    # Whatever the run of the suite was started with. No row group is cut,
    # so a scan has one task for each, and never fewer threads at work on
    # the second file than it has tasks left to hand out.
    SETTINGS = { inline_bytes: 0, delay_ms: 0, task_rows: 4_000_000, spawn_limit: 1024 }.freeze

    def left_alive(path, threads, readahead_bytes)
      Parket.__send__(:_tuning, **SETTINGS, readahead_bytes:)
      Parket.open(path, threads:) do |f|
        f.each_batch(columns: ["n"]) do
          give_up = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 1.0
          sleep 0.01 while Parket.__send__(:_live_workers).positive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < give_up
          break Parket.__send__(:_live_workers)
        end
      end
    end

    one, four = ARGV
    puts "one row group, 1 thread, at most 64 MiB: #{left_alive(one, 1, 64 << 20)} left waiting"
    puts "four row groups, 4 threads, at most 64 MiB: #{left_alive(four, 4, 64 << 20)} left waiting"
    puts "four row groups, 8 threads, at most 64 MiB: #{left_alive(four, 8, 64 << 20)} left waiting"
    puts "four row groups, 4 threads, at most 24 MiB: #{left_alive(four, 4, 24 << 20)} left waiting"
    puts "four row groups, 4 threads, at most 12 MiB: #{left_alive(four, 4, 12 << 20).positive? ? 'some' : 0} left waiting"
    sums = [one, four].map { |path| Parket.open(path, threads: 1) { |f| f.each_batch.sum { |columns| columns["n"].sum } } }
    puts "sums #{sums.inspect}"
  RUBY

  # A scan holds ready 8 MiB of batches for each of its decode threads,
  # and never more than the setting allows. One thread, with 8 MiB, does
  # not get through 16 MB while the block sits on the first batch. Four
  # threads, with 32 MiB between them, get through 19 MB, and so do the
  # four that a scan of four row groups starts when it may start eight;
  # with 12 MiB to share they do not.
  def test_the_read_ahead_grows_with_the_decode_threads
    Dir.mktmpdir do |dir|
      one = File.join(dir, "one.parquet")
      four = File.join(dir, "four.parquet")
      File.binwrite(one, Plain.file([["n", Plain::INT64, false]], [[(0...2_000_000).to_a]], page_rows: 100_000))
      groups = Array.new(4) { |group| [Array.new(600_000) { |row| (group * 600_000) + row }] }
      File.binwrite(four, Plain.file([["n", Plain::INT64, false]], groups, page_rows: 100_000))
      output, status = run_ruby_or_give_up(READ_AHEAD, one, four)

      assert_predicate status, :success?, output
      assert_equal <<~TEXT, output
        one row group, 1 thread, at most 64 MiB: 1 left waiting
        four row groups, 4 threads, at most 64 MiB: 0 left waiting
        four row groups, 8 threads, at most 64 MiB: 0 left waiting
        four row groups, 4 threads, at most 24 MiB: 0 left waiting
        four row groups, 4 threads, at most 12 MiB: some left waiting
        sums [1999999000000, 2879998800000]
      TEXT
    end
  end

  # ARGV: a file whose first row group is four batches long and whose
  # other two are one shorter batch each. Three threads start on a row
  # group each, with a pause before every batch. The block holds on to
  # the first batch until they have all come to rest: the two short row
  # groups are decoded and waiting, the second batch of the first is
  # ready, and its third is decoded but does not fit in the read-ahead.
  LAST_OF_THE_HEAD = <<~'RUBY'
    require "parket"

    Parket.__send__(:_tuning, inline_bytes: 0, delay_ms: 30, task_rows: 0, spawn_limit: 1024, readahead_bytes: Integer(ARGV[1]))
    sizes = []
    sum = 0
    Parket.open(ARGV[0], threads: 3) do |f|
      f.each_batch(size: 100_000) do |columns|
        sleep 0.4 if sizes.empty?
        sizes << columns["n"].size
        sum += columns["n"].sum
      end
    end
    puts "batches #{sizes.inspect}, sum #{sum}, #{Parket.__send__(:_live_workers)} threads left"
  RUBY

  # Taking the second batch leaves the first row group with nothing ready
  # while more than half of the read-ahead is still taken, by the batches
  # of the row groups after it. The thread on the first row group is then
  # the only one that can give the scan its next batch, and it is asleep,
  # waiting for room: the scan has to wake it, although it would not wake
  # a thread for so little room otherwise.
  def test_the_thread_of_the_row_group_being_read_is_woken_when_it_has_nothing_ready
    Dir.mktmpdir do |dir|
      path = File.join(dir, "head.parquet")
      rows = [400_000, 60_000, 60_000]
      first = 0
      groups = rows.map do |count|
        values = Array.new(count) { |row| first + row }
        first += count
        [values]
      end
      File.binwrite(path, Plain.file([["n", Plain::INT64, false]], groups))
      # A batch of 100,000 values is 800,000 bytes and one of 60,000 is
      # 480,000. This holds the two short ones and one long one, and not
      # a second long one; half of it is less than the two short ones.
      output, status = run_ruby_or_give_up(LAST_OF_THE_HEAD, path, 1_840_000)

      assert_predicate status, :success?, output
      assert_equal "batches [100000, 100000, 100000, 100000, 60000, 60000], sum 135199740000, 0 threads left\n", output
    end
  end
end
