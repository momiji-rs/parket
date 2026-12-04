# frozen_string_literal: true

require "test_helper"
require "stringio"
require "timeout"

# Scans that decode on threads of their own, and scans that share a reader
# between Ruby threads. Whatever the thread count, a scan has to yield
# what it yields when the calling thread does all the work.
#
# The fixtures are far too small for parket to bother with a thread, so
# these tests lower its thresholds through `Parket._tuning`, a private
# hook that exists for them.
class ConcurrencyTest < Minitest::Test
  CATS = %w[alpha beta gamma delta epsilon].freeze

  # Sets the given settings for the scans started inside the block.
  #
  # inline_bytes::    a scan estimated to read at most this many bytes is
  #                   decoded by the calling thread; 0 puts every scan
  #                   that has rows on threads.
  # readahead_bytes:: how much the threads may decode ahead of the block;
  #                   1 makes every batch wait for the one before it.
  # delay_ms::        a pause before every batch a thread decodes.
  # spawn_limit::     the most threads a scan can get.
  # hold_us::         how long a scan waits for a batch before it lets
  #                   go of the GVL.
  def with_tuning(**settings)
    previous = Parket.__send__(:_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  # run_ruby for a script that a broken pipeline leaves waiting for ever:
  # for a batch nobody decodes, or for a lock nobody holds. The script
  # and whatever it forked are killed, and the test fails, after a
  # minute.
  def run_ruby_or_give_up(script, *arguments)
    child = start_ruby(script, *arguments, pgroup: true)
    Timeout.timeout(60) { finish_ruby(child) }
  rescue Timeout::Error
    Process.kill("KILL", -child.pid)
    child.close
    flunk "the script was still running after a minute"
  end

  # rg8.parquet: 1000 rows in eight row groups of 125.
  def rg8(threads:, &)
    Parket.open(fixture("gen", "rg8.parquet"), threads:, &)
  end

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

  def rg8_rows(rows)
    rows.map { |row| rg8_row(row) }
  end

  RG8_NAMES = %w[id n x s g d sparse flag].freeze

  # readme.parquet: 1000 rows in four row groups of 250, no nulls.
  def readme_row(row)
    [row, row % 100, row * 0.5, "user-#{row}", CATS[row % 5]]
  end

  # nested_rg.parquet: 60 rows in four row groups of 15. Row i has the
  # point {"x" => i * 0.5, "y" => -i.to_f, "label" => CATS[i % 5]}, or nil
  # in the seven rows listed, and tags of i % 4 names, or nil in nine.
  POINTLESS = [5, 6, 7, 35, 39, 40, 58].freeze
  TAGLESS = [0, 4, 7, 9, 12, 30, 43, 48, 55].freeze

  def nested_rg_row(row)
    [row,
     TAGLESS.include?(row) ? nil : Array.new(row % 4) { |k| CATS[(row + k) % 5] },
     POINTLESS.include?(row) ? nil : { "x" => row * 0.5, "y" => -row.to_f, "label" => CATS[row % 5] }]
  end

  # Every way of reading a file, each as one value to compare.
  SCANS = {
    "hash rows" => ->(f, **options) { f.each_row(**options).to_a },
    "array rows" => ->(f, **options) { f.each_row(as: :array, **options).to_a },
    "hash batches of 7" => ->(f, **options) { f.each_batch(size: 7, **options).to_a },
    "array batches of 100" => ->(f, **options) { f.each_batch(size: 100, as: :array, **options).to_a }
  }.freeze

  THREADS = [0, 1, 4, 8].freeze

  # --- the same output for every thread count --------------------------

  def test_rows_of_a_file_with_nulls_do_not_depend_on_the_thread_count
    expected = rg8_rows(0...1000)

    [1, 64 << 20].each do |readahead_bytes|
      with_tuning(inline_bytes: 0, readahead_bytes:) do
        THREADS.each do |threads|
          rg8(threads:) do |f|
            assert_equal expected, f.each_row(as: :array).to_a, "threads: #{threads}, read-ahead: #{readahead_bytes}"
            assert_equal expected.map { |row| RG8_NAMES.zip(row).to_h }, f.each_row.to_a,
                         "threads: #{threads}, read-ahead: #{readahead_bytes}"
          end
        end
      end
    end
  end

  # Batches of 50 cut each row group of 125 into 50, 50 and 25: the
  # shapes, as well as the cells, are the ones a scan without threads has.
  def test_batch_shapes_do_not_depend_on_the_thread_count
    [1, 64 << 20].each do |readahead_bytes|
      with_tuning(inline_bytes: 0, readahead_bytes:) do
        THREADS.each do |threads|
          batches = rg8(threads:) { |f| f.each_batch(size: 50, columns: %w[id s]).to_a }

          assert_equal [50, 50, 25] * 8, batches.map { |columns| columns["id"].size }, "threads: #{threads}"
          assert_equal (0...1000).to_a, batches.flat_map { |columns| columns["id"] }, "threads: #{threads}"
          assert_equal rg8_rows(0...1000).map { |row| row[3] }, batches.flat_map { |columns| columns["s"] },
                       "threads: #{threads}"
        end
      end
    end
  end

  def test_selections_do_not_depend_on_the_thread_count
    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      THREADS.each do |threads|
        rg8(threads:) do |f|
          assert_equal rg8_rows([*625...750, *0...125, *250...375]),
                       f.each_row(as: :array, row_groups: [5, 0, 2]).to_a, "threads: #{threads}"
          assert_equal rg8_rows(120...380), f.each_row(as: :array, offset: 120, limit: 260).to_a, "threads: #{threads}"
          assert_equal rg8_rows([*990...1000, *375...385]),
                       f.each_row(as: :array, row_groups: [7, 3], offset: 115, limit: 20).to_a, "threads: #{threads}"
          assert_equal rg8_rows(999...1000), f.each_row(as: :array, offset: 999).to_a, "threads: #{threads}"
          assert_empty f.each_row(limit: 0).to_a, "threads: #{threads}"
          assert_equal [[[0, 1, 2]]], f.each_batch(size: 8, as: :array, columns: ["id"], limit: 3).to_a,
                       "threads: #{threads}"
          assert_equal rg8_rows(250...500).map { |row| row[1] }, f.column("n", row_groups: 2..3).to_a,
                       "threads: #{threads}"
        end
      end
    end
  end

  def test_rows_of_a_flat_file_do_not_depend_on_the_thread_count
    expected = (0...1000).map { |row| readme_row(row) }

    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      THREADS.each do |threads|
        Parket.open(fixture("gen", "readme.parquet"), threads:) do |f|
          assert_equal expected, f.each_row(as: :array).to_a, "threads: #{threads}"
          assert_equal expected.each_slice(250).flat_map { |group| group.each_slice(64).map(&:transpose) },
                       f.each_batch(size: 64, as: :array).to_a, "threads: #{threads}"
        end
      end
    end
  end

  def test_nested_rows_do_not_depend_on_the_thread_count
    expected = (0...60).map { |row| nested_rg_row(row) }

    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      THREADS.each do |threads|
        Parket.open(fixture("gen", "nested_rg.parquet"), threads:) do |f|
          assert_equal expected, f.each_row(as: :array, columns: %w[id tags point]).to_a, "threads: #{threads}"
          assert_equal expected.each_slice(15).flat_map { |group| group.each_slice(4).map(&:transpose) },
                       f.each_batch(size: 4, as: :array, columns: %w[id tags point]).to_a, "threads: #{threads}"
        end
      end
    end
  end

  # Every fixture with more than a handful of rows, read in every way, on
  # every thread count and with the threads kept on a short and on a long
  # leash. What it is compared with is the same scan with no thread at
  # all, which the tests above and the type tests hold to literal values.
  def test_every_way_of_reading_agrees_with_a_scan_without_threads
    files = [%w[gen rg8.parquet], %w[gen readme.parquet], %w[gen nested_rg.parquet], %w[gen nested.parquet],
             %w[gen legacy_list.parquet], %w[gen dict.parquet], %w[gen v2_zstd.parquet], %w[gen temporal.parquet],
             %w[gen decimals.parquet], %w[gen uuid.parquet], %w[parquet-ruby repack_mixed_codecs.parquet]]

    files.each do |parts|
      path = fixture(*parts)
      expected = Parket.open(path, threads: 0) { |f| SCANS.transform_values { |scan| scan.call(f) } }
      [1, 64 << 20].each do |readahead_bytes|
        with_tuning(inline_bytes: 0, readahead_bytes:) do
          [1, 4, 8].each do |threads|
            Parket.open(path, threads:) do |f|
              SCANS.each do |name, scan|
                assert_equal expected.fetch(name), scan.call(f),
                             "#{parts.last}: #{name}, threads: #{threads}, read-ahead: #{readahead_bytes}"
              end
            end
          end
        end
      end
    end
  end

  def test_a_scan_on_threads_inside_another
    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      rg8(threads: 4) do |f|
        pairs = []
        f.each_row(as: :array, columns: ["id"], row_groups: [0, 7], limit: 127) do |(outer)|
          next unless [0, 876].include?(outer)

          f.each_batch(size: 125, columns: ["g"], row_groups: 1..2) { |columns| pairs << [outer, columns["g"].uniq] }
        end

        assert_equal [[0, ["g1"]], [0, ["g2"]], [876, ["g1"]], [876, ["g2"]]], pairs
      end
    end
  end

  # --- one reader, many Ruby threads -----------------------------------

  def scans_from_eight_threads(reader)
    Array.new(8) do |index|
      Thread.new do
        Array.new(3) do
          case index % 4
          when 0 then reader.each_row(as: :array).to_a
          when 1 then reader.each_batch(size: 40, as: :array, columns: ["id"]).flat_map(&:first)
          when 2 then reader.column("s", row_groups: index).to_a
          else reader.each_row(columns: %w[id g], offset: index * 100, limit: 30).map(&:values)
          end
        end
      end
    end.map(&:value)
  end

  def assert_eight_threads_read(results)
    assert_equal [rg8_rows(0...1000)] * 3, results[0]
    assert_equal [rg8_rows(0...1000)] * 3, results[4]
    assert_equal [(0...1000).to_a] * 3, results[1]
    assert_equal [(0...1000).to_a] * 3, results[5]
    assert_equal [rg8_rows(250...375).map { |row| row[3] }] * 3, results[2]
    assert_equal [rg8_rows(750...875).map { |row| row[3] }] * 3, results[6]
    assert_equal [(300...330).map { |row| [row, "g#{row / 125}"] }] * 3, results[3]
    assert_equal [(700...730).map { |row| [row, "g#{row / 125}"] }] * 3, results[7]
  end

  def test_eight_ruby_threads_scan_one_reader_on_decode_threads
    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      rg8(threads: 4) { |f| assert_eight_threads_read(scans_from_eight_threads(f)) }
    end
  end

  def test_eight_ruby_threads_scan_one_reader_without_decode_threads
    rg8(threads: 0) { |f| assert_eight_threads_read(scans_from_eight_threads(f)) }
  end

  # --- the GVL ---------------------------------------------------------

  # How often a thread that wants to run every millisecond got to, while
  # a scan read the first id of each of the eight row groups, and how
  # many seconds the scan took; see ticks_during.
  def ticks_during_a_scan
    during, elapsed, ids = ticks_during do
      rg8(threads: 1) { |f| f.each_batch(size: 125, columns: ["id"]).map { |columns| columns["id"].first } }
    end

    assert_equal [0, 125, 250, 375, 500, 625, 750, 875], ids
    [during, elapsed]
  end

  # Eight batches, each 25 ms in the making, and nothing for the scanning
  # thread to do meanwhile: it has to wait with the GVL released, or the
  # ticker would get no turn in those 200 ms but the two that Ruby's
  # timer forces. It gets about as many as beside a thread that sleeps
  # for as long.
  def test_other_ruby_threads_run_while_a_scan_waits_for_its_batches
    with_tuning(inline_bytes: 0, delay_ms: 25) do
      assert_ticked_freely_in_one_of_three { ticks_during_a_scan }
    end
  end

  # The same where a wait holds the GVL for 15 ms before it lets go,
  # which is longer than the 10 ms after which Ruby's timer notes that
  # another thread wants it. Ruby makes no wait without the GVL while it
  # has such a note, and the scan, which then held the GVL for another
  # 15 ms before it asked again, found the note there every time: it never
  # let go, and the ticker got 3 turns in 500 ms. The time of the setting
  # stands for a machine with a coarse clock, where 5 ms come out as that
  # much: a runner of CI on macOS, which is where this was seen.
  def test_a_scan_lets_go_of_the_gvl_although_ruby_noted_that_another_thread_wants_it
    # Batches of 100 ms: a scan holds the GVL for the first 15 ms of each
    # of its waits, and with batches of 25 ms that alone left the ticker
    # barely a third of the turns it gets beside a sleep.
    #
    # A fifth of the turns beside a sleep, in one of three scans, and not
    # the third that the test above asks for. This scan holds the GVL for the 15 ms at the start
    # of every wait, which a slow machine makes more of, and with every
    # scan forced onto threads it waits more often: a hosted macOS runner
    # left the ticker 132 turns of 402, two short of a third. A scan that
    # never lets go leaves it the turn Ruby forces every 100 ms: a
    # fourteenth of a sleep's turns on that runner, and 9 of 1,265 on a
    # desktop.
    with_tuning(inline_bytes: 0, delay_ms: 100, hold_us: 15_000) do
      assert_ticked_freely_in_one_of_three(share: 5) { ticks_during_a_scan }
    end
  end

  # A wait that is over soon is not worth the GVL: beside a busy Ruby
  # thread, getting it back takes a whole time slice. Eight batches 5 ms
  # apart, and a scan that holds on for up to 50 ms, leave the ticker no
  # turn but the one Ruby's own timer may force every 100 ms; the same
  # scan told not to hold on at all leaves it most of the 40 ms, which
  # was seen as about 70 turns.
  def test_a_scan_keeps_the_gvl_through_a_short_wait
    with_tuning(inline_bytes: 0, delay_ms: 5, hold_us: 50_000) do
      held, elapsed = ticks_during_a_scan

      # Three, and one more for every time slice a slow machine takes
      # over the scan.
      assert_operator held, :<=, 3 + (elapsed / 0.1).floor
    end
    with_tuning(inline_bytes: 0, delay_ms: 5, hold_us: 0) do
      assert_ticked_freely_in_one_of_three { ticks_during_a_scan }
    end
  end

  # --- errors on a decode thread ---------------------------------------

  # rg8.parquet with 40 bytes flipped inside the "s" column of row group 2
  # (see pushdown_test). Batches of 50 start at ids 0, 50, 100, 125, 175
  # and 225 before the third row group is reached.
  def damaged_rg8(threads:, &)
    bytes = File.binread(fixture("gen", "rg8.parquet"))
    40.times { |i| bytes.setbyte(9000 + i, bytes.getbyte(9000 + i) ^ 0xFF) }
    Parket.open(StringIO.new(bytes), threads:, &)
  end

  SNAPPY = "snappy: corrupt input (expected valid offset but got offset 65447; dst position: 142)"

  # The thread on the third row group finds the damage while the block is
  # still asleep over the first batch. The error has to wait its turn:
  # every batch before it is yielded first, as without threads.
  def test_an_error_in_a_later_row_group_is_raised_at_its_place
    [1, 64 << 20].each do |readahead_bytes|
      with_tuning(inline_bytes: 0, readahead_bytes:) do
        THREADS.each do |threads|
          firsts = []
          error = assert_raises(Parket::FormatError) do
            damaged_rg8(threads:) do |f|
              f.each_batch(size: 50, columns: %w[id s]) do |columns|
                sleep 0.03 if firsts.empty?
                firsts << columns["id"].first
              end
            end
          end

          assert_equal SNAPPY, error.message, "threads: #{threads}"
          assert_equal [0, 50, 100, 125, 175, 225], firsts, "threads: #{threads}"
        end
      end
    end
  end

  def test_rows_before_an_error_in_a_later_row_group_are_yielded
    with_tuning(inline_bytes: 0) do
      THREADS.each do |threads|
        damaged_rg8(threads:) do |f|
          ids = []
          assert_raises(Parket::FormatError) { f.each_row(as: :array, columns: %w[id s]) { |(id, _s)| ids << id } }

          assert_equal (0...250).to_a, ids, "threads: #{threads}"
          # The damage is in one row group; the others still read.
          assert_equal rg8_rows(375...1000), f.each_row(as: :array, offset: 375).to_a, "threads: #{threads}"
          assert_equal 250, f.each_row(columns: ["s"], limit: 250).count, "threads: #{threads}"
        end
      end
    end
  end

  # A row group that holds fewer rows than its metadata says is noticed
  # by whichever thread drains it. data.parquet declares 3 rows; byte 139
  # is the row count of its only row group (see error_test).
  def test_a_miscounted_row_group_is_noticed_on_a_decode_thread
    bytes = File.binread(fixture("parquet-ruby", "data.parquet"))
    assert_equal 0x06, bytes.getbyte(139)
    assert_equal 0x06, bytes.getbyte(265)
    bytes.setbyte(139, 0x08)
    bytes.setbyte(265, 0x08)

    with_tuning(inline_bytes: 0) do
      [0, 2].each do |threads|
        Parket.open(StringIO.new(bytes), threads:) do |f|
          seen = 0
          error = assert_raises(Parket::FormatError) { f.each_row { seen += 1 } }

          assert_equal "row group 0 holds 3 rows but its metadata declares 4", error.message, "threads: #{threads}"
          assert_equal 3, seen, "threads: #{threads}"
        end
      end
    end
  end

  # --- leaving a scan while its threads are busy -----------------------

  # Every batch takes 400 ms to arrive. Leaving the block of the first one
  # must not wait for the batches the threads are in the middle of: the
  # scan returns as soon as they are told, not 400 ms later.
  def test_break_does_not_wait_for_batches_nobody_will_read
    with_tuning(inline_bytes: 0, delay_ms: 400) do
      rg8(threads: 4) do |f|
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        value = f.each_batch(size: 50, columns: ["id"]) { |columns| break columns["id"].last }
        elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

        assert_equal 49, value
        assert_operator elapsed, :>=, 0.4
        assert_operator elapsed, :<, 0.7
      end
    end
  end

  def test_the_reader_reads_from_the_start_after_a_scan_on_threads_was_left
    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      rg8(threads: 4) do |f|
        assert_equal 7, f.each_row(as: :array, columns: ["id"]) { |(id)| break id if id == 7 }
        assert_raises(ZeroDivisionError) { f.each_batch(size: 10) { 1 / 0 } }
        assert_equal :out, catch(:out) { f.each_row { throw :out, :out } }
        assert_equal [[0], [1]], f.each_row(as: :array, columns: ["id"]).first(2)
        assert_equal rg8_rows(0...1000), f.each_row(as: :array).to_a
      end
    end
  end

  def test_closing_inside_the_block_stops_a_scan_on_threads_at_the_next_batch
    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      reader = Parket.open(fixture("gen", "rg8.parquet"), threads: 4)
      firsts = []
      error = assert_raises(Parket::ClosedError) do
        reader.each_batch(size: 50, columns: ["id"]) do |columns|
          firsts << columns["id"].first
          reader.close if firsts.size == 4
        end
      end

      assert_equal "reader is closed", error.message
      assert_equal [0, 50, 100, 125], firsts
    end
  end

  # The scanning thread is asleep, waiting for a first batch that is a
  # minute away, when another thread closes the reader. The close stops
  # the decode threads, and that wakes the scan: it raises there and
  # then. (It used to find out when the batch came, which this test
  # allowed for with batches 300 ms apart.)
  def test_closing_from_another_thread_stops_a_waiting_scan
    scans = {
      "each_batch" => ->(f, seen) { f.each_batch(size: 125, columns: ["id"]) { seen << 1 } },
      "each_row" => ->(f, seen) { f.each_row(columns: ["id"]) { seen << 1 } },
      "to_a" => ->(f, _seen) { f.column("id").to_a },
      "to_buffer" => ->(f, _seen) { f.column("id").to_buffer }
    }

    with_tuning(inline_bytes: 0, delay_ms: 60_000) do
      scans.each do |name, scan|
        reader = Parket.open(fixture("gen", "rg8.parquet"), threads: 2)
        seen = []
        scanner = Thread.new { scan.call(reader, seen) }
        scanner.report_on_exception = false
        Thread.pass until scanner.status == "sleep"
        reader.close

        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30
        sleep 0.001 while scanner.alive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline

        refute_predicate scanner, :alive?, "#{name}: still waiting half a minute after its reader was closed"
        error = assert_raises(Parket::ClosedError, name) { scanner.value }
        assert_equal "reader is closed", error.message, name
        assert_empty seen, name
      ensure
        scanner&.kill
      end
    end
  end

  # The decode threads read the file too. When a scan is over, however it
  # ended, they have let go of it: with the reader closed, nothing in the
  # process holds the descriptor, and that without any help from the GC.
  def test_a_scan_on_threads_that_is_over_holds_no_descriptor
    skip "no /dev/fd on this platform" unless File.directory?("/dev/fd")
    scans = {
      "to the end" => ->(f) { f.each_row(columns: ["id"]) { nil } },
      "break" => ->(f) { f.each_batch(size: 50, columns: ["id"]) { break } },
      "first" => ->(f) { f.each_row(columns: ["s"]).first(3) },
      "raise" => ->(f) { assert_raises(ZeroDivisionError) { f.each_batch(size: 50) { 1 / 0 } } },
      "close" => ->(f) { assert_raises(Parket::ClosedError) { f.each_batch(size: 50, columns: ["id"]) { f.close } } },
      "column" => ->(f) { f.column("s", limit: 130).to_a }
    }

    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      scans.each do |name, scan|
        before = settled_descriptors
        rg8(threads: 4, &scan)
        left = Dir.children("/dev/fd").size - before
        GC.enable

        assert_equal 0, left, name
      end
    end
  ensure
    GC.enable
  end

  # A count of descriptors that a test compares with has to be taken
  # when no thread of an earlier, abandoned scan is still on its way
  # out. The scans of a reader that was closed have none: the close
  # stopped them (see the tests of closing below). Those of a reader that
  # was dropped without a close have theirs until the GC frees them, and
  # such a thread closes the descriptor a moment after that: a count
  # taken before reads one too high. This is what the tests above count
  # with; see settled_descriptors.
  def test_a_descriptor_count_waits_for_the_threads_of_abandoned_scans
    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      50.times do |round|
        # On a thread of its own, so that nothing is left of the reader
        # and its two Enumerators once it has ended. Abandoned on this
        # thread, a stale copy of a reference to them can stay in its
        # machine stack, which the GC scans conservatively: on an x86_64
        # Linux machine that kept the scans of every round but the first
        # alive, the count below waited its two seconds out each time, and
        # so did the loop after it: 200 seconds for a test that then
        # compared nothing with nothing.
        Thread.new do
          f = Parket.open(fixture("gen", "readme.parquet"), threads: 2)
          rows = f.each_row
          batches = f.each_batch(size: 10)
          3.times { [rows.next, batches.next] }
        end.join
        before = settled_descriptors
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
        sleep 0.001 while Parket.__send__(:_live_workers).positive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline

        assert_equal before, Dir.children("/dev/fd").size, "round #{round}"
      ensure
        GC.enable
      end
    end
  end

  # --- closing a reader that still has scans open ----------------------

  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  # The live decode threads and the open descriptors of this process.
  def threads_and_descriptors
    [Parket.__send__(:_live_workers), Dir.children("/dev/fd").size]
  end

  # threads_and_descriptors, once they are +expected+ or half a minute
  # has passed. A close waits for the threads it stopped, but not for
  # ever, and a machine that is busy enough may take longer over ending
  # a thread than a close waits: so the tests in this process wait for
  # the counts and do not take them on the spot. The GC is off while
  # they do, so it is not the collector they wait for.
  def settled(expected)
    deadline = now + 30
    sleep 0.001 until threads_and_descriptors == expected || now > deadline
    threads_and_descriptors
  end

  # The script of the issue this is the fix of, as a test. An Enumerator
  # that was asked for a few rows and then dropped is a scan that never
  # ends: its decode threads are parked with batches nobody will take,
  # and it holds the file. Closing the reader stops the threads and
  # closes the descriptor, and does not leave either to the collector.
  #
  # So the GC is off from before the file is opened until the counts are
  # taken, and the scans are abandoned on this thread, the main thread
  # of the run: where a stale copy of a reference to them, somewhere in
  # the machine stack, kept them alive through one GC after another on
  # x86_64 Linux.
  def test_closing_a_reader_stops_the_scans_that_were_abandoned_half_read
    path = fixture("gen", "readme.parquet")
    sources = {
      "a path" => [-> { path }, 1],
      "bytes in memory" => [-> { StringIO.new(File.binread(path)) }, 0]
    }

    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      sources.each do |name, (source, descriptors)|
        # With no thread, the calling thread decodes, and the scan holds
        # the file and nothing else. With two, each of the two scans has
        # both parked: one with the next batch of the row group that is
        # being read, the other with the first of the row group after it.
        { 0 => 0, 2 => 4 }.each do |threads, parked|
          before = settled_descriptors.then { |open| [Parket.__send__(:_live_workers), open] }
          held = Parket.open(source.call, threads:) do |f|
            rows = f.each_row
            batches = f.each_batch(size: 10)
            3.times { [rows.next, batches.next] }
            threads_and_descriptors
          end

          assert_equal [before[0] + parked, before[1] + descriptors], held, "#{name}, threads: #{threads}, while open"
          assert_equal before, settled(before), "#{name}, threads: #{threads}, after the close"
        ensure
          GC.enable
        end
      end
    end
  end

  # The same for a reader that is closed by hand, and twice, with scans
  # of every kind left open on it: of rows and of batches, read through
  # an Enumerator; of a column; one that a `break` has ended, which left
  # nothing to stop.
  def test_closing_by_hand_stops_abandoned_scans_of_every_kind
    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      before = settled_descriptors.then { |open| [Parket.__send__(:_live_workers), open] }
      reader = Parket.open(fixture("gen", "rg8.parquet"), threads: 4)
      scans = [reader.each_row, reader.each_row(as: :array, columns: %w[id s]), reader.each_batch(size: 7),
               reader.each_batch(size: 125, as: :array, columns: ["g"], row_groups: [5, 2]),
               reader.column("s").to_a.each, reader.each_row(offset: 990)]
      scans.each(&:next)
      reader.each_batch(size: 50) { break }

      assert_operator Parket.__send__(:_live_workers), :>, before[0]
      assert_nil reader.close
      assert_equal before, settled(before)
      assert_nil reader.close
      assert_predicate reader, :closed?
      assert_equal before, threads_and_descriptors
    ensure
      GC.enable
    end
  end

  # What an Enumerator does that is asked again after the close is what
  # it always did: the rows of the batch it was in the middle of are
  # still its to yield, and the next batch is not. Stopping its threads
  # changes neither, with threads or without.
  def test_an_enumerator_asked_again_after_the_close_yields_its_batch_and_raises
    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      [0, 2].each do |threads|
        reader = Parket.open(fixture("gen", "readme.parquet"), threads:)
        rows = reader.each_row(as: :array, columns: ["id"])
        batches = reader.each_batch(size: 10, as: :array, columns: ["id"])
        unstarted = reader.each_row
        3.times { [rows.next, batches.next] }
        reader.close

        # A row group of 250 rows is one batch of a scan of rows.
        assert_equal (3...250).map { |row| [row] }, Array.new(247) { rows.next }, "threads: #{threads}"
        [rows, batches, unstarted].each do |scan|
          error = assert_raises(Parket::ClosedError, "threads: #{threads}") { scan.next }
          assert_equal "reader is closed", error.message
          assert_raises(Parket::ClosedError, "threads: #{threads}") { scan.size }
          # Every run of an Enumerator is a scan of its own, of a closed
          # reader now.
          assert_raises(Parket::ClosedError, "threads: #{threads}") { scan.rewind.next }
        end
      end
    end
  end

  # A scan that another thread closes the reader of ends in one of two
  # ways: it had yielded everything and returns it, or it raises
  # ClosedError. Stopping its decode threads must not read as the end of
  # the file: a scan that returned short would be rows lost without a
  # word.
  #
  # The scans take between four and sixteen milliseconds, by a pause of
  # the decode threads before each batch, and wait for their batches with
  # the GVL released from the first moment, so that the closing thread
  # gets its turn in the middle of them; the closes come up to fifteen
  # milliseconds in. Which of the two ways a scan ends is not asserted:
  # on the machine this was written on, two in five returned and three
  # in five raised.
  def test_a_scan_that_another_thread_closes_never_returns_short
    scans = {
      "each_row" => ->(f) { f.each_row(columns: ["id"]).count },
      "each_batch" => ->(f) { f.each_batch(size: 125, columns: ["id"]).sum { |columns| columns["id"].size } },
      "to_a" => ->(f) { f.column("id").to_a.size },
      "to_buffer" => ->(f) { f.column("id").to_buffer.size }
    }

    with_tuning(inline_bytes: 0, readahead_bytes: 1, hold_us: 0, delay_ms: 1) do
      scans.each do |name, scan|
        outcomes = Array.new(100) do |round|
          reader = Parket.open(fixture("gen", "rg8.parquet"), threads: [0, 1, 2, 4][round % 4])
          closer = Thread.new do
            sleep(round * 0.00015)
            reader.close
          end
          begin
            scan.call(reader)
          rescue Parket::ClosedError => e
            e.message
          ensure
            closer.join
          end
        end

        assert_empty outcomes.uniq - [1000, "reader is closed"], name
      end
    end
  end

  # ARGV: readme.parquet. In a process of its own, with the GC off, so
  # that the counts are of this script's threads alone and are taken the
  # moment a close has returned: it waits for the threads it stopped, as
  # the end of a scan waits for its own, and a reader that is closed is
  # not one that is about to be.
  CLOSES = <<~'RUBY'
    require "stringio"
    require "parket"

    GC.disable
    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)

    def workers = Parket.__send__(:_live_workers)
    def descriptors = Dir.children("/dev/fd").size
    BEFORE = descriptors

    def counts = "#{workers} threads and #{descriptors - BEFORE} descriptors"

    def abandon(reader)
      rows = reader.each_row
      batches = reader.each_batch(size: 10)
      3.times { [rows.next, batches.next] }
    end

    [[ARGV[0], 2], [ARGV[0], 0], [StringIO.new(File.binread(ARGV[0])), 2]].each do |source, threads|
      reader = Parket.open(source, threads: threads)
      abandon(reader)
      held = counts
      reader.close
      puts "#{source.class}, threads: #{threads}: #{held} held, #{counts} after the close"
    end

    # The close is made in the block of a scan, with two more scans
    # abandoned on the reader: it stops the threads of all three, the
    # ones of the scan it is called from included, and that scan raises
    # when its block returns.
    reader = Parket.open(ARGV[0], threads: 2)
    abandon(reader)
    seen = []
    begin
      reader.each_batch(size: 50, columns: ["id"]) do |columns|
        seen << "#{counts} in the block"
        reader.close
        seen << "#{counts} after the close"
        seen << "#{columns["id"].size} rows in hand"
      end
    rescue Parket::ClosedError => e
      seen << "#{e.class}: #{e.message}"
    end
    puts seen

    # Two threads close one reader at once, and a third time after.
    reader = Parket.open(ARGV[0], threads: 2)
    abandon(reader)
    puts Array.new(2) { Thread.new { reader.close.inspect } }.map(&:value).join(" and ") + ", then #{reader.close.inspect}: #{counts}"
  RUBY

  def test_a_close_has_stopped_the_threads_when_it_returns
    skip "no /dev/fd on this platform" unless File.directory?("/dev/fd")
    output, status = run_ruby_or_give_up(CLOSES, fixture("gen", "readme.parquet"))

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      String, threads: 2: 4 threads and 1 descriptors held, 0 threads and 0 descriptors after the close
      String, threads: 0: 0 threads and 1 descriptors held, 0 threads and 0 descriptors after the close
      StringIO, threads: 2: 4 threads and 0 descriptors held, 0 threads and 0 descriptors after the close
      6 threads and 1 descriptors in the block
      0 threads and 0 descriptors after the close
      50 rows in hand
      Parket::ClosedError: reader is closed
      nil and nil, then nil: 0 threads and 0 descriptors
    TEXT
  end

  # ARGV: rg8.parquet, the scan, how many times the handler of a signal
  # runs inside the scan before it closes the reader, and a thread
  # count. The handler runs where Ruby looks at the interrupts of the
  # thread: at the top of the scan's loop, between the look that found
  # the reader open and the one that asks for a batch, after a wait for
  # the decode threads, or on the way out of the method, when the scan
  # is over. The close stops those threads from inside
  # the scan they belong to, and waits for them there, in the handler,
  # with two more scans abandoned on the reader. Without threads, it
  # closes the file that the scan is about to read on. The runs of the
  # handler are counted over one reader after another, until the close
  # has come: a read into a buffer that needs no thread is over in one
  # look.
  SIGNALLED = <<~'RUBY'
    require "parket"

    GC.disable
    scan, skip = ARGV[1], Integer(ARGV[2])
    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)

    def workers = Parket.__send__(:_live_workers)
    def descriptors = File.directory?("/dev/fd") ? Dir.children("/dev/fd").size : 0
    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    before = descriptors
    $reader = nil
    $inside = false
    $seen = 0
    Signal.trap("USR1") do
      if $inside && !$reader.closed? && caller_locations(1, 1).first.base_label.start_with?("_")
        $seen += 1
        $reader.close if $seen > skip
      end
    end
    parent = Process.pid
    storm = fork do
      loop do
        Process.kill("USR1", parent)
        sleep 0.00003
      end
    rescue Errno::ESRCH
      exit!(0)
    end

    rows = 0
    outcome = nil
    # For as long as it takes a signal to arrive inside the scan often
    # enough: 500 scans were over before the sixth such signal on a
    # machine whose three cores were all busy. Not for ever.
    limit = now + 30
    opened = 0
    until now > limit
      if (opened += 1) % 250 == 0
        # The readers so far were closed after their scans, and what
        # was abandoned on them holds nothing but memory: looked at,
        # and then collected, which `GC.start` does all the same.
        settled = now + 30
        sleep 0.001 until (workers.zero? && descriptors == before) || now > settled
        abort "#{workers} threads and #{descriptors - before} descriptors of closed readers" if now > settled
        GC.start
      end
      $reader = Parket.open(ARGV[0], threads: Integer(ARGV[3]))
      [$reader.each_row, $reader.each_batch(size: 10)].each(&:next)
      rows = 0
      outcome = begin
        $inside = true
        case scan
        when "row"
          $reader.each_row(columns: ["id"]) do
            $inside = false
            rows += 1
            $inside = true
          end
        when "batch"
          $reader.each_batch(size: 10, columns: ["id"]) do |columns|
            $inside = false
            rows += columns["id"].size
            $inside = true
          end
        when "column" then rows = $reader.column("id").to_a.size
        else rows = $reader.column("id").to_buffer.size
        end
        "returned"
      rescue Parket::Error, RuntimeError => e
        "#{e.class}: #{e.message}"
      ensure
        $inside = false
      end
      break if $reader.closed?

      $reader.close
    end
    Signal.trap("USR1", "IGNORE")
    Process.kill("KILL", storm)
    Process.wait(storm)
    abort "no close came inside a scan" unless $seen > skip

    deadline = now + 30
    sleep 0.001 until (workers.zero? && descriptors == before) || now > deadline
    puts outcome, "#{rows <= 1000 ? "no more than" : "more than"} 1000 rows#{" and all of them" if rows == 1000}",
         "#{workers} threads and #{descriptors - before} descriptors"
  RUBY

  def test_a_signal_handler_closes_the_reader_inside_a_scan
    skip "no fork on this platform" unless Process.respond_to?(:fork)
    skip "no signals to send on this platform" unless Signal.list.key?("USR1")

    %w[row batch column buffer].product([0, 2, 5], [0, 2]).each do |scan, skip, threads|
      output, status = run_ruby_within(120, SIGNALLED, fixture("gen", "rg8.parquet"), scan, skip, threads)

      assert_predicate status, :success?, "#{scan}, #{skip}, threads: #{threads}: #{status.inspect} #{output}"
      lines = output.lines(chomp: true)
      # The last look Ruby takes inside the method of a scan is the one
      # on its way out of it, when the scan is over and has yielded all it
      # had: a handler that closes the reader there closes it behind a
      # scan that returns. In every look before that the scan has yet to
      # ask for a batch, or to find that there is none left, and raises.
      # What may not happen is a scan that returns without all its rows.
      whole = ["returned", "no more than 1000 rows and all of them"]
      closed = ["Parket::ClosedError: reader is closed", lines[1]]
      assert_includes [whole, closed], lines[0, 2], "#{scan}, #{skip}, threads: #{threads}"
      assert_match(/\Ano more than 1000 rows/, lines[1], "#{scan}, #{skip}, threads: #{threads}")
      assert_equal "0 threads and 0 descriptors", lines[2], "#{scan}, #{skip}, threads: #{threads}"
    end
  end

  # ARGV: rg8.parquet, a thread count and how many readers. Each reader
  # is closed from the block of a scan, at one batch or another, while
  # the decode threads of that scan are in the middle of their reads,
  # and with a scan abandoned on it that keeps a copy of the source, so
  # that a descriptor which the close left open stays open to be
  # counted. The close finds a read under way and leaves the closing to
  # it, and the two once looked for each other in a way that let each
  # miss the other: one descriptor stayed open in ten thousand such
  # closes on Linux, so this is more often lucky than not with a build
  # that does it, and a run of a hundred times as many is what told.
  CLOSED_UNDER_READS = <<~'RUBY'
    require "parket"

    GC.disable
    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)

    def workers = Parket.__send__(:_live_workers)
    def descriptors = File.directory?("/dev/fd") ? Dir.children("/dev/fd").size : 0
    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    before = descriptors
    abandoned = []
    left = 0
    readers = Integer(ARGV[2])
    readers.times do |index|
      reader = Parket.open(ARGV[0], threads: Integer(ARGV[1]))
      abandoned << reader.each_batch(size: 10).tap(&:next)
      batches = 0
      begin
        reader.each_batch(size: 10, columns: ["id"]) do
          batches += 1
          reader.close if batches == 1 + index % 7
        end
        abort "a scan went on after its reader was closed"
      rescue Parket::ClosedError
        nil
      end
      next unless (index + 1) % 250 == 0 || index + 1 == readers

      deadline = now + 30
      sleep 0.001 until (workers.zero? && descriptors == before) || now > deadline
      left += descriptors - before
      # What was abandoned holds memory, and a descriptor that was left
      # open: both go with it, and the count starts again.
      abandoned.clear
      GC.start
      before = descriptors
    end
    puts "#{workers} threads and #{left} descriptors"
  RUBY

  def test_a_close_in_the_middle_of_reads_leaves_no_descriptor
    [1, 2, 4].each do |threads|
      output, status = run_ruby_within(120, CLOSED_UNDER_READS, fixture("gen", "rg8.parquet"), threads, 2000)

      assert_predicate status, :success?, "threads: #{threads}: #{status.inspect} #{output}"
      assert_equal "0 threads and 0 descriptors", output.lines(chomp: true).last, "threads: #{threads}"
    end
  end

  # ARGV: rg8.parquet and a thread count. A read into a buffer cannot be
  # dropped half-way by its caller, as an Enumerator can; a handler of a
  # signal that leaves the fiber the read is on does it. The read is then
  # as abandoned as any, with its threads and the file, and a close stops
  # it like any: asked to go on, it raises what a read of a closed reader
  # raises.
  ABANDONED_BUFFER = <<~'RUBY'
    require "parket"

    GC.disable
    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1, delay_ms: 20, hold_us: 0)

    def workers = Parket.__send__(:_live_workers)
    def descriptors = Dir.children("/dev/fd").size

    before = descriptors
    reader = Parket.open(ARGV[0], threads: Integer(ARGV[1]))
    $inside = false
    $left = false
    Signal.trap("USR1") do
      if $inside && !$left && caller_locations(1, 1).first.base_label.start_with?("_")
        $left = true
        Fiber.yield :left
      end
    end
    read = Fiber.new do
      $inside = true
      reader.column("id").to_buffer.size
    ensure
      $inside = false
    end
    signals = Thread.new do
      until $left
        Process.kill("USR1", Process.pid)
        sleep 0.001
      end
    end
    left = read.resume
    signals.join
    puts "the read #{left.inspect} with #{workers} threads and #{descriptors - before} descriptors"
    reader.close
    puts "closed: #{workers} threads and #{descriptors - before} descriptors"
    back = begin
      read.resume
    rescue Parket::Error, RuntimeError => e
      "#{e.class}: #{e.message}"
    end
    puts "asked to go on: #{back}"
  RUBY

  def test_closing_a_reader_stops_a_buffer_read_that_was_abandoned
    skip "no /dev/fd on this platform" unless File.directory?("/dev/fd")
    skip "no signals to send on this platform" unless Signal.list.key?("USR1")

    [0, 2].each do |threads|
      output, status = run_ruby_or_give_up(ABANDONED_BUFFER, fixture("gen", "rg8.parquet"), threads)

      assert_predicate status, :success?, "threads: #{threads}: #{output}"
      assert_equal <<~TEXT, output, "threads: #{threads}"
        the read :left with #{threads} threads and 1 descriptors
        closed: 0 threads and 0 descriptors
        asked to go on: Parket::ClosedError: reader is closed
      TEXT
    end
  end

  # ARGV: rg8.parquet and how the process ends. A reader with abandoned
  # scans is closed on the way out: by an `at_exit`, by the `ensure` of
  # Parket.open when the block calls `exit`, and by that `ensure` on a
  # thread that the exit of the process kills. Each close has decode
  # threads to wait for and waits where Ruby may be about to end the
  # thread; none may keep the process from ending.
  EXITS = <<~'RUBY'
    require "parket"

    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)
    def workers = Parket.__send__(:_live_workers)

    def abandon(reader)
      rows = reader.each_row
      batches = reader.each_batch(size: 10)
      3.times { [rows.next, batches.next] }
    end

    case ARGV[1]
    when "at_exit"
      reader = Parket.open(ARGV[0], threads: 2)
      abandon(reader)
      at_exit do
        reader.close
        puts "closed by at_exit: #{workers} threads"
      end
    when "exit"
      at_exit { puts "closed by the exit of the block: #{workers} threads" }
      Parket.open(ARGV[0], threads: 2) do |reader|
        abandon(reader)
        exit
      end
    else
      # Not asked how many threads are left: Ruby has an interrupt noted
      # down for a thread it is ending, and makes no wait for it.
      asleep = Queue.new
      Thread.new do
        closing = nil
        Parket.open(ARGV[0], threads: 2) do |reader|
          closing = reader
          abandon(reader)
          asleep << true
          sleep
        ensure
          puts "the thread is on its way out"
        end
      ensure
        puts "closed by a thread that the exit killed: #{closing.closed?}"
      end
      asleep.pop
    end
  RUBY

  def test_closing_on_the_way_out_of_the_process_does_not_hang
    { "at_exit" => "closed by at_exit: 0 threads\n",
      "exit" => "closed by the exit of the block: 0 threads\n",
      "kill" => "the thread is on its way out\nclosed by a thread that the exit killed: true\n" }.each do |how, expected|
      started = now
      output, status = run_ruby_within(60, EXITS, fixture("gen", "rg8.parquet"), how)

      assert_predicate status, :success?, "#{how}: #{status.inspect} #{output}"
      assert_equal expected, output, how
      # A close waits a second at most for threads that are held up, and
      # these are not: the rest is the start of a Ruby process.
      assert_operator now - started, :<, 30, how
    end
  end

  # --- how many threads a scan starts ----------------------------------

  # ARGV: rg8.parquet. In a process of its own, so that the count of live
  # decode threads is this script's alone. Every scan reads batches of 50
  # rows of one column, leaves the block of the first batch in the way it
  # is told to, and reports the live threads seen inside that block and
  # after the scan.
  #
  # With a read-ahead of one byte, every thread is still alive during the
  # first block: the one on the first row group has its second batch
  # ready, and each of the others is holding the first batch of its row
  # group until there is room for it.
  #
  # The last two scans are of one row, and nothing holds the thread of
  # such a scan: it is gone once it has found that there is no second
  # batch, wherever the block has got to. So those report the threads
  # they started instead of the ones alive during the block, which were
  # a race with the block however long the thread was made to pause (it
  # was 150 ms, before every batch).
  WORKERS = <<~'RUBY'
    require "parket"

    DEFAULTS = { inline_bytes: 131_072, readahead_bytes: 64 << 20, delay_ms: 0, spawn_limit: 1024 }.freeze

    def tune(**settings) = Parket.__send__(:_tuning, **DEFAULTS, **settings)
    def workers = Parket.__send__(:_live_workers)
    def started = Parket.__send__(:_started_workers)

    def report(label, threads, leave: nil, column: "id", count: :during, **options)
      during = nil
      before = started
      rows = 0
      outcome = catch(:out) do
        Parket.open(ARGV[0], threads: threads) do |f|
          f.each_batch(size: 50, columns: [column], **options) do |columns|
            during ||= workers
            rows += columns[column].size
            case leave
            when :break then break
            when :raise then raise ArgumentError
            when :throw then throw :out, "thrown"
            when :close then f.close
            end
          end
        end
        "returned"
      rescue StandardError => e
        e.class.name
      end
      seen = count == :started ? "#{started - before} started" : "#{during} during"
      puts "#{label}: #{seen}, #{workers} after, #{rows} rows, #{outcome}"
    end

    tune
    report("too small to bother", 4)
    tune(inline_bytes: 0, readahead_bytes: 1)
    report("threads: 0", 0)
    report("threads: 1", 1)
    report("threads: 4", 4)
    report("threads: 8", 8)
    report("threads: 100", 100)
    report("two row groups", 8, row_groups: [6, 1])
    tune(inline_bytes: File.size(ARGV[0]), readahead_bytes: 1)
    report("under the threshold", 4)
    tune(inline_bytes: 0, readahead_bytes: 1, spawn_limit: 0)
    report("no thread to be had", 4)
    tune(inline_bytes: 0, readahead_bytes: 1, spawn_limit: 3)
    report("three threads to be had", 8)
    tune(inline_bytes: 0, readahead_bytes: 1)
    report("break", 4, leave: :break)
    report("raise", 4, leave: :raise)
    report("throw", 4, leave: :throw)
    report("close", 4, leave: :close)
    # One row of 125 of a column of a few dozen bytes is estimated at no
    # bytes at all. It still counts as something to read.
    tune(inline_bytes: 0)
    report("one row, estimated at nothing", 4, column: "flag", limit: 1, count: :started)
    tune(inline_bytes: 1)
    report("one row, with a threshold of one byte", 4, column: "flag", limit: 1, count: :started)
  RUBY

  def test_how_many_decode_threads_a_scan_starts_and_leaves_behind
    output, status = run_ruby_or_give_up(WORKERS, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      too small to bother: 0 during, 0 after, 1000 rows, returned
      threads: 0: 0 during, 0 after, 1000 rows, returned
      threads: 1: 1 during, 0 after, 1000 rows, returned
      threads: 4: 4 during, 0 after, 1000 rows, returned
      threads: 8: 8 during, 0 after, 1000 rows, returned
      threads: 100: 8 during, 0 after, 1000 rows, returned
      two row groups: 2 during, 0 after, 250 rows, returned
      under the threshold: 0 during, 0 after, 1000 rows, returned
      no thread to be had: 0 during, 0 after, 1000 rows, returned
      three threads to be had: 3 during, 0 after, 1000 rows, returned
      break: 4 during, 0 after, 50 rows, returned
      raise: 4 during, 0 after, 50 rows, ArgumentError
      throw: 4 during, 0 after, 50 rows, thrown
      close: 4 during, 0 after, 50 rows, Parket::ClosedError
      one row, estimated at nothing: 1 started, 0 after, 1 rows, returned
      one row, with a threshold of one byte: 0 started, 0 after, 1 rows, returned
    TEXT
  end

  # --- the stack of a decode thread ------------------------------------

  # ARGV: test/handmade.rb. A decode thread builds the readers of a file
  # on its own stack, and arrow-rs goes one step deeper for every level
  # the schema nests, selected or not. A thread that ran out of stack
  # would take the process with it, which is why this is a script.
  #
  # Both files have the columns "flat", "deep" and "tail" and three rows.
  # "deep" is nested as far as a file may be: a struct in a struct 63
  # times over, which is read, or 63 lists of a struct each, which is 126
  # containers and more than parket reads as a column. The thread is
  # counted as one that the scan of "flat" started: it has one batch to
  # decode and is gone after it, so a count of the live threads, taken
  # at the first row, was a race with it (it used to pause for 100 ms
  # before every batch, to be counted in time).
  DEEP = <<~'RUBY'
    require "stringio"
    require "parket"
    require ARGV[0]

    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)

    def core(cell, levels = 0)
      case cell
      when Hash then core(cell.values.first, levels + 1)
      when Array then core(cell.first, levels + 1)
      else [levels, cell]
      end
    end

    { "structs" => Handmade.deep(63), "lists" => Handmade.deep(63, repeated: true) }.each do |name, bytes|
      Parket.open(StringIO.new(bytes), threads: 2) do |f|
        before = Parket.__send__(:_started_workers)
        flat = f.each_row(as: :array, columns: ["flat"]).to_a
        threads = Parket.__send__(:_started_workers) - before
        deep = begin
          f.column("deep").to_a.map { |cell| core(cell) }
        rescue Parket::Error => e
          e.class.name
        end
        puts "#{name}: #{threads} decode thread, flat #{flat}, deep #{deep}"
      end
    end
  RUBY

  def test_the_deepest_file_that_opens_is_decoded_on_a_thread
    output, status = run_ruby_or_give_up(DEEP, File.expand_path("handmade.rb", __dir__))

    assert_predicate status, :success?, "#{status.inspect} #{output}"
    assert_equal <<~TEXT, output
      structs: 1 decode thread, flat [[0], [1], [2]], deep [[63, 0], [63, 1], [63, 2]]
      lists: 1 decode thread, flat [[0], [1], [2]], deep Parket::UnsupportedError
    TEXT
  end

  # --- the test hook itself --------------------------------------------

  # In a process started without this run's RUBYOPT, which is how a whole
  # run of the suite is put on threads.
  def test_the_settings_parket_ships_with
    script = 'require "parket"; puts Parket.__send__(:_tuning).map { |name, value| "#{name}=#{value}" }'
    output = IO.popen([{ "RUBYOPT" => nil }, RbConfig.ruby, "-W0", "-I", ChildProcessHelper::LIB, "-e", script],
                      err: %i[child out], &:read)

    assert_equal <<~TEXT, output
      task_rows=0
      readahead_bytes=67108864
      inline_bytes=131072
      delay_ms=0
      spawn_limit=#{(2**(0.size * 8)) - 1}
      hold_us=5000
    TEXT
  end

  def test_tuning_returns_the_settings_it_replaces
    before = Parket.__send__(:_tuning)

    assert_equal before, Parket.__send__(:_tuning, inline_bytes: 5, delay_ms: 6)
    assert_equal before.merge(inline_bytes: 5, delay_ms: 6), Parket.__send__(:_tuning, **before)
    assert_equal before, Parket.__send__(:_tuning)
    assert_equal %i[task_rows readahead_bytes inline_bytes delay_ms spawn_limit hold_us], before.keys
  end

  def test_the_settings_are_restored_after_the_block
    before = Parket.__send__(:_tuning)
    with_tuning(readahead_bytes: 9, spawn_limit: 2, task_rows: 3, hold_us: 4) do
      assert_equal before.merge(readahead_bytes: 9, spawn_limit: 2, task_rows: 3, hold_us: 4),
                   Parket.__send__(:_tuning)
    end

    assert_equal before, Parket.__send__(:_tuning)
  end

  def test_the_hooks_are_private_and_strict
    assert_raises(NoMethodError) { Parket._tuning }
    assert_raises(NoMethodError) { Parket._live_workers }
    error = assert_raises(ArgumentError) { Parket.__send__(:_tuning, threads: 4) }
    assert_equal "unknown keyword: :threads", error.message
    assert_raises(ArgumentError) { Parket.__send__(:_tuning, 4) }
    assert_raises(TypeError) { Parket.__send__(:_tuning, delay_ms: "4") }
    assert_raises(RangeError) { Parket.__send__(:_tuning, delay_ms: -1) }
  end

  # --- fork ------------------------------------------------------------

  # ARGV: rg8.parquet. A scan on threads is under way when the process
  # forks. The threads exist in the parent only.
  FORK = <<~'RUBY'
    require "parket"

    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)
    reader = Parket.open(ARGV[0], threads: 2)
    parent = Process.pid
    batches = reader.each_batch(size: 50, columns: ["id"])
    rows = reader.each_row(as: :array, columns: ["id"])
    puts "parent: #{batches.next["id"].first}, #{rows.next}, #{Parket.__send__(:_live_workers)} threads"
    $stdout.flush

    child = fork do
      begin
        batches.next
      rescue Parket::Error => e
        puts "child: #{e.class}: #{e.message.sub(parent.to_s, "PARENT")}"
      end
      # The rows decoded before the fork are in this process too. What is
      # missing is whoever would decode the next ones.
      last = nil
      begin
        loop { last = rows.next }
      rescue Parket::Error => e
        puts "child: rows up to #{last}, then #{e.class}"
      end
      puts "child: #{Parket.__send__(:_live_workers)} threads"
      puts "child: a new scan reads #{reader.each_row(columns: ["id"]).count} rows"
      reader.each_batch(size: 125, columns: ["id"], row_groups: [0, 4]) do |columns|
        puts "child: #{columns["id"].first}"
        $stdout.flush
        # A fork inside the block: the grandchild goes on in the scan.
        grandchild = fork
        Process.wait(grandchild) if grandchild
      end
    rescue Parket::Error => e
      puts "grandchild: #{e.class}"
    end
    Process.wait(child)
    puts "parent: the child exited with #{$?.exitstatus}"
    puts "parent: #{batches.next["id"].first}, #{rows.next}, then #{rows.count} rows"
  RUBY

  FORKED = "Parket::Error: this scan was started in process PARENT, and its decode threads do not exist in " \
           "a process forked from it; start the scan again in this process"

  def test_a_scan_on_threads_does_not_go_on_in_a_forked_child
    skip "this platform cannot fork" unless Process.respond_to?(:fork)
    output, status = run_ruby_or_give_up(FORK, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      parent: 0, [0], 4 threads
      child: #{FORKED}
      child: rows up to [124], then Parket::Error
      child: 0 threads
      child: a new scan reads 1000 rows
      child: 0
      grandchild: Parket::Error
      child: 500
      grandchild: Parket::Error
      parent: the child exited with 0
      parent: 50, [1], then 1000 rows
    TEXT
  end

  # ARGV: rg8.parquet. Two scans are abandoned on decode threads, and one
  # on a reader without any, when the process forks, and the child closes
  # both readers. The threads, and the locks they may have held when the
  # process forked, exist in the parent only: the child's close has
  # nothing to stop and nothing to wait for, and must not try. What it
  # closes is its own copy of the descriptor (shown by the reader without
  # threads, where no thread can have been in the middle of a read), and
  # the parent's scans are as they were.
  FORK_CLOSE = <<~'RUBY'
    require "parket"

    GC.disable
    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)
    def workers = Parket.__send__(:_live_workers)
    def descriptors = Dir.children("/dev/fd").size

    reader = Parket.open(ARGV[0], threads: 2)
    batches = reader.each_batch(size: 50, columns: ["id"])
    rows = reader.each_row(as: :array, columns: ["id"])
    inline = Parket.open(ARGV[0], threads: 0)
    inline.each_row.next
    puts "parent: #{batches.next["id"].first}, #{rows.next}, #{workers} threads"
    $stdout.flush

    child = fork do
      reader.close
      puts "child: closed? #{reader.closed?}, #{workers} threads"
      begin
        batches.next
      rescue Parket::Error => e
        puts "child: batches: #{e.class}: #{e.message}"
      end
      last = nil
      begin
        loop { last = rows.next }
      rescue Parket::Error => e
        puts "child: rows up to #{last}, then #{e.class}: #{e.message}"
      end
      open = descriptors
      inline.close
      puts "child: the reader without threads: #{descriptors - open} descriptors"
      own = Parket.open(ARGV[0], threads: 2)
      own.each_row.next
      held = workers
      own.close
      puts "child: a reader of its own: #{held} threads, #{workers} after its close"
    end
    Process.wait(child)
    puts "parent: the child exited with #{$?.exitstatus}"
    puts "parent: closed? #{reader.closed?}, #{workers} threads"
    print "parent: #{batches.next["id"].first}, #{rows.next}, "
    reader.close
    puts "then #{workers} threads after its close"
  RUBY

  def test_closing_in_a_forked_child_leaves_the_threads_of_the_parent_alone
    skip "this platform cannot fork" unless Process.respond_to?(:fork)
    skip "no /dev/fd on this platform" unless File.directory?("/dev/fd")
    output, status = run_ruby_or_give_up(FORK_CLOSE, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      parent: 0, [0], 4 threads
      child: closed? true, 0 threads
      child: batches: Parket::ClosedError: reader is closed
      child: rows up to [124], then Parket::ClosedError: reader is closed
      child: the reader without threads: -1 descriptors
      child: a reader of its own: 2 threads, 0 after its close
      parent: the child exited with 0
      parent: closed? false, 4 threads
      parent: 50, [1], then 0 threads after its close
    TEXT
  end

  # A scan without threads has nothing a fork takes away from it.
  FORK_INLINE = <<~'RUBY'
    require "parket"

    reader = Parket.open(ARGV[0], threads: 0)
    rows = reader.each_row(as: :array, columns: ["id"])
    rows.next
    child = fork { puts "child: #{rows.next}, then #{rows.count} rows" }
    Process.wait(child)
    puts "parent: #{rows.next}"
  RUBY

  def test_a_scan_without_threads_goes_on_in_a_forked_child
    skip "this platform cannot fork" unless Process.respond_to?(:fork)
    output, status = run_ruby_or_give_up(FORK_INLINE, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_equal "child: [1], then 1000 rows\nparent: [1]\n", output
  end

  # --- a read that fails on a decode thread ----------------------------

  # ARGV: rg8.parquet and a thread count. The descriptor the reader holds
  # is closed behind its back during the first batch. The first row group
  # was read whole by then; the read of the second fails, and has to
  # raise what a failed read raises anywhere else. (With one decode
  # thread and no read-ahead, the second row group is not started before
  # the first is handed over; more threads would race the block to it.)
  BAD_DESCRIPTOR = <<~'RUBY'
    require "parket"

    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)
    reader = Parket.open(ARGV[0], threads: Integer(ARGV[1]))
    file = File.stat(ARGV[0])
    held = (3..64).select do |fd|
      stat = IO.for_fd(fd, autoclose: false).stat
      [stat.dev, stat.ino] == [file.dev, file.ino]
    rescue SystemCallError, ArgumentError
      # Not open, or one of Ruby's own.
      false
    end
    firsts = []
    begin
      reader.each_batch(size: 50, columns: ["id"]) do |columns|
        held.each { |fd| IO.for_fd(fd).close } if firsts.empty?
        firsts << columns["id"].first
      end
    rescue SystemCallError => e
      puts "#{held.size} descriptor, batches #{firsts.inspect}, #{e.class}: #{e.message}"
    end
    $stdout.flush
    # Without the reader's own close, which would report the descriptor.
    exit!(0)
  RUBY

  def test_a_failed_read_on_a_decode_thread_keeps_its_errno_class
    [0, 1].each do |threads|
      output, status = run_ruby(BAD_DESCRIPTOR, fixture("gen", "rg8.parquet"), threads)

      assert_predicate status, :success?, output
      assert_equal "1 descriptor, batches [0, 50, 100], Errno::EBADF: Bad file descriptor\n", output,
                   "threads: #{threads}"
    end
  end
end
