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
      assert_a_scan_leaves_the_ticker(3)
    end
  end

  # Asserts that beside one of up to three scans the ticker got one in
  # +share+ of the turns it gets beside a sleep of the same length.
  #
  # One scan is not enough to go by on a hosted macOS runner. A scan holds
  # the GVL for the first 5 ms of each wait, which that machine makes more
  # of, and with every scan forced onto threads it waits more often: the
  # ticker got 74 turns of 247 beside one, 8 short of a third, where the
  # same test had passed in the two runs of the suite before it and on
  # the two other Rubies. A scan that never lets go fails all three: it
  # leaves the ticker the turn that Ruby forces every 100 ms.
  def assert_a_scan_leaves_the_ticker(share)
    short = Array.new(3) do
      seen, elapsed = ticks_during_a_scan
      free = free_ticks(elapsed)
      break [] if share * seen >= free

      "#{seen} ticks in #{(elapsed * 1000).round} ms, #{free} beside a sleep of that length"
    end

    assert_empty short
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
    # A fifth of the turns beside a sleep, and not the third that the test
    # above asks for. This scan holds the GVL for the 15 ms at the start
    # of every wait, which a slow machine makes more of, and with every
    # scan forced onto threads it waits more often: a hosted macOS runner
    # left the ticker 132 turns of 402, two short of a third. A scan that
    # never lets go leaves it the turn Ruby forces every 100 ms: a
    # fourteenth of a sleep's turns on that runner, and 9 of 1,265 on a
    # desktop.
    with_tuning(inline_bytes: 0, delay_ms: 100, hold_us: 15_000) do
      assert_a_scan_leaves_the_ticker(5)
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
      assert_ticked_freely(*ticks_during_a_scan)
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

  # The scanning thread is asleep, waiting 300 ms for its first batch,
  # when another thread closes the reader. It finds out when it wakes up.
  def test_closing_from_another_thread_stops_a_waiting_scan
    with_tuning(inline_bytes: 0, delay_ms: 300) do
      reader = Parket.open(fixture("gen", "rg8.parquet"), threads: 2)
      seen = 0
      scanner = Thread.new { reader.each_batch(size: 125, columns: ["id"]) { seen += 1 } }
      scanner.report_on_exception = false
      Thread.pass until scanner.status == "sleep"
      reader.close
      error = assert_raises(Parket::ClosedError) { scanner.value }

      assert_equal "reader is closed", error.message
      assert_equal 0, seen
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
  # out: such a thread closes its descriptor a moment after the GC freed
  # the scan, and a count taken before that reads one too high. This is
  # what the tests above count with; see settled_descriptors.
  def test_a_descriptor_count_waits_for_the_threads_of_abandoned_scans
    with_tuning(inline_bytes: 0, readahead_bytes: 1) do
      50.times do |round|
        # On a thread of its own, so that nothing is left of the two
        # Enumerators once it has ended. Abandoned on this thread, a stale
        # copy of a reference to them can stay in its machine stack, which
        # the GC scans conservatively: on an x86_64 Linux machine that kept
        # the scans of every round but the first alive, the count below
        # waited its two seconds out each time, and so did the loop after
        # it: 200 seconds for a test that then compared nothing with
        # nothing.
        Thread.new do
          Parket.open(fixture("gen", "readme.parquet"), threads: 2) do |f|
            rows = f.each_row
            batches = f.each_batch(size: 10)
            3.times { [rows.next, batches.next] }
          end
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
