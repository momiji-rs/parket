# frozen_string_literal: true

require_relative "helper"

# What the orchestrator concludes from the workers' results, on results
# written out by hand. Nothing here starts a process.
class ReportTest < Minitest::Test
  B1_CHECKSUM = "2000000:6bd7f100.29bfa800.a0838b0d.67d1aa82.ab3f2d80"

  OPTIONS = Bench::Run::Options.new(suite: :quick, rounds: 1, reps: 1, warmup: 1, only: nil,
                                    impls: %w[parket parquet-ruby ruby floor])
  STAMP = { started_at: "2026-11-28T00:00:00Z", host: "host", os: "os", cpu: { model: "cpu", logical: 1 },
            loadavg_before: [0.0], loadavg_after: [0.0], ruby: "ruby", git: { sha: "abc", dirty: false },
            rustc: "rustc", crates: {}, parquet_ruby: nil }.freeze

  # One timed worker as `Run` stores it. +seconds+ is the mean of +inner+
  # calls; +extra+ is whatever else the worker's line carries.
  def timed(seconds: 0.2, inner: 1, bundler: true, heap: 55_000, **extra)
    round = { "times_s" => [seconds], "inner" => inner, "allocs" => [1.0], "gc_count" => [0], "gc_major" => [0],
              "gc_ms" => [0], "impl_version" => "0.1.0", "ruby" => "ruby", "yjit" => true, "bundler" => bundler,
              "heap_live_slots" => heap, "heap_available_slots" => heap + 13_000 }.merge(extra.transform_keys(&:to_s))
    { status: "ok", rounds: [round], rss_kb: [nil] }
  end

  def check(checksum, units: 245)
    { "checksum" => checksum, "shape" => { "unit" => "batch_hash", "units" => units, "columns" => [] } }
  end

  # The check of a scan that returns its result instead of yielding.
  def value_check(checksum)
    { "checksum" => checksum, "shape" => { "unit" => "value", "container" => "Integer" } }
  end

  # One floor as `Run` stores it. +threads+ is the count it planned for
  # and +workers+ the threads it decoded on; +dictionary+ names the columns
  # it read as dictionary keys.
  def floor(batches: 245, seconds: 0.05, inner: 1, threads: 0, workers: threads, tasks: 1, dictionary: [], scans: 1)
    round = { "times_s" => [seconds], "inner" => inner, "threads" => threads, "workers" => workers, "scans" => scans,
              "tasks" => tasks, "dictionary" => dictionary, "rows" => 2_000_000, "batches" => batches }
    { status: "ok", rounds: [round], rss_kb: [nil] }
  end

  # The check of a scan that yields Hashes, with what its sample says of
  # each string column as { name => [cells, objects, values] }.
  def string_check(checksum, strings, units: 245)
    columns = strings.map do |name, (cells, objects, values)|
      { "name" => name, "classes" => %w[String], "strings" => { "cells" => cells, "objects" => objects, "values" => values } }
    end
    { "checksum" => checksum, "shape" => { "unit" => "batch_hash", "units" => units, "columns" => columns } }
  end

  # The check of a packed buffer.
  def buffer_check(checksum)
    { "checksum" => checksum,
      "shape" => { "unit" => "value", "container" => "Parket::Buffer",
                   "buffers" => [{ "type" => "float64", "size" => 2_000_000, "null_count" => 0, "bytes" => 16_000_000 }] } }
  end

  # A check as the worker prints it for a scan with named columns.
  def column_check(states, canonical = {}, rows: 1_000_000)
    { "checksum" => "#{rows}:#{states.values.join('.')}", "columns" => states.keys, "states" => states.values,
      "canonical" => canonical, "shape" => { "unit" => "batch_hash", "units" => 123, "columns" => [] } }
  end

  # +ids+ are case ids, or cases made up for the test.
  def report(ids, timed:, checks: {}, floors: {}, expected: {}, failures: [])
    cases = ids.map { |id| id.is_a?(String) ? Bench::CASE_BY_ID.fetch(id) : id }
    Bench::Report.new(cases, { timed: timed, checks: checks, floors: floors, failures: failures,
                               expected: expected }, STAMP, OPTIONS)
  end

  # T1 as it was while Column#to_buffer was not implemented.
  def pending_case
    kase = Bench::CASE_BY_ID.fetch("T1").dup
    kase.pending = %w[parket]
    kase
  end

  def printed(report)
    capture_io { report.print }.first
  end

  def test_a_verified_run_is_sound
    report = report(%w[B1], timed: { %w[parket B1] => timed }, checks: { %w[parket B1] => check(B1_CHECKSUM) },
                            floors: { ["base", "all", 8192] => floor }, expected: { "B1" => B1_CHECKSUM })
    assert_empty report.failures
    assert report.sound?
    assert_includes printed(report), "== No failed worker, no wrong or differing checksum"
  end

  # The check pass of a timed case came back without a checksum (it skipped,
  # or never ran): the number is unverified, and the run says so.
  def test_a_timed_case_with_a_closed_form_and_no_checksum_is_unsound
    [{ %w[parket B1] => { "skipped" => "Parket::UnsupportedError: no" } }, {}].each do |checks|
      report = report(%w[B1], timed: { %w[parket B1] => timed }, checks: checks, expected: { "B1" => B1_CHECKSUM })
      assert_equal ["parket B1: timed, but its checksum was not compared with the closed form #{B1_CHECKSUM}"],
                   report.failures
      refute report.sound?
      assert_includes printed(report), "  FAILED parket B1: timed, but its checksum was not compared"
    end
  end

  def test_a_wrong_checksum_is_unsound_and_reported_once
    report = report(%w[B1], timed: { %w[parket B1] => timed }, checks: { %w[parket B1] => check("2000000:00") },
                            expected: { "B1" => B1_CHECKSUM })
    assert_empty report.failures
    refute report.sound?
    assert_includes printed(report), "  WRONG CHECKSUM B1 parket: 2000000:00, the closed form gives #{B1_CHECKSUM}"
  end

  # The measured state of the two launch modes: a plain `ruby -Ilib` worker
  # and one under `bundle exec`.
  def test_workers_started_in_different_ways_are_unsound
    report = report(%w[B1], timed: { %w[parket B1] => timed(bundler: false, heap: 25_836),
                                     %w[parquet-ruby B1] => timed(bundler: true, heap: 54_886) },
                            checks: { %w[parket B1] => check(B1_CHECKSUM), %w[parquet-ruby B1] => check(B1_CHECKSUM) },
                            expected: { "B1" => B1_CHECKSUM })
    assert_equal ["workers were not started alike: Bundler loaded is false in parket B1, true in parquet-ruby B1",
                  "workers did not start on the same heap: parquet-ruby B1 held 54886 live slots before its " \
                  "first scan, parket B1 25836"], report.failures
    refute report.sound?
    assert_includes printed(report), "  workers  NOT STARTED ALIKE (see Problems); 25836 to 54886 live heap slots"
  end

  # The pure-Ruby floors are compared with other cases' times, so they
  # count too.
  def test_the_heap_is_compared_across_cases
    report = report(%w[R2 F1], timed: { %w[parket R2] => timed(heap: 55_342), %w[ruby F1] => timed(heap: 20_629) },
                               checks: { %w[parket R2] => check(B1_CHECKSUM), %w[ruby F1] => check(B1_CHECKSUM) },
                               expected: { "R2" => B1_CHECKSUM, "F1" => B1_CHECKSUM })
    assert_equal ["workers did not start on the same heap: parket R2 held 55342 live slots before its first " \
                  "scan, ruby F1 20629"], report.failures
  end

  def test_workers_started_alike_say_so_in_the_header
    report = report(%w[B1], timed: { %w[parket B1] => timed(heap: 55_342), %w[parquet-ruby B1] => timed(heap: 54_886) },
                            checks: { %w[parket B1] => check(B1_CHECKSUM), %w[parquet-ruby B1] => check(B1_CHECKSUM) },
                            expected: { "B1" => B1_CHECKSUM })
    assert report.sound?
    assert_includes printed(report), "  workers  every Ruby worker under `bundle exec` with benchmark/Gemfile; " \
                                     "54886 to 55342 live heap slots before the first scan"
    # The free slots set how often a scan collects as the live ones do.
    assert_includes printed(report), "54886 to 55342 live heap slots before the first scan, of 67886 to 68342 in the heap\n"
    assert_equal({ bundler: [true], heap_live_slots: [54_886, 55_342], heap_available_slots: [67_886, 68_342] },
                 report.send(:launches))
  end

  # One reader over base_rg16 fills 245 batches; parket's plan, a reader per
  # row group, yields 256.
  def test_a_serial_floor_with_other_batches_than_parket_is_unsound
    results = { timed: { %w[parket B1.rg16] => timed },
                checks: { %w[parket B1.rg16] => check(B1_CHECKSUM, units: 256) },
                expected: { "B1.rg16" => B1_CHECKSUM } }
    unlike = report(%w[B1.rg16], floors: { ["base_rg16", "all", 8192] => floor(batches: 245) }, **results)
    assert_equal ["floor base_rg16.parquet:all: decoded 245 batches where parket B1.rg16 yields 256, " \
                  "so it did not run parket's plan"], unlike.failures
    refute unlike.sound?

    alike = report(%w[B1.rg16], floors: { ["base_rg16", "all", 8192] => floor(batches: 256) }, **results)
    assert_empty alike.failures
    assert alike.sound?

    # On threads as on the calling thread: a piece is whole batches, so
    # the pieces of a row group are decoded in the batches of the row group.
    threaded = report(%w[B1.rg16], floors: { ["base_rg16", "range_par4", 8192] => floor(batches: 245, threads: 4),
                                             ["base_rg16", "all", 8192] => floor(batches: 256) }, **results)
    assert_equal ["floor base_rg16.parquet:range_par4: decoded 245 batches where parket B1.rg16 yields 256, " \
                  "so it did not run parket's plan"], threaded.failures
    refute threaded.sound?
  end

  # The floor copies the rule by which parket picks the string columns it
  # reads as keys into dictionaries. parket's own result shows which those
  # were: only their equal cells are one String object.
  def test_a_floor_that_reads_other_columns_as_dictionary_keys_than_parket_is_unsound
    hinted = { "name" => [10_000, 10_000, 10_000], "cat" => [10_000, 5, 5] }
    plain = { "name" => [10_000, 10_000, 10_000], "cat" => [10_000, 10_000, 5] }
    run = lambda do |strings, dictionary|
      report(%w[B1], timed: { %w[parket B1] => timed }, checks: { %w[parket B1] => string_check(B1_CHECKSUM, strings) },
                     floors: { ["base", "range_par4", 8192] => floor(threads: 4, tasks: 16, dictionary: dictionary) },
                     expected: { "B1" => B1_CHECKSUM })
    end
    assert_empty run.call(hinted, %w[cat]).failures
    assert_empty run.call(plain, []).failures
    assert run.call(hinted, %w[cat]).sound?

    assert_equal ["floor base.parquet:range_par4: decoded cat cell by cell where parket B1 read it as dictionary " \
                  "keys, so it did not run parket's plan"], run.call(hinted, []).failures
    assert_equal ["floor base.parquet:range_par4: decoded cat as dictionary keys where parket B1 makes a String " \
                  "for every cell, so it did not run parket's plan"], run.call(plain, %w[cat]).failures
    refute run.call(plain, %w[cat]).sound?
    assert_includes printed(run.call(hinted, [])), "  FAILED floor base.parquet:range_par4: decoded cat cell by cell"
    # A column whose sample holds no value twice says nothing either way.
    assert_empty run.call(hinted, %w[cat name]).failures
    # Nor does a floor result that does not say what it read as keys.
    silent = floor(threads: 4)
    silent[:rounds].first.delete("dictionary")
    unsaid = report(%w[B1], timed: { %w[parket B1] => timed },
                            checks: { %w[parket B1] => string_check(B1_CHECKSUM, hinted) },
                            floors: { ["base", "range_par4", 8192] => silent }, expected: { "B1" => B1_CHECKSUM })
    assert_empty unsaid.failures
  end

  # The matrix names the floor of a case from the thread count it takes
  # parket's default to be; the worker says what the default was.
  def test_a_floor_planned_for_other_threads_than_parket_is_unsound
    run = lambda do |id, default, floor_name, threads|
      report([id], timed: { ["parket", id] => timed(default_threads: default, decode_threads: (threads if id =~ /\.t\d/)) },
                   checks: { ["parket", id] => check(B1_CHECKSUM) },
                   floors: { ["base", floor_name, 8192] => floor(threads: threads, tasks: 16) },
                   expected: { id => B1_CHECKSUM })
    end
    assert_empty run.call("B1", 4, "range_par4", 4).failures
    assert_equal ["floor base.parquet:range_par4: planned for threads: 4 where parket B1 is opened with 2, " \
                  "so it did not run parket's plan"], run.call("B1", 2, "range_par4", 4).failures
    # A case that names its count is held to that, whatever the default.
    assert_empty run.call("P1.B1.t8", 4, "range_par8", 8).failures
    assert_equal ["floor base.parquet:all: planned for threads: 0 where parket P1.B1.t8 is opened with 8, " \
                  "so it did not run parket's plan"], run.call("P1.B1.t8", 4, "all", 0).failures.first(1)
    # Opening a file decodes nothing, on any thread.
    opened = report(%w[O1], timed: { %w[parket O1] => timed(default_threads: 4) },
                            checks: { %w[parket O1] => value_check("2000000") },
                            floors: { ["base", "open", 8192] => floor(batches: 0) }, expected: { "O1" => "2000000" })
    assert_empty opened.failures
  end

  # What parket cuts a row group into shows in the threads a scan starts:
  # the floor of a scan of every column has to decode on as many.
  def test_a_floor_on_other_threads_than_parket_starts_is_unsound
    run = lambda do |decode_threads, workers, tasks|
      report(%w[P1.B1.t8], timed: { %w[parket P1.B1.t8] => timed(default_threads: 4, decode_threads: decode_threads) },
                           checks: { %w[parket P1.B1.t8] => check(B1_CHECKSUM) },
                           floors: { ["base", "range_par8", 8192] => floor(threads: 8, workers: workers, tasks: tasks),
                                     ["base", "all", 8192] => floor },
                           expected: { "P1.B1.t8" => B1_CHECKSUM })
    end
    assert_empty run.call(8, 8, 16).failures
    # The floor left the row group whole where parket cut it, and the
    # other way round.
    assert_equal ["floor base.parquet:range_par8: decoded on one thread where a scan of parket P1.B1.t8 starts 8 " \
                  "decode threads, so it did not run parket's plan"], run.call(8, 1, 1).failures
    assert_equal ["floor base.parquet:range_par8: decoded on 8 threads where a scan of parket P1.B1.t8 starts 1 " \
                  "decode threads, so it did not run parket's plan"], run.call(1, 8, 16).failures
    refute run.call(1, 8, 16).sound?
  end

  # The floor under parket's plan, and the same decode on the calling
  # thread beside it.
  def test_the_serial_floor_stands_beside_the_floor_of_the_plan
    report = report(%w[B1 P1.B1.t0], timed: { %w[parket B1] => timed(seconds: 0.07), %w[parket P1.B1.t0] => timed(seconds: 0.11) },
                                     checks: { %w[parket B1] => check(B1_CHECKSUM), %w[parket P1.B1.t0] => check(B1_CHECKSUM) },
                                     floors: { ["base", "range_par4", 8192] => floor(seconds: 0.017, threads: 4, tasks: 16, dictionary: %w[cat]),
                                               ["base", "all", 8192] => floor(seconds: 0.041, dictionary: %w[cat]) },
                                     expected: { "B1" => B1_CHECKSUM, "P1.B1.t0" => B1_CHECKSUM })
    assert report.sound?, report.failures.inspect
    text = printed(report)
    table = text[/== parket against parquet-ruby and the arrow floor ==\n(.*?)\npq\/parket above 1/m, 1].lines.map(&:split)
    assert_equal %w[case what parket ms parquet-ruby ms floor ms serial floor ms pq/parket shape parket x floor parquet-ruby x floor],
                 table[0]
    assert_equal %w[B1 batches, all columns 70.00 - 17.00 41.00 4.12], table[1]
    # Without threads the plan is the decode on the calling thread.
    assert_equal %w[P1.B1.t0 batches, all columns, threads: 0 110.0 - 41.00 41.00 2.68], table[2]
    assert_includes text, "The serial floor is that decode on the calling thread, as parket plans it for threads: 0."
    # The floor reads as parket does, on any number of threads, so nothing
    # is said of a reader that costs it more.
    reader = "The floor reads the file as parket does: by position (pread), through one descriptor on every thread.\n"
    assert_includes text, reader
    refute_includes text, "x floor reads low"
    refute_includes text, "A floor on several threads"
    # What each floor did, in the last column of the detail table.
    assert_match(/^ +floor +range_par4 +17\.00 .* 16 tasks on 4 threads, keys: cat$/, text)
    assert_match(/^ +floor +all +41\.00 .* 1 task on the calling thread, keys: cat$/, text)
    summary = report.instance_variable_get(:@summary)
    assert_equal [0.041, 0.041], summary.map { |kase| kase[:ratios][:serial_floor_s] }
    assert_equal [0.07 / 0.017, 0.11 / 0.041], summary.map { |kase| kase[:ratios][:parket_x_floor] }
  end

  # L2 skips the pages of a million rows to reach its first, on the calling
  # thread, where arrow-rs's own reader for a File cost the floor 18%. The
  # floor reads with pread now, and the report says so wherever one ran.
  def test_a_run_with_a_floor_says_how_the_floor_reads
    results = { timed: { %w[parket L2] => timed(seconds: 0.074) }, checks: { %w[parket L2] => check(B1_CHECKSUM) },
                expected: { "L2" => B1_CHECKSUM } }
    floors = { ["base", "offset_1m_limit_1000_range_par4", 8192] => floor(seconds: 0.0745, threads: 4, workers: 0),
               ["base", "offset_1m_limit_1000", 8192] => floor(seconds: 0.0745) }
    text = printed(report(%w[L2], floors: floors, **results))
    assert_includes text, "The floor reads the file as parket does: by position (pread), through one descriptor on " \
                          "every thread.\n"
    refute_includes text, "The floor is slower"
    # Said of O1 alone, whose floor is the open and nothing else.
    refute_includes text, "within noise"
    # No floor, nothing to say of its reader.
    refute_includes printed(report(%w[L2], **results)), "The floor reads the file"
  end

  def test_the_floor_of_an_open_is_said_to_be_the_open
    opened = report(%w[O1], timed: { %w[parket O1] => timed(seconds: 0.000_014, inner: 3600) },
                            checks: { %w[parket O1] => value_check("2000000") },
                            floors: { ["base", "open", 8192] => floor(seconds: 0.000_0139, batches: 0) },
                            expected: { "O1" => "2000000" })
    assert_includes printed(opened), "O1 opens the file and reads its footer, which is all its floor does: there x " \
                                     "floor is 1 within noise.\n"
  end

  def test_a_ratio_below_the_floor_is_a_problem_line
    report = report(%w[B1], timed: { %w[parket B1] => timed(seconds: 0.045) },
                            checks: { %w[parket B1] => check(B1_CHECKSUM) },
                            floors: { ["base", "all", 8192] => floor(seconds: 0.05) },
                            expected: { "B1" => B1_CHECKSUM })
    assert report.sound?, "a ratio is noise-dependent and does not fail the run"
    assert_includes printed(report), "  BELOW FLOOR B1: parket takes 0.90x the time of the arrow-rs decode it wraps"
  end

  # 410 calls of 13 us are 5 ms: what a count taken from one cold call gave.
  def test_a_rep_far_shorter_than_the_aim_is_a_problem_line
    short = report(%w[O1], timed: { %w[parket O1] => timed(seconds: 0.000_013, inner: 410) },
                           checks: { %w[parket O1] => value_check("2000000") },
                           floors: { ["base", "open", 8192] => floor(seconds: 0.000_013, inner: 1, batches: 0) },
                           expected: { "O1" => "2000000" })
    text = printed(short)
    assert_includes text, "  SHORT REPS parket O1: a rep lasted 5.33 ms where 50.00 ms is the aim"
    assert_includes text, "  SHORT REPS floor base.parquet:open: a rep lasted 0.0130 ms where 50.00 ms is the aim"
    assert short.sound?

    long = report(%w[O1], timed: { %w[parket O1] => timed(seconds: 0.000_013, inner: 3847) },
                          checks: { %w[parket O1] => value_check("2000000") },
                          floors: { ["base", "open", 8192] => floor(seconds: 0.000_013, inner: 3847, batches: 0) },
                          expected: { "O1" => "2000000" })
    refute_includes printed(long), "SHORT REPS"
  end

  # The matrix has no pending case today; the flag is what a case gets
  # while the build under test cannot run it yet.
  def test_a_pending_case_that_runs_is_a_problem_line
    report = report([pending_case], timed: { %w[parket T1] => timed },
                                    checks: { %w[parket T1] => value_check("2000000:a0838b0d") },
                                    expected: { "T1" => "2000000:a0838b0d" })
    assert report.sound?
    assert_includes printed(report), "  NOT PENDING T1: parket runs it, but the matrix still marks it pending"

    current = report(%w[T1], timed: { %w[parket T1] => timed },
                             checks: { %w[parket T1] => value_check("2000000:a0838b0d") },
                             expected: { "T1" => "2000000:a0838b0d" })
    refute_includes printed(current), "NOT PENDING"
  end

  def test_a_declared_skip_is_sound_and_listed
    skip_reason = "NotImplementedError: Parket::Column#to_buffer is not implemented yet"
    skipped = { status: "skipped", reason: skip_reason, rounds: [], rss_kb: [] }
    report = report([pending_case], timed: { %w[parket T1] => skipped }, expected: { "T1" => "2000000:a0838b0d" })
    assert report.sound?
    text = printed(report)
    assert_includes text, "== Skipped: pending in the case matrix (this build does not implement them yet), or a " \
                          "`threads:` case whose threads cannot be counted here =="
    assert_includes text, "  parket: #{skip_reason}\n    T1"
  end

  # Every case of both suites has to run: the buffers, the converters and
  # the decode threads have all landed.
  def test_no_case_is_pending
    assert_empty Bench::CASES.select { |kase| kase.pending?("parket") }.map(&:id)
    assert_empty Bench::CASES.select { |kase| kase.pending?("parquet-ruby") || kase.pending?("ruby") }
  end

  def test_only_a_pending_parket_case_has_skip_errors
    require "parket"
    assert_equal [NotImplementedError, Parket::UnsupportedError], Bench.skip_errors(pending_case, "parket")
    assert_empty Bench.skip_errors(Bench::CASE_BY_ID.fetch("T1"), "parket")
    assert_empty Bench.skip_errors(Bench::CASE_BY_ID.fetch("B1"), "parket")
    assert_empty Bench.skip_errors(pending_case, "parquet-ruby")
  end

  # --- the two gems on a shape that has no closed form ------------------

  TEMPORAL = "X.temporal_decimal.B1"
  SAME = { "ts_utc" => "ec20fbf5", "date" => "5352e79f" }.freeze

  def gems(parket, other)
    report([TEMPORAL], timed: { ["parket", TEMPORAL] => timed, ["parquet-ruby", TEMPORAL] => timed },
                       checks: { ["parket", TEMPORAL] => parket, ["parquet-ruby", TEMPORAL] => other })
  end

  def verdicts(report)
    report.instance_variable_get(:@summary).first[:results].map { |r| r[:check] }
  end

  def test_gems_that_agree_on_every_column_agree
    states = SAME.merge("time_us" => "936f8148")
    report = gems(column_check(states), column_check(states))
    assert_equal %w[agree agree], verdicts(report)
    text = printed(report)
    refute_includes text, "Type mappings"
    assert_includes text, "== No failed worker, no wrong or differing checksum"
  end

  # time_us is declared as mapped in the matrix: the checksums differ, the
  # digests in the common form agree.
  def test_a_column_mapped_by_design_is_stated_and_is_no_problem
    report = gems(column_check(SAME.merge("time_us" => "936f8148"), { "time_us" => "936f8148" }),
                  column_check(SAME.merge("time_us" => "2e9625ee"), { "time_us" => "936f8148" }))
    assert_equal %w[mapped mapped], verdicts(report)
    assert report.sound?
    text = printed(report)
    assert_includes text, "== Type mappings: columns the gems read as different objects by design ==\n" \
                          "  time_us is a time of day, which parket yields as Integer nanoseconds since midnight and " \
                          "parquet-ruby as a Time on the day of the run; counted as nanoseconds since midnight both " \
                          "hold the same values: X.temporal_decimal.B1\n"
    assert_includes text, "== No failed worker, no wrong or differing checksum"
    refute_includes text, "CHECKSUMS DIFFER"
  end

  # The values differ, not only the objects: the common form disagrees.
  def test_a_mapped_column_that_differs_in_the_common_form_too_is_a_problem
    report = gems(column_check(SAME.merge("time_us" => "936f8148"), { "time_us" => "936f8148" }),
                  column_check(SAME.merge("time_us" => "2e9625ee"), { "time_us" => "0badc0de" }))
    assert_equal %w[DIFFER DIFFER], verdicts(report)
    text = printed(report)
    assert_includes text, "  CHECKSUMS DIFFER between the gems, X.temporal_decimal.B1, column time_us: parket 936f8148, " \
                          "parquet-ruby 2e9625ee (declared as mapped by design, but the common form differs too: " \
                          "936f8148 against 0badc0de)\n"
    refute_includes text, "Type mappings"
    assert report.sound?, "nothing here says which gem is right"
  end

  # ts_utc is not declared: a difference there is one, whatever time_us does.
  def test_a_column_that_is_not_declared_as_mapped_is_a_problem
    report = gems(column_check(SAME.merge("time_us" => "936f8148"), { "time_us" => "936f8148" }),
                  column_check(SAME.merge("ts_utc" => "11111111", "time_us" => "2e9625ee"), { "time_us" => "936f8148" }))
    assert_equal %w[DIFFER DIFFER], verdicts(report)
    text = printed(report)
    assert_includes text, "  CHECKSUMS DIFFER between the gems, X.temporal_decimal.B1, column ts_utc: parket ec20fbf5, " \
                          "parquet-ruby 11111111\n"
    assert_includes text, "== Type mappings", "the designed difference is still stated"
  end

  def test_checks_with_other_rows_or_columns_are_not_compared_by_column
    states = SAME.merge("time_us" => "936f8148")
    fewer = gems(column_check(states), column_check(states, rows: 999_999))
    assert_equal %w[DIFFER DIFFER], verdicts(fewer)
    assert_includes printed(fewer), "  CHECKSUMS DIFFER between the gems, X.temporal_decimal.B1, not comparable by column: " \
                                    "parket 1000000:ec20fbf5.5352e79f.936f8148, parquet-ruby 999999:ec20fbf5.5352e79f.936f8148"
    # Under other names a column cannot be matched with its declaration,
    # so the mapping of time_us explains nothing.
    renamed = gems(column_check(states, { "time_us" => "936f8148" }),
                   column_check(SAME.merge("time_us" => "2e9625ee").transform_keys(&:upcase), { "TIME_US" => "936f8148" }))
    assert_equal %w[DIFFER DIFFER], verdicts(renamed)
    assert_includes printed(renamed), "X.temporal_decimal.B1, not comparable by column: "
    # The same digests under other names are the same data: positions
    # against keys, for instance.
    assert_equal %w[agree agree], verdicts(gems(column_check(states), column_check(states.transform_keys(&:upcase))))
  end

  # --- threads ---------------------------------------------------------

  SCORE = "2000000:a0838b0d"

  def thread_report(times)
    ids = times.keys
    report(ids, timed: times.to_h { |id, (seconds, threads)| [["parket", id], timed(seconds: seconds, decode_threads: threads)] },
                checks: ids.to_h { |id| [["parket", id], buffer_check(SCORE)] },
                floors: { ["base_rg16", "score", 65_536] => floor(seconds: 0.011, batches: 31, tasks: 16),
                          ["base_rg16", "score_range_par1", 65_536] => floor(seconds: 0.0112, batches: 32, threads: 1, tasks: 16),
                          ["base_rg16", "score_range_par4", 65_536] => floor(seconds: 0.0034, batches: 32, threads: 4, tasks: 16) },
                expected: ids.to_h { |id| [id, SCORE] })
  end

  def test_the_threads_table_says_what_threads_buy
    text = printed(thread_report("P1.T1.rg16.t0" => [0.012, 0], "P1.T1.rg16.t1" => [0.012, 1],
                                 "P1.T1.rg16.t4" => [0.004, 4]))
    assert_includes text, "== Decode threads (P1): parket opened with threads: 0, 1, 4 and 8 =="
    rows = text.lines.grep(/^P1\.T1\.rg16\.t\d +\d/).map(&:split)
    # Last, the decode on the calling thread: the floor itself at threads: 0.
    assert_equal [%w[P1.T1.rg16.t0 0 0 12.00 12.00 1.00 score, batch 65536 11.00 1.09 11.00],
                  %w[P1.T1.rg16.t1 1 1 12.00 12.00 1.00 score_range_par1, batch 65536 11.20 1.07 11.00],
                  %w[P1.T1.rg16.t4 4 4 4.00 4.00 3.00 score_range_par4, batch 65536 3.40 1.18 11.00]], rows
    assert_includes text, "The floor is arrow-rs under the plan parket makes for that count; the serial floor is the " \
                          "same decode on the calling thread."
    refute_includes text, "row-group floor"
    refute_includes text, "SLOWER WITH THREADS"
    refute_includes text, "BUFFER OVER FLOOR"
    refute_includes text, "BELOW FLOOR"
  end

  def test_a_scan_slower_with_threads_than_without_is_a_problem_line
    text = printed(thread_report("P1.T1.rg16.t0" => [0.012, 0], "P1.T1.rg16.t1" => [0.0122, 1],
                                 "P1.T1.rg16.t4" => [0.0126, 4]))
    assert_includes text, "  SLOWER WITH THREADS P1.T1.rg16.t4 (buffer, score, threads: 4): 1.05x the time of " \
                          "threads: 0 (12.60 ms against 12.00 ms)\n"
    refute_includes text, "SLOWER WITH THREADS P1.T1.rg16.t1", "1.7% is within what two runs differ by"
  end

  def test_a_buffer_far_from_its_floor_is_a_problem_line
    text = printed(thread_report("P1.T1.rg16.t0" => [0.017, 0], "P1.T1.rg16.t4" => [0.005, 4]))
    assert_includes text, "  BUFFER OVER FLOOR P1.T1.rg16.t0 (buffer, score, threads: 0): 1.55x the arrow-rs decode " \
                          "of its columns (score, batch 65536), where a buffer adds one copy to it\n"
    refute_includes text, "BUFFER OVER FLOOR P1.T1.rg16.t4", "1.47x its floor on four threads"
  end

  def test_a_scan_under_a_floor_names_the_threads_of_that_floor
    text = printed(thread_report("P1.T1.rg16.t4" => [0.003, 4]))
    assert_includes text, "  BELOW FLOOR P1.T1.rg16.t4: parket takes 0.88x the time of the arrow-rs decode it wraps " \
                          "(score_range_par4, batch 65536, on 4 threads); the floor does more than parket's plan, " \
                          "parket decoded on more threads than the floor, or the run was too noisy to say\n"
    # The threads a floor decoded on, which for a scan too small to be
    # worth one is the calling thread, whatever count it was planned for.
    small = report(%w[L1], timed: { %w[parket L1] => timed(seconds: 0.0015) }, checks: { %w[parket L1] => check(B1_CHECKSUM) },
                           floors: { ["base", "limit_1000_range_par4", 8192] => floor(seconds: 0.0017, threads: 4, workers: 0) },
                           expected: { "L1" => B1_CHECKSUM })
    assert_includes printed(small), "  BELOW FLOOR L1: parket takes 0.88x the time of the arrow-rs decode it wraps " \
                                    "(limit_1000_range_par4, on the calling thread); the floor does more"
  end

  # --- garbage collection -----------------------------------------------

  # What X.temporal_decimal.R1 measured: every fourth collection a major
  # one, on a heap with no room to spare.
  def test_a_scan_that_runs_major_collections_is_a_problem_line
    thrashing = timed(seconds: 2.2, gc_count: [2953], gc_major: [672], gc_ms: [1455])
    report = report(%w[R1], timed: { %w[parket R1] => thrashing }, checks: { %w[parket R1] => check(B1_CHECKSUM) },
                            expected: { "R1" => B1_CHECKSUM })
    assert report.sound?
    assert_includes printed(report), "  MAJOR GC R1 parket: 672 of the 2953 collections in a rep were major ones and " \
                                     "66% of its time was garbage collection"

    # No major collection; then two of twelve, which a rep of several calls
    # runs in Ruby's ordinary course (what X.wide.B1 measured).
    [timed(seconds: 0.3, gc_count: [163], gc_major: [0], gc_ms: [60]),
     timed(seconds: 0.2, gc_count: [12], gc_major: [2], gc_ms: [62])].each do |calm|
      report = report(%w[R1], timed: { %w[parket R1] => calm }, checks: { %w[parket R1] => check(B1_CHECKSUM) },
                              expected: { "R1" => B1_CHECKSUM })
      refute_includes printed(report), "MAJOR GC"
    end
  end

  # What B1 measured under `bundle exec`: 60 collections in a call, none
  # of them major, and half the time spent in them. A plain process runs
  # 243, so the time is the heap's as much as the scan's, and nothing but
  # the share says so.
  def test_a_result_that_is_mostly_collection_is_listed_whatever_the_kind
    run = lambda do |id, result|
      report([id], timed: { ["parket", id] => result }, checks: { ["parket", id] => check(B1_CHECKSUM) },
                   floors: { ["base", "all", 8192] => floor(seconds: 0.041) }, expected: { id => B1_CHECKSUM })
    end
    bound = run.call("P1.B1.t0", timed(seconds: 0.071, gc_count: [60], gc_major: [0], gc_ms: [38], decode_threads: 0))
    assert bound.sound?, bound.failures.inspect
    text = printed(bound)
    assert_includes text, "== Garbage collection: results that are a third or more collection ==\n" \
                          "  GC BOUND P1.B1.t0 parket: 54% of its time was garbage collection, in 60 collections per rep\n" \
                          "Such a time, and a ratio taken from it, depends on the heap its process started on"
    assert_includes text, "parket collects 60 times per call under `bundle exec`, 243 times in a plain `ruby -Ilib` process"
    refute_includes text, "MAJOR GC"
    assert_includes text, "== No failed worker", "a note on the measurement, not a problem"
    # Beside the allocations in the detail table, and not for the floor.
    head = text.lines.grep(/^case +impl/).first
    assert_equal %w[allocs gc (share) rss MB (scan)], head.split[head.split.index("allocs"), 6]
    assert_match(/^P1\.B1\.t0 +parket +.* 1\.73 +1\.0 +60 \(54%\) +ok$/, text)
    refute_match(/^ +floor .*\(\d+%\)/, text)
    assert_includes text, "gc is the collections in a rep and, in brackets, the part of the timed reps that was spent in them.\n"

    # A fifth of the time: what a row case measures on any heap.
    calm = printed(run.call("P1.B1.t0", timed(seconds: 0.3, gc_count: [163], gc_major: [0], gc_ms: [60], decode_threads: 0)))
    refute_includes calm, "GC BOUND"
    refute_includes calm, "== Garbage collection"
    assert_match(/^P1\.B1\.t0 +parket +.* 163 \(20%\) +ok$/, calm)

    # A rep of several calls, some of its collections major ones.
    short = printed(run.call("P1.B1.t0", timed(seconds: 0.0084, inner: 6, gc_count: [8], gc_major: [2], gc_ms: [20],
                                                 decode_threads: 0)))
    assert_includes short, "  GC BOUND P1.B1.t0 parket: 40% of its time was garbage collection, in 8 collections per " \
                           "rep of 6 calls, 2 of them major\n"

    # Over two reps the count is a median, and may fall between them.
    twice = timed(seconds: 0.071, decode_threads: 0)
    twice[:rounds].first.merge!("times_s" => [0.071, 0.071], "allocs" => [1.0, 1.0], "gc_count" => [59, 60],
                                "gc_major" => [0, 0], "gc_ms" => [38, 38])
    assert_includes printed(run.call("P1.B1.t0", twice)), "garbage collection, in 59.5 collections per rep\n"
    even = timed(seconds: 0.071, decode_threads: 0)
    even[:rounds].first.merge!("times_s" => [0.071, 0.071], "allocs" => [1.0, 1.0], "gc_count" => [59, 59],
                               "gc_major" => [0, 0], "gc_ms" => [38, 38])
    assert_match(/^P1\.B1\.t0 +parket +.* 59 \(54%\) +ok$/, printed(run.call("P1.B1.t0", even)))

    # Many major collections are a problem line as well, as before.
    thrashing = printed(run.call("P1.B1.t0", timed(seconds: 2.2, gc_count: [2953], gc_major: [672], gc_ms: [1455],
                                                     decode_threads: 0)))
    assert_includes thrashing, "  MAJOR GC P1.B1.t0 parket: 672 of the 2953 collections in a rep were major ones and " \
                               "66% of its time was garbage collection"
    assert_includes thrashing, "  GC BOUND P1.B1.t0 parket: 66% of its time was garbage collection, in 2953 collections " \
                               "per rep, 672 of them major\n"
  end

  # --- fairness ----------------------------------------------------------

  # What the check pass says of a scan that hands over Hashes of three of
  # the base columns: `name` is a String per cell from both gems, and of
  # `cat`, five values, there are +cat_objects+ String objects in the
  # 10,000 sampled cells.
  def base_shape(unit, cat_objects:, frozen:)
    strings = lambda do |objects, values|
      { "cells" => 10_000, "objects" => objects, "values" => values, "frozen" => frozen, "encodings" => %w[UTF-8] }
    end
    { "unit" => unit, "units" => 245, "container" => "Hash", "container_frozen" => false,
      "keys" => { "classes" => %w[String], "frozen" => true, "same_objects_every_unit" => true },
      "columns" => [{ "name" => "id", "classes" => %w[Integer] },
                    { "name" => "name", "classes" => %w[String], "strings" => strings.call(10_000, 10_000) },
                    { "name" => "cat", "classes" => %w[String], "strings" => strings.call(cat_objects, 5) }] }
  end

  # parket on the base shape, and parquet-ruby.
  def native_shape(unit) = base_shape(unit, cat_objects: 5, frozen: true)
  def plain_shape(unit) = base_shape(unit, cat_objects: 10_000, frozen: false)

  CONSUMED = "99000000:22888890"
  FROZEN = "String values are frozen (parquet-ruby: mutable)"
  SHARED = "cat: one String object per distinct value (parquet-ruby: one per cell)"

  # The check of a scan that reads units and returns two sums: +sample+ is
  # what the check pass saw of those units, if it looked.
  def consumed_check(sample = nil)
    shape = { "unit" => "value", "container" => "Array", "container_frozen" => false }
    shape["consumes"] = sample.except("units") if sample
    { "checksum" => CONSUMED, "shape" => shape }
  end

  def summary_of(report)
    report.instance_variable_get(:@summary).to_h { |kase| [kase[:id], kase] }
  end

  # R1c reads the rows R1 yields and adds them up. What it returns, two
  # numbers, is the same from both gems; what it was handed is not.
  def test_a_scan_that_consumes_its_units_is_judged_by_the_units_it_reads
    both = { %w[parket R1] => timed(seconds: 0.24), %w[parquet-ruby R1] => timed(seconds: 0.79),
             %w[parket R1c] => timed(seconds: 0.29), %w[parquet-ruby R1c] => timed(seconds: 0.83) }
    yielded = { %w[parket R1] => { "checksum" => B1_CHECKSUM, "shape" => native_shape("row_hash") },
                %w[parquet-ruby R1] => { "checksum" => B1_CHECKSUM, "shape" => plain_shape("row_hash") } }
    run = lambda do |parket, other|
      report(%w[R1 R1c], timed: both, checks: yielded.merge(%w[parket R1c] => parket, %w[parquet-ruby R1c] => other),
                         expected: { "R1" => B1_CHECKSUM, "R1c" => CONSUMED })
    end

    native = run.call(consumed_check(native_shape("row_hash")), consumed_check(plain_shape("row_hash")))
    assert native.sound?, native.failures.inspect
    summary = summary_of(native)
    assert_equal %w[parket-native parket-native], summary.values_at("R1", "R1c").map { |kase| kase[:group] }
    assert_equal [FROZEN, SHARED], summary["R1c"][:shape_differences]
    assert_equal summary["R1"][:shape_differences], summary["R1c"][:shape_differences]
    text = printed(native)
    assert_includes text, "== parket-native shapes: these cases are not like for like ==\n" \
                          "  #{FROZEN}: R1, R1c\n  #{SHARED}: R1, R1c\n"
    # In both tables: last in the detail row, beside the ratio in the other.
    assert_match(/^R1c +parket +each_row \{ age, name\.bytesize \} .* ok +native$/, text)
    assert_match(/^R1c +rows as hashes, consumed +290\.0 +830\.0 +- +- +2\.86 +native$/, text)
    refute_includes text, "UNVERIFIED"

    # The same objects from both gems.
    alike = run.call(consumed_check(plain_shape("row_hash")), consumed_check(plain_shape("row_hash")))
    assert_equal ["like-for-like", []], summary_of(alike)["R1c"].values_at(:group, :shape_differences)
    assert_match(/^R1c +rows as hashes, consumed +290\.0 +830\.0 +- +- +2\.86 +like$/, printed(alike))

    # Two lists of numbers and no sample: nothing was compared, and the
    # ratio does not pass for like-for-like on that.
    unseen = run.call(consumed_check, consumed_check)
    assert unseen.sound?
    assert_equal ["unverified", []], summary_of(unseen)["R1c"].values_at(:group, :shape_differences)
    text = printed(unseen)
    assert_match(/^R1c +parket +each_row \{ age, name\.bytesize \} .* ok +unverified$/, text)
    assert_match(/^R1c +rows as hashes, consumed +290\.0 +830\.0 +- +- +2\.86 +unverified$/, text)
    assert_includes text, "  UNVERIFIED SHAPE R1c: its ratio to parquet-ruby is printed, but the check pass sampled " \
                          "nothing to tell whether the two gems hand over the same objects there\n"
    refute_match(/^R1c .* like$/, text)
    half = run.call(consumed_check(native_shape("row_hash")), consumed_check)
    assert_equal "unverified", summary_of(half)["R1c"][:group]
  end

  # A `threads:` case has no parquet-ruby scan; its ratio is taken against
  # the parquet-ruby time of another case, and so is its fairness.
  def test_a_borrowed_ratio_is_judged_by_the_shape_of_the_case_it_is_borrowed_from
    ids = %w[B1 T1 P1.B1.t4 P1.T1.t4 P1.R1.rg16.t4]
    timed = { %w[parket B1] => timed(seconds: 0.07), %w[parquet-ruby B1] => timed(seconds: 0.49),
              %w[parket T1] => timed(seconds: 0.004), %w[parquet-ruby T1] => timed(seconds: 0.068),
              %w[parket P1.B1.t4] => timed(seconds: 0.07, decode_threads: 4),
              %w[parket P1.T1.t4] => timed(seconds: 0.004, decode_threads: 4),
              %w[parket P1.R1.rg16.t4] => timed(seconds: 0.25, decode_threads: 4) }
    checks = { %w[parket B1] => { "checksum" => B1_CHECKSUM, "shape" => native_shape("batch_hash") },
               %w[parquet-ruby B1] => { "checksum" => B1_CHECKSUM, "shape" => plain_shape("batch_hash") },
               %w[parket T1] => buffer_check(SCORE),
               %w[parquet-ruby T1] => { "checksum" => SCORE, "shape" => plain_shape("batch_hash") },
               %w[parket P1.B1.t4] => { "checksum" => B1_CHECKSUM, "shape" => native_shape("batch_hash") },
               %w[parket P1.T1.t4] => buffer_check(SCORE),
               %w[parket P1.R1.rg16.t4] => { "checksum" => B1_CHECKSUM, "shape" => native_shape("row_hash") } }
    expected = { "B1" => B1_CHECKSUM, "T1" => SCORE, "P1.B1.t4" => B1_CHECKSUM, "P1.T1.t4" => SCORE,
                 "P1.R1.rg16.t4" => B1_CHECKSUM }
    report = report(ids, timed: timed, checks: checks, expected: expected)
    assert report.sound?, report.failures.inspect
    summary = summary_of(report)
    # The last has no parquet-ruby time to be set against, so no group.
    assert_equal({ "B1" => "parket-native", "T1" => "parket-native", "P1.B1.t4" => "parket-native",
                   "P1.T1.t4" => "parket-native", "P1.R1.rg16.t4" => nil }, summary.transform_values { |kase| kase[:group] })
    assert_equal [FROZEN, SHARED], summary["P1.B1.t4"][:shape_differences]
    buffer = "packed float64 buffer where parquet-ruby yields one Ruby object per cell"
    assert_equal [buffer], summary["P1.T1.t4"][:shape_differences]
    assert_empty summary["P1.R1.rg16.t4"][:shape_differences]
    text = printed(report)
    assert_includes text, "  #{FROZEN}: B1, P1.B1.t4\n  #{SHARED}: B1, P1.B1.t4\n  #{buffer}: T1, P1.T1.t4\n"
    assert_match(/^P1\.B1\.t4 +parket +open\(threads: 4\)\.each_batch .* ok +native$/, text)
    assert_match(/^P1\.B1\.t4 +batches, all columns, threads: 4 +70\.00 +\(B1\) +- +- +7\.00 +native$/, text)
    assert_match(/^P1\.T1\.t4 +buffer, score, threads: 4 +4\.00 +\(T1\) +- +- +17\.00 +native$/, text)
    assert_match(/^P1\.R1\.rg16\.t4 +rows as hashes, threads: 4 +250\.0 +- +- +-$/, text)

    # The check of the case the time is borrowed from is missing: the
    # ratio is still printed, and says what it is worth.
    unseen = report(ids, timed: timed, checks: checks.except(%w[parquet-ruby T1]), expected: expected)
    assert_equal "unverified", summary_of(unseen)["P1.T1.t4"][:group]
    assert_match(/^P1\.T1\.t4 +buffer, score, threads: 4 +4\.00 +\(T1\) +- +- +17\.00 +unverified$/, printed(unseen))
    assert_includes printed(unseen), "  UNVERIFIED SHAPE P1.T1.t4: "
  end

  # A row count is the same object from both gems, and all the scan makes.
  def test_a_scan_that_returns_one_number_is_like_for_like
    report = report(%w[O1], timed: { %w[parket O1] => timed(seconds: 0.000_014, inner: 3600),
                                     %w[parquet-ruby O1] => timed(seconds: 0.000_031, inner: 1600) },
                            checks: { %w[parket O1] => value_check("2000000"), %w[parquet-ruby O1] => value_check("2000000") },
                            expected: { "O1" => "2000000" })
    assert_equal ["like-for-like", []], summary_of(report)["O1"].values_at(:group, :shape_differences)
  end

  # The Strings of a list or a struct column are handed to the caller as
  # those of a string column are. From the nested shape parket's are frozen
  # and parquet-ruby's are not.
  def test_strings_inside_lists_and_structs_count_for_fairness
    id = "X.nested.R1"
    checks = [true, false].map do |frozen|
      string = ->(text) { frozen ? text.dup.freeze : text.dup }
      pass = Bench::Check.new(:row_hash)
      3.times do |row|
        pass.to_proc.call({ "id" => row, "point" => { "label" => string.call("p#{row}"), "x" => 0.5 },
                            "tags" => [string.call("a"), [string.call("b#{row}")], nil] })
      end
      JSON.parse(JSON.generate(pass.result))
    end
    point, tags = checks.first.dig("shape", "columns").values_at(1, 2)
    assert_equal({ "name" => "point", "classes" => %w[Hash],
                   "strings" => { "cells" => 3, "objects" => 3, "values" => 3, "frozen" => true, "encodings" => %w[UTF-8] } },
                 point)
    assert_equal({ "name" => "tags", "classes" => %w[Array],
                   "strings" => { "cells" => 6, "objects" => 6, "values" => 4, "frozen" => true, "encodings" => %w[UTF-8] } },
                 tags)
    assert_equal [false, false], checks.last.dig("shape", "columns").values_at(1, 2).map { |column| column.dig("strings", "frozen") }

    report = report([id], timed: { ["parket", id] => timed, ["parquet-ruby", id] => timed },
                          checks: { ["parket", id] => checks.first, ["parquet-ruby", id] => checks.last })
    assert_equal ["parket-native", [FROZEN]], summary_of(report)[id].values_at(:group, :shape_differences)
    assert_includes printed(report), "  #{FROZEN}: #{id}\n"
    same = report([id], timed: { ["parket", id] => timed, ["parquet-ruby", id] => timed },
                        checks: { ["parket", id] => checks.last, ["parquet-ruby", id] => checks.last })
    assert_equal "like-for-like", summary_of(same)[id][:group]
  end

  # What the check pass reports of a scan, as far as its declaration says:
  # a scan that yields, packed buffers, a scan that names the units it
  # consumes, a row count, and otherwise a list nobody sampled.
  def declared_shape(scan)
    return { "unit" => scan.unit.to_s, "units" => 245, "container" => "Hash", "columns" => [] } unless scan.unit == :value
    return buffer_check("x")["shape"] if scan.call.include?("to_buffer")
    return { "unit" => "value", "container" => "Array", "consumes" => declared_shape(scan.consumes) } if scan.consumes

    { "unit" => "value", "container" => scan.call.include?("num_rows") ? "Integer" : "Array" }
  end

  # Every ratio to parquet-ruby the matrix can print, in both suites, its
  # own or borrowed: none is left without a group, and none depends on a
  # result nothing was sampled from.
  def test_every_ratio_of_the_matrix_is_classified
    keys = Bench::CASES.flat_map { |kase| kase.scans.keys.map { |impl| [impl, kase.id] } }
    report = report(Bench::CASES.map(&:id), timed: keys.to_h { |key| [key, timed] },
                                           checks: keys.to_h do |impl, id|
                                             scan = Bench::CASE_BY_ID.fetch(id).scans.fetch(impl)
                                             [[impl, id], { "checksum" => "1:00", "shape" => declared_shape(scan) }]
                                           end)
    summary = summary_of(report)
    compared = Bench::CASES.select { |kase| kase.scans.key?("parket") && (kase.scans.key?("parquet-ruby") || kase.pq_from) }
    assert_equal 53, compared.size
    assert_includes compared.map(&:id), "P1.T1.t8"
    groups = compared.to_h { |kase| [kase.id, summary[kase.id][:group]] }
    assert_empty groups.reject { |_id, group| %w[like-for-like parket-native].include?(group) }
    assert_equal 1.0, summary["P1.B1.rg16.t8"][:ratios][:parquet_ruby_over_parket]
    # The rest sets parket against no parquet-ruby time.
    rest = Bench::CASES - compared
    assert_equal [nil], rest.map { |kase| summary[kase.id][:group] }.uniq
    assert_empty(rest.reject { |kase| summary[kase.id][:ratios][:parquet_ruby_over_parket].nil? })
    # The scans that consume say what they consume: the call of the yielding case.
    { "R1c" => "R1", "B1c" => "B1" }.each do |consuming, yielding|
      %w[parket parquet-ruby].each do |impl|
        assert_equal Bench::CASE_BY_ID.fetch(yielding).scans.fetch(impl).call,
                     Bench::CASE_BY_ID.fetch(consuming).scans.fetch(impl).consumes.call
      end
    end
  end

  # --- the Ruby-object floors --------------------------------------------

  # The check of a scan that yields the base rows as Arrays: `name` at
  # position 3, `cat` at 4, with +cat_objects+ String objects in the sample.
  def array_check(cat_objects)
    strings = ->(objects, values) { { "cells" => 10_000, "objects" => objects, "values" => values, "frozen" => true } }
    { "checksum" => B1_CHECKSUM,
      "shape" => { "unit" => "row_array", "units" => 2_000_000, "container" => "Array",
                   "columns" => [{ "name" => "3", "classes" => %w[String], "strings" => strings.call(10_000, 10_000) },
                                 { "name" => "4", "classes" => %w[String], "strings" => strings.call(cat_objects, 5) }] } }
  end

  # parket yields one String per distinct `cat` and parquet-ruby one per
  # cell. A loop that copies `cat` for every row builds 8M objects where
  # parket's R2 builds 4M and a loop that shares it 6M.
  def test_each_gem_stands_beside_the_ruby_loop_that_builds_its_objects
    run = lambda do |ids, parket_cat|
      keys = { %w[parket R2] => 0.165, %w[parquet-ruby R2] => 0.59, %w[ruby F1] => 0.38, %w[ruby F1s] => 0.33 }
      keys = keys.select { |(_impl, id), _| ids.include?(id) }
      report(ids, timed: keys.transform_values { |seconds| timed(seconds: seconds) },
                  checks: keys.to_h { |(impl, id), _| [[impl, id], array_check(impl == "parket" ? parket_cat : 10_000)] },
                  expected: ids.to_h { |id| [id, B1_CHECKSUM] })
    end
    both = run.call(%w[R2 F1 F1s], 5)
    assert both.sound?, both.failures.inspect
    assert_includes printed(both), "== Ruby-object floors (F1, F2, and F1s, F2s with `cat` shared) ==\n" \
                                   "  F1: a Ruby loop builds the 2M rows as arrays, a String for every cell, in 380.0 ms; " \
                                   "parquet-ruby R2 is 1.55x\n" \
                                   "  F1s: a Ruby loop builds the 2M rows as arrays, one String per distinct `cat`, in " \
                                   "330.0 ms; parket R2 is 0.50x\n" \
                                   "A gem stands beside the loop that makes as many String objects as the check pass saw " \
                                   "the gem yield.\n"
    refute_includes printed(both), "parket R2 is 0.43x"

    # Only the loop that copies ran: parket's ratio to it says what it is.
    copies = printed(run.call(%w[R2 F1], 5))
    assert_includes copies, "  F1: a Ruby loop builds the 2M rows as arrays, a String for every cell, in 380.0 ms; " \
                            "parket R2 is 0.43x (it yields one String per distinct value of a column, so this loop " \
                            "builds more objects than it does), parquet-ruby R2 is 1.55x\n"
    # Only the loop that shares ran.
    shares = printed(run.call(%w[R2 F1s], 5))
    assert_includes shares, "  F1s: a Ruby loop builds the 2M rows as arrays, one String per distinct `cat`, in 330.0 ms; " \
                            "parket R2 is 0.50x, parquet-ruby R2 is 1.79x (it yields a String for every cell, so this " \
                            "loop builds fewer objects than it does)\n"

    # A parket that makes a String for every cell stands beside F1 too.
    plain = printed(run.call(%w[R2 F1 F1s], 10_000))
    assert_includes plain, "in 380.0 ms; parket R2 is 0.43x, parquet-ruby R2 is 1.55x\n"
    assert_includes plain, "one String per distinct `cat`, in 330.0 ms\n"
  end

  # --- the GVL -----------------------------------------------------------

  # The matrix lists the thread cases by count; the table lists them by
  # selection, so that the counts of one scan stand under each other.
  def test_the_gvl_table_sets_threads_beside_the_stall
    probe = ->(ms, ticks, stall) { { "gvl" => { "ticks" => ticks, "elapsed_s" => ms / 1000.0, "max_stall_ms" => stall } } }
    probes = { %w[parket B1] => [142.4, 2, 119.75], %w[parquet-ruby B1] => [547.5, 5, 122.61],
               %w[parket P1.R1.t0] => [357.9, 4, 120.44], %w[parket P1.B1.t0] => [190.1, 2, 120.3],
               %w[parket P1.B2.t0] => [26.0, 1, 26.5], %w[parket P1.R1.t1] => [321.0, 3, 121.59],
               %w[parket P1.B1.t1] => [142.1, 2, 121.65] }
    threads = { "P1.R1.t0" => 0, "P1.B1.t0" => 0, "P1.B2.t0" => 0, "P1.R1.t1" => 1, "P1.B1.t1" => 1 }
    ids = %w[B1 P1.R1.t0 P1.B1.t0 P1.B2.t0 P1.R1.t1 P1.B1.t1]
    timed = probes.keys.to_h do |impl, id|
      extra = impl == "parket" ? { default_threads: 4, decode_threads: threads[id] }.compact : {}
      [[impl, id], timed(**extra)]
    end
    report = report(ids, timed: timed, expected: ids.to_h { |id| [id, B1_CHECKSUM] },
                         checks: probes.to_h { |key, values| [key, check(B1_CHECKSUM).merge(probe.call(*values))] })
    text = printed(report)
    assert_includes text, "  threads  Parket.default_threads is 4"
    rows = text[/== GVL \(G1\).*?\n(.*?)\nA scan that never releases/m, 1].lines.map(&:split)
    assert_equal [%w[case impl threads: scan ms ticks longest stall ms],
                  %w[B1 parket default (4) 142.4 2 119.75],
                  %w[B1 parquet-ruby - 547.5 5 122.61],
                  %w[P1.R1.t0 parket 0 357.9 4 120.44],
                  %w[P1.R1.t1 parket 1 321.0 3 121.59],
                  %w[P1.B1.t0 parket 0 190.1 2 120.3],
                  %w[P1.B1.t1 parket 1 142.1 2 121.65]], rows
  end
end

# The check pass of a case whose timed pass ran, against a launcher that
# hands back canned worker output.
class RunChecksTest < Minitest::Test
  class Launcher
    def initialize(outputs)
      @outputs = outputs
    end

    def worker(_impl, _case_id, *options)
      [{}, options]
    end

    def capture(_env, command)
      [@outputs.fetch(command.first), "", true]
    end

    def measure(env, command)
      [*capture(env, command), nil]
    end
  end

  def checks_with(outputs)
    Dir.mktmpdir do |dir|
      options = Bench::Run::Options.new(suite: :quick, rounds: 1, reps: 1, warmup: 0, only: %w[L1], impls: %w[parket],
                                        data_dir: dir, results_dir: dir)
      run = Bench::Run.new(options, Launcher.new(outputs))
      run.instance_variable_get(:@timed)[%w[parket L1]] = { status: "ok", rounds: [], rss_kb: [] }
      capture_io { run.send(:run_checks) }
      return [run.instance_variable_get(:@checks), run.instance_variable_get(:@failures)]
    end
  end

  def test_a_check_and_a_probe_are_stored
    checks, failures = checks_with("--check" => '{"checksum":"1000:ab","shape":{}}',
                                   "--probe" => '{"rss_loaded_kb":7,"gvl":{"ticks":1}}')
    assert_empty failures
    assert_equal({ %w[parket L1] => { "checksum" => "1000:ab", "shape" => {}, "gvl" => { "ticks" => 1 },
                                      "rss_loaded_kb" => 7, "rss_kb" => nil } }, checks)
  end

  def test_a_check_that_skips_after_the_timed_pass_fails
    checks, failures = checks_with("--check" => '{"skipped":"Parket::UnsupportedError: column \"date\""}',
                                   "--probe" => '{"rss_loaded_kb":7}')
    assert_empty checks
    assert_equal ['parket L1 --check: skipped after the timed pass ran: Parket::UnsupportedError: column "date"'],
                 failures
  end

  def test_a_probe_that_skips_after_the_timed_pass_fails
    checks, failures = checks_with("--check" => '{"checksum":"1000:ab","shape":{}}',
                                   "--probe" => '{"skipped":"NotImplementedError: no"}')
    assert_empty checks
    assert_equal ["parket L1 --probe: skipped after the timed pass ran: NotImplementedError: no"], failures
  end
end
