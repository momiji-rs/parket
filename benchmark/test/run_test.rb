# frozen_string_literal: true

require_relative "helper"

# The launcher and benchmark/run.rb end to end, on the quick suite's data and
# on data directories made up here.
class LaunchTest < Minitest::Test
  include BenchTest

  # Under Bundler a process holds some 55,000 live slots before its first
  # scan, without it some 25,000, and collects four times as often on a row
  # case. Every implementation has to start the same way.
  def test_every_ruby_worker_starts_on_the_same_heap
    data("base.parquet")
    launcher = Bench::Launcher.new
    states = [%w[parket O1], %w[parquet-ruby O1], %w[ruby F1]].to_h do |impl, id|
      out, err, ok = launcher.capture(*launcher.worker(impl, id, "--reps", "1", "--warmup", "0"))
      assert ok, err
      [impl, JSON.parse(out.lines.last)]
    end
    assert_equal({ "parket" => true, "parquet-ruby" => true, "ruby" => true }, states.transform_values { |s| s["bundler"] })
    low, high = states.values.map { |state| state["heap_live_slots"] }.minmax
    assert_operator high, :<=, low * Bench::HEAP_TOLERANCE, states.transform_values { |s| s["heap_live_slots"] }.inspect
  end

  def test_the_command_line_differs_only_in_what_it_names
    launcher = Bench::Launcher.new
    lines = Bench::RUBY_IMPLS.map do |impl|
      env, command = launcher.worker(impl, "R1", "--check")
      assert_equal [impl, "R1", "--check"], command.last(3)
      [env, command[0...-3]]
    end
    assert_equal 1, lines.uniq.size
    env, command = lines.first
    assert_equal Bench::BUNDLE_ENV, env.slice(*Bench::BUNDLE_ENV.keys)
    assert_equal ["exec", RbConfig.ruby, "-I#{LIB}", WORKER], command.last(4)
  end
end

class RunTest < Minitest::Test
  include BenchTest

  FAST = %w[--rounds 1 --reps 1 --warmup 0].freeze

  def test_the_stamp_names_the_bytes_that_were_measured
    base = data("base.parquet")
    Dir.mktmpdir do |dir|
      _out, err, status, result = run_harness(dir, "--only", "O1", "--impls", "parket", *FAST)
      assert status.success?, err
      assert_equal true, result["sound"]
      assert_empty result["failures"]
      file = result.dig("stamp", "files").first
      assert_equal ["base.parquet"], result.dig("stamp", "files").map { |entry| entry["file"] }
      assert_equal Digest::SHA256.file(base).hexdigest, file["sha256"]
      assert_equal File.size(base), file["bytes"]
      assert_equal [true], result.dig("stamp", "workers", "bundler")
      assert_equal "ok", result["cases"].first["results"].first["check"]
    end
  end

  # Without the manifest the oracle has no parameters for the file, and the
  # check would fall back to "the gems agree" or, with one gem, to nothing.
  def test_a_data_directory_without_a_manifest_is_refused
    base = data("base.parquet")
    Dir.mktmpdir do |dir|
      File.symlink(base, File.join(dir, "base.parquet"))
      out, err, status, result = run_harness(dir, "--only", "L1", "--impls", "parket", "--data", dir, *FAST)
      refute status.success?, out
      assert_equal "run: #{File.join(File.realpath(dir), 'manifest.json')} has no entry for base.parquet; " \
                   "`bundle exec rake bench` generates the data and its manifest\n",
                   err.sub(dir, File.realpath(dir))
      assert_nil result
    end
  end

  def test_a_manifest_that_does_not_name_the_file_is_refused
    Dir.mktmpdir do |dir|
      File.write(File.join(dir, "base.parquet"), "not the base shape")
      File.write(File.join(dir, "other.parquet"), "another file")
      write_manifest(dir, "other.parquet" => BASE_PARAMS)
      _out, err, status, result = run_harness(dir, "--only", "L1", "--impls", "parket", "--data", dir, *FAST)
      refute status.success?
      assert_includes err, "manifest.json has no entry for base.parquet"
      assert_nil result
    end
  end

  # The same length, one byte changed: only the digest can tell, and both
  # gems would agree on the changed file.
  def test_a_file_that_is_not_the_one_in_the_manifest_is_refused
    Dir.mktmpdir do |dir|
      path = File.join(dir, "base.parquet")
      File.write(path, "the bytes the manifest describes")
      write_manifest(dir, "base.parquet" => BASE_PARAMS)
      described = Digest::SHA256.file(path).hexdigest
      File.write(path, "the bytes the manifest describeS")
      _out, err, status, result = run_harness(dir, "--only", "L1", "--impls", "parket", "--data", dir, *FAST)
      refute status.success?
      assert_includes err, "run: base.parquet in "
      assert_includes err, "is not the file manifest.json describes (sha256 #{Digest::SHA256.file(path).hexdigest}, " \
                           "the manifest has #{described})"
      assert_nil result, "nothing was measured, so nothing is written"
    end
  end

  # misc.parquet under the base shape's name, vouched for by a manifest:
  # parket raises UnsupportedError on its INTERVAL column, a type it does
  # not read. L1 is not pending, so that is a failed run, not a skipped
  # case.
  def test_an_unsupported_error_on_a_case_that_must_run_fails_the_run
    Dir.mktmpdir do |dir|
      FileUtils.cp(File.join(FIXTURES, "misc.parquet"), File.join(dir, "base.parquet"))
      write_manifest(dir, "base.parquet" => BASE_PARAMS)
      out, _err, status, result = run_harness(dir, "--only", "L1", "--impls", "parket", "--data", dir, *FAST)
      assert_equal 1, status.exitstatus
      assert_equal false, result["sound"]
      assert_equal 1, result["failures"].size
      assert_match(/\Aparket L1: .*has the Arrow type .*\(Parket::UnsupportedError\)\z/, result["failures"].first)
      assert_equal "failed", result["cases"].first["results"].first["status"]
      assert_includes out, "  FAILED parket L1: "
      refute_includes out, "== Skipped"
    end
  end

  # T1 was pending until Column#to_buffer landed. Its buffer is checked
  # against the closed form of the column, and its floors decode the
  # 65,536-row batches a buffer read asks for: 2,000,000 rows in 31, under
  # the plan for parket's default threads and on the calling thread.
  def test_a_buffer_case_runs_and_is_checked_against_the_closed_form
    data("base.parquet")
    Dir.mktmpdir do |dir|
      out, err, status, result = run_harness(dir, "--only", "T1", "--impls", "parket,floor", *FAST)
      assert status.success?, err
      assert_equal true, result["sound"]
      kase = result["cases"].first
      buffer = kase["results"].first
      assert_equal %w[ok ok], buffer.values_at("status", "check")
      assert_equal "2000000:a0838b0d", buffer["checksum"]
      assert_equal kase["expected_checksum"], buffer["checksum"]
      assert_equal [{ "type" => "float64", "size" => 2_000_000, "null_count" => 0, "bytes" => 16_000_000 }],
                   buffer.dig("shape", "buffers")
      planned = Bench.default_threads.zero? ? [] : [["score_range_par#{Bench.default_threads}", 65_536, 31]]
      assert_equal [*planned, ["score", 65_536, 31]],
                   kase["floors"].map { |floor| floor.values_at("case", "batch_size", "batches") }
      refute_includes out, "== Skipped"
      refute_includes out, "NOT PENDING"
    end
  end

  # No case of either suite is skipped by the matrix any more.
  def test_no_case_is_pending
    assert_empty(Bench::CASES.select { |kase| Bench::RUBY_IMPLS.any? { |impl| kase.pending?(impl) } }.map(&:id))
  end

  # The 16 row groups of base_rg16 on four threads: the report says how
  # many threads decoded, and the floor is arrow-rs on as many, on the same
  # three columns; the decode on the calling thread comes second.
  def test_a_threads_case_is_compared_with_a_floor_on_as_many_threads
    data("base_rg16.parquet")
    Dir.mktmpdir do |dir|
      out, err, status, result = run_harness(dir, "--only", "P1.B2.rg16.t0,P1.B2.rg16.t4", "--impls", "parket,floor",
                                             *FAST)
      assert status.success?, err
      assert_equal true, result["sound"]
      serial, threaded = result["cases"]
      assert_equal [0, 0], [serial["threads"], serial["results"].first["decode_threads"]]
      assert_equal [4, 4], [threaded["threads"], threaded["results"].first["decode_threads"]]
      assert_equal [["numeric3", 0, 0, 16, 256]],
                   serial["floors"].map { |floor| floor.values_at("case", "threads", "workers", "tasks", "batches") }
      assert_equal [["numeric3_range_par4", 4, 4, 16, 256], ["numeric3", 0, 0, 16, 256]],
                   threaded["floors"].map { |floor| floor.values_at("case", "threads", "workers", "tasks", "batches") }
      assert_equal 256, threaded["results"].first.dig("shape", "units")
      assert_includes out, "== Decode threads (P1): parket opened with threads: 0, 1, 4 and 8 =="
      assert_match(/^P1\.B2\.rg16\.t4 +4 +4 /, out)
    end
  end

  # base is one row group of two million rows. On more than one thread
  # parket cuts it into 16 pieces and reads `cat`, five values, as keys
  # into its dictionary; the floor it is compared with has to do both. The
  # report holds the two to each other: by the batches, by the threads a
  # scan starts, and by which columns share their Strings.
  def test_the_floor_of_a_long_row_group_runs_the_plan_parket_runs
    skip "written for a default of 4 decode threads" unless Bench.default_threads == 4
    data("base.parquet")
    Dir.mktmpdir do |dir|
      out, err, status, result = run_harness(dir, "--only", "B1,P1.B1.t1,P1.B1.t8,T3", "--impls", "parket,floor", *FAST)
      assert status.success?, err
      assert_equal true, result["sound"]
      assert_empty result["failures"]
      floors = result["cases"].to_h do |kase|
        [kase["id"], kase["floors"].map do |floor|
          floor.values_at("case", "threads", "workers", "scans", "tasks", "dictionary", "rows", "batches")
        end]
      end
      serial = ["all", 0, 0, 1, 1, %w[cat], 2_000_000, 245]
      assert_equal [["range_par4", 4, 4, 1, 16, %w[cat], 2_000_000, 245], serial], floors["B1"]
      assert_equal [["range_par1", 1, 1, 1, 1, %w[cat], 2_000_000, 245], serial], floors["P1.B1.t1"]
      assert_equal [["range_par8", 8, 8, 1, 16, %w[cat], 2_000_000, 245], serial], floors["P1.B1.t8"]
      # Three buffers are three scans: `id` and `score` in 8 pieces each,
      # and `age`, which is too small for a thread, whole.
      assert_equal [["numeric3_apart_range_par4", 4, 4, 3, 17, [], 6_000_000, 93],
                    ["numeric3_apart", 0, 0, 3, 3, [], 6_000_000, 93]], floors["T3"]

      parket = result["cases"].to_h { |kase| [kase["id"], kase["results"].first] }
      assert_equal [245, 245, 245], %w[B1 P1.B1.t1 P1.B1.t8].map { |id| parket[id].dig("shape", "units") }
      assert_equal [1, 8], %w[P1.B1.t1 P1.B1.t8].map { |id| parket[id]["decode_threads"] }
      strings = parket["B1"].dig("shape", "columns").to_h { |column| [column["name"], column["strings"]] }
      assert_equal [10_000, 5, 5], strings["cat"].values_at("cells", "objects", "values")
      assert_equal [10_000, 10_000, 10_000], strings["name"].values_at("cells", "objects", "values")

      assert_match(/^B1 +batches, all columns +\S+ +- +\S+ +\S+ +\S+ *$/, out)
      assert_includes out, "serial floor ms"
      assert_match(/^ +floor +range_par4 .* 16 tasks on 4 threads, keys: cat$/, out)
      assert_match(/^ +floor +all .* 1 task on the calling thread, keys: cat$/, out)
      assert_match(/^ +floor +numeric3_apart_range_par4, batch 65536 .* 3 scans, 17 tasks on 4 threads$/, out)
    end
  end

  # What each ratio to parquet-ruby compares, from real workers: B1c adds
  # up the batches B1 yields, P1.T1.t4 has no parquet-ruby scan and is set
  # against T1's, and O1 returns a row count. The first two used to print
  # as like-for-like and as nothing at all.
  def test_every_printed_ratio_says_what_it_compares
    data("base.parquet")
    Dir.mktmpdir do |dir|
      out, err, status, result = run_harness(dir, "--only", "B1c,T1,P1.T1.t4,O1", "--impls", "parket,parquet-ruby", *FAST)
      assert status.success?, err
      assert_equal true, result["sound"]
      cases = result["cases"].to_h { |kase| [kase["id"], kase] }
      assert_equal({ "B1c" => "parket-native", "T1" => "parket-native", "P1.T1.t4" => "parket-native",
                     "O1" => "like-for-like" }, cases.transform_values { |kase| kase["group"] })
      assert_equal ["String values are frozen (parquet-ruby: mutable)",
                    "cat: one String object per distinct value (parquet-ruby: one per cell)"],
                   cases["B1c"]["shape_differences"]
      buffer = "packed float64 buffer where parquet-ruby yields one Ruby object per cell"
      assert_equal [[buffer], [buffer]], cases.values_at("T1", "P1.T1.t4").map { |kase| kase["shape_differences"] }
      assert_equal "T1", cases["P1.T1.t4"].dig("ratios", "parquet_ruby_from")
      assert_includes out, "  cat: one String object per distinct value (parquet-ruby: one per cell): B1c\n"
      assert_includes out, "  #{buffer}: T1, P1.T1.t4\n"
      assert_match(/^B1c +batches, consumed +\S+ +\S+ +- +- +\S+ +native$/, out)
      assert_match(/^P1\.T1\.t4 +buffer, score, threads: 4 +\S+ +\(T1\) +- +- +\S+ +native$/, out)
      assert_match(/^O1 +open, num_rows +\S+ +\S+ +- +- +\S+ +like$/, out)
      refute_match(/ unverified$/, out)
      refute_includes out, "UNVERIFIED SHAPE"
      # The decode threads are counted by the timed worker alone, and the
      # report still has them.
      refute cases["P1.T1.t4"]["results"].first.key?("skipped")
      assert_equal 4, cases["P1.T1.t4"]["results"].first["decode_threads"]
    end
  end

  # temporal_decimal has a time-of-day column, which the gems read as
  # different objects by design, and three more columns that buffers hold
  # as raw numbers. The buffers are digested as the objects they stand for:
  # the run reports the one designed difference and no other.
  def test_a_column_the_gems_map_differently_by_design_is_no_checksum_problem
    data("temporal_decimal.parquet")
    Dir.mktmpdir do |dir|
      out, err, status, result = run_harness(dir, "--suite", "full", "--only", "X.temporal_decimal.T", *FAST)
      assert status.success?, err
      assert_equal true, result["sound"]
      kase = result["cases"].first
      parket, other = kase["results"]
      assert_equal %w[parket parquet-ruby], [parket["impl"], other["impl"]]
      assert_equal %w[mapped mapped], [parket["check"], other["check"]]
      assert_equal "1000000:ec20fbf5.8e18423f.5352e79f.936f8148", parket["checksum"]
      # parquet-ruby's Time is on the day of the run, so only the three
      # columns that agree are literal here.
      assert_match(/\A1000000:ec20fbf5\.8e18423f\.5352e79f\.\h{8}\z/, other["checksum"])
      difference = kase["checksum_differences"]
      assert_equal [["time_us", true, "936f8148", %w[936f8148 936f8148]]],
                   difference.map { |found| found.values_at("column", "by_design", "parket", "common") }
      refute_equal "936f8148", difference.first["parquet_ruby"]
      assert_includes out, "== Type mappings: columns the gems read as different objects by design =="
      assert_includes out, "  time_us is a time of day, which parket yields as Integer nanoseconds since midnight"
      refute_includes out, "CHECKSUMS DIFFER"
    end
  end

  # base_rg16 has 16 row groups of 125,000 rows. parket opens one reader per
  # selected group, and so must the floor: row 1,000,000 is the first of
  # group 8, and no batch spans two groups (16 x 16 batches, not 245).
  def test_the_serial_floor_runs_the_plan_parket_runs
    data("base_rg16.parquet")
    Dir.mktmpdir do |dir|
      _out, err, status, result = run_harness(dir, "--only", "L2.rg16,P1.B2.rg16.t0", "--impls", "parket,floor", *FAST)
      assert status.success?, err
      assert_equal true, result["sound"]
      window, batches = result["cases"]
      assert_equal %w[L2.rg16 P1.B2.rg16.t0], [window["id"], batches["id"]]
      assert_equal [1, 1000, 1], window["floors"].first.values_at("tasks", "rows", "batches")
      # 1000 rows are not worth a thread, to parket or to its floor.
      assert_equal [0], window["floors"].map { |floor| floor["workers"] }.uniq
      assert_equal [16, 2_000_000, 256], batches["floors"].first.values_at("tasks", "rows", "batches")
      assert_equal 256, batches["results"].first.dig("shape", "units")
      assert_equal [1], window["floors"].first["inner"], "one round, and --warmup 0 turns the repeating off"
    end
  end
end
