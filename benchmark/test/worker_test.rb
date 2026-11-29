# frozen_string_literal: true

require_relative "helper"
require "etc"
require "parket"

# benchmark/worker.rb and the floor binary, each as a process of its own.
class WorkerTest < Minitest::Test
  include BenchTest

  def setup
    @base = data("base.parquet")
  end

  # A slim container image has no procps. The resident size only feeds an
  # informational column, so the worker has to finish without it.
  def test_a_worker_runs_where_ps_is_not_installed
    Dir.mktmpdir do |empty|
      [[], ["--probe"]].each do |mode|
        result, err, status = run_worker("parket", "O1", "--reps", "1", "--warmup", "0", *mode, env: { "PATH" => empty })
        assert status.success?, err
        refute result.key?("skipped")
        if File.readable?("/proc/self/status")
          assert_kind_of Integer, result["rss_loaded_kb"]
        else
          assert_nil result["rss_loaded_kb"], "there is no ps to ask and no /proc to read"
        end
        assert_equal 1, result["times_s"].size if mode.empty?
        assert_kind_of Hash, result["gvl"] unless mode.empty?
      end
    end
  end

  def test_a_worker_reports_its_resident_size_where_it_can
    result, err, status = run_worker("parket", "O1", "--reps", "1", "--warmup", "0", env: { "PATH" => "/bin:/usr/bin" })
    assert status.success?, err
    assert_operator result["rss_loaded_kb"], :>, 1000
  end

  # Opening a file takes about 13 us. One cold call suggests some 400 calls
  # per rep, which is 5 ms; a rep is meant to last 50 ms. The bound is half
  # of that, because the machine may be busy.
  def test_a_short_case_fills_its_reps_with_warm_calls
    result, err, status = run_worker("parket", "O1", env: { "PATH" => "/bin:/usr/bin" })
    assert status.success?, err
    assert_rep_long_enough(result)
  end

  def test_the_floor_repeats_a_short_case_as_the_worker_does
    out, err, status = Open3.capture3(Bench::FLOOR, "--file", @base, "--case", "open")
    assert status.success?, err
    assert_rep_long_enough(JSON.parse(out.lines.last))
  end

  def test_no_untimed_call_means_no_repeating
    result, err, status = run_worker("parket", "O1", "--reps", "2", "--warmup", "0", env: {})
    assert status.success?, err
    assert_equal 1, result["inner"]
    out, err, status = Open3.capture3(Bench::FLOOR, "--file", @base, "--case", "open", "--warmup", "0", "--reps", "2")
    assert status.success?, err
    assert_equal 1, JSON.parse(out.lines.last)["inner"]
  end

  # By hand, without Bundler: the line says so, so that such a number is
  # not mistaken for one of the orchestrator's.
  def test_a_worker_says_how_it_was_started
    result, err, status = run_worker("parket", "O1", "--reps", "1", "--warmup", "0", env: {})
    assert status.success?, err
    assert_equal false, result["bundler"]
    assert_operator result["heap_live_slots"], :>, 10_000
    assert_operator result["heap_available_slots"], :>=, result["heap_live_slots"]
  end

  # T1 is `column("score").to_buffer`. It was pending until the buffers
  # landed; now it has to run, and its buffer has to be the column.
  def test_a_buffer_case_runs_and_digests_as_its_column
    result, err, status = run_worker("parket", "T1", "--reps", "1", "--warmup", "0", env: {})
    assert status.success?, err
    refute result.key?("skipped")
    assert_equal 1, result["times_s"].size

    check, err, status = run_worker("parket", "T1", "--check", env: {})
    assert status.success?, err
    assert_equal "2000000:a0838b0d", check["checksum"]
    assert_equal %w[score], check["columns"]
    assert_equal %w[a0838b0d], check["states"]
    assert_equal "Parket::Buffer", check.dig("shape", "container")
    assert_equal [{ "type" => "float64", "size" => 2_000_000, "null_count" => 0, "bytes" => 16_000_000 }],
                 check.dig("shape", "buffers")
  end

  # base_rg16 has 16 row groups and base has one, of two million rows,
  # which a scan on more than one thread cuts into 16 pieces. A scan starts
  # a decode thread per row group or piece at most, and the worker says how
  # many it saw.
  def test_a_threads_case_says_how_many_threads_decode
    data("base_rg16.parquet")
    counts = %w[P1.B1.t0 P1.B1.t1 P1.B1.t8 P1.B1.rg16.t0 P1.B1.rg16.t1 P1.B1.rg16.t4 P1.B1.rg16.t8].to_h do |id|
      result, err, status = run_worker("parket", id, "--reps", "1", "--warmup", "0", env: { "PATH" => "/bin:/usr/bin" })
      assert status.success?, err
      refute result.key?("skipped"), id
      [id, result["decode_threads"]]
    end
    assert_equal({ "P1.B1.t0" => 0, "P1.B1.t1" => 1, "P1.B1.t8" => 8, "P1.B1.rg16.t0" => 0, "P1.B1.rg16.t1" => 1,
                   "P1.B1.rg16.t4" => 4, "P1.B1.rg16.t8" => 8 }, counts)
  end

  COUNT_OPENS = File.join(__dir__, "support", "count_opens.rb")

  # How many scans a worker started, from the line support/count_opens.rb
  # prints at exit.
  def scans_started(*arguments)
    env = { "PATH" => "/bin:/usr/bin", "RUBYOPT" => "-r#{COUNT_OPENS}" }
    result, err, status = run_worker(*arguments, env: env)
    assert status.success?, err
    [result, Integer(err[/^Parket\.open calls: (\d+)$/, 1])]
  end

  # The peak RSS the report prints for a case is that of its `--probe`
  # process, as the peak of one scan. Counting the decode threads of a
  # `threads:` case starts two scans of every column, and in that process
  # they added 20 MB to P1.T1.t4 and 40 MB to P1.T1.t8, which T1, the same
  # read with the default of 4 threads, did not carry.
  def test_only_the_timed_worker_counts_the_decode_threads
    data("base.parquet")
    probe, scans = scans_started("parket", "P1.T1.t4", "--probe")
    assert_equal 1, scans, "the probe runs the scan it measures and no other"
    refute probe.key?("decode_threads")
    refute probe.key?("skipped")
    assert_kind_of Hash, probe["gvl"]

    check, scans = scans_started("parket", "P1.T1.t4", "--check")
    assert_equal 1, scans
    refute check.key?("decode_threads")
    assert_equal "2000000:a0838b0d", check["checksum"]

    # One rep, then the two scans that count: with the threads and without.
    timed, scans = scans_started("parket", "P1.T1.t4", "--reps", "1", "--warmup", "0")
    assert_equal 3, scans
    assert_equal 4, timed["decode_threads"]

    # A case that names no count is never counted.
    _timed, scans = scans_started("parket", "T1", "--reps", "1", "--warmup", "0")
    assert_equal 1, scans
  end

  # The untimed passes count no threads, so they need no `ps` either: where
  # the timed worker has to skip, they run. (The orchestrator starts them
  # only for a case that was timed.)
  def test_the_untimed_passes_of_a_threads_case_need_no_thread_count
    skip "this system has /proc/self/task, which needs no `ps`" if File.directory?("/proc/self/task")
    data("base_rg16.parquet")
    Dir.mktmpdir do |empty|
      probe, err, status = run_worker("parket", "P1.T1.rg16.t4", "--probe", env: { "PATH" => empty })
      assert status.success?, err
      refute probe.key?("skipped"), probe["skipped"]
      assert_nil probe["rss_loaded_kb"], "there is no ps to ask and no /proc to read"
      assert_kind_of Hash, probe["gvl"]

      check, err, status = run_worker("parket", "P1.T1.rg16.t4", "--check", env: { "PATH" => empty })
      assert status.success?, err
      assert_equal "2000000:a0838b0d", check["checksum"]
    end
  end

  # R1c reads the rows R1 yields and returns two sums. The check pass says
  # what those rows were made of: from parket `cat` is five frozen Strings,
  # from parquet-ruby a String for every cell.
  def test_the_check_of_a_consuming_scan_samples_the_units_it_reads
    data("base.parquet")
    check, err, status = run_worker("parket", "R1c", "--check", env: {})
    assert status.success?, err
    assert_equal "99000000:22888890", check["checksum"]
    shape = check["shape"]
    assert_equal %w[value Array], shape.values_at("unit", "container")
    consumed = shape["consumes"]
    assert_equal ["row_hash", "Hash", 10_000], consumed.values_at("unit", "container", "sampled_rows")
    refute consumed.key?("rows")
    assert_equal %w[id age score name cat], consumed["columns"].map { |column| column["name"] }
    strings = consumed["columns"].to_h { |column| [column["name"], column["strings"]] }
    assert_equal [10_000, 5, 5, true], strings["cat"].values_at("cells", "objects", "values", "frozen")
    assert_equal [10_000, 10_000, 10_000, true], strings["name"].values_at("cells", "objects", "values", "frozen")

    # The scan it samples is the one R1 runs.
    yielded, err, status = run_worker("parket", "R1", "--check", env: {})
    assert status.success?, err
    assert_equal yielded.dig("shape", "columns"), consumed["columns"]
    assert_equal yielded.dig("shape", "keys"), consumed["keys"]

    # A scan that returns a number and reads no unit has nothing to sample.
    opened, err, status = run_worker("parket", "O1", "--check", env: {})
    assert status.success?, err
    assert_equal({ "unit" => "value", "container" => "Integer", "container_frozen" => true }, opened["shape"])
  end

  def test_a_case_that_names_no_count_reports_the_default_and_no_decode_threads
    result, err, status = run_worker("parket", "O1", "--reps", "1", "--warmup", "0", env: {})
    assert status.success?, err
    assert_equal [Etc.nprocessors, 4].min, result["default_threads"], "PARKET_THREADS is not set in the worker"
    refute result.key?("decode_threads")
  end

  # Where the process cannot count its threads, a `threads:` case cannot be
  # told from `threads: 0`: it says so and is not timed. `threads: 0` needs
  # no count.
  def test_a_threads_case_is_skipped_where_threads_cannot_be_counted
    skip "this system has /proc/self/task, which needs no `ps`" if File.directory?("/proc/self/task")
    Dir.mktmpdir do |empty|
      result, err, status = run_worker("parket", "P1.B1.rg16.t4", "--reps", "1", "--warmup", "0", env: { "PATH" => empty })
      assert status.success?, err
      assert_equal "cannot count the threads of this process (no /proc/self/task and no `ps`), so `threads: 4` " \
                   "cannot be told from `threads: 0` here", result["skipped"]
      refute result.key?("times_s")

      result, err, status = run_worker("parket", "P1.B1.rg16.t0", "--reps", "1", "--warmup", "0", env: { "PATH" => empty })
      assert status.success?, err
      assert_equal [0, 1], [result["decode_threads"], result["times_s"].size]
    end
  end

  # A file whose columns the build cannot read raises the same class as an
  # unimplemented step. On a case that has to run, that is a failure.
  # misc.parquet has an INTERVAL column, a type parket does not read.
  def test_an_unsupported_file_fails_a_case_that_is_not_pending
    Dir.mktmpdir do |dir|
      FileUtils.cp(File.join(FIXTURES, "misc.parquet"), File.join(dir, "base.parquet"))
      %w[R1 B1 L1].each do |id|
        [[], ["--check"], ["--probe"]].each do |mode|
          result, err, status = run_worker("parket", id, "--reps", "1", "--warmup", "0", "--data", dir, *mode, env: {})
          refute status.success?, "#{id} #{mode.first} printed #{result.inspect}"
          assert_nil result
          assert_match(/has the Arrow type .*\(Parket::UnsupportedError\)/, err)
        end
      end
    end
  end

  private

  def assert_rep_long_enough(result)
    inner = result.fetch("inner")
    assert_operator inner, :>, 1
    rep_seconds = inner * result.fetch("times_s").min
    assert_operator rep_seconds, :>=, 0.5 * Bench::MIN_REP_SECONDS,
                    "#{inner} calls of #{result['times_s'].min} s make a rep of #{rep_seconds} s"
  end
end

# What the worker makes of a `threads:` case, in this process.
class ThreadStateTest < Minitest::Test
  include BenchTest

  def case_of(id)
    Bench::CASE_BY_ID.fetch(id)
  end

  def test_only_a_parket_case_that_names_a_count_is_probed
    base = data("base.parquet")
    assert_equal({}, Bench.thread_state(case_of("B1"), "parket", base))
    assert_equal({}, Bench.thread_state(case_of("B1"), "parquet-ruby", base))
    assert_equal({ decode_threads: 0 }, Bench.thread_state(case_of("P1.T1.t0"), "parket", base))
  end

  # One thread is given the one row group of base whole; more than one
  # share its pieces.
  def test_the_decode_threads_of_a_scan_are_counted
    assert_equal 1, Bench.decode_threads(data("base.parquet"), 1)
    assert_equal 4, Bench.decode_threads(data("base.parquet"), 4)
    assert_equal 4, Bench.decode_threads(data("base_rg16.parquet"), 4)
    assert_equal({ decode_threads: 8 }, Bench.thread_state(case_of("P1.T1.rg16.t8"), "parket", data("base_rg16.parquet")))
  end

  # parket falls back to the calling thread when the operating system
  # grants no thread; its test hook stands in for that here. Timed as
  # `threads: 4`, such a scan would be `threads: 0` under another name.
  def test_a_threads_case_that_starts_no_thread_fails
    path = data("base_rg16.parquet")
    before = Parket.__send__(:_tuning, spawn_limit: 0)
    error = assert_raises(Bench::NoDecodeThreads) { Bench.thread_state(case_of("P1.B1.rg16.t4"), "parket", path) }
    assert_equal "threads: 4 started no decode thread on base_rg16.parquet: the scan decodes on the calling " \
                 "thread, as `threads: 0` does", error.message
  ensure
    Parket.__send__(:_tuning, **before) if before
  end
end
