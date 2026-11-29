# frozen_string_literal: true

require_relative "helper"
require_relative "../guard"

# What `rake bench:guard` compares and what it leaves alone, on runs written
# out by hand. Only the last tests start a process.
class GuardTest < Minitest::Test
  Guard = Bench::Guard
  GUARD = File.join(Bench::ROOT, "benchmark", "guard.rb")

  STAMP = { "started_at" => "2026-11-28T00:00:00Z", "host" => "host", "os" => "os",
            "cpu" => { "model" => "cpu", "logical" => 12, "performance_cores" => 8 },
            "loadavg_before" => [1.0, 1.0, 1.0], "loadavg_after" => [1.5, 1.0, 1.0], "ruby" => "ruby 3.4",
            "git" => { "sha" => "abc", "dirty" => false }, "parket" => "0.1.0", "parket_default_threads" => 4,
            "parquet_ruby" => { "version" => "0.9.0" }, "crates" => { "parquet" => "60.2.0" },
            "params" => { "suite" => "quick", "rounds" => 3, "reps" => 5, "only" => nil } }.freeze

  # One case as run.rb writes it, reduced to what the guard reads and to
  # the seconds it must not read. +gc+ is [share, major, count] of parket's
  # result and +other_gc+ of parquet-ruby's.
  def kase(id, call: "each_row", allocs: 4_000_009, x_floor: 14.0, pq: 3.2, stall: 120.0, seconds: 0.25,
           gc: [0.15, 0, 100], other_gc: [0.1, 0, 150], from: id)
    results = [["parket", call, allocs, stall, seconds, gc], ["parquet-ruby", "each_row", 6_000_008, 135.0, 0.8, other_gc]]
    results.map! do |impl, name, count, waited, time, (share, major, collections)|
      { "impl" => impl, "status" => "ok", "call" => name, "best_s" => time, "median_s" => time * 1.1,
        "times_s" => [[time, time * 1.2]], "allocs" => count + 3.5, "allocs_range" => [count, count + 7],
        "gc_share" => share, "gc_major" => major, "gc_count" => collections,
        "gvl" => waited && { "ticks" => 3, "max_stall_ms" => waited } }
    end
    { "id" => id, "results" => results,
      "floors" => [{ "impl" => "floor", "status" => "ok", "best_s" => seconds / x_floor }],
      "ratios" => { "parket_x_floor" => x_floor, "parquet_ruby_over_parket" => pq, "parquet_ruby_from" => from,
                    "serial_floor_s" => seconds / x_floor } }
  end

  def run_of(*cases, sound: true, failures: [], **stamp)
    { "stamp" => STAMP.merge(stamp.transform_keys(&:to_s)), "sound" => sound, "failures" => failures, "cases" => cases }
  end

  def baseline_of(*cases)
    Guard.baseline(run_of(*cases), "/results/20261128T000000Z-host-abc.json")
  end

  # The verdict on +now+ against a baseline made of +was+: each a case, a
  # list of cases, or for +now+ a whole run.
  def guard(was, now)
    several = ->(cases) { cases.is_a?(Hash) ? [cases] : cases }
    Guard.compare(baseline_of(*several.call(was)), now.is_a?(Hash) && now.key?("stamp") ? now : run_of(*several.call(now)))
  end

  def test_a_baseline_holds_counts_ratios_and_stalls_and_no_seconds
    baseline = baseline_of(kase("R1"), kase("T1", call: "column(score).to_buffer", allocs: 56, x_floor: 1.14, pq: 16.7,
                                                  stall: 7.0, seconds: 0.004))
    assert_equal({ "allocs" => 4_000_009, "parket_x_floor" => 14.0, "parquet_ruby_over_parket" => 3.2, "stall_ms" => 120.0 },
                 baseline["cases"]["R1"])
    assert_equal({ "allocs" => 56, "parket_x_floor" => 1.14, "parquet_ruby_over_parket" => 16.7, "stall_ms" => 7.0 },
                 baseline["cases"]["T1"])
    assert_equal Guard::FORMAT, baseline["format"]
    assert_equal ["20261128T000000Z-host-abc.json", "host", "cpu", { "sha" => "abc", "dirty" => false }],
                 baseline["from"].values_at("result", "host", "cpu", "git")
    text = JSON.generate(baseline)
    refute_match(/_s"|seconds/, text.sub(baseline["about"], ""))
    refute_includes text, "0.25"
  end

  # The fewest objects of any rep: what the scan allocates. A rep with more
  # had a collection or a signal in it.
  def test_the_allocation_count_is_the_least_of_the_reps
    assert_equal 547, baseline_of(kase("B3", call: "each_batch(columns: %w[age])", allocs: 547))["cases"]["B3"]["allocs"]
  end

  def test_the_pure_ruby_floors_are_not_in_a_baseline
    floor = kase("F1")
    floor["results"] = [floor["results"].first.merge("impl" => "ruby")]

    assert_equal %w[R1], baseline_of(kase("R1"), floor)["cases"].keys
  end

  def test_the_times_of_the_temporal_shape_are_not_pinned
    %w[X.temporal_decimal.R1 X.temporal_decimal.B1 X.temporal_decimal.T].each do |id|
      entry = baseline_of(kase(id))["cases"][id]

      assert_equal({ "allocs" => 4_000_009, "unpinned" => "the temporal and decimal shape has two times per process" },
                   entry)
    end
    assert_equal %w[allocs parket_x_floor parquet_ruby_over_parket stall_ms], baseline_of(kase("X.nested.R1"))["cases"]["X.nested.R1"].keys
  end

  def test_the_times_of_a_scan_of_every_column_in_batches_are_not_pinned
    ["each_batch", "each_batch { age.sum, name.bytesize }", "open(threads: 4).each_batch"].each do |call|
      entry = baseline_of(kase("B1", call: call, allocs: 2_001_479))["cases"]["B1"]

      assert_equal({ "allocs" => 2_001_479, "unpinned" => "a scan of every column in batches is half garbage collection" },
                   entry, call)
    end
    ["each_batch(columns: %w[id age score])", "open(threads: 8).each_batch(columns: %w[id age score])",
     "each_row", "column(score).to_buffer"].each do |call|
      refute baseline_of(kase("B2", call: call))["cases"]["B2"].key?("unpinned"), call
    end
  end

  # By the report's rules, so that what it prints as GC BOUND or MAJOR GC
  # is what the guard leaves alone.
  def test_the_times_of_a_result_that_is_mostly_collection_are_not_pinned
    bound = Bench::Report::GC_BOUND
    entry = baseline_of(kase("B4", call: "each_batch(columns: %w[name])", gc: [bound, 0, 60]))["cases"]["B4"]

    assert_equal({ "allocs" => 4_000_009, "unpinned" => "GC BOUND: 33% of its time was garbage collection" }, entry)
    refute baseline_of(kase("B4", gc: [bound - 0.01, 0, 60]))["cases"]["B4"].key?("unpinned")

    major = baseline_of(kase("X.dict.R1", gc: [0.3, 15, 100]))["cases"]["X.dict.R1"]

    assert_equal({ "allocs" => 4_000_009, "unpinned" => "MAJOR GC: 15 major collections per rep" }, major)
    # Nine are too few, fifteen of two hundred too small a part, and a
    # fifth of the time too little.
    [[0.3, 9, 60], [0.3, 15, 200], [0.2, 15, 100]].each do |gc|
      refute baseline_of(kase("X.dict.R1", gc: gc))["cases"]["X.dict.R1"].key?("unpinned"), gc.inspect
    end
  end

  # parquet-ruby's time is half of one ratio only.
  def test_a_parquet_ruby_time_that_is_mostly_collection_unpins_its_ratio_alone
    entry = baseline_of(kase("R2", other_gc: [0.4, 0, 150]))["cases"]["R2"]

    assert_equal %w[allocs parket_x_floor stall_ms unpinned], entry.keys
    assert_equal "parquet-ruby: GC BOUND: 40% of its time was garbage collection", entry["unpinned"]
  end

  # A `threads:` case has no parquet-ruby result of its own.
  def test_a_borrowed_parquet_ruby_time_is_judged_where_it_was_measured
    threaded = kase("P1.R1.t4", from: "R1")
    threaded["results"].pop
    cases = baseline_of(kase("R1", other_gc: [0.4, 0, 150]), threaded)["cases"]

    assert_equal %w[allocs parket_x_floor stall_ms unpinned], cases["P1.R1.t4"].keys
    assert_equal %w[allocs parket_x_floor stall_ms unpinned], cases["R1"].keys
  end

  def test_a_run_like_the_baseline_passes
    cases = [kase("R1"), kase("B1", call: "each_batch"), kase("C1.R1", stall: nil, pq: nil)]
    verdict = guard(cases, cases)

    assert_predicate verdict, :ok?
    assert_empty verdict.deviations
    assert_equal({ "allocation counts" => 3, "x floor" => 2, "pq/parket" => 1, "stalls" => 1 }, verdict.compared)
    assert_equal ["allocations only, their times are not stable enough to pin (1): B1"], verdict.notes
  end

  # The same code on a machine twice as slow, or beside other work.
  def test_seconds_are_not_compared
    verdict = guard(kase("R1", seconds: 0.25), kase("R1", seconds: 0.9))

    assert_predicate verdict, :ok?
  end

  def test_an_allocation_count_is_held_to_a_tenth_of_a_percent
    assert_predicate guard(kase("R1"), kase("R1", allocs: 4_004_009)), :ok?
    assert_predicate guard(kase("R1"), kase("R1", allocs: 3_996_010)), :ok?

    more = guard(kase("R1"), kase("R1", allocs: 4_004_010))

    assert_equal ["ALLOCS R1: 4004010 objects per call where the baseline has 4000009 (+0.1%; the tolerance is 0.1%)"],
                 more.deviations
    assert_equal ["ALLOCS R1: 2000009 objects per call where the baseline has 4000009 (-50.0%; the tolerance is 0.1%)"],
                 guard(kase("R1"), kase("R1", allocs: 2_000_009)).deviations
  end

  # A buffer read allocates 56 objects: one more is a change.
  def test_a_small_allocation_count_is_exact
    assert_predicate guard(kase("T1", allocs: 56), kase("T1", allocs: 56)), :ok?
    assert_equal ["ALLOCS T1: 57 objects per call where the baseline has 56 (+1.8%; the tolerance is 0.1%)"],
                 guard(kase("T1", allocs: 56), kase("T1", allocs: 57)).deviations
    assert_equal ["ALLOCS O1: 1 objects per call where the baseline has 0 (from none; the tolerance is 0.1%)"],
                 guard(kase("O1", allocs: 0), kase("O1", allocs: 1)).deviations
  end

  def test_the_allocations_of_an_unpinned_case_are_compared
    was = kase("B1", call: "each_batch", allocs: 2_001_479)
    verdict = guard(was, kase("B1", call: "each_batch", allocs: 4_001_473, x_floor: 30.0, pq: 1.0, stall: 500.0))

    assert_equal ["ALLOCS B1: 4001473 objects per call where the baseline has 2001479 (+99.9%; the tolerance is 0.1%)"],
                 verdict.deviations
    assert_equal({ "allocation counts" => 1 }, verdict.compared)
  end

  def test_a_ratio_is_held_to_fifteen_percent_either_way
    assert_predicate guard(kase("R1"), kase("R1", x_floor: 16.0, pq: 2.75)), :ok?
    assert_predicate guard(kase("R1"), kase("R1", x_floor: 12.0, pq: 3.65)), :ok?

    assert_equal ["RATIO R1 x floor: 16.20 where the baseline has 14.00 (+15.7%, worse for parket; the tolerance is 15%)"],
                 guard(kase("R1"), kase("R1", x_floor: 16.2)).deviations
    assert_equal ["RATIO R1 x floor: 11.80 where the baseline has 14.00 (-15.7%, better for parket; the tolerance is 15%)"],
                 guard(kase("R1"), kase("R1", x_floor: 11.8)).deviations
    assert_equal ["RATIO R1 pq/parket: 2.70 where the baseline has 3.20 (-15.6%, worse for parket; the tolerance is 15%)"],
                 guard(kase("R1"), kase("R1", pq: 2.7)).deviations
    assert_equal ["RATIO R1 pq/parket: 3.70 where the baseline has 3.20 (+15.6%, better for parket; the tolerance is 15%)"],
                 guard(kase("R1"), kase("R1", pq: 3.7)).deviations
  end

  # Twice the baseline, or 10 ms over it where that is more: a buffer read
  # that stops letting go of the GVL goes from 7 ms to a time slice.
  def test_a_stall_is_held_under_a_ceiling
    buffer = { call: "column(score).to_buffer", allocs: 56 }

    assert_predicate guard(kase("T1", stall: 7.0, **buffer), kase("T1", stall: 17.0, **buffer)), :ok?
    assert_predicate guard(kase("T1", stall: 7.0, **buffer), kase("T1", stall: 0.5, **buffer)), :ok?
    assert_equal ["STALL T1: another thread waited 17.1 ms where the ceiling is 17.0 ms (7.0 ms in the baseline)"],
                 guard(kase("T1", stall: 7.0, **buffer), kase("T1", stall: 17.1, **buffer)).deviations
    assert_predicate guard(kase("R1", stall: 120.0), kase("R1", stall: 240.0)), :ok?
    assert_equal ["STALL R1: another thread waited 240.5 ms where the ceiling is 240.0 ms (120.0 ms in the baseline)"],
                 guard(kase("R1", stall: 120.0), kase("R1", stall: 240.5)).deviations
  end

  # The baseline pinned its times, and in this run they are a collector's.
  def test_times_that_are_unstable_in_the_run_are_not_compared
    verdict = guard(kase("B4"), kase("B4", gc: [0.46, 0, 60], x_floor: 30.0, pq: 1.0, stall: 500.0))

    assert_predicate verdict, :ok?
    assert_equal({ "allocation counts" => 1 }, verdict.compared)
    assert_equal ["allocations only, their times are not stable enough to pin (1): B4"], verdict.notes
  end

  def test_an_unsound_run_does_not_pass
    run = run_of(kase("R1"), sound: false, failures: ["parket R1: checksum WRONG"])
    verdict = guard(kase("R1"), run)

    assert_equal ["UNSOUND: the run says its numbers are not to be trusted: parket R1: checksum WRONG"], verdict.deviations
  end

  def test_a_case_parket_no_longer_runs_does_not_pass
    failed = kase("R1")
    failed["results"].first["status"] = "failed"

    assert_equal ["MISSING R1: parket did not run it"], guard(kase("R1"), failed).deviations
  end

  # `--only R1`: the rest of the baseline was not run, which is no finding.
  def test_a_run_of_some_cases_is_compared_on_those
    verdict = guard([kase("R1"), kase("R2"), kase("T1")], [kase("R1"), kase("L9")])

    assert_predicate verdict, :ok?
    assert_equal({ "allocation counts" => 1, "x floor" => 1, "pq/parket" => 1, "stalls" => 1 }, verdict.compared)
    assert_equal ["2 cases of the baseline are not in this run: R2, T1", "1 cases are not in the baseline: L9"], verdict.notes
  end

  def test_a_run_that_shares_no_case_with_the_baseline_does_not_pass
    verdict = guard(kase("R1"), kase("X.wide.R1"))

    assert_equal ["NOTHING COMPARED: no case of the baseline is in this run"], verdict.deviations
  end

  def test_another_machine_or_ruby_is_a_note
    verdict = guard(kase("R1"), run_of(kase("R1"), cpu: { "model" => "other", "logical" => 4 }, ruby: "ruby 3.3",
                                                   loadavg_after: [9.0, 2.0, 1.0]))

    assert_predicate verdict, :ok?
    assert_equal ["the machine was busy during the run (load average 9.0 on 4 cores): its ratios and stalls are noisy",
                  'the baseline was taken with cpu "cpu" and this run with "other": ratios and stalls are those of ' \
                  "another setup",
                  'the baseline was taken with ruby "ruby 3.4" and this run with "ruby 3.3": ratios and stalls are ' \
                  "those of another setup"], verdict.notes
  end

  def test_no_baseline_is_made_of_an_unsound_run
    assert_equal [[], []], Guard.objections(run_of(kase("R1")))
    assert_equal [["the run is unsound: floor base.parquet:all failed"], []],
                 Guard.objections(run_of(kase("R1"), sound: false, failures: ["floor base.parquet:all failed"]))
    refusals, warnings = Guard.objections(run_of(kase("R1"), loadavg_before: [4.5, 1.0, 1.0],
                                                             params: { "only" => %w[R1 B2] }))

    assert_empty refusals
    assert_equal ["the machine was busy during the run (load average 4.5 on 8 cores): its ratios and stalls are noisy",
                  "the run was of R1,B2 only"], warnings
  end

  def test_the_newest_run_is_the_last_by_name
    Dir.mktmpdir do |dir|
      assert_nil Guard.newest(dir)
      %w[20261128T210755Z-b-1 20261129T005110Z-a-1 20261128T062950Z-c-1].each { |name| File.write(File.join(dir, "#{name}.json"), "{}") }

      assert_equal "20261129T005110Z-a-1.json", File.basename(Guard.newest(dir))
    end
  end

  def run_guard(*arguments)
    out, err, status = Open3.capture3(RbConfig.ruby, GUARD, *arguments, chdir: Bench::ROOT)
    [out, err, status.exitstatus]
  end

  # The baseline is written by the last step of a release, from a run on a
  # quiet machine. Until then the guard has nothing to say, and says that.
  def test_without_a_baseline_the_guard_says_how_one_is_made
    Dir.mktmpdir do |dir|
      result = File.join(dir, "run.json")
      File.write(result, JSON.generate(run_of(kase("R1"))))
      missing = File.join(dir, "baseline.json")
      out, err, status = run_guard("--baseline", missing, result)

      assert_equal 2, status
      assert_empty out
      assert_equal "guard: #{missing} is not there, so nothing was compared.\n" \
                   "The baseline is written from one run of the whole suite on a quiet machine, and then committed:\n  " \
                   "bundle exec rake bench:full\n  bundle exec rake bench:baseline\n", err
    end
  end

  def test_a_baseline_is_written_from_a_run_and_guards_the_next
    Dir.mktmpdir do |dir|
      baseline = File.join(dir, "baseline.json")
      first = File.join(dir, "20261128T000000Z-host-abc.json")
      File.write(first, JSON.generate(run_of(kase("R1"), kase("B1", call: "each_batch"))))
      out, err, status = run_guard("--write", "--baseline", baseline, first)

      assert_equal [0, ""], [status, err]
      assert_equal "#{baseline}: 2 cases from 20261128T000000Z-host-abc.json\n", out
      assert_equal %w[R1 B1], JSON.parse(File.read(baseline))["cases"].keys

      out, _err, status = run_guard("--baseline", baseline, first)

      assert_equal 0, status
      assert_equal "== bench:guard: 20261128T000000Z-host-abc.json against baseline.json " \
                   "(20261128T000000Z-host-abc.json, host, abc) ==\n" \
                   "compared: 2 allocation counts, 1 x floor, 1 pq/parket, 1 stalls\n" \
                   "note: allocations only, their times are not stable enough to pin (1): B1\n" \
                   "guard: nothing moved\n", out

      second = File.join(dir, "20261129T000000Z-host-abd.json")
      File.write(second, JSON.generate(run_of(kase("R1", allocs: 6_000_003, x_floor: 20.0), kase("B1", call: "each_batch"))))
      out, _err, status = run_guard("--baseline", baseline, second)

      assert_equal 1, status
      assert_includes out, "  ALLOCS R1: 6000003 objects per call where the baseline has 4000009 (+50.0%; the tolerance is 0.1%)\n"
      assert_includes out, "  RATIO R1 x floor: 20.00 where the baseline has 14.00 (+42.9%, worse for parket; the tolerance is 15%)\n"
      assert_includes out, "guard: 2 deviations\n"

      unsound = File.join(dir, "unsound.json")
      File.write(unsound, JSON.generate(run_of(kase("R1"), sound: false, failures: ["parket R1: checksum WRONG"])))
      _out, err, status = run_guard("--write", "--baseline", baseline, unsound)

      assert_equal 1, status
      assert_equal "guard: no baseline from #{unsound}: the run is unsound: parket R1: checksum WRONG\n", err
      assert_equal %w[R1 B1], JSON.parse(File.read(baseline))["cases"].keys
    end
  end

  # benchmark/baseline.json, once it is there: one this guard reads, with
  # nothing in it but what the guard compares.
  def test_the_committed_baseline_is_one_the_guard_reads
    skip "benchmark/baseline.json is not written yet; `bundle exec rake bench:baseline` writes it" unless File.file?(Guard::BASELINE)
    baseline = JSON.parse(File.read(Guard::BASELINE))

    assert_equal Guard::FORMAT, baseline["format"]
    refute_empty baseline["cases"]
    known = %w[allocs parket_x_floor parquet_ruby_over_parket stall_ms unpinned]
    baseline["cases"].each do |id, entry|
      assert_empty entry.keys - known, id
      assert_kind_of Numeric, entry["allocs"], id
      assert Bench::CASE_BY_ID.key?(id), "#{id} is in the baseline and not a case"
    end
  end
end
