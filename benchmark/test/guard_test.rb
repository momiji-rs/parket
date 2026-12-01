# frozen_string_literal: true

require_relative "helper"
require_relative "../guard"

# What `rake bench:guard` compares and what it leaves alone, on runs written
# out by hand: the read cases, then the write cases and their gates. Only
# the tests that say so start a process.
class GuardTest < Minitest::Test
  Guard = Bench::Guard
  GUARD = File.join(Bench::ROOT, "benchmark", "guard.rb")

  RUBY = "ruby 3.4.13 (2026-11-19 revision 48857d6f2e) +YJIT +PRISM [arm64-darwin25]"
  LINUX_RUBY = "ruby 3.4.13 (2026-11-19 revision 48857d6f2e) +YJIT +PRISM [x86_64-linux]"
  # What a result file says of its machine, none of which a baseline or
  # the pins may hold.
  MACHINE = ["somehost", "Some CPU 9000", "SomeOS 1.2", "/somewhere"].freeze
  STAMP = { "started_at" => "2026-11-28T00:00:00Z", "host" => "somehost", "os" => "SomeOS 1.2 arch",
            "cpu" => { "model" => "Some CPU 9000", "logical" => 12, "performance_cores" => 8 },
            "loadavg_before" => [1.0, 1.0, 1.0], "loadavg_after" => [1.5, 1.0, 1.0], "ruby" => RUBY,
            "git" => { "sha" => "abc", "dirty" => false }, "parket" => "0.1.0", "parket_default_threads" => 4,
            "parquet_ruby" => { "version" => "0.9.0", "path" => "/somewhere/gems/parquet-0.9.0" },
            "crates" => { "parquet" => "60.2.0" },
            "params" => { "suite" => "full", "rounds" => 3, "reps" => 5, "only" => nil, "out_dir" => "/somewhere/out" },
            "files" => [{ "file" => "/somewhere/base.parquet" }] }.freeze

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

  # The part of a baseline that a run of +cases+ makes: that of its
  # platform and of its kind of cases.
  def baseline_of(*cases)
    Guard.section(run_of(*cases))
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
    assert_equal ["arm64-darwin", "2026-11-28T00:00:00Z", { "logical" => 12, "performance_cores" => 8 },
                  { "sha" => "abc", "dirty" => false }, "0.9.0"],
                 baseline["from"].values_at("platform", "started_at", "cores", "git", "parquet_ruby")
    assert_equal({ "suite" => "full", "rounds" => 3, "reps" => 5, "only" => nil }, baseline["from"]["params"])
    text = JSON.generate(baseline)
    refute_match(/_s"|seconds/, text)
    refute_includes text, "0.25"
  end

  # Not its host, which the name of a result file holds too, not its
  # processor, not its operating system's version, and no path.
  def test_a_baseline_names_no_machine
    text = JSON.generate(Guard.baseline(run_of(kase("R1"))))
    MACHINE.each { |word| refute_includes text, word }
    assert_equal %w[platform started_at cores ruby git parket parket_default_threads parquet_ruby crates params
                    loadavg_before loadavg_after], Guard.origin(run_of(kase("R1"))).keys
  end

  def test_a_run_is_of_one_platform_and_of_read_or_write_cases
    assert_equal "arm64-darwin", Guard.platform(run_of(kase("R1")))
    assert_equal "x86_64-linux", Guard.platform(run_of(kase("R1"), ruby: LINUX_RUBY))
    # The workers' Ruby, where the result names it: they did the measuring.
    assert_equal "x86_64-linux", Guard.platform(run_of(kase("R1"), worker_ruby: LINUX_RUBY))
    assert_nil Guard.platform(run_of(kase("R1"), ruby: "ruby 3.4"))
    assert_equal "read", Guard.side(run_of(kase("R1"), kase("B1")))
    assert_equal "write", Guard.side(run_of(write_kase("WR.base.snappy")))
    assert_equal "read", Guard.side(run_of)
  end

  # `bench:baseline` replaces the part its run is of: the other platforms,
  # and the other kind of cases of its own, stay as they were.
  def test_a_baseline_is_kept_by_platform_and_by_read_and_write_cases
    first = Guard.baseline(run_of(kase("R1"), kase("R2")))
    assert_equal [Guard::FORMAT, %w[arm64-darwin], %w[read]],
                 [first["format"], first["platforms"].keys, first["platforms"]["arm64-darwin"].keys]
    second = Guard.baseline(run_of(write_kase("WR.base.snappy")), first)
    assert_equal %w[read write], second["platforms"]["arm64-darwin"].keys
    assert_equal %w[R1 R2], second.dig("platforms", "arm64-darwin", "read", "cases").keys
    third = Guard.baseline(run_of(kase("R1", allocs: 7), ruby: LINUX_RUBY), second)
    assert_equal %w[arm64-darwin x86_64-linux], third["platforms"].keys
    assert_equal 4_000_009, third.dig("platforms", "arm64-darwin", "read", "cases", "R1", "allocs")
    assert_equal 7, third.dig("platforms", "x86_64-linux", "read", "cases", "R1", "allocs")
    again = Guard.baseline(run_of(kase("R1", allocs: 8)), third)
    assert_equal %w[R1], again.dig("platforms", "arm64-darwin", "read", "cases").keys
    assert_equal %w[WR.base.snappy], again.dig("platforms", "arm64-darwin", "write", "cases").keys
    # A file of an older format holds nothing this guard can keep.
    assert_equal %w[arm64-darwin], Guard.baseline(run_of(kase("R1")), { "format" => 1, "cases" => {} })["platforms"].keys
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
    other = RUBY.sub("3.4.13", "3.4.14")
    verdict = guard(kase("R1"), run_of(kase("R1"), cpu: { "model" => "other", "logical" => 4 }, ruby: other,
                                                   loadavg_after: [9.0, 2.0, 1.0]))

    assert_predicate verdict, :ok?
    assert_equal ["the machine was busy during the run (load average 9.0 on 4 cores): its ratios and stalls are noisy",
                  "the baseline was taken with cores #{{ 'logical' => 12, 'performance_cores' => 8 }.inspect} and this " \
                  "run with #{{ 'logical' => 4 }.inspect}: ratios and stalls are those of another setup",
                  "the baseline was taken with ruby #{RUBY.inspect} and this run with #{other.inspect}: ratios and " \
                  "stalls are those of another setup"], verdict.notes
    # The same processor under another name is no other setup.
    assert_empty guard(kase("R1"), run_of(kase("R1"), cpu: STAMP["cpu"].merge("model" => "renamed"))).notes
  end

  def test_no_baseline_is_made_of_an_unsound_run
    assert_equal [[], []], Guard.objections(run_of(kase("R1")))
    assert_equal [["its stamp does not say what platform it was measured on"], []],
                 Guard.objections(run_of(kase("R1"), ruby: "ruby 3.4"))
    assert_equal [["the run is unsound: floor base.parquet:all failed"], []],
                 Guard.objections(run_of(kase("R1"), sound: false, failures: ["floor base.parquet:all failed"]))
    refusals, warnings = Guard.objections(run_of(kase("R1"), loadavg_before: [4.5, 1.0, 1.0],
                                                             params: { "only" => %w[R1 B2] }))

    assert_empty refusals
    assert_equal ["the machine was busy during the run (load average 4.5 on 8 cores): its ratios and stalls are noisy",
                  "the run was of R1,B2 only"], warnings
    # The part of a platform is replaced by the run: the quick suite, or
    # the headline write cases, leave the rest of the whole suite without
    # a baseline.
    { "quick" => "full", "write" => "write-full" }.each do |suite, whole|
      _refusals, warnings = Guard.objections(run_of(kase("R1"), params: { "suite" => suite }))

      assert_equal ["the run was the #{suite} suite, which is a part of #{whole}: the baseline of its platform holds " \
                    "the cases of this run and no others"], warnings
    end
    assert_equal [[], []], Guard.objections(run_of(kase("R1"), params: { "suite" => "write-full" }))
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
      assert_equal "#{baseline}: 2 read cases of arm64-darwin\n", out
      assert_equal %w[R1 B1], JSON.parse(File.read(baseline)).dig("platforms", "arm64-darwin", "read", "cases").keys
      MACHINE.each { |word| refute_includes File.read(baseline), word }

      out, _err, status = run_guard("--baseline", baseline, first)

      assert_equal 0, status
      assert_equal "== bench:guard: 20261128T000000Z-host-abc.json against baseline.json ==\n" \
                   "the read cases of arm64-darwin, measured 2026-11-28T00:00:00Z at abc\n" \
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
      assert_includes out, "what to do: run it again before believing it, on a machine that does nothing else " \
                           "(`bundle exec rake bench:full\nbench:guard`)"
      assert_includes out, "`bundle exec rake bench:baseline` takes the run as the new baseline; commit what it writes."

      unsound = File.join(dir, "unsound.json")
      File.write(unsound, JSON.generate(run_of(kase("R1"), sound: false, failures: ["parket R1: checksum WRONG"])))
      _out, err, status = run_guard("--write", "--baseline", baseline, unsound)

      assert_equal 1, status
      assert_equal "guard: no baseline from #{unsound}: the run is unsound: parket R1: checksum WRONG\n", err
      assert_equal %w[R1 B1], JSON.parse(File.read(baseline)).dig("platforms", "arm64-darwin", "read", "cases").keys

      # A run of another platform has nothing there to be compared with,
      # and the guard says how that part is made.
      linux = File.join(dir, "20261130T000000Z-other-abc.json")
      File.write(linux, JSON.generate(run_of(kase("R1"), ruby: LINUX_RUBY)))
      out, err, status = run_guard("--baseline", baseline, linux)

      assert_equal [2, ""], [status, out]
      assert_equal "guard: #{baseline} has no read cases measured on x86_64-linux, so nothing was compared.\n" \
                   "They are written from one run of the whole suite on a quiet machine of that platform, and then " \
                   "committed:\n  bundle exec rake bench:full\n  bundle exec rake bench:baseline\n", err

      # A baseline of the format before this one, which held one machine.
      old = File.join(dir, "old.json")
      File.write(old, JSON.generate("format" => 1, "from" => {}, "cases" => {}))
      _out, err, status = run_guard("--baseline", old, first)

      assert_equal 1, status
      assert_equal "guard: #{old} has format 1, this guard reads 2; `bundle exec rake bench:baseline` writes one\n", err
    end
  end

  # benchmark/baseline.json, once it is there: one this guard reads, with
  # nothing in it but what the guard compares.
  def test_the_committed_baseline_is_one_the_guard_reads
    skip "benchmark/baseline.json is not written yet; `bundle exec rake bench:baseline` writes it" unless File.file?(Guard::BASELINE)
    baseline = JSON.parse(File.read(Guard::BASELINE))

    assert_equal Guard::FORMAT, baseline["format"]
    refute_empty baseline["platforms"]
    known = %w[allocs parket_x_floor parquet_ruby_over_parket stall_ms bytes unpinned]
    baseline["platforms"].each do |platform, sides|
      assert_match(/\A[a-z0-9_]+-[a-z]+\z/, platform)
      assert_empty sides.keys - Guard::SIDES.keys, platform
      sides.each do |side, part|
        refute_empty part["cases"], "#{platform} #{side}"
        assert_equal platform, part.dig("from", "platform")
        part["cases"].each do |id, entry|
          assert_empty entry.keys - known, id
          assert_kind_of Numeric, entry["allocs"], id
          assert Bench.find_case(id), "#{id} is in the baseline and not a case"
          assert_equal side == "write", Bench.find_case(id).writes ? true : false, id
        end
      end
    end
  end

  # What is committed says which platform, which commit and which load its
  # numbers were measured under, and nothing of where: not this machine's
  # name or processor, nor any directory of anyone's.
  def test_the_committed_files_name_no_machine
    stamp = Bench::Run.new(Bench::Run::Options.new(suite: :quick, impls: [], data_dir: Bench::DATA_DIR),
                           Bench::Launcher.new).__send__(:stamp_before, [])
    [Guard::BASELINE, Guard::PINS].select { |path| File.file?(path) }.each do |path|
      text = File.read(path)
      name = File.basename(path)
      # By what was found, and not by `refute_match`, which would print
      # the whole file.
      assert_nil text[/#{Regexp.escape(stamp[:host])}/i], "#{name} names this host"
      assert_nil text[stamp.dig(:cpu, :model)], "#{name} names this processor" if stamp.dig(:cpu, :model)
      assert_nil text[%r{/(Users|home|Volumes|tmp|private|var|mnt|root)/\S*}], "#{name} holds a path"
      assert_nil text[/"(host|hostname|cpu|os|out_dir|path|result)"\s*:/], "#{name} holds a key of the machine"
      assert_nil text[/\d{8}T\d{6}Z-\S*/], "#{name} names a result file, whose name holds the host"
    end
  end

  # --- write cases ------------------------------------------------------

  WRITE_SCHEMA = [%w[id int64], %w[age int32], %w[score float64], %w[name string], %w[cat string]].freeze

  # One write case as run.rb writes it, reduced to what the guard and the
  # gates read.
  def write_kase(id, kind: id[/\A(?:WB\.)?(\w+)/, 1], shape: "base", run: id.include?("default") ? "default" : "like",
                 allocs: 60, bytes: 26_680_000, x_floor: 1.3, pq: 25.0, seconds: 0.06, contended: false, threads: nil,
                 check: "ok", **ratios)
    parket = { "impl" => "parket", "status" => "ok", "call" => "write { w.append_rows(rows) }", "best_s" => seconds,
               "median_s" => seconds * 1.1, "allocs" => allocs.to_f, "allocs_range" => [allocs, allocs + 2],
               "bytes" => bytes, "check" => check, "gc_share" => 0.02, "gc_major" => 0, "gc_count" => 1,
               "gvl" => { "ticks" => 3, "max_stall_ms" => 58.0, "elapsed_s" => seconds } }
    other = { "impl" => "parquet-ruby", "status" => "ok", "call" => "write_rows(rows.each)", "best_s" => seconds * pq,
              "median_s" => seconds * pq, "bytes" => 26_720_000, "gc_share" => 0.05, "gc_major" => 0, "gc_count" => 9 }
    { "id" => id, "writes" => true, "threads" => threads, "contended" => contended,
      "write" => { "kind" => kind, "shape" => shape, "run" => run, "rows" => 2_000_000, "conversion" => false,
                   "schema" => WRITE_SCHEMA },
      "results" => [parket, other], "floors" => [{ "impl" => "floor", "status" => "ok", "best_s" => seconds / x_floor }],
      "ratios" => { "parket_x_floor" => x_floor, "parquet_ruby_over_parket" => pq, "parquet_ruby_from" => id,
                    "parket_bytes_over_floor" => 1.0 }.merge(ratios.transform_keys(&:to_s)) }
  end

  # Of a write: the bytes of the file in place of a stall, which is a
  # gate's to judge.
  def test_a_write_case_is_held_by_its_allocations_its_ratios_and_the_bytes_of_its_file
    entry = baseline_of(write_kase("WR.base.snappy"))["cases"]["WR.base.snappy"]

    assert_equal({ "allocs" => 60, "parket_x_floor" => 1.3, "parquet_ruby_over_parket" => 25.0, "bytes" => 26_680_000 }, entry)
    verdict = guard(write_kase("WR.base.snappy"), write_kase("WR.base.snappy", seconds: 0.2))

    assert_predicate verdict, :ok?
    assert_equal({ "allocation counts" => 1, "file sizes" => 1, "x floor" => 1, "pq/parket" => 1 }, verdict.compared)
    assert_equal ["RATIO WR.base.snappy pq/parket: 20.00 where the baseline has 25.00 (-20.0%, worse for parket; the " \
                  "tolerance is 15%)"], guard(write_kase("WR.base.snappy"), write_kase("WR.base.snappy", pq: 20.0)).deviations
  end

  # The same rows under the same rules are the same bytes: a file that is
  # 2% larger is another file. A footer that names another version is not.
  def test_the_bytes_of_a_written_file_are_held_to_one_percent
    assert_predicate guard(write_kase("WR.base.default", bytes: 2_770_000), write_kase("WR.base.default", bytes: 2_790_000)), :ok?
    assert_equal ["BYTES WR.base.default: parket's file is 2830000 bytes where the baseline has 2770000 (+2.2%; the " \
                  "tolerance is 1%)"],
                 guard(write_kase("WR.base.default", bytes: 2_770_000), write_kase("WR.base.default", bytes: 2_830_000)).deviations
    assert_equal ["BYTES WR.base.default: parket's file is 2700000 bytes where the baseline has 2770000 (-2.5%; the " \
                  "tolerance is 1%)"],
                 guard(write_kase("WR.base.default", bytes: 2_770_000), write_kase("WR.base.default", bytes: 2_700_000)).deviations
  end

  # A write to an IO allocates a String per call of its `write`, and how
  # many it makes moves by one with the timing of the encoders.
  def test_the_allocations_of_a_write_may_differ_by_two_objects
    assert_predicate guard(write_kase("WI.base.stringio.snappy", allocs: 68), write_kase("WI.base.stringio.snappy", allocs: 70)), :ok?
    assert_equal ["ALLOCS WI.base.stringio.snappy: 71 objects per call where the baseline has 68 (+4.4%; the tolerance " \
                  "is 0.1%, or 2 objects)"],
                 guard(write_kase("WI.base.stringio.snappy", allocs: 68), write_kase("WI.base.stringio.snappy", allocs: 71)).deviations
    # One object per row more is two million of them.
    assert_equal ["ALLOCS WH.base.sym.snappy: 2000060 objects per call where the baseline has 60 (+3333333.3%; the " \
                  "tolerance is 0.1%, or 2 objects)"],
                 guard(write_kase("WH.base.sym.snappy"), write_kase("WH.base.sym.snappy", allocs: 2_000_060)).deviations
    # A read is exact, as it was.
    refute_predicate guard(kase("T1", allocs: 56), kase("T1", allocs: 57)), :ok?
  end

  def test_the_times_of_a_write_beside_a_busy_thread_are_not_pinned
    entry = baseline_of(write_kase("WB.WC.base.snappy", contended: true))["cases"]["WB.WC.base.snappy"]

    assert_equal({ "allocs" => 60, "bytes" => 26_680_000,
                   "unpinned" => "a write beside a busy thread takes a time slice per release of the GVL" }, entry)
    # A read beside a busy thread is pinned, as it was.
    assert_equal %w[allocs parket_x_floor parquet_ruby_over_parket stall_ms],
                 baseline_of(kase("C1.R1").merge("contended" => true))["cases"]["C1.R1"].keys
  end

  # --- the gates of a write run -------------------------------------------

  # The gates of +cases+ as `--pin` writes them for the platform, read
  # back from the file.
  def pinned_from(*cases)
    Dir.mktmpdir do |dir|
      result = File.join(dir, "20261128T000000Z-somehost-abc.json")
      File.write(result, JSON.generate(run_of(*cases)))
      pins = File.join(dir, "pins.json")
      capture_io { Guard.pin(pins, result) }
      MACHINE.each { |word| refute_includes File.read(pins), word }
      Guard.pinned_gates(pins, "arm64-darwin")
    end
  end

  def gates(was, now)
    several = ->(cases) { cases.is_a?(Hash) ? [cases] : cases }
    Guard.gates(pinned_from(*several.call(was)), now.is_a?(Hash) && now.key?("stamp") ? now : run_of(*several.call(now)))
  end

  def test_a_write_run_like_the_one_that_was_pinned_passes_its_gates
    cases = [write_kase("WR.base.snappy"), write_kase("WC.base.default", pq: 23.0)]
    verdict = gates(cases, cases)

    assert_predicate verdict, :ok?
    # G0, G1 or G2, G8, and G9 twice, of each.
    assert_equal({ "gates" => 10 }, verdict.compared)
    assert_empty verdict.notes
  end

  # 0.7 of what was measured, and never looser than the gate: a ratio that
  # lost a third fails its pin long before it fails the table.
  def test_a_gate_that_falls_behind_its_pin_fails_with_what_it_was_pinned_at
    assert_predicate gates(write_kase("WR.base.snappy"), write_kase("WR.base.snappy", pq: 17.6)), :ok?
    verdict = gates(write_kase("WR.base.snappy"), write_kase("WR.base.snappy", pq: 17.0))

    assert_equal ["PIN G0 WR.base.snappy pq/parket: 17.00 where the gate is >= 1.00 and the pin >= 17.50 (25.00 when " \
                  "it was pinned)",
                  "PIN G1 WR.base.snappy pq/parket: 17.00 where the gate is >= 6.00 and the pin >= 17.50 (25.00 when " \
                  "it was pinned)"], verdict.deviations
    # Better than it was pinned is no deviation: the pin is a floor.
    assert_predicate gates(write_kase("WR.base.snappy"), write_kase("WR.base.snappy", pq: 60.0)), :ok?
  end

  # A gate that was within 0.7 of its bound is pinned at the bound, and
  # the bound is judged with the gate's own room: the run that was pinned
  # passes its own pins, and so does one that is as close again.
  def test_a_pin_that_is_the_bound_leaves_the_verdict_to_the_gate
    narrow = write_kase("WC.base.snappy", pq: 5.8)
    assert_equal [6.0, 6.0], pinned_from(narrow).find { |gate| gate["gate"] == "G2" }.values_at("bound", "pinned")
    assert_predicate gates(narrow, narrow), :ok?
    assert_predicate gates(narrow, write_kase("WC.base.snappy", pq: 5.2)), :ok?
    # A bound that is no round number is pinned to four places.
    beside = write_kase("WB.WC.base.snappy", contended: true, conversion_s: 0.032)
    beside["results"].first.merge!("spin" => { "lost_s" => 0.1452, "elapsed_s" => 0.4 }, "time_slice_ms" => 100.37)
    loss = pinned_from(beside).find { |gate| gate["what"].start_with?("the other thread's loss") }
    assert_equal [4.1366, 4.1366, true], [loss["bound"].round(4), loss["pinned"], loss["bound"] != loss["pinned"]]
    assert_predicate gates(beside, beside), :ok?
    assert_equal ["GATE G2 WC.base.snappy pq/parket: 5.00 where the gate is >= 6.00 and the pin >= 6.00 (5.80 when it " \
                  "was pinned)"],
                 gates(narrow, write_kase("WC.base.snappy", pq: 5.0)).deviations.grep(/G2/)
  end

  def test_a_gate_that_fails_its_bound_fails_whatever_its_pin
    verdict = gates(write_kase("WR.base.snappy", pq: 8.0), write_kase("WR.base.snappy", pq: 5.0))

    assert_equal ["PIN G0 WR.base.snappy pq/parket: 5.00 where the gate is >= 1.00 and the pin >= 5.60 (8.00 when it " \
                  "was pinned)",
                  "GATE G1 WR.base.snappy pq/parket: 5.00 where the gate is >= 6.00 and the pin >= 6.00 (8.00 when it " \
                  "was pinned)"], verdict.deviations
    wrong = gates(write_kase("WR.base.snappy"), write_kase("WR.base.snappy", check: "WRONG"))

    assert_equal ["GATE G9 WR.base.snappy digest equals the closed form: 0.0000 where the gate is >= 1.00 and the pin " \
                  ">= 1.00 (1.00 when it was pinned)"], wrong.deviations
  end

  # A gate that failed when the platform was pinned is a finding of that
  # day, written down then: it is listed, and fails the guard again only
  # once it is further from its bound than a pin lets a ratio move.
  def test_a_gate_that_failed_when_it_was_pinned_is_known_until_it_gets_worse
    was = write_kase("WF.tiny.default", kind: "WF", shape: "tiny", pq: 2.4, x_floor: 2.0)
    verdict = gates(was, write_kase("WF.tiny.default", kind: "WF", shape: "tiny", pq: 2.2, x_floor: 2.0))

    assert_predicate verdict, :ok?
    assert_equal ["known, it failed when it was pinned and is no worse: G5 WF.tiny.default pq/parket per file of 100 " \
                  "rows: 2.20 where the gate is >= 3.00 and the pin >= 3.00 (2.40 when it was pinned)"], verdict.notes
    worse = gates(was, write_kase("WF.tiny.default", kind: "WF", shape: "tiny", pq: 1.6, x_floor: 2.0))

    assert_equal ["PIN G0 WF.tiny.default pq/parket: 1.60 where the gate is >= 1.00 and the pin >= 1.68 (2.40 when it " \
                  "was pinned)",
                  "GATE G5 WF.tiny.default pq/parket per file of 100 rows: 1.60 where the gate is >= 3.00 and the pin " \
                  ">= 3.00 (2.40 when it was pinned)"], worse.deviations
  end

  # `bench:write` is the headline cases, and `--only` fewer: what is not
  # in the run, what the run cannot judge and what nobody pinned are notes.
  def test_a_write_run_of_some_cases_is_judged_on_those
    pinned = [write_kase("WR.base.snappy"), write_kase("WR.base.snappy.t0", threads: 0, parket_x_conversion_plus_floor: 1.1),
              write_kase("WC.base.snappy")]
    verdict = gates(pinned, [write_kase("WR.base.snappy"), write_kase("WR.base.snappy.t0", threads: 0),
                             write_kase("WA.base.snappy")])

    assert_predicate verdict, :ok?
    assert_equal ["1 pinned gates of cases in this run could not be judged, or are stated otherwise now (a case they " \
                  "take a time from is not in the run): G0t WR.base.snappy.t0",
                  "1 cases with pinned gates are not in this run: WC.base.snappy",
                  "5 gates are not pinned, and were held to their bound alone: G0 WA.base.snappy, G1 WA.base.snappy, " \
                  "G8 WA.base.snappy, G9 WA.base.snappy"], verdict.notes
    nothing = Guard.gates([], run_of(write_kase("WS.base.conv", kind: "WS").tap { |k| k["write"]["conversion"] = true }))

    assert_equal ["NOTHING COMPARED: this run can be judged by no gate"], nothing.deviations
  end

  def test_an_unsound_write_run_does_not_pass_its_gates
    run = run_of(write_kase("WR.base.snappy"), sound: false, failures: ["parket WR.base.snappy: wrote another layout"])

    assert_equal ["UNSOUND: the run says its numbers are not to be trusted: parket WR.base.snappy: wrote another layout"],
                 gates(write_kase("WR.base.snappy"), run).deviations
  end

  # The whole of it through the command line: `bench:baseline` after a
  # write run writes its part of the baseline and pins its gates, and
  # `bench:guard` holds the next run to both.
  def test_a_write_run_is_pinned_and_guards_the_next
    Dir.mktmpdir do |dir|
      baseline = File.join(dir, "baseline.json")
      pins = File.join(dir, "write_gates.json")
      first = File.join(dir, "20261128T000000Z-somehost-abc.json")
      File.write(first, JSON.generate(run_of(write_kase("WR.base.snappy"), write_kase("WC.base.default", pq: 23.0))))
      out, err, status = run_guard("--write", "--baseline", baseline, "--pins", pins, first)

      assert_equal [0, ""], [status, err]
      assert_equal "#{baseline}: 2 write cases of arm64-darwin\n#{pins}: 10 gates of 2 cases pinned\n", out
      assert_equal %w[write], JSON.parse(File.read(baseline))["platforms"]["arm64-darwin"].keys
      assert_equal 10, JSON.parse(File.read(pins)).dig("platforms", "arm64-darwin", "gates").size
      [baseline, pins].each { |path| MACHINE.each { |word| refute_includes File.read(path), word } }

      out, _err, status = run_guard("--baseline", baseline, "--pins", pins, first)

      assert_equal 0, status
      assert_equal "== bench:guard: 20261128T000000Z-somehost-abc.json against baseline.json ==\n" \
                   "the write cases of arm64-darwin, measured 2026-11-28T00:00:00Z at abc\n" \
                   "compared: 2 allocation counts, 2 file sizes, 2 x floor, 2 pq/parket\n" \
                   "== bench:guard: the gates of the writer against write_gates.json, arm64-darwin ==\n" \
                   "compared: 10 gates\n" \
                   "guard: nothing moved\n", out

      second = File.join(dir, "20261129T000000Z-somehost-abd.json")
      File.write(second, JSON.generate(run_of(write_kase("WR.base.snappy", pq: 5.0, bytes: 30_000_000),
                                              write_kase("WC.base.default", pq: 23.0))))
      out, _err, status = run_guard("--baseline", baseline, "--pins", pins, second)

      assert_equal 1, status
      assert_includes out, "  BYTES WR.base.snappy: parket's file is 30000000 bytes where the baseline has 26680000 (+12.4%; " \
                           "the tolerance is 1%)\n"
      assert_includes out, "  RATIO WR.base.snappy pq/parket: 5.00 where the baseline has 25.00 (-80.0%, worse for parket; " \
                           "the tolerance is 15%)\n"
      assert_includes out, "  PIN G0 WR.base.snappy pq/parket: 5.00 where the gate is >= 1.00 and the pin >= 17.50 (25.00 " \
                           "when it was pinned)\n"
      assert_includes out, "  GATE G1 WR.base.snappy pq/parket: 5.00 where the gate is >= 6.00 and the pin >= 17.50 (25.00 " \
                           "when it was pinned)\n"
      assert_includes out, "guard: 4 deviations\n"
      assert_includes out, "(`bundle exec rake bench:write:full\nbench:guard`)"
      assert_includes out, "`ruby benchmark/run.rb --suite write-full --only ID` runs it alone"
      assert_includes out, "takes the run as the new baseline and pins the gates from it; commit what it writes."

      # Pins without a baseline of the write cases, and the other way
      # round: what is there is compared, and the rest is said.
      out, _err, status = run_guard("--baseline", File.join(dir, "none.json"), "--pins", pins, first)

      assert_equal [2, ""], [status, out]
      File.write(File.join(dir, "read.json"), JSON.generate(Guard.baseline(run_of(kase("R1")))))
      out, _err, status = run_guard("--baseline", File.join(dir, "read.json"), "--pins", pins, first)

      assert_equal 0, status
      assert_includes out, "note: #{File.join(dir, 'read.json')} has no write cases measured on arm64-darwin: only the " \
                           "gates were compared\n"
      out, _err, status = run_guard("--baseline", baseline, "--pins", File.join(dir, "none.json"), first)

      assert_equal 0, status
      assert_includes out, "note: #{File.join(dir, 'none.json')} has no gates pinned for arm64-darwin: the gates were not compared\n"
      _out, err, status = run_guard("--baseline", File.join(dir, "read.json"), "--pins", File.join(dir, "none.json"), first)

      assert_equal 2, status
      assert_includes err, "has no write cases measured on arm64-darwin, so nothing was compared.\n"
      assert_includes err, "  bundle exec rake bench:write:full\n  bundle exec rake bench:baseline\n"
    end
  end
end
