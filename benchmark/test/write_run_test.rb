# frozen_string_literal: true

require_relative "helper"
require_relative "../write_cases"
require "parket"

# The worker's write passes, each as a process of its own under the workers'
# bundle, as `run.rb` starts them.
class WriteWorkerTest < Minitest::Test
  include BenchTest

  FAKE = File.join(__dir__, "support", "fake_writer.rb")
  # A build without the writer, whatever lib/ holds today.
  NO_WRITER = { "RUBYOPT" => "-r#{File.join(__dir__, 'support', 'no_writer.rb')}" }.freeze

  def setup
    @launcher = Bench::Launcher.new
    @out = Dir.mktmpdir
  end

  def teardown
    FileUtils.rm_rf(@out)
  end

  # Returns the worker's JSON line, having checked that it succeeded.
  def worker(impl, id, *options, gemfile: nil, env: {})
    found, command = @launcher.worker(impl, id, *options, "--out", @out, gemfile: gemfile)
    out, err, ok = @launcher.capture(found.merge(env), command)
    assert ok, err
    JSON.parse(out.lines.last)
  end

  def wfloor(*arguments)
    skip "wfloor is not built; `bundle exec rake bench:test` builds it" unless File.executable?(Bench::WFLOOR)
    out, err, status = Open3.capture3(Bench::WFLOOR, *arguments)
    assert status.success?, err
    JSON.parse(out.lines.last)
  end

  # A file of 100 rows takes parquet-ruby some 3 ms: the rep is filled with
  # as many files as make 50 ms, each written to a path of its own and
  # removed again, so the directory is empty afterwards.
  def test_a_timed_write_repeats_a_short_file_and_leaves_nothing_behind
    result = worker("parquet-ruby", "WF.tiny.snappy", "--reps", "2")
    assert_equal 'write_rows(rows.each, compression: "snappy")', result["call"]
    assert_nil result["file"]
    assert_equal 2, result["times_s"].size
    assert_operator result["inner"], :>, 1
    assert_operator result["inner"] * result["times_s"].min, :>=, 0.5 * Bench::MIN_REP_SECONDS
    assert_operator result["first_s"], :>=, result["times_s"].min, "the first file of a process is not a warm one"
    assert_operator result["bytes"], :>, 1000
    assert_equal true, result["bundler"]
    assert_match(/\A4\./, result["bigdecimal"])
    assert_empty Dir.children(@out)

    once = worker("parquet-ruby", "WF.tiny.snappy", "--reps", "2", "--warmup", "0")
    assert_equal 1, once["inner"]
    assert_equal once["times_s"].first, once["first_s"]
  end

  # The input is built before the clock and is no part of the allocations:
  # parquet-ruby allocates some 280 objects for a 100-row file, and 100
  # rows of five cells would be 400 more.
  def test_the_allocations_are_those_of_the_write_alone
    result = worker("parquet-ruby", "WF.tiny.snappy", "--reps", "1")
    assert_operator result["allocs"].first, :<, 400
    assert_operator result["allocs"].first, :>, 100
  end

  def test_the_check_reads_the_file_back_through_parket
    check = worker("parquet-ruby", "WF.tiny.snappy", "--check")
    shape = Bench::WriteData.shape("tiny")
    assert_equal Bench::WriteData.checksum(shape), check["checksum"]
    assert_equal shape.columns, check["schema"]
    assert_equal [100], check["row_group_rows"]
    assert_equal %w[snappy], check["compression"]
    assert_equal [1] * 5, check["dictionary_groups"]
    assert_equal({ "unit" => "write", "container" => "Array rows", "container_frozen" => false }, check["shape"])
    assert_match(/\Aparquet-rs version/, check["created_by"])
    assert_empty Dir.children(@out)

    kept = File.join(@out, "kept.parquet")
    again = worker("parquet-ruby", "WF.tiny.snappy", "--check", "--keep", kept)
    assert_equal check["checksum"], again["checksum"]
    assert_equal File.size(kept), again["bytes"]
    assert_equal ["kept.parquet"], Dir.children(@out)
  end

  # Columns, and a StringIO destination, read back as the same rows.
  def test_every_way_parquet_ruby_is_handed_the_rows_writes_the_same_file
    expected = Bench::WriteData.checksum(Bench::WriteData.shape("tiny"))
    assert_equal expected, worker("parquet-ruby", "WF.tiny.cols.snappy", "--check")["checksum"]
    pay = Bench::WriteData.checksum(Bench::WriteData.shape("pay20k"))
    check = worker("parquet-ruby", "WF.pay20k.snappy", "--check")
    assert_equal pay, check["checksum"]
    assert_equal [["id", "int64 not null"], ["user_id", "int32 not null"], %w[state string],
                  ["amount", "decimal(12, 2)"], %w[currency string], ["paid_at", "timestamp(us, UTC)"]], check["schema"]
  end

  # The writer does not exist: no case is pending, so that is a failure
  # of whatever case is asked for, in every pass, and no input is built to
  # find out.
  def test_a_parket_side_without_the_writer_fails
    refute Bench.find_case("WR.pay500k.snappy").pending?("parket")
    [[], ["--check"], ["--probe"], ["--spin"]].each do |mode|
      env, command = @launcher.worker("parket", "WR.pay500k.snappy", *mode, "--out", @out)
      out, err, ok = @launcher.capture(env.merge(NO_WRITER), command)
      refute ok, mode
      assert_empty out
      assert_includes err, "Parket.write is not implemented in this build (NotImplementedError)"
    end
    assert_empty Dir.children(@out)
  end

  # Only a case the matrix lists as pending may skip, and it says what
  # the matrix says it waits for in front of what the build raised.
  def test_only_a_pending_case_may_skip
    code = 'require "./benchmark/cases"; require "./benchmark/write_cases"; ' \
           'Bench.send(:remove_const, :PENDING); Bench::PENDING = [["WF.pay20k.*", "a writer (step A2)"]].freeze; ' \
           'kase = Bench.find_case("WF.pay20k.snappy"); kase.pending = %w[parket]; ' \
           'ARGV.replace(%w[parket WF.pay20k.snappy]); load "./benchmark/worker.rb"'
    env, command = @launcher.bundle("exec", RbConfig.ruby, "-Ilib", "-e", code)
    out, err, ok = @launcher.capture(env.merge(NO_WRITER), command)
    assert ok, err
    result = JSON.parse(out.lines.last)
    assert_equal "NotImplementedError: a writer (step A2): Parket.write is not implemented in this build", result["skipped"]
    assert_equal "write(like snappy) { w.append_rows(rows) }", result["call"]
    refute result.key?("times_s")
  end

  # The real writer: a case runs, its file reads back as the closed form,
  # and its conversion-only run is timed and read back as nothing.
  def test_a_case_runs_on_the_writer_of_this_build
    timed = worker("parket", "WF.tiny.snappy", "--reps", "1")
    assert_operator timed["bytes"], :>, 1000
    refute timed.key?("encoders")
    check = worker("parket", "WF.tiny.default", "--check")
    assert_equal Bench::WriteData.checksum(Bench::WriteData.shape("tiny")), check["checksum"]
    # One row group of five column chunks: encodings, bytes, bytes decompressed.
    assert_equal [5], check["chunks"].map(&:size)
    assert(check["chunks"].first.all? { |encodings, bytes, raw| encodings.include?("rle") && bytes.positive? && raw.positive? })
    %w[WF.tiny.conv WF.tiny.cols.conv].each do |id|
      conversion = worker("parket", id, "--reps", "1")
      assert_operator conversion["times_s"].first, :>, 0, id
      refute worker("parket", id, "--check").key?("checksum"), id
    end
    assert_empty Dir.children(@out)
  end

  # Buffers, as `Column#to_buffer` hands them out, built a batch at a
  # time: what a WT case is given, and what it reads back as.
  def test_the_buffers_of_a_wt_case_are_packed_from_the_closed_form
    shape = Bench::WriteData.shape("numeric").dup.tap { |copy| copy.rows = 70_000 }
    buffers = Bench::ParketWrites.packed(shape, @out)
    assert_equal [Parket::Buffer] * 3, buffers.map(&:class)
    assert_equal [70_000] * 3, buffers.map(&:size)
    assert_equal Bench::WriteData.column(shape, 2, 65_530, 65_540), buffers[2].to_a[65_530, 10]
    assert_empty Dir.children(@out), "the file the buffers were read from is gone"
    path = File.join(@out, "x.parquet")
    Bench::ParketWrites.buffers(Bench::WriteSpec.new(kind: "WT", shape: "numeric", run: "default")).run.call(path, buffers)
    assert_equal Bench::WriteData.checksum(shape), Bench.read_back(path)[:checksum]
  end

  def test_the_probe_reports_the_ticker_and_the_spin_what_a_busy_thread_lost
    probe = worker("parquet-ruby", "WF.pay20k.snappy", "--probe")
    assert_kind_of Hash, probe["gvl"]
    assert_operator probe["bytes"], :>, 100_000
    # The peak of the process from the kernel's own count, where it keeps
    # one a process can read (Linux): counted from the start of the
    # write, and so no less than what the process held then.
    assert_equal File.readable?("/proc/self/status"), probe.key?("rss_peak_kb")
    assert_operator probe["rss_peak_kb"], :>=, probe["rss_loaded_kb"] if probe.key?("rss_peak_kb")
    spin = worker("parquet-ruby", "WF.pay20k.snappy", "--spin")["spin"]
    assert_equal %w[elapsed_s lost_s samples spins spins_per_s_alone], spin.keys.sort
    assert_operator spin["spins_per_s_alone"], :>, 1_000_000
    # Several writes, each measured alone, and the median of each number.
    assert_equal Bench::SPIN_WRITES, spin["samples"].size
    spin["samples"].each { |sample| assert_operator sample["lost_s"], :<=, sample["elapsed_s"] }
    assert_equal spin["samples"].map { |sample| sample["lost_s"] }.sort[Bench::SPIN_WRITES / 2], spin["lost_s"]
    # Beside a busy thread the probe is the spin: the ticker would measure
    # that thread.
    contended = Bench.find_case("WB.WR.pay500k.snappy")
    assert contended.contended
    # Neither measured Ruby code: no gate holds parquet-ruby to it.
    refute probe.key?("gvl_ruby")
    refute probe.key?("time_slice_ms")
  end

  # The gates that are stated against Ruby code (G6) read it from the
  # probe of the case itself: the ticker beside a Ruby loop that runs as
  # long as the write did, and the time slice of the platform.
  def test_the_probe_of_a_case_held_to_ruby_code_measures_ruby_code_too
    wide = Bench.find_case("WR.wide.default")
    assert Bench.against_ruby?(wide, "parket")
    refute Bench.against_ruby?(wide, "parquet-ruby")
    refute Bench.against_ruby?(Bench.find_case("WR.wide.default.t0"), "parket"), "threads: 0 holds the GVL by design"
    refute Bench.against_ruby?(Bench.find_case("WR.wide.conv"), "parket")
    refute Bench.against_ruby?(Bench.find_case("WR.base.default"), "parket")
    refute Bench.against_ruby?(Bench.find_case("R1"), "parket")
    %w[WB.WR.pay500k.snappy WB.WC.base.default WB.WT.numeric20m.default WB.WT.numeric20m.b64k.default].each do |id|
      assert Bench.against_ruby?(Bench.find_case(id), "parket"), id
    end

    probe = worker("parket", "WR.wide.default", "--probe")
    write, ruby = probe.values_at("gvl", "gvl_ruby")
    # The loop ran as long as the write, and never waits: the ticker saw
    # all of it, or a time slice of it.
    assert_in_delta write["elapsed_s"], ruby["elapsed_s"], 0.005
    assert_operator ruby["max_stall_ms"], :>=, [ruby["elapsed_s"] * 1000, 90].min * 0.9
    # 100 ms on x86_64-linux, some 118 ms on arm64-darwin.
    assert_includes 95.0..150.0, probe["time_slice_ms"]
    spin = worker("parket", "WF.tiny.snappy", "--spin")
    refute spin.key?("time_slice_ms"), "only a case beside a busy thread"
  end

  def test_the_time_slice_is_the_shortest_whole_slice_the_ticker_waited
    gaps = Bench.ticker_gaps { Bench.busy(0.25) }
    assert_operator gaps.size, :>=, 2
    assert_in_delta 250, gaps.sum, 30
    slice = Bench.time_slice_ms
    assert_includes 95.0..150.0, slice
    started = Bench.now
    Bench.busy(0.02)
    assert_in_delta 0.02, Bench.now - started, 0.01
  end

  # `--digest` reads any file back as the check does. A file of other rows
  # has another checksum, and one of another shape another schema.
  def test_a_digest_tells_a_wrong_file_from_the_right_one
    shape = Bench::WriteData.shape("tiny")
    right = File.join(@out, "right.parquet")
    short = File.join(@out, "short.parquet")
    other = File.join(@out, "other.parquet")
    wfloor("--shape", "tiny", "--run", "like", "--keep", right)
    wfloor("--shape", "tiny", "--rows", "99", "--run", "like", "--keep", short)
    wfloor("--shape", "pay20k", "--rows", "100", "--run", "like", "--keep", other)
    digest = ->(path) { worker("parket", "WF.tiny.snappy", "--digest", path) }
    assert_equal [Bench::WriteData.checksum(shape), shape.columns], digest.call(right).values_at("checksum", "schema")
    refute_equal Bench::WriteData.checksum(shape), digest.call(short)["checksum"]
    assert_equal [99], digest.call(short)["row_group_rows"]
    refute_equal shape.columns, digest.call(other)["schema"]
    assert_equal %w[other.parquet right.parquet short.parquet], Dir.children(@out).sort, "a digest writes nothing"
  end

  def test_a_bd3_case_runs_under_bigdecimal_3
    result = worker("parquet-ruby", "WF.tiny.snappy", "--reps", "1", "--warmup", "0", gemfile: "bigdecimal3")
    assert_match(/\A3\.3\./, result["bigdecimal"])
    assert_match(/\A4\./, worker("parquet-ruby", "WF.tiny.snappy", "--reps", "1", "--warmup", "0")["bigdecimal"])
  end

  # With a stand-in for `Parket.write`, every way a parket side appends
  # (rows, `<<`, slices, Hash rows, columns, a stream, a StringIO, a File)
  # writes the file the closed form describes.
  def test_every_parket_side_calls_the_planned_api
    env = { "RUBYOPT" => "-r#{FAKE}" }
    expected = Bench::WriteData.checksum(Bench::WriteData.shape("tiny"))
    %w[WF.tiny.snappy WF.tiny.cols.snappy WF.tiny.default.t0].each do |id|
      check = worker("parket", id, "--check", env: env)
      assert_equal expected, check["checksum"], id
      refute check.key?("skipped")
    end
    timed = worker("parket", "WF.tiny.snappy", "--reps", "1", env: env)
    assert_operator timed["bytes"], :>, 1000
    # No file is left by a conversion-only run, and none is looked for.
    conversion = worker("parket", "WF.tiny.conv", "--reps", "1", "--warmup", "0", env: env)
    assert_nil conversion["bytes"]
    assert_equal 1, conversion["times_s"].size
  end
end

# The appends of `ParketWrites`, against a writer that records them.
class ParketWritesTest < Minitest::Test
  # What `Parket.write` is called with, and what its block appends.
  class Recorder
    attr_reader :calls, :rows

    def initialize
      @calls = []
      @rows = []
    end

    def <<(row)
      @calls << :<<
      @rows << row
      self
    end

    def append_rows(rows)
      @calls << :append_rows
      @rows.concat(rows)
      self
    end

    def append_batch(columns)
      @calls << :append_batch
      @rows.concat(columns.transpose)
      self
    end

    def abort
      @calls << :abort
      nil
    end
  end

  def setup
    @recorder = recorder = Recorder.new
    @written = written = []
    @stand_in = Module.new do
      define_method(:write) do |destination, **options, &block|
        written << [destination, options]
        block.call(recorder)
        :file
      end
      define_method(:_write_tuning) do |**options|
        written << [:tuning, options]
        { handoff_rows: 16_384 }
      end
    end
    Parket.singleton_class.prepend(@stand_in)
  end

  # Prepended modules cannot be taken off again; their methods can.
  def teardown
    @stand_in.send(:remove_method, :write)
    @stand_in.send(:remove_method, :_write_tuning)
  end

  def spec(shape = "tiny", run = "like")
    Bench::WriteSpec.new(kind: "WR", shape: shape, run: run, codec: ("snappy" if run == "like"))
  end

  def test_the_stand_in_counts_as_a_writer
    assert_nil Bench.need_writer!
  end

  def test_each_append_shape_hands_over_the_rows_it_was_given
    data = Bench::WriteData
    shape = data.shape("tiny")
    rows = data.rows(shape)
    pk = Bench::ParketWrites
    { pk.rows(spec) => [rows, [:append_rows]], pk.each_row(spec) => [rows, [:<<] * 100],
      pk.row_slices(spec) => [rows, [:append_rows]], pk.batches(spec) => [data.batches(shape), [:append_batch]],
      pk.stream(spec) => [nil, [:<<] * 100] }.each do |scan, (input, calls)|
      @recorder.calls.clear
      @recorder.rows.clear
      @written.clear
      assert_equal :file, scan.run.call("/tmp/x.parquet", input)
      assert_equal calls, @recorder.calls, scan.call
      assert_equal rows, @recorder.rows, scan.call
      destination, options = @written.first
      assert_equal "/tmp/x.parquet", destination
      assert_equal data.schema(shape), options[:schema]
      assert_equal [:snappy, true, false, 1 << 40, 1 << 40],
                   options.values_at(:compression, :dictionary, :delta, :row_group_rows, :row_group_bytes)
    end
  end

  def test_hash_rows_go_in_as_hashes_with_the_keys_of_the_case
    shape = Bench::WriteData.shape("tiny")
    %i[sym str fresh].each do |keys|
      @recorder.rows.clear
      hashes = Bench::WriteData.hashes(shape, keys)
      Bench::ParketWrites.hashes(spec, keys).run.call("/tmp/x.parquet", hashes)
      assert_same hashes.first, @recorder.rows.first
      assert_equal keys == :sym ? Symbol : String, @recorder.rows.first.keys.first.class
    end
  end

  def test_a_default_run_passes_no_option_and_threads_only_where_the_case_names_them
    rows = Bench::WriteData.rows(Bench::WriteData.shape("tiny"))
    Bench::ParketWrites.rows(spec("tiny", "default")).run.call("/tmp/x.parquet", rows)
    Bench::ParketWrites.rows(spec("tiny", "default"), 0).run.call("/tmp/x.parquet", rows)
    assert_equal [[:schema], %i[schema threads]], @written.map { |_destination, options| options.keys }
    assert_equal 0, @written.last.last[:threads]
  end

  def test_an_io_destination_is_handed_to_the_writer
    rows = Bench::WriteData.rows(Bench::WriteData.shape("tiny"))
    io = Bench::ParketWrites.to_stringio(spec).run.call("/unused", rows)
    assert_instance_of StringIO, io
    assert_same io, @written.first.first
    Dir.mktmpdir do |dir|
      Bench::ParketWrites.to_file(spec).run.call(File.join(dir, "x.parquet"), rows)
      assert_instance_of File, @written.last.first
      assert_equal File.join(dir, "x.parquet"), @written.last.first.path
    end
  end

  def test_a_conversion_only_run_switches_the_encoders_off_first
    rows = Bench::WriteData.rows(Bench::WriteData.shape("tiny"))
    Bench::ParketWrites.conversion_only(Bench::ParketWrites.rows(spec)).run.call("/tmp/x.parquet", rows)
    assert_equal [:tuning, { encode: false }], @written.first
    assert_equal "/tmp/x.parquet", @written.last.first
    assert_equal 100, @recorder.rows.size
  end

  # A `.slow` case: the pause of the sink is set before the writer opens.
  def test_a_slow_sink_run_sets_the_pause_first
    rows = Bench::WriteData.rows(Bench::WriteData.shape("tiny"))
    scan = Bench::ParketWrites.slow_sink(Bench::ParketWrites.rows(spec("tiny", "default")), 40)
    assert_equal "write { w.append_rows(rows) }, _write_tuning(sink_delay: 40)", scan.call
    scan.run.call("/tmp/x.parquet", rows)
    assert_equal [:tuning, { sink_delay: 40 }], @written.first
    assert_equal "/tmp/x.parquet", @written.last.first
    assert_equal 100, @recorder.rows.size
  end

  # A stream on four times the rows builds four times the rows.
  def test_a_scaled_stream_appends_the_rows_of_its_case
    write = Bench::WriteSpec.new(kind: "WS", shape: "tiny", run: "default", scale: 4)
    Bench::ParketWrites.stream(write).run.call("/tmp/x.parquet", nil)
    assert_equal 400, @recorder.rows.size
    assert_equal [399, 99, 199.5, "user-399", "epsilon"], @recorder.rows.last
  end
end

# benchmark/run.rb on write cases, end to end.
class WriteRunTest < Minitest::Test
  include BenchTest

  FAST = %w[--suite write-full --rounds 1 --reps 1 --warmup 0].freeze
  FAKE = WriteWorkerTest::FAKE

  # As `run_harness`, in an environment that also holds +env+. RUBYOPT is
  # given twice: Bundler hands its children the value it saved when it was
  # loaded, which for a test under `bundle exec` is not this one.
  def run_writes(dir, *arguments, env: {})
    env = env.merge("BUNDLER_ORIG_RUBYOPT" => env["RUBYOPT"]) if env.key?("RUBYOPT")
    results = File.join(dir, "results")
    out, err, status = Open3.capture3(env, RbConfig.ruby, RUN, *FAST, *arguments, "--results", results,
                                      "--out", File.join(dir, "out"), chdir: ROOT)
    written = Dir[File.join(results, "*.json")]
    [out, err, status, written.empty? ? nil : JSON.parse(File.read(written.first))]
  end

  def results_of(kase, impl)
    kase["results"].find { |result| result["impl"] == impl }
  end

  # parquet-ruby and the floor alone, as `--impls` asks: the run is sound,
  # and parket's columns are empty.
  def test_a_write_case_runs_with_parquet_ruby_and_the_floor_alone
    Dir.mktmpdir do |dir|
      out, err, status, result = run_writes(dir, "--only", "WF.pay20k.snappy,WF.pay20k.default,WF.pay20k.conv",
                                            "--impls", "parquet-ruby,floor")
      assert status.success?, err + out
      assert_equal true, result["sound"]
      assert_empty result["failures"]
      like, default, conversion = result["cases"]
      assert_equal [true, "WF", "pay20k", "like", "snappy"], [like["writes"], *like["write"].values_at("kind", "shape", "run", "codec")]

      assert_nil results_of(like, "parket")
      assert_empty conversion["results"]
      assert_match(/^WF\.pay20k\.snappy +a 20,000-row file, append_rows, snappy +- +\d/, out)
      refute_includes out, "not implemented"
      assert_includes out, "== No failed worker, no wrong or differing checksum"

      pq = results_of(like, "parquet-ruby")
      assert_equal %w[ok ok], pq.values_at("status", "check")
      assert_equal like["expected_checksum"], pq["checksum"]
      assert_equal [20_000], pq["row_group_rows"]
      assert_operator pq["bytes"], :>, 1000
      assert_kind_of Hash, pq["gvl"]

      # The floor: under parket's threads and on one, each file read back.
      threads = Bench.default_threads
      assert_equal [["like.snappy", threads, "ok"], ["like.snappy", 0, "ok"]],
                   like["floors"].map { |floor| floor.values_at("case", "threads", "check") }
      assert_equal %w[one fixed], like["floors"].first.values_at("layout", "policy")
      assert_equal %w[rule sampled], default["floors"].first.values_at("layout", "policy")
      assert_equal [[20_000]] * 2, like["floors"].map { |floor| floor["row_group_rows"] }
      assert_nil like["write"]["floor_layout_from"]
      assert_operator like["ratios"]["parquet_ruby_x_floor"], :>, 2
      assert_operator like["ratios"]["parquet_ruby_bytes_over_floor"], :>, 1
      # parquet-ruby told nothing is its snappy case.
      assert_equal "WF.pay20k.snappy", default["ratios"]["parquet_ruby_from"]
      assert_operator default["ratios"]["parquet_ruby_x_floor"], :>, 2
      assert_empty Dir.children(File.join(dir, "out")), "every file was removed"
    end
  end

  # A case of parquet-ruby alone: its row groups are of no one size, so
  # the floor copies them from the file it wrote.
  def test_the_floor_of_a_parquet_ruby_case_copies_parquet_ruby_s_file
    Dir.mktmpdir do |dir|
      out, err, status, result = run_writes(dir, "--only", "WR.pay500k.pq8m", "--impls", "parquet-ruby,floor")
      assert status.success?, err + out
      kase = result["cases"].first
      assert_equal "parquet-ruby", kase["write"]["floor_layout_from"]
      pq = results_of(kase, "parquet-ruby")
      assert_operator pq["row_group_rows"].size, :>, 4
      assert_equal [pq["row_group_rows"]] * 2, kase["floors"].map { |floor| floor["row_group_rows"] }
      assert_equal %w[like copied], kase["floors"].first.values_at("layout", "policy")
      assert_in_delta 1.0, kase["ratios"]["parquet_ruby_bytes_over_floor"], 0.02
    end
  end

  # With a stand-in for the writer the parket side runs: its file gives the
  # floor its layout, it is checked against the closed form, and the
  # ratios of the report are there.
  def test_a_parket_side_that_runs_is_checked_copied_by_the_floor_and_compared
    Dir.mktmpdir do |dir|
      out, err, status, result = run_writes(dir, "--only", "WF.tiny.snappy,WF.tiny.snappy.t0,WF.tiny.default,WF.tiny.conv",
                                            env: { "RUBYOPT" => "-r#{FAKE}" })
      assert status.success?, err + out
      assert_equal true, result["sound"]
      like, serial, default, conversion = result["cases"]
      parket = results_of(like, "parket")
      assert_equal %w[ok ok], parket.values_at("status", "check")
      assert_equal like["expected_checksum"], parket["checksum"]
      assert_equal "like-for-like", like["group"]
      assert_operator like["ratios"]["parquet_ruby_over_parket"], :>, 0
      assert_operator like["ratios"]["parket_x_floor"], :>, 1
      assert_in_delta 1.0, like["ratios"]["parket_bytes_over_parquet_ruby"], 0.01
      # The floor wrote like parket's file, in the like run and in the
      # default run, where the stand-in's file is zstd with dictionaries.
      [like, serial, default].each do |kase|
        assert_equal "parket", kase["write"]["floor_layout_from"], kase["id"]
        assert_equal %w[like copied], kase["floors"].first.values_at("layout", "policy"), kase["id"]
        assert_equal "ok", kase["floors"].first["check"], kase["id"]
      end
      assert_equal %w[zstd], results_of(default, "parket")["compression"]
      # threads: 0 against its conversion-only run plus the serial floor.
      assert_equal "ok", results_of(conversion, "parket")["status"]
      assert_nil results_of(conversion, "parket")["check"]
      assert_operator serial["ratios"]["parket_x_conversion_plus_floor"], :>, 0
      assert_includes out, "== Writing: parket against its own conversion plus the serial floor =="
      refute_includes out, "NOT PENDING"
      refute_includes out, "== Decode threads"
      refute_includes out, "not implemented"
      # The floor names the writer it stands for, as parket's file does.
      assert_equal parket["created_by"], result.dig("stamp", "params", "floor_created_by")
      assert_equal parket["created_by"], like["floors"].first["created_by"]
      assert_includes out, "== Writing: parket's files against the floor's, chunk by chunk =="
      assert_includes out, "== Writing: the gates (specification section 5), from the ratios of this run =="
      assert_match(/^  G0t: \d of 1 pass/, out)
      assert_empty Dir.children(File.join(dir, "out"))
    end
  end

  # A launcher whose probe passes print what it is told to and peak
  # where it is told to, in KiB.
  class Probes
    attr_reader :started

    def initialize(samples)
      @samples = samples
      @started = 0
    end

    def worker(*) = [{}, %w[probe]]

    def measure(_env, _command)
      stall, loaded, peak = @samples.fetch(@started)
      @started += 1
      [JSON.generate("gvl" => { "max_stall_ms" => stall, "ticks" => @started }, "rss_loaded_kb" => loaded), "", true, peak]
    end
  end

  # The probe pass of a case whose memory or stall a gate holds runs in
  # several processes: the median peak with what that process held before
  # the write, and the ticker of the process with the longest stall.
  def test_a_gated_probe_is_the_median_peak_and_the_longest_stall_of_several_processes
    samples = [[5.0, 100, 900], [17.0, 110, 500], [6.0, 120, 700], [9.0, 130, 600], [8.0, 140, 800]]
    probed = lambda do |id|
      launcher = Probes.new(samples)
      options = Bench::Run::Options.new(suite: :"write-full", only: [id], data_dir: Bench::DATA_DIR, out_dir: Dir.tmpdir)
      run = Bench::Run.new(options, launcher)
      [run.send(:probed, Bench.find_case(id), "parket", ["parket", id]), launcher.started]
    end
    found, started = probed.call("WT.numeric20m.snappy")
    assert_equal Bench::PROBES, started
    assert_equal [700, 120, 17.0, 2], [found["rss_kb"], found["rss_loaded_kb"], found["gvl"]["max_stall_ms"], found["gvl"]["ticks"]]
    assert_equal [[900, 500, 700, 600, 800], [5.0, 17.0, 6.0, 9.0, 8.0]], found.values_at("rss_kb_seen", "stalls_ms_seen")
    # Any other case: one process, and nothing but its own numbers.
    found, started = probed.call("WR.base.snappy")
    assert_equal 1, started
    assert_equal [900, 100, 5.0], [found["rss_kb"], found["rss_loaded_kb"], found["gvl"]["max_stall_ms"]]
    refute found.key?("rss_kb_seen")
    gated = Bench.write_cases.select { |kase| kase.write.probes }.map(&:id)
    %w[WS.base.snappy WS.base.pq8m WS.pay500k.default WS.base.default.x4 WT.numeric.default WT.numeric.default.slow.x4
       WT.numeric20m.default.t8].each { |id| assert_includes gated, id }
    %w[WR.base.snappy WS.base.conv WB.WT.numeric20m.snappy WT.numeric.snappy WT.numeric20m.conv].each { |id| refute_includes gated, id }
    # The small batches of buffers: their stall is shown beside that of
    # the whole columns, from as many processes.
    %w[WT.numeric20m.b64k.snappy WT.numeric20m.b64k.default].each { |id| assert_includes gated, id }
    refute_includes gated, "WB.WT.numeric20m.b64k.default"
  end

  # A launcher whose probe passes print the lines it is given.
  class Lines
    def initialize(lines)
      @lines = lines.each
    end

    def worker(*) = [{}, %w[probe]]

    def measure(_env, _command) = [JSON.generate(@lines.next), "", true, 900]
  end

  # What a probe measured of Ruby code goes with the stall it is compared
  # with: the loop of the process with the longest stall, and the least
  # time slice any of them read, which is the one nothing else lengthened.
  def test_a_probe_keeps_what_it_measured_of_ruby_code
    probed = lambda do |id, lines|
      options = Bench::Run::Options.new(suite: :"write-full", only: [id], data_dir: Bench::DATA_DIR, out_dir: Dir.tmpdir)
      Bench::Run.new(options, Lines.new(lines)).send(:probed, Bench.find_case(id), "parket", ["parket", id])
    end
    line = ->(stall, ruby, slice) { { "gvl" => { "max_stall_ms" => stall }, "gvl_ruby" => { "max_stall_ms" => ruby }, "time_slice_ms" => slice } }
    found = probed.call("WR.wide.default", [line.call(40.0, 41.0, 100.6)])
    assert_equal [40.0, 41.0, 100.6], [found["gvl"]["max_stall_ms"], found["gvl_ruby"]["max_stall_ms"], found["time_slice_ms"]]
    lines = [line.call(5.0, 50.0, 119.0), line.call(17.0, 51.0, 117.2), line.call(6.0, 52.0, 131.0),
             line.call(9.0, 53.0, 118.0), line.call(8.0, 54.0, 117.9)]
    found = probed.call("WT.numeric20m.snappy", lines)
    assert_equal [17.0, 51.0, 117.2], [found["gvl"]["max_stall_ms"], found["gvl_ruby"]["max_stall_ms"], found["time_slice_ms"]]
    # Beside a busy thread there is no ticker, and the slice all the same.
    found = probed.call("WB.WC.base.snappy", [{ "spin" => { "lost_s" => 0.1 }, "time_slice_ms" => 100.4 }])
    assert_equal [nil, { "lost_s" => 0.1 }, 100.4], found.values_at("gvl", "spin", "time_slice_ms")
    refute found.key?("gvl_ruby")
    # A case no gate holds to Ruby code has neither.
    found = probed.call("WR.base.snappy", [{ "gvl" => { "max_stall_ms" => 60.0 } }])
    refute found.key?("gvl_ruby")
    refute found.key?("time_slice_ms")
  end

  # `--own-layout`: the floor keeps to its own reading of the rules, so
  # that parket's row groups, encodings and file size are held against it
  # instead of being copied. The stand-in writes one row group of 100
  # rows, as the rule does, but a dictionary in every column where the
  # rule picks DELTA_BINARY_PACKED for the integers and PLAIN for the
  # floats: the run says which chunks, and is not sound. Its file is
  # larger than the floor's too, which is noted.
  def test_own_layout_holds_parket_s_file_against_the_floor_s_rules
    Dir.mktmpdir do |dir|
      out, err, status, result = run_writes(dir, "--only", "WF.tiny.default", "--impls", "parket,floor", "--own-layout",
                                            env: { "RUBYOPT" => "-r#{FAKE}" })
      assert_equal 1, status.exitstatus, err + out
      assert_equal false, result["sound"]
      assert_equal 1, result["failures"].size
      assert_match(/\Aparket WF\.tiny\.default: 3 of its 5 column chunks are not encoded as the floor's, whose encodings were chosen by its own reading of the rules; the first: row group 0, column id: plain\+rle\+rle_dictionary in \d+ bytes \(\d+ decompressed\) against the floor's delta_binary_packed\+rle in \d+ \(\d+\)\z/,
                   result["failures"].first)
      assert_match(/^WF\.tiny\.default +5 +2 +\d +\d+ +row group 0, column id: /, out)
      kase = result["cases"].first
      assert_equal true, result.dig("stamp", "params", "own_layout")
      assert_nil kase["write"]["floor_layout_from"]
      assert_equal %w[rule sampled], kase["floors"].first.values_at("layout", "policy")
      assert_equal "ok", results_of(kase, "parket")["check"]
      assert_operator kase["ratios"]["parket_bytes_over_floor"], :>, 1.01
      assert_includes out, "  BYTES OVER FLOOR WF.tiny.default: parket's file is"
      assert_includes out, "`wfloor`'s own reading of parket's rules (default): as --own-layout asks."
      # The floor is told nothing of the file: it names the writer as the
      # specification has it.
      assert_match(/\Aparket version \S+ \(parquet-rs version \d+\.\d+\.\d+\)\z/,
                   result.dig("stamp", "params", "floor_created_by"))
      assert_includes out, "Against the floor's own reading of the writer's rules (--own-layout)"
    end
  end

  # One cell of parket's file is not the one it was given: the check pass
  # reads the file back, the run fails, and the report says which.
  def test_a_file_that_holds_other_rows_fails_the_run
    Dir.mktmpdir do |dir|
      out, _err, status, result = run_writes(dir, "--only", "WF.tiny.snappy", "--impls", "parket,floor",
                                             env: { "RUBYOPT" => "-r#{FAKE}", "FAKE_WRITER_CORRUPT" => "1" })
      assert_equal 1, status.exitstatus
      assert_equal false, result["sound"]
      parket = results_of(result["cases"].first, "parket")
      assert_equal "WRONG", parket["check"]
      assert_includes out, "  WRONG CHECKSUM WF.tiny.snappy parket: #{parket['checksum']}, the closed form gives " \
                           "#{result['cases'].first['expected_checksum']}"
    end
  end

  def test_the_list_names_the_floor_of_each_write_case
    out, err, status = Open3.capture3(RbConfig.ruby, RUN, "--suite", "write", "--list", chdir: ROOT)
    assert status.success?, err
    assert_match(/^WR\.base\.snappy +base +write\(like snappy\) \{ w\.append_rows\(rows\) \} +write_rows\(rows\.each, compression: "snappy"\) +like\.snappy, threads #{Bench.default_threads} \/ like\.snappy, threads 0$/, out)
    assert_match(/^WS\.base\.enum +base +Enumerator\.new/, out)
    assert_equal Bench.cases_for(:write).size + 1, out.lines.size
  end

  def test_the_floor_of_the_write_cases_is_built_where_the_tools_are
    assert_equal File.join(Bench::ROOT, "target", "bench", "release", "wfloor"), Bench::WFLOOR
    assert_equal File.join(Bench::DATA_DIR, "out"), Bench::OUT_DIR
  end
end

# `run.rb --setup`, which `rake bench:bundle` runs: both bundles.
class WriteSetupTest < Minitest::Test
  # A launcher whose bundles are installed or not, as +installed+ says by
  # Gemfile name, and that records what it was asked to run.
  class Launcher
    attr_reader :ran

    def initialize(installed)
      @installed = installed
      @ran = []
    end

    def bundle(*command, gemfile: nil)
      [{ gemfile: Bench::GEMFILES.fetch(gemfile) }, command]
    end

    def capture(env, _command)
      ["", "", @installed.fetch(env[:gemfile])]
    end

    def system(env, command)
      @ran << [env[:gemfile], command]
      true
    end
  end

  def test_setup_installs_the_bundle_that_is_missing_and_only_that
    launcher = Launcher.new("Gemfile" => true, "Gemfile.bigdecimal3" => false)
    out, = capture_io { assert Bench.setup(launcher) }
    assert_equal [["Gemfile.bigdecimal3", ["install"]]], launcher.ran
    assert_includes out, "the benchmark bundle of benchmark/Gemfile is installed in benchmark/vendor/bundle"
    assert_includes out, "installing the benchmark bundle of benchmark/Gemfile.bigdecimal3 into benchmark/vendor/bundle"

    both = Launcher.new("Gemfile" => false, "Gemfile.bigdecimal3" => false)
    capture_io { assert Bench.setup(both) }
    assert_equal %w[Gemfile Gemfile.bigdecimal3], both.ran.map(&:first)
  end

  def test_both_bundles_are_installed_here
    launcher = Bench::Launcher.new
    Bench::GEMFILES.each_key do |name|
      assert launcher.capture(*launcher.bundle("check", gemfile: name)).last, "bundle #{name.inspect}"
    end
  end
end

# What the report concludes from the results of write cases, written out by
# hand. Nothing here starts a process.
class WriteReportTest < Minitest::Test
  OPTIONS = Bench::Run::Options.new(suite: :"write-full", rounds: 1, reps: 1, warmup: 1, only: nil,
                                    impls: %w[parket parquet-ruby ruby floor])
  STAMP = { started_at: "2026-11-29T00:00:00Z", host: "host", os: "os", cpu: { model: "cpu", logical: 1 },
            loadavg_before: [0.0], loadavg_after: [0.0], ruby: "ruby", git: { sha: "abc", dirty: false },
            rustc: "rustc", crates: { "parquet" => "60.2.0" }, parquet_ruby: nil }.freeze
  SCHEMA = Bench::WriteData.shape("base").columns
  SUM = "2000000:6bd7f100.29bfa800.a0838b0d.67d1aa82.ab3f2d80"

  def timed(seconds, bytes: 26_000_000)
    round = { "times_s" => [seconds], "inner" => 1, "allocs" => [2_000_000.0], "gc_count" => [0], "gc_major" => [0],
              "gc_ms" => [0], "impl_version" => "0.9.0", "ruby" => "ruby", "yjit" => true, "bundler" => true,
              "heap_live_slots" => 66_000, "heap_available_slots" => 81_000, "bytes" => bytes, "first_s" => seconds * 1.1 }
    { status: "ok", rounds: [round], rss_kb: [nil] }
  end

  # The check of a file: +overrides+ replace what a like run of the base
  # shape under snappy reads back as.
  def check(**overrides)
    { "checksum" => SUM, "schema" => SCHEMA, "row_group_rows" => [2_000_000], "compression" => %w[snappy],
      "dictionary_groups" => [1] * 5, "bytes" => 26_000_000, "created_by" => "parquet-rs version 58.3.0",
      "shape" => { "unit" => "write", "container" => "Array rows", "container_frozen" => false },
      "gvl" => { "ticks" => 9, "elapsed_s" => 2.0, "max_stall_ms" => 140.0 }, "rss_loaded_kb" => 300_000,
      "rss_kb" => 500_000 }.merge(overrides.transform_keys(&:to_s))
  end

  def floor(seconds, threads, bytes: 25_900_000, row_groups: [2_000_000])
    round = { "times_s" => [seconds], "inner" => 1, "threads" => [threads, 1].max, "workers" => threads, "tasks" => 5,
              "handoffs" => 123, "layout" => "one", "policy" => "fixed", "rows" => 2_000_000, "row_groups" => row_groups,
              "bytes" => bytes, "columns" => [], "first_s" => seconds }
    { status: "ok", rounds: [round], rss_kb: [nil] }
  end

  # WR.base.snappy with parquet-ruby and both floors measured; the blocks'
  # overrides say what went wrong.
  def report(checks: {}, floors: {}, floor_checks: {}, timed: {}, ids: %w[WR.base.snappy])
    cases = ids.map { |id| Bench.find_case(id) }
    results = {
      timed: { %w[parquet-ruby WR.base.snappy] => timed(2.0) }.merge(timed),
      checks: { %w[parquet-ruby WR.base.snappy] => check }.merge(checks),
      floors: { ["base", "like.snappy", 4, nil] => floor(0.05, 4), ["base", "like.snappy", 0, nil] => floor(0.14, 0) }.merge(floors),
      floor_checks: { ["base", "like.snappy", nil, nil] => { "checksum" => SUM, "schema" => SCHEMA } }.merge(floor_checks),
      layouts: {}, failures: [],
      # A run that leaves no file has nothing to be read back as.
      expected: ids.to_h { |id| [id, (SUM unless Bench.find_case(id).write.conversion)] }
    }
    Bench::Report.new(cases, results, STAMP, OPTIONS)
  end

  def printed(report)
    capture_io { report.print }.first
  end

  def test_a_checked_write_is_sound_and_its_ratios_are_those_to_the_two_floors
    report = report()
    assert_empty report.failures
    assert report.sound?
    text = printed(report)
    assert_match(/^WR\.base\.snappy +append_rows\(rows\), snappy +- +2000\.0 +50\.00 +140\.0 +40\.00 +14\.29$/, text)
    assert_match(/^WR\.base\.snappy +like snappy +- +26,000,000 +25,900,000 +1\.00 +- +1 +1 +one, fixed$/, text)
    assert_match(/^WR\.base\.snappy +parquet-ruby +2000\.0 +2200\.0 +488\.3 +195\.3 +2000000 +140\.0 +9 +1991$/, text)
    assert_includes text, "parquet-ruby's files say `parquet-rs version 58.3.0`; parket and the floor link parquet 60.2.0."
    refute_includes text, "cannot be handed"
  end

  # Whether or not parket ran: the report of a case in which parquet-ruby
  # is handed something else says what.
  def test_the_report_says_where_parquet_ruby_is_handed_something_else
    ids = %w[WT.temporal.snappy WR.payrails.snappy WH.base.sym.snappy]
    report = report(ids: ids, timed: ids.to_h { |id| [["parquet-ruby", id], timed(1.0)] }, checks: {}, floors: {})
    text = printed(report)
    assert_includes text, "    Array columns, dates as Times (parquet-ruby refuses a Date) where parket is given " \
                          "Parket::Buffer columns: WT.temporal.snappy"
    assert_includes text, "    Array rows, paid_at through #utc as they are handed over (parquet-ruby refuses a TimeWithZone) " \
                          "where parket is given Array rows: WR.payrails.snappy"
    assert_includes text, "    Array rows from hashes.lazy.map(&:values) where parket is given Hash rows, Symbol keys: " \
                          "WH.base.sym.snappy"
  end

  def test_a_file_with_another_schema_is_unsound
    other = SCHEMA.map(&:dup).tap { |columns| columns[1][1] = "int64" }
    report = report(checks: { %w[parquet-ruby WR.base.snappy] => check(schema: other) })
    refute report.sound?
    assert_equal ["parquet-ruby WR.base.snappy: the file reads back with another schema than the case declares: " \
                  "age int64 for age int32"], report.failures
    assert_includes printed(report), "  FAILED parquet-ruby WR.base.snappy: the file reads back with another schema"
  end

  def test_a_wrong_file_is_a_wrong_checksum
    report = report(checks: { %w[parquet-ruby WR.base.snappy] => check(checksum: "2000000:00") })
    refute report.sound?
    assert_includes printed(report), "  WRONG CHECKSUM WR.base.snappy parquet-ruby: 2000000:00, the closed form gives #{SUM}"
  end

  # A like run compares one layout: parquet-ruby in two row groups against
  # a floor that wrote one measures two different files.
  def test_a_like_run_whose_row_groups_differ_from_the_floor_s_is_unsound
    report = report(checks: { %w[parquet-ruby WR.base.snappy] => check(row_group_rows: [1_500_000, 500_000], dictionary_groups: [2] * 5) })
    refute report.sound?
    assert_equal 1, report.failures.size
    assert_match(/\Aparquet-ruby WR\.base\.snappy: wrote row groups of 1500000, 500000 rows where the floor \(wfloor like\.snappy, threads 4\) wrote 2000000, so the two are not one layout; LIKE_ROW_GROUPS/,
                 report.failures.first)
  end

  # parquet-ruby cuts by the bytes it holds, and the cut moves by a row or
  # two between processes: that is the same layout to any encoder.
  def test_row_groups_a_row_or_two_apart_are_one_layout
    floors = { ["base", "like.snappy", 4, nil] => floor(0.05, 4, row_groups: [1_500_000, 500_000]),
               ["base", "like.snappy", 0, nil] => floor(0.14, 0, row_groups: [1_500_000, 500_000]) }
    near = check(row_group_rows: [1_500_002, 499_998], dictionary_groups: [2] * 5)
    assert report(floors: floors, checks: { %w[parquet-ruby WR.base.snappy] => near }).sound?
    far = check(row_group_rows: [1_502_000, 498_000], dictionary_groups: [2] * 5)
    refute report(floors: floors, checks: { %w[parquet-ruby WR.base.snappy] => far }).sound?
  end

  def test_a_like_run_under_another_codec_or_without_a_dictionary_is_unsound
    report = report(checks: { %w[parquet-ruby WR.base.snappy] => check(compression: %w[zstd], dictionary_groups: [1, 1, 0, 1, 1]) })
    assert_equal ["parquet-ruby WR.base.snappy: its file is compressed with zstd, not snappy, so this is not a like run",
                  "parquet-ruby WR.base.snappy: its file has no dictionary in 1 of its 5 columns, so this is not a like run"],
                 report.failures
  end

  def test_a_floor_whose_file_is_wrong_or_was_never_read_back_is_unsound
    wrong = report(floor_checks: { ["base", "like.snappy", nil, nil] => { "checksum" => "2000000:00", "schema" => SCHEMA } })
    assert_equal ["floor base:like.snappy: its file reads back as 2000000:00, the closed form gives #{SUM}"], wrong.failures
    unread = report(floor_checks: { ["base", "like.snappy", nil, nil] => nil })
    assert_equal ["floor base:like.snappy: timed, but its file was never read back and compared with the closed form"],
                 unread.failures
  end

  def test_a_floor_that_writes_other_bytes_on_other_threads_is_unsound
    report = report(floors: { ["base", "like.snappy", 0, nil] => floor(0.14, 0, bytes: 25_900_001) })
    assert_equal ["floor base:like.snappy: wrote 25900000 and 25900001 bytes on different thread counts, which must be one file"],
                 report.failures
  end

  # parket's own row groups are compared in a default run too; parquet-ruby's
  # are not, since its side of a default run is borrowed from the like run.
  def test_a_default_run_holds_parket_to_the_floor_s_row_groups_and_not_parquet_ruby
    groups = [131_072] * 15 + [33_920]
    floors = { ["base", "default", 4, nil] => floor(0.03, 4, row_groups: groups), ["base", "default", 0, nil] => floor(0.13, 0, row_groups: groups) }
    floor_checks = { ["base", "default", nil, nil] => { "checksum" => SUM, "schema" => SCHEMA } }
    parket = check(row_group_rows: [1_000_000, 1_000_000], compression: %w[zstd])
    report = report(ids: %w[WR.base.snappy WR.base.default], floors: floors, floor_checks: floor_checks,
                    timed: { %w[parket WR.base.default] => timed(0.1) }, checks: { %w[parket WR.base.default] => parket })
    assert_equal 1, report.failures.size
    assert_match(/\Aparket WR\.base\.default: wrote row groups of 1000000, 1000000 rows where the floor \(wfloor default, threads 4\) wrote 131072, 131072, 131072, \.\.\. \(16 groups\), so the two are not one layout\z/,
                 report.failures.first)
    # Its time is set against parquet-ruby's of the snappy case.
    default = report.instance_variable_get(:@summary).last
    assert_in_delta 20.0, default[:ratios][:parquet_ruby_over_parket], 1e-9
    assert_equal "WR.base.snappy", default[:ratios][:parquet_ruby_from]
    assert_in_delta 1.0, default[:ratios][:parket_bytes_over_parquet_ruby], 1e-9
  end

  def test_a_parket_file_larger_than_the_floor_s_is_noted_and_does_not_fail_the_run
    parket = check(bytes: 27_000_000)
    report = report(timed: { %w[parket WR.base.snappy] => timed(0.1) }, checks: { %w[parket WR.base.snappy] => parket })
    assert report.sound?
    assert_includes printed(report), "  BYTES OVER FLOOR WR.base.snappy: parket's file is 1.04x the floor's"
  end

  # One row group of the base shape: per column the encodings of the
  # chunk, its bytes and its bytes decompressed.
  CHUNKS = [[[%w[plain rle rle_dictionary], 5_000_000, 6_000_000]] * 5].freeze

  # parket's side of WR.base.snappy with the chunks it wrote, against a
  # floor whose file holds +theirs+.
  def chunked(theirs, mine = CHUNKS, bytes: 25_900_000)
    floor_checks = { ["base", "like.snappy", nil, nil] => { "checksum" => SUM, "schema" => SCHEMA, "chunks" => theirs } }
    report(timed: { %w[parket WR.base.snappy] => timed(0.2) }, floor_checks: floor_checks,
           checks: { %w[parket WR.base.snappy] => check(chunks: mine, bytes: bytes) })
  end

  def test_a_file_in_the_floor_s_encodings_and_bytes_chunk_by_chunk_is_counted
    report = chunked(CHUNKS)
    assert report.sound?
    text = printed(report)
    assert_includes text, "== Writing: parket's files against the floor's, chunk by chunk =="
    assert_includes text, "1 of 1 files have every column chunk in the same encodings and the same bytes"
    assert_includes text, "Whole files, parket's bytes less the floor's: 0 in 1 file."
    refute_match(/^WR\.base\.snappy +5 +5 +/, text)
  end

  # Other bytes under the same encodings: the hand-offs fell elsewhere, or
  # the pages were cut elsewhere. Listed, and no reason to distrust the run.
  def test_a_chunk_of_other_bytes_is_listed
    theirs = [CHUNKS.first.dup.tap { |group| group[3] = [%w[plain rle rle_dictionary], 5_000_100, 6_000_000] }]
    report = chunked(theirs, bytes: 25_899_900)
    assert report.sound?
    text = printed(report)
    assert_includes text, "0 of 1 files have every column chunk"
    assert_includes text, "Whole files, parket's bytes less the floor's: -100 in 1 file."
    assert_match(/^WR\.base\.snappy +5 +5 +4 +-100 +row group 0, column name: plain\+rle\+rle_dictionary in 5000000 bytes \(6000000 decompressed\) against the floor's plain\+rle\+rle_dictionary in 5000100 \(6000000\)$/,
                 text)
  end

  # A floor that encodes a chunk otherwise is the floor of another file.
  def test_a_chunk_the_floor_encodes_otherwise_is_unsound
    theirs = [CHUNKS.first.dup.tap { |group| group[3] = [%w[plain rle], 7_000_000, 8_000_000] }]
    report = chunked(theirs)
    refute report.sound?
    assert_equal ["parket WR.base.snappy: 1 of its 5 column chunks are not encoded as the floor's, whose encodings " \
                  "were chosen by its own reading of the rules; the first: row group 0, column name: " \
                  "plain+rle+rle_dictionary in 5000000 bytes (6000000 decompressed) against the floor's plain+rle in " \
                  "7000000 (8000000)"], report.failures
    assert_match(/^WR\.base\.snappy +5 +4 +4 +0 +row group 0, column name: /, printed(report))
  end

  # parket at `threads: 0` against its conversion-only run plus the serial
  # floor: the ratio, its table, and the two gates that are stated in it.
  def test_parket_is_set_against_its_conversion_only_run_plus_the_serial_floor
    ids = %w[WR.base.snappy WR.base.snappy.t0 WR.base.conv]
    report = report(ids: ids,
                    timed: { %w[parket WR.base.snappy] => timed(0.07), %w[parket WR.base.snappy.t0] => timed(0.21),
                             %w[parket WR.base.conv] => timed(0.06) },
                    checks: { %w[parket WR.base.snappy] => check(bytes: 25_900_000),
                              %w[parket WR.base.snappy.t0] => check(bytes: 25_900_000) })
    assert_empty report.failures
    threaded, serial, conversion = report.instance_variable_get(:@summary)
    assert_equal ["WR.base.conv", true], [serial[:write][:conv], conversion[:write][:conversion]]
    assert_in_delta 0.06, serial[:ratios][:conversion_s], 1e-9
    assert_in_delta 0.21 / (0.06 + 0.14), serial[:ratios][:parket_x_conversion_plus_floor], 1e-9
    assert_in_delta 0.07 / (0.06 + 0.14), threaded[:ratios][:parket_x_conversion_plus_floor], 1e-9
    text = printed(report)
    assert_includes text, "== Writing: parket against its own conversion plus the serial floor =="
    assert_match(/^WR\.base\.snappy\.t0 +210\.0 +60\.00 +140\.0 +1\.05$/, text)
    refute_includes text, "estimate"
    # The gates of the run: threads: 0, and the conversion per row.
    assert_includes text, "  G0t: 1 of 1 pass"
    assert_includes text, "    closest  WR.base.snappy.t0: x (conversion only + serial floor) 1.05 (<= 1.30; pin 1.30)"
    assert_includes text, "    closest  WR.base.snappy: conversion only, ns per row 30.00 (<= 57.00; pin 42.86)"
    assert_includes text, "  G1: 1 of 1 pass"
    # The allocations of the timed reps, per row: two million objects
    # for two million rows is one too many per row.
    assert_includes text, "    FAIL     WR.base.snappy: allocations per row 1.00 (<= 0.0010; pin 2000000 per call) " \
                          "[2000000 per call of 2000000 rows]"
  end

  # What the write costs a thread that only counts, beside its conversion.
  def test_a_write_beside_a_busy_thread_is_set_against_its_conversion_only_run
    ids = %w[WB.WC.base.snappy WC.base.conv]
    spin = ->(lost) { { "elapsed_s" => 0.3, "lost_s" => lost, "samples" => [{ "lost_s" => lost / 2 }, { "lost_s" => lost * 2 }] } }
    floors = { ["base", "like.snappy", 4, nil] => floor(0.05, 4), ["base", "like.snappy", 0, nil] => floor(0.14, 0) }
    report = report(ids: ids, floors: floors,
                    timed: { %w[parket WB.WC.base.snappy] => timed(0.3), %w[parquet-ruby WB.WC.base.snappy] => timed(2.0),
                             %w[parket WC.base.conv] => timed(0.05) },
                    checks: { %w[parket WB.WC.base.snappy] => check(bytes: 25_900_000, spin: spin.call(0.06), gvl: nil,
                                                                    time_slice_ms: 100.5),
                              %w[parquet-ruby WB.WC.base.snappy] => check(spin: spin.call(1.9), gvl: nil) })
    text = printed(report)
    assert_includes text, "== Writing beside a busy thread (WB) =="
    assert_match(/^WB\.WC\.base\.snappy +parket +300\.0 +300\.0 +60\.00 +30\.00 to 120\.0 +20% +50\.00 +1\.20$/, text)
    assert_match(/^WB\.WC\.base\.snappy +parquet-ruby +2000\.0 +2000\.0 +1900\.0 +950\.0 to 3800\.0 +633%$/, text)
    # Held to its conversion and one time slice, which the probe of the
    # case measured (the restated G6), and the report says so.
    assert_in_delta 100.5, report.instance_variable_get(:@summary).first[:results].first[:time_slice_ms], 1e-9
    assert_includes text, "    closest  WB.WC.base.snappy: the other thread's loss over conversion only 1.20 (<= 3.01; pin 1.71) " \
                          "[60.0 ms lost, the median of 2 writes, against 50.0 ms; the bound is conversion only + one " \
                          "time slice of 100.5 ms]"
    assert_includes text, "    restated (b) beside a busy thread, rows and Array columns: that thread may lose " \
                          "max(1.5 x conversion only, conversion only + one time slice)"
    assert_includes text, "    closest  WB.WC.base.snappy: parket over parquet-ruby beside the same thread, medians 0.15 " \
                          "(<= 0.50; pin 0.21) [300.0 against 2000.0 ms; by the best of each 0.15]"
  end

  # The memory of a stream on four times the rows, each over its own loop.
  def test_a_file_that_grows_is_set_against_the_file_of_a_quarter_of_its_rows
    ids = %w[WS.base.snappy WS.base.default WS.base.default.x4]
    loop_check = ->(peak) { { "shape" => { "unit" => "write", "container" => "rows built inside the clock" }, "rss_kb" => peak, "rss_loaded_kb" => 30_000 } }
    floors = { ["base", "default", 4, nil] => floor(0.05, 4, row_groups: [131_072] * 15 + [33_920]),
               ["base", "default", 0, nil] => floor(0.14, 0, row_groups: [131_072] * 15 + [33_920]) }
    floor_checks = { ["base", "default", nil, nil] => { "checksum" => SUM, "schema" => SCHEMA } }
    written = ->(peak) { check(bytes: 25_900_000, rss_kb: peak, row_group_rows: [131_072] * 15 + [33_920], compression: %w[zstd]) }
    report = report(ids: ids, floors: floors, floor_checks: floor_checks,
                    timed: { %w[parquet-ruby WS.base.snappy] => timed(2.4), %w[ruby WS.base.snappy] => timed(0.4, bytes: nil),
                             %w[parket WS.base.default] => timed(0.6), %w[parket WS.base.default.x4] => timed(2.4),
                             %w[ruby WS.base.default.x4] => timed(1.6, bytes: nil) },
                    checks: { %w[parquet-ruby WS.base.snappy] => check, %w[ruby WS.base.snappy] => loop_check.call(40_960),
                              %w[parket WS.base.default] => written.call(61_440),
                              %w[parket WS.base.default.x4] => written.call(71_680),
                              %w[ruby WS.base.default.x4] => loop_check.call(46_080) })
    _like, default, more = report.instance_variable_get(:@summary)
    assert_equal ["WS.base.snappy", "WS.base.default.x4", "WS.base.default"],
                 [default[:write][:loop], more[:write][:loop], more[:write][:base]]
    assert_in_delta 20.0, default[:ratios][:parket_rss_over_loop_mb], 1e-9
    assert_in_delta 25.0, more[:ratios][:parket_rss_over_loop_mb], 1e-9
    text = printed(report)
    assert_includes text, "== Writing: the memory of a file that grows (G7) =="
    assert_match(/^WS\.base\.default +2000000 +60\.0 +20\.0 +over the loop$/, text)
    assert_match(/^WS\.base\.default\.x4 +8000000 +70\.0 +25\.0 +over the loop +1\.25 +1\.17$/, text)
    # A quarter more, which is all of one allowance, and 5 MB of the 8
    # the other allows (the restated G7); and far under the writer's bound.
    assert_includes text, "WS.base.default.x4: RSS over the loop at 4x the rows, of what it may grow by 0.62 (<= 1.00; " \
                          "pin 0.89) [25.0 against 20.0 MB (WS.base.default): 1.25x where 1.25x is allowed, +5.0 MB " \
                          "where 8 are]"
    assert_includes text, "WS.base.default.x4: RSS over the loop in MB, against the writer's bound 25.00 (<= 192; " \
                          "pin 35.71) [max(2 G, G + min(3 G, 64)) + 64 at G = 64 MiB, 4 threads]"
    # Against parquet-ruby told nothing, whose stream is the like run's.
    assert_includes text, "WS.base.default: RSS over the loop, over parquet-ruby's told nothing 0.0446 (<= 0.50; " \
                          "pin 0.0637) [20.0 against 448.3 MB]"
  end

  # What the input does to a number is said where such a case ran.
  def test_the_report_says_what_the_input_of_a_case_does_to_its_numbers
    quiet = printed(report(timed: { %w[parket WR.base.snappy] => timed(0.2) },
                           checks: { %w[parket WR.base.snappy] => check(bytes: 25_900_000) }))
    refute_includes quiet, "each_slice"
    refute_includes quiet, "scattered in the heap"

    ids = %w[WR.base.snappy WR.base.s10k.snappy WR.basenull20.snappy]
    floors = { ["basenull20", "like.snappy", 4, nil] => floor(0.07, 4), ["basenull20", "like.snappy", 0, nil] => floor(0.17, 0) }
    floor_checks = { ["basenull20", "like.snappy", nil, nil] => { "checksum" => SUM, "schema" => SCHEMA } }
    text = printed(report(ids: ids, floors: floors, floor_checks: floor_checks,
                          timed: { %w[parket WR.base.s10k.snappy] => timed(0.22), %w[parket WR.basenull20.snappy] => timed(0.3) },
                          checks: { %w[parket WR.base.s10k.snappy] => check(bytes: 25_900_000),
                                    %w[parket WR.basenull20.snappy] => check(bytes: 25_900_000) }))
    assert_includes text, "The `.s10k` cases time `rows.each_slice(10_000)` on parket's side"
    assert_includes text, "which slices nothing: 1 case."
    assert_includes text, "The rows of basenull20 are built while their closed form leaves garbage"
  end

  def test_a_type_the_build_cannot_write_yet_is_not_implemented
    assert_equal "not implemented", Bench::Report.skip_word("NotImplementedError: Hash rows (step A5): TypeError: row 0")
    assert_equal "not implemented", Bench::Report.skip_word('Parket::UnsupportedError: column "amount": "decimal(12, 2)"')
    assert_equal "skipped", Bench::Report.skip_word("Bench::NoDecodeThreads: no thread")
  end

  # A stream case beside the loops that build its rows: parket beside the
  # loop its caller writes, parquet-ruby beside the Enumerator.
  def test_a_stream_case_is_set_against_the_loop_plus_the_serial_floor
    ids = %w[WS.base.snappy WS.base.enum]
    loop_check = { "shape" => { "unit" => "write", "container" => "rows built inside the clock" }, "rss_kb" => 40_000,
                   "rss_loaded_kb" => 30_000 }
    report = report(ids: ids,
                    timed: { %w[parquet-ruby WS.base.snappy] => timed(2.4), %w[ruby WS.base.snappy] => timed(0.4, bytes: nil),
                             %w[ruby WS.base.enum] => timed(0.46, bytes: nil), %w[parket WS.base.snappy] => timed(0.6) },
                    checks: { %w[parquet-ruby WS.base.snappy] => check, %w[parket WS.base.snappy] => check,
                              %w[ruby WS.base.snappy] => loop_check, %w[ruby WS.base.enum] => loop_check })
    assert_empty report.failures
    ratios = report.instance_variable_get(:@summary).first[:ratios]
    assert_in_delta 2.4 / (0.46 + 0.14), ratios[:parquet_ruby_x_ruby_plus_floor], 1e-9
    assert_in_delta 0.6 / (0.4 + 0.14), ratios[:parket_x_ruby_plus_floor], 1e-9
    text = printed(report)
    assert_match(/^WS\.base\.snappy +parquet-ruby +2400\.0 +460\.0 +140\.0 +4\.00 +488\.3 +449\.2$/, text)
    assert_match(/^WS\.base\.snappy +parket +600\.0 +400\.0 +140\.0 +1\.11 /, text)
  end
end
