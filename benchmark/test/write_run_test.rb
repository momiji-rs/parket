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

  # The writer does not exist: the parket side says so, as a skip the
  # matrix expects, and builds no input to find out.
  def test_a_parket_side_without_the_writer_is_not_implemented
    [[], ["--check"], ["--probe"], ["--spin"]].each do |mode|
      result = worker("parket", "WR.base.snappy", *mode, env: NO_WRITER)
      assert_equal "NotImplementedError: Parket.write is not implemented in this build", result["skipped"], mode
      assert_equal "write(like snappy) { w.append_rows(rows) }", result["call"]
      refute result.key?("times_s")
    end
    assert_empty Dir.children(@out)
  end

  # A case that is not pending and cannot run is a failure, not a skip.
  def test_only_a_pending_case_may_skip
    code = 'require "./benchmark/cases"; kase = Bench.find_case("WF.tiny.snappy"); kase.pending = nil; ' \
           'ARGV.replace(%w[parket WF.tiny.snappy]); load "./benchmark/worker.rb"'
    env, command = @launcher.bundle("exec", RbConfig.ruby, "-Ilib", "-e", code)
    _out, err, ok = @launcher.capture(env.merge(NO_WRITER), command)
    refute ok
    assert_includes err, "Parket.write is not implemented in this build (NotImplementedError)"
  end

  def test_the_probe_reports_the_ticker_and_the_spin_what_a_busy_thread_lost
    probe = worker("parquet-ruby", "WF.pay20k.snappy", "--probe")
    assert_kind_of Hash, probe["gvl"]
    assert_operator probe["bytes"], :>, 100_000
    spin = worker("parquet-ruby", "WF.pay20k.snappy", "--spin")["spin"]
    assert_equal %w[elapsed_s lost_s spins spins_per_s_alone], spin.keys.sort
    assert_operator spin["spins_per_s_alone"], :>, 1_000_000
    assert_operator spin["lost_s"], :<=, spin["elapsed_s"]
    # Beside a busy thread the probe is the spin: the ticker would measure
    # that thread.
    contended = Bench.find_case("WB.WR.pay500k.snappy")
    assert contended.contended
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
      define_method(:_write_tuning) { |**options| written << [:tuning, options] }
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
      assert_equal [:snappy, true, false, 100, 1 << 40],
                   options.values_at(:compression, :dictionary, :delta, :row_group_rows, :row_group_bytes)
    end
  end

  def test_hash_rows_go_in_as_hashes_with_the_keys_of_the_case
    shape = Bench::WriteData.shape("tiny")
    %i[sym str].each do |keys|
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

  # The run of this step: parquet-ruby and the floor are measured, and
  # parket, which cannot write yet, is listed as not implemented. That is
  # no failure, and the run is sound.
  def test_a_write_case_runs_with_parquet_ruby_and_the_floor_while_parket_is_not_implemented
    Dir.mktmpdir do |dir|
      out, err, status, result = run_writes(dir, "--only", "WF.tiny.snappy,WF.tiny.default,WF.tiny.conv",
                                            env: WriteWorkerTest::NO_WRITER)
      assert status.success?, err + out
      assert_equal true, result["sound"]
      assert_empty result["failures"]
      like, default, conversion = result["cases"]
      assert_equal [true, "WF", "tiny", "like", "snappy"], [like["writes"], *like["write"].values_at("kind", "shape", "run", "codec")]

      parket = results_of(like, "parket")
      assert_equal "skipped", parket["status"]
      assert_equal "NotImplementedError: Parket.write is not implemented in this build", parket["reason"]
      assert_equal "skipped", results_of(conversion, "parket")["status"]
      assert_match(/^WF\.tiny\.snappy +parket +write\(like snappy\) \{ w\.append_rows\(rows\) \} +not implemented$/, out)
      assert_match(/^WF\.tiny\.snappy +a 100-row file, append_rows, snappy +not implemented +\d/, out)
      assert_includes out, "  parket: NotImplementedError: Parket.write is not implemented in this build\n" \
                           "    WF.tiny.snappy, WF.tiny.default, WF.tiny.conv"
      assert_includes out, "== No failed worker, no wrong or differing checksum"

      pq = results_of(like, "parquet-ruby")
      assert_equal %w[ok ok], pq.values_at("status", "check")
      assert_equal like["expected_checksum"], pq["checksum"]
      assert_equal [100], pq["row_group_rows"]
      assert_operator pq["bytes"], :>, 1000
      assert_kind_of Hash, pq["gvl"]

      # The floor: under parket's threads and on one, each file read back.
      threads = Bench.default_threads
      assert_equal [["like.snappy", threads, "ok"], ["like.snappy", 0, "ok"]],
                   like["floors"].map { |floor| floor.values_at("case", "threads", "check") }
      assert_equal %w[one fixed], like["floors"].first.values_at("layout", "policy")
      assert_equal %w[rule sampled], default["floors"].first.values_at("layout", "policy")
      assert_equal [[100]] * 2, like["floors"].map { |floor| floor["row_group_rows"] }
      assert_nil like["write"]["floor_layout_from"]
      assert_operator like["ratios"]["parquet_ruby_x_floor"], :>, 2
      assert_operator like["ratios"]["parquet_ruby_bytes_over_floor"], :>, 1
      # parquet-ruby told nothing is its snappy case.
      assert_equal "WF.tiny.snappy", default["ratios"]["parquet_ruby_from"]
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
  # ratios of the report are there. The matrix still says pending, which
  # the report points out.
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
      assert_includes out, "  NOT PENDING WF.tiny.snappy: parket runs it, but the matrix still marks it pending; take " \
                           "the flag away in benchmark/write_cases.rb"
      refute_includes out, "== Decode threads"
      refute_includes out, "not implemented"
      assert_empty Dir.children(File.join(dir, "out"))
    end
  end

  # `--own-layout`: the floor keeps to its own reading of the rules, so
  # that parket's row groups and file size are held against it instead of
  # being copied. The stand-in writes one row group of 100 rows, as the
  # rule does, and a larger file than the floor's, which is noted.
  def test_own_layout_holds_parket_s_file_against_the_floor_s_rules
    Dir.mktmpdir do |dir|
      out, err, status, result = run_writes(dir, "--only", "WF.tiny.default", "--impls", "parket,floor", "--own-layout",
                                            env: { "RUBYOPT" => "-r#{FAKE}" })
      assert status.success?, err + out
      kase = result["cases"].first
      assert_equal true, result.dig("stamp", "params", "own_layout")
      assert_nil kase["write"]["floor_layout_from"]
      assert_equal %w[rule sampled], kase["floors"].first.values_at("layout", "policy")
      assert_equal "ok", results_of(kase, "parket")["check"]
      assert_operator kase["ratios"]["parket_bytes_over_floor"], :>, 1.01
      assert_includes out, "  BYTES OVER FLOOR WF.tiny.default: parket's file is"
      assert_includes out, "`wfloor`'s own reading of parket's rules (default): as --own-layout asks."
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
      layouts: {}, failures: [], expected: ids.to_h { |id| [id, SUM] }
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
