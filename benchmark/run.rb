#!/usr/bin/env ruby
# frozen_string_literal: true

# The benchmark orchestrator: runs parket, parquet-ruby and the arrow-rs floor
# on the same files in one invocation, prints a table and writes the raw
# results under benchmark/results/.
#
#   bundle exec rake bench            # build everything, then --suite quick
#   bundle exec rake bench:full
#   ruby benchmark/run.rb --suite quick --only 'R1,B*' --impls parket,floor
#   ruby benchmark/run.rb --suite write            # the write cases of the headline
#   ruby benchmark/run.rb --suite write-full --rounds 1
#   ruby benchmark/run.rb --list
#
# It only starts processes and reads their JSON; all the measuring is done by
# `worker.rb` (one fresh process per implementation and case) and by the
# `floor` and `wfloor` binaries. Compare numbers within one run only: the
# same code differs by 20% between sessions on the same machine, the ratios
# do not.

# For the closed-form oracle, which digests ten million cells in Ruby.
RubyVM::YJIT.enable if defined?(RubyVM::YJIT) && RubyVM::YJIT.respond_to?(:enable)

require "bundler"
require "digest"
require "etc"
require "fileutils"
require "json"
require "open3"
require "optparse"
require "rbconfig"
require "socket"
require "time"
require_relative "cases"
require_relative "write_report"

module Bench
  WORKER = File.join(ROOT, "benchmark", "worker.rb")
  # The tools are built into a target directory of their own; rakelib/bench.rake
  # says why.
  FLOOR = File.join(ROOT, "target", "bench", "release", "floor")
  # The floor of the write cases.
  WFLOOR = File.join(ROOT, "target", "bench", "release", "wfloor")
  # Where the write cases put their files, each process in a directory of
  # its own that it removes again. Under benchmark/data, which git ignores
  # and which is on the volume the read cases read from.
  OUT_DIR = File.join(DATA_DIR, "out")
  EXTENSION = Dir[File.join(ROOT, "lib", "parket", "parket.{bundle,so}")].first
  RESULTS_DIR = File.join(ROOT, "benchmark", "results")

  # The workers' bundle: its own Gemfile, installed under benchmark/vendor
  # and never into the global gem home. Frozen, so an install can only fetch
  # what Gemfile.lock already names.
  BUNDLE_ENV = {
    "BUNDLE_GEMFILE" => File.join(ROOT, "benchmark", "Gemfile"),
    "BUNDLE_PATH" => File.join(ROOT, "benchmark", "vendor", "bundle"),
    "BUNDLE_FROZEN" => "true"
  }.freeze

  # The bundles a worker can start under, by the name a case gives
  # (`Case#bundle`): the workers' bundle, and the same with bigdecimal 3 in
  # place of 4, for the write cases with a decimal column that are run a
  # second time. Both install into the one benchmark/vendor/bundle, which
  # is why BUNDLE_PATH is absolute: Bundler takes a relative one from the
  # directory of the Gemfile.
  GEMFILES = { nil => "Gemfile", "bigdecimal3" => "Gemfile.bigdecimal3" }.freeze

  # What the results of a floor are kept under. Read cases of one file and
  # selection share a floor. Write cases of one shape, run and thread count
  # do too, unless the floor copies its layout from the file parket wrote
  # for the case (+layouts+, by case id), which makes it that case's own.
  def self.floor_key(kase, name, second, layouts)
    kase.writes ? [kase.shape, name, second, layouts[kase.id]] : [kase.shape, name, second]
  end

  # Ruby workers whose heaps differ by more than this before their first
  # scan were not started alike. Loading one gem or the other moves the
  # live slots by a few percent; Bundler more than doubles them.
  HEAP_TOLERANCE = 1.25

  # Starts every child process, each from the environment this command
  # would have had without Bundler. `bundle exec rake bench` would otherwise
  # hand its own Gemfile to the workers through RUBYOPT and BUNDLE_GEMFILE.
  class Launcher
    def initialize
      @env = Bundler.unbundled_env
      @bundle = [RbConfig.ruby, Gem.bin_path("bundler", "bundle")]
      @time = time_command
    end

    # One command line for every implementation: `bundle exec` with the
    # benchmark bundle, and parket's lib on the load path.
    #
    # They must not differ. Bundler and the gem specifications it loads stay
    # alive for the life of the process, which more than doubles the heap a
    # scan starts on, and a process on the smaller heap runs four times as
    # many minor collections for the same two million rows. With only
    # parquet-ruby under Bundler, parket's row cases were measured 4-6%
    # slower than they are beside it, and a scan of every column in batches,
    # which is half collection, moves by far more: parket's B1 collects 243
    # times per call in a plain process against 60 under Bundler,
    # parquet-ruby's 121 against 80. `GC.start` before a rep does not level
    # this: the heap keeps its size.
    #
    # Starting alike makes the comparison fair; it does not make it
    # independent of the heap. The report lists the results that are mostly
    # collection (`Report#collection`).
    def worker(impl, case_id, *options, gemfile: nil)
      bundle("exec", RbConfig.ruby, "-I#{File.join(ROOT, 'lib')}", WORKER, impl, case_id, *options, gemfile: gemfile)
    end

    # +gemfile+ is a key of GEMFILES.
    def bundle(*command, gemfile: nil)
      env = @env.merge(BUNDLE_ENV, "BUNDLE_GEMFILE" => File.join(ROOT, "benchmark", GEMFILES.fetch(gemfile)))
      [env, [*@bundle, *command]]
    end

    def plain(*command)
      [@env, command]
    end

    # Runs a command and returns [stdout, stderr, success].
    def capture(env, command)
      out, err, status = Open3.capture3(env, *command, unsetenv_others: true, chdir: ROOT)
      [out, err, status.success?]
    end

    # As #capture, under `/usr/bin/time`, with the peak RSS in KiB (nil
    # where there is no such tool) as a fourth element.
    def measure(env, command)
      out, err, ok = capture(env, [*@time, *command])
      [out, err, ok, peak_rss_kb(err)]
    end

    def system(env, command)
      Kernel.system(env, *command, unsetenv_others: true, chdir: ROOT)
    end

    private

    def time_command
      return [] unless File.executable?("/usr/bin/time")

      RbConfig::CONFIG["host_os"].include?("darwin") ? ["/usr/bin/time", "-l"] : ["/usr/bin/time", "-v"]
    end

    def peak_rss_kb(stderr)
      if (bsd = stderr[/^\s*(\d+)\s+maximum resident set size/, 1])
        bsd.to_i / 1024 # macOS reports bytes
      elsif (gnu = stderr[/Maximum resident set size \(kbytes\): (\d+)/, 1])
        gnu.to_i
      end
    end
  end

  # Installs the workers' bundles that are not there yet: both of them, so
  # that a write suite never finds half of its cases without their gems.
  def self.setup(launcher)
    GEMFILES.each_pair.map do |name, gemfile|
      if launcher.capture(*launcher.bundle("check", gemfile: name)).last
        puts "the benchmark bundle of benchmark/#{gemfile} is installed in benchmark/vendor/bundle"
        next true
      end

      puts "installing the benchmark bundle of benchmark/#{gemfile} into benchmark/vendor/bundle"
      launcher.system(*launcher.bundle("install", gemfile: name))
    end.all?
  end

  class Run
    Options = Struct.new(:suite, :rounds, :reps, :warmup, :only, :impls, :data_dir, :results_dir, :out_dir,
                         :own_layout, keyword_init: true)

    def initialize(options, launcher)
      @options = options
      @launcher = launcher
      @cases = select_cases
      @timed = {}
      @checks = {}
      @floors = {}
      @floor_checks = {}
      @layouts = {}
      @failures = []
      @manifest = read_manifest
      @oracle = Oracle.new
    end

    def call
      preflight
      @parquet_ruby = parquet_ruby_stamp if impl?("parquet-ruby")
      # Before the stamp, which has to name the bytes that were measured.
      files = read_files
      stamp = stamp_before(files)
      run_layouts
      # Known once parket has written its first file.
      stamp[:params][:floor_created_by] = @created_by if @created_by
      @options.rounds.times { |round| run_round(round) }
      run_checks
      stamp[:loadavg_after] = loadavg
      report = Report.new(@cases, results, stamp, @options)
      report.print
      path = report.write(@options.results_dir)
      puts "\nresults: #{path.delete_prefix("#{ROOT}/")}"
      report.sound?
    ensure
      FileUtils.rm_rf(@kept) if @kept
    end

    private

    def impl?(name)
      @options.impls.include?(name)
    end

    def select_cases
      cases = Bench.cases_for(@options.suite)
      only = @options.only
      cases = cases.select { |kase| only.any? { |glob| File.fnmatch(glob, kase.id) } } if only
      abort "run: no case matches #{only.join(',')}" if cases.empty?
      cases
    end

    def read_manifest
      path = File.join(@options.data_dir, "manifest.json")
      return {} unless File.file?(path)

      JSON.parse(File.read(path)).fetch("files").to_h { |entry| [entry["file"], entry] }
    end

    def manifest_entry(kase)
      kase.shape && !kase.writes && @manifest["#{kase.shape}.parquet"]
    end

    def write_cases
      @cases.select(&:writes)
    end

    def data_files
      @cases.filter_map { |kase| kase.path(@options.data_dir) }.uniq
    end

    def preflight
      missing = data_files.reject { |path| File.file?(path) }
      unless missing.empty?
        abort "run: missing #{missing.map { |path| File.basename(path) }.join(', ')} in #{@options.data_dir}; " \
              "`bundle exec rake bench` generates the data"
      end
      # Without its manifest entry a file has no closed form to be checked
      # against (the oracle takes the row count and the null rate from
      # there) and no digest to be identified by. The checks would quietly
      # fall back to comparing the gems with each other.
      unvouched = data_files.map { |path| File.basename(path) }.reject { |name| @manifest.key?(name) }
      unless unvouched.empty?
        abort "run: #{File.join(@options.data_dir, 'manifest.json')} has no entry for #{unvouched.join(', ')}; " \
              "`bundle exec rake bench` generates the data and its manifest"
      end
      abort "run: the parket extension is not built; run `bundle exec rake compile`" if impl?("parket") && !EXTENSION
      # Every file a write case leaves is read back through parket's
      # reader, whichever implementation wrote it.
      if write_cases.any? && !EXTENSION
        abort "run: the parket extension is not built, and the check pass of a write case reads the file back " \
              "through it; run `bundle exec rake compile`"
      end
      { FLOOR => @cases.any? { |kase| !kase.writes && kase.floors.any? },
        WFLOOR => write_cases.any? { |kase| kase.floors.any? } }.each do |binary, needed|
        next unless impl?("floor") && needed && !File.executable?(binary)

        abort "run: #{binary} is not built; run `bundle exec rake bench:build`"
      end
      return if (@options.impls & RUBY_IMPLS).empty?

      @cases.map(&:bundle).uniq.each do |name|
        next if @launcher.capture(*@launcher.bundle("check", gemfile: name)).last

        abort "run: the benchmark bundle of benchmark/#{GEMFILES.fetch(name)} is not installed in " \
              "benchmark/vendor/bundle, and every Ruby worker starts under one; run `bundle exec rake bench:bundle`"
      end
    end

    # Loads the gem once to learn what is being measured. A parquet-ruby
    # that was compiled here instead of downloaded is a different target
    # from the one users install, so the report has to say which it was.
    def parquet_ruby_stamp
      code = 'require "parquet"; require "json"; spec = Gem.loaded_specs["parquet"]; ' \
             'puts JSON.generate(version: Parquet::VERSION, platform: spec.platform.to_s, ' \
             'path: spec.full_gem_path, extension: $LOADED_FEATURES.grep(/parquet\.(bundle|so)\z/).first)'
      out, err, ok = @launcher.capture(*@launcher.bundle("exec", RbConfig.ruby, "-e", code))
      unless ok
        abort "run: cannot load parquet-ruby from benchmark/vendor/bundle; run `bundle exec rake bench:bundle`\n#{err}"
      end
      stamp = JSON.parse(out, symbolize_names: true)
      stamp[:precompiled] = stamp[:platform] != "ruby"
      stamp
    end

    # Reads every selected file once. That warms the page cache, and it is
    # where the digest comes from: a file is measured only if it is the one
    # its manifest entry describes. The oracle cannot stand in for this on
    # the shapes that have no closed form, where both gems would agree on a
    # stale file. Returns the entries for the stamp, with the size and the
    # digest as found on disk.
    def read_files
      data_files.map do |path|
        name = File.basename(path)
        digest = ::Digest::SHA256.new
        File.open(path, "rb") do |file|
          while (chunk = file.read(1 << 20))
            digest << chunk
          end
        end
        entry = @manifest.fetch(name)
        unless entry["sha256"] == digest.hexdigest
          abort "run: #{name} in #{@options.data_dir} is not the file manifest.json describes " \
                "(sha256 #{digest.hexdigest}, the manifest has #{entry['sha256']}); " \
                "`bundle exec rake bench` regenerates it"
        end
        entry.merge("bytes" => File.size(path), "sha256" => digest.hexdigest)
      end
    end

    # --- timed rounds ---------------------------------------------------

    def run_round(round)
      @cases.each do |kase|
        impls = [*RUBY_IMPLS, "floor"].select do |impl|
          impl?(impl) && (impl == "floor" ? kase.floors.any? : kase.scans.key?(impl))
        end
        # A fixed order would give one implementation the page cache and
        # the CPU state the other left behind in every round.
        impls.rotate(round).each do |impl|
          if impl != "floor" then run_worker(kase, impl, round)
          elsif kase.writes then run_write_floors(kase, round)
          else run_floors(kase, round)
          end
        end
      end
    end

    # A worker of +kase+ in the bundle the case names, with the options
    # every pass of it takes.
    def worker(kase, impl, *options)
      options += ["--data", @options.data_dir]
      return @launcher.worker(impl, kase.id, *options) unless kase.writes

      @launcher.worker(impl, kase.id, *options, "--out", @options.out_dir, gemfile: kase.bundle)
    end

    # --- the layout of parket's files -------------------------------------

    # Before anything is timed, parket writes the file of each write case
    # once and keeps it: the floor of the case then encodes under the row
    # groups and the encodings parket really wrote (`wfloor --like`), and
    # not under what this harness takes its rules to be. The pass is also
    # parket's check pass, so the file is read back here.
    #
    # A build that cannot run the case yet says so here, and is not started
    # for it again: its floor then runs under the rules as `wfloor` has
    # them, which is all there is to compare parquet-ruby with.
    def run_layouts
      write_cases.each do |kase|
        impl = layout_from(kase)
        next unless impl

        key = [impl, kase.id]
        entry = (@timed[key] = { status: "ok", rounds: [], rss_kb: [] })
        path = File.join(kept, "#{kase.id}.parquet")
        out, err, ok = @launcher.capture(*worker(kase, impl, "--check", "--keep", path))
        check = parse(out) if ok
        if check.nil?
          fail_worker(entry, [*key, "--check"], err)
        elsif check["skipped"]
          entry.merge!(status: "skipped", reason: check["skipped"], call: check["call"])
          progress("layout", kase.id, impl, Report.skip_word(check["skipped"]))
        else
          @checks[key] = check
          @created_by ||= floor_created_by(check) if impl == "parket"
          # `--own-layout` holds parket's file against the rules as the
          # floor reads them, instead of handing the floor the file.
          @layouts[kase.id] = path unless impl == "parket" && @options.own_layout
          progress("layout", kase.id, impl, "#{check['row_group_rows'].size} row groups, #{check['bytes']} bytes")
        end
      end
    end

    # What the floors of this run name as their writer in the footer: the
    # writer they stand for. A footer names its writer in full, parket's in
    # 48 bytes and `wfloor`'s own in 19, and on a file of a hundred rows
    # that difference alone is more than the bytes a floor is held to.
    #
    # The floor is told what parket's file says. Under `--own-layout` it
    # is told nothing of that file: the name is put together here as the
    # specification of the writer has it, `parket version X (parquet-rs
    # version Y)`, so that a writer that names itself otherwise shows up
    # as a difference in bytes.
    def floor_created_by(check)
      return check["created_by"] unless @options.own_layout

      "parket version #{check['impl_version']} (parquet-rs version #{crate_versions(%w[parquet])['parquet']})"
    end

    # The implementation whose file the floor of a write case copies its
    # layout from, if any: parket where the case has a parket side, and
    # parquet-ruby where it is a case of parquet-ruby alone, whose row
    # groups (those of `flush_threshold:`) no rule here predicts. A
    # conversion-only write leaves no file, and a case without a floor
    # needs none.
    def layout_from(kase)
      return nil if kase.write.conversion || kase.floors.empty?
      return ("parket" if impl?("parket")) if kase.scans.key?("parket")

      "parquet-ruby" if kase.scans.key?("parquet-ruby") && impl?("parquet-ruby")
    end

    # The directory of the files this run keeps, removed when it ends.
    def kept
      @kept ||= File.join(@options.out_dir, "run#{Process.pid}").tap { |directory| FileUtils.mkdir_p(directory) }
    end

    def run_worker(kase, impl, round)
      key = [impl, kase.id]
      entry = (@timed[key] ||= { status: "ok", rounds: [], rss_kb: [] })
      return unless entry[:status] == "ok"

      env, command = worker(kase, impl, "--reps", @options.reps.to_s, "--warmup", @options.warmup.to_s)
      out, err, ok, rss = @launcher.measure(env, command)
      result = parse(out) if ok
      if result.nil?
        fail_worker(entry, key, err)
      elsif result["skipped"]
        # The worker skips only what the matrix declares pending, or a
        # `threads:` case where it cannot count its own threads; anything
        # else has failed above.
        entry.merge!(status: "skipped", reason: result["skipped"], call: result["call"])
        progress("round #{round + 1}/#{@options.rounds}", kase.id, impl, Report.skip_word(result["skipped"]))
      else
        entry[:rounds] << result
        entry[:rss_kb] << (result["rss_peak_kb"] || rss)
        progress("round #{round + 1}/#{@options.rounds}", kase.id, impl, "#{Report.ms(result['times_s'].min)} ms")
      end
    end

    def run_floors(kase, round)
      kase.floors.each do |name, batch|
        key = [kase.shape, name, batch]
        entry = (@floors[key] ||= { status: "ok", rounds: [], rss_kb: [] })
        # Several cases share one floor; it runs once per round.
        next if entry[:rounds].size > round || entry[:status] != "ok"

        command = [FLOOR, "--file", File.join(@options.data_dir, "#{kase.shape}.parquet"), "--case", name,
                   "--batch", batch.to_s, "--reps", @options.reps.to_s, "--warmup", @options.warmup.to_s]
        out, err, ok, rss = @launcher.measure(*@launcher.plain(*command))
        result = parse(out) if ok
        if result.nil? || result["skipped"]
          fail_worker(entry, ["floor", "#{kase.shape}:#{name}"], result ? result["skipped"] : err)
        else
          entry[:rounds] << result
          entry[:rss_kb] << rss
          progress("round #{round + 1}/#{@options.rounds}", "#{kase.shape}:#{name}", "floor",
                   "#{Report.ms(result['times_s'].min)} ms#{" (batch #{batch})" unless batch == 8192}")
        end
      end
    end

    # The floors of a write case: `wfloor` under the layout of parket's
    # file where there is one, on the threads the case names and then on
    # one. Cases of one shape, run and layout share a floor.
    def run_write_floors(kase, round)
      kase.floors.each do |name, threads|
        key = Bench.floor_key(kase, name, threads, @layouts)
        entry = (@floors[key] ||= { status: "ok", rounds: [], rss_kb: [] })
        next if entry[:rounds].size > round || entry[:status] != "ok"

        command = [WFLOOR, *Bench.wfloor_arguments(kase.shape, name, threads, @layouts[kase.id], @created_by),
                   "--reps", @options.reps.to_s, "--warmup", @options.warmup.to_s, "--out", @options.out_dir]
        out, err, ok, rss = @launcher.measure(*@launcher.plain(*command))
        result = parse(out) if ok
        label = "#{kase.shape}:#{name}:t#{threads}"
        if result.nil?
          fail_worker(entry, ["wfloor", label], err)
        else
          entry[:rounds] << result
          entry[:rss_kb] << rss
          progress("round #{round + 1}/#{@options.rounds}", label, "floor", "#{Report.ms(result['times_s'].min)} ms")
        end
      end
    end

    def parse(stdout)
      line = stdout.lines.last
      line && JSON.parse(line)
    rescue JSON::ParserError
      nil
    end

    def fail_worker(entry, key, stderr)
      # Ruby prints the exception first and its backtrace after;
      # `/usr/bin/time` appends a block of its own, which is dropped.
      lines = stderr.to_s.lines.reject { |line| line =~ /^\s+\d+(\.\d+)?\s+\w/ }
      cause = lines.first(8).join.strip
      entry.merge!(status: "failed", error: cause)
      @failures << "#{key.join(' ')}: #{lines.first.to_s.strip}"
      warn "FAILED #{key.join(' ')}\n#{cause}"
    end

    def progress(stage, id, impl, text)
      warn format("  %-10s %-22s %-13s %s", stage, id, impl, text)
    end

    # --- untimed passes -------------------------------------------------

    def run_checks
      @cases.each do |kase|
        kase.scans.each_key do |impl|
          next unless impl?(impl) && @timed.dig([impl, kase.id], :status) == "ok"

          key = [impl, kase.id]
          # parket's check of a write case ran before the rounds.
          check = @checks[key]
          unless check
            out, err, ok = @launcher.capture(*worker(kase, impl, "--check"))
            check = parse(out) if ok
            next fail_worker({}, [*key, "--check"], err) unless check
            next fail_worker({}, [*key, "--check"], unverified(check)) if check["skipped"]
          end

          progress("check", kase.id, impl, check["checksum"] || "nothing to read back")
          probe = probed(kase, impl, key)
          next unless probe

          @checks[key] = check.merge(probe)
        end
        check_write_floors(kase) if kase.writes && impl?("floor")
      end
    end

    # The probe pass of a case: one write in a process of its own, under
    # `/usr/bin/time`. Returns what it adds to the check, or nil where it
    # failed.
    #
    # In several processes where a gate holds what it measures
    # (`WriteSpec#probes`): each is one sample of the peak memory and of
    # the longest stall. The peak reported is then the median, with what
    # the process held before the write taken from the same process, and
    # the ticker's numbers are those of the process with the longest
    # stall; every sample is kept beside them.
    def probed(kase, impl, key)
      count = (kase.writes && kase.write.probes) || 1
      samples = Array.new(count) do
        out, err, ok, rss = @launcher.measure(*worker(kase, impl, "--probe"))
        probe = parse(out) if ok
        next fail_worker({}, [*key, "--probe"], err) && nil unless probe
        next fail_worker({}, [*key, "--probe"], unverified(probe)) && nil if probe["skipped"]

        # The worker's own reading of its peak where it has one (Linux),
        # and that of `/usr/bin/time` otherwise.
        probe.merge("rss_kb" => probe["rss_peak_kb"] || rss)
      end
      return nil unless samples.all?

      middle = samples.sort_by { |sample| sample["rss_kb"] || 0 }[samples.size / 2]
      worst = samples.select { |sample| sample["gvl"] }.max_by { |sample| sample["gvl"]["max_stall_ms"] }
      found = { "gvl" => worst && worst["gvl"], "rss_loaded_kb" => middle["rss_loaded_kb"], "rss_kb" => middle["rss_kb"] }
      # Of a write beside a busy thread: what that thread lost to it.
      found["spin"] = middle["spin"] if middle["spin"]
      # Of a write a gate holds to Ruby code: the ticker beside a Ruby loop
      # as long as the write, from the process of the stall it is compared
      # with, and the time slice, the least any of the processes read.
      found["gvl_ruby"] = worst["gvl_ruby"] if worst && worst["gvl_ruby"]
      slices = samples.filter_map { |sample| sample["time_slice_ms"] }
      found["time_slice_ms"] = slices.min unless slices.empty?
      if count > 1
        found["rss_kb_seen"] = samples.map { |sample| sample["rss_kb"] }
        found["stalls_ms_seen"] = samples.filter_map { |sample| sample.dig("gvl", "max_stall_ms") }
      end
      found
    end

    # The floor's file is held to the closed form as the gems' files are:
    # `wfloor --keep` writes it once (and compares it with its own arrays),
    # and a worker reads it back through parket. Once per shape, run and
    # layout: the same file on any number of threads, which the bytes of
    # the timed runs show.
    def check_write_floors(kase)
      kase.floors.each do |name, threads|
        key = Bench.floor_key(kase, name, threads, @layouts)
        checked = key.dup.tap { |parts| parts[2] = nil }
        next if @floor_checks.key?(checked) || @floors.dig(key, :status) != "ok"

        @floor_checks[checked] = nil
        path = File.join(kept, "floor-#{kase.shape}-#{name}.parquet")
        command = [WFLOOR, *Bench.wfloor_arguments(kase.shape, name, threads, @layouts[kase.id], @created_by),
                   "--keep", path]
        label = ["wfloor", "#{kase.shape}:#{name}", "--keep"]
        _out, err, ok = @launcher.capture(*@launcher.plain(*command))
        next fail_worker({}, label, err) unless ok

        out, err, ok = @launcher.capture(*worker(kase, "parket", "--digest", path))
        File.delete(path) if File.exist?(path)
        check = parse(out) if ok
        next fail_worker({}, [*label, "--digest"], err) unless check

        progress("check", "#{kase.shape}:#{name}", "floor", check["checksum"])
        @floor_checks[checked] = check
      end
    end

    # The timed pass ran, so the build can run the case: an untimed pass
    # that skips leaves a number nothing has checked.
    def unverified(result)
      "skipped after the timed pass ran: #{result['skipped']}"
    end

    # --- results --------------------------------------------------------

    def results
      {
        timed: @timed, checks: @checks, floors: @floors, failures: @failures,
        floor_checks: @floor_checks, layouts: @layouts,
        expected: @cases.to_h { |kase| [kase.id, expected(kase)] }
      }
    end

    # The checksum a case must produce: of a read, what the file holds by
    # its closed form; of a write, what the rows it was given read back as.
    # A write that leaves no file (a loop that only builds rows, a
    # conversion-only run) has none.
    def expected(kase)
      return @oracle.checksum(kase, manifest_entry(kase)&.fetch("params")) unless kase.writes
      return nil if kase.write.conversion || (kase.scans.keys - ["ruby"]).empty?

      WriteData.checksum(kase.write.shape_of)
    end

    def stamp_before(files)
      {
        started_at: Time.now.utc.iso8601,
        host: Socket.gethostname.split(".").first,
        os: sh("uname", "-srm"),
        cpu: cpu,
        loadavg_before: loadavg,
        ruby: RUBY_DESCRIPTION,
        git: { sha: sh("git", "rev-parse", "--short", "HEAD"), dirty: !sh("git", "status", "--porcelain").to_s.empty? },
        rustc: sh("rustc", "-V"),
        crates: crate_versions(%w[parquet arrow-array arrow-buffer arrow-schema magnus rb-sys snap zstd]),
        parquet_ruby: @parquet_ruby,
        params: { suite: @options.suite, rounds: @options.rounds, reps: @options.reps, warmup: @options.warmup,
                  only: @options.only, impls: @options.impls, env_parket_threads: ENV.fetch("PARKET_THREADS", nil),
                  **write_params },
        files: files
      }
    end

    # What a run of write cases adds to the stamp's parameters.
    def write_params
      return {} if write_cases.empty?

      { out_dir: @options.out_dir, own_layout: @options.own_layout ? true : false }
    end

    def sh(*command)
      out, _err, ok = @launcher.capture(*@launcher.plain(*command))
      ok ? out.strip : nil
    rescue SystemCallError
      nil
    end

    def cpu
      if RbConfig::CONFIG["host_os"].include?("darwin")
        { model: sh("sysctl", "-n", "machdep.cpu.brand_string"), logical: Etc.nprocessors,
          performance_cores: sh("sysctl", "-n", "hw.perflevel0.physicalcpu")&.to_i,
          efficiency_cores: sh("sysctl", "-n", "hw.perflevel1.physicalcpu")&.to_i }
      else
        model = File.exist?("/proc/cpuinfo") ? File.read("/proc/cpuinfo")[/^model name\s*:\s*(.+)$/, 1] : nil
        { model: model, logical: Etc.nprocessors }
      end
    end

    def loadavg
      return File.read("/proc/loadavg").split.first(3).map(&:to_f) if File.exist?("/proc/loadavg")

      sh("sysctl", "-n", "vm.loadavg").to_s.scan(/\d+\.\d+/).map(&:to_f)
    end

    def crate_versions(names)
      lock = File.read(File.join(ROOT, "Cargo.lock"))
      names.to_h { |name| [name, lock[/^name = "#{Regexp.escape(name)}"\nversion = "([^"]+)"/, 1]] }
    end
  end

  # Turns the raw worker output into rows, ratios and verdicts.
  class Report
    include WriteReport

    # How a skip is named: a case whose feature the build does not have yet
    # is "not implemented", which is not the same as one that was passed
    # over on this machine. A build says so with NotImplementedError or,
    # of a type it cannot write or read yet, with Parket::UnsupportedError,
    # which the worker lets pass for a pending case only.
    def self.skip_word(reason)
      reason.to_s.start_with?("NotImplementedError", "Parket::UnsupportedError") ? "not implemented" : "skipped"
    end

    def self.ms(seconds)
      value = seconds * 1000
      if value >= 100 then format("%.1f", value)
      elsif value >= 1 then format("%.2f", value)
      else format("%.4f", value)
      end
    end

    def self.ratio(value)
      return "" unless value

      value >= 100 ? format("%.0f", value) : format("%.2f", value)
    end

    def initialize(cases, results, stamp, options)
      @cases = cases
      @timed = results[:timed]
      @checks = results[:checks]
      @floors = results[:floors]
      @failures = results[:failures]
      @expected = results[:expected]
      @floor_checks = results[:floor_checks] || {}
      @layouts = results[:layouts] || {}
      @stamp = stamp
      @options = options
      @summary = @cases.map { |kase| summarize(kase) }
      # The ratios of a write case that take a time from another case.
      @summary.each { |kase| kase[:ratios].merge!(write_ratios(kase)) if kase[:writes] }
      @faults = unverified + unlike_launches + unlike_floors + write_faults
    end

    # Everything that makes the numbers of this run untrustworthy, a wrong
    # checksum aside: the workers that failed, and what the results
    # themselves show to be no fair measurement.
    def failures
      @failures + @faults
    end

    # False if a worker failed, a checksum is wrong or was never compared,
    # the workers were not started alike, or a floor did not run parket's
    # plan: the numbers of such a run are not to be trusted. Two gems that
    # disagree on a shape with no closed form here are reported, column by
    # column, but do not fail the run: nothing here says which of the two
    # is right. A column the matrix declares as mapped differently by
    # design is not a disagreement, provided it agrees in the common form.
    def sound?
      failures.empty? && checksums("WRONG").empty?
    end

    def print
      puts header
      puts "\n== Results (ms per call; best and median over #{@options.rounds} rounds x #{@options.reps} reps; " \
           "a rep is the mean of `calls` calls) =="
      puts table(detail_rows, right: [3, 4, 5, 6, 7, 8, 9, 10, 11, 12])
      puts "gc is the collections in a rep and, in brackets, the part of the timed reps that was spent in them."
      print_read_ratios unless @summary.all? { |kase| kase[:writes] }
      sections = [*write_sections, threads, contention, object_floors, gvl, collection, shapes, mappings, skipped,
                  problems]
      sections.each { |lines| puts "", lines unless lines.empty? }
    end

    def print_read_ratios
      puts "\n== parket against parquet-ruby and the arrow floor =="
      puts table(ratio_rows, right: [2, 3, 4, 5, 6, 8, 9])
      puts "pq/parket above 1 means parket is faster; shape says what that ratio compares: like (both gems hand over " \
           "the same objects),"
      puts "native (parket hands over something else, listed under parket-native shapes) or unverified (the check " \
           "pass could not tell)."
      puts "x floor is time over the arrow-rs decode of the same selection under parket's plan:"
      puts "on as many threads, with long row groups cut into the same pieces and the same string columns read as " \
           "dictionary keys."
      puts "The serial floor is that decode on the calling thread, as parket plans it for threads: 0."
      unless @summary.all? { |kase| kase[:floors].empty? }
        puts "The floor reads the file as parket does: by position (pread), through one descriptor on every thread."
      end
      return unless @summary.any? { |kase| kase[:id] == "O1" }

      puts "O1 opens the file and reads its footer, which is all its floor does: there x floor is 1 within noise."
    end

    def write(dir)
      FileUtils.mkdir_p(dir)
      name = [Time.parse(@stamp[:started_at]).utc.strftime("%Y%m%dT%H%M%SZ"), @stamp[:host], @stamp.dig(:git, :sha)]
      path = File.join(dir, "#{name.compact.join('-')}.json")
      stamp = @stamp.merge(parket: parket_version, parket_default_threads: parket_default_threads,
                           worker_ruby: worker_ruby, workers: launches)
      File.write(path, JSON.pretty_generate(stamp: stamp, sound: sound?, failures: failures, cases: @summary))
      path
    end

    private

    # --- per-case summary ----------------------------------------------

    def summarize(kase)
      floors = kase.floors.map { |name, second| floor_result(kase, name, second) }.compact
      impls = kase.scans.keys.filter_map { |impl| impl_result(kase, impl) }
      floor_best = floors.first && floors.first[:best_s]
      impls.each { |r| r[:x_floor] = r[:best_s] / floor_best if r[:best_s] && floor_best }
      floors.each { |r| r[:x_floor] = r[:best_s] / floor_best }
      parket = impls.find { |r| r[:impl] == "parket" }
      pq, pq_case = parquet_ruby_time(kase, impls)
      ratio = (pq / parket[:best_s] if pq && parket && parket[:best_s])
      shapes = compared_shapes(impls, pq_case)
      {
        id: kase.id, title: kase.title, file: kase.shape && !kase.writes ? "#{kase.shape}.parquet" : nil,
        suite: kase.suite, writes: kase.writes ? true : false, write: (write_summary(kase) if kase.writes),
        threads: kase.threads, contended: kase.contended ? true : false,
        expected_checksum: @expected[kase.id], results: impls, floors: floors,
        ratios: {
          parquet_ruby_over_parket: ratio,
          parquet_ruby_from: pq_case,
          parket_x_floor: parket && parket[:x_floor],
          parquet_ruby_x_floor: (pq / floor_best if pq && floor_best),
          serial_floor_s: serial_floor(floors)&.dig(:best_s)
        },
        group: group(shapes, ratio), shape_differences: differences(shapes),
        checksum_differences: (checksum_differences(kase) unless @expected[kase.id])
      }
    end

    def parquet_ruby_time(kase, impls)
      own = impls.find { |r| r[:impl] == "parquet-ruby" }
      return [own[:best_s], kase.id] if own && own[:best_s]

      other = kase.pq_from && @timed[["parquet-ruby", kase.pq_from]]
      return [nil, nil] unless other && other[:status] == "ok"

      [other[:rounds].flat_map { |round| round["times_s"] }.min, kase.pq_from]
    end

    def impl_result(kase, impl)
      entry = @timed[[impl, kase.id]]
      return nil unless entry

      base = { impl: impl, status: entry[:status], call: entry[:call] || kase.scans[impl].call }
      return base.merge(reason: entry[:reason], error: entry[:error]).compact unless entry[:status] == "ok"

      rounds = entry[:rounds]
      check = @checks[[impl, kase.id]] || {}
      threads = { default_threads: rounds.first["default_threads"], decode_threads: rounds.first["decode_threads"] }
      # From the process that ran the scan once; see `--probe`.
      loaded = check["rss_loaded_kb"]
      peak = check["rss_kb"]
      timed_peak = entry[:rss_kb].compact.max
      base.merge(
        stats(rounds.map { |round| round["times_s"] }),
        impl_version: rounds.first["impl_version"], ruby: rounds.first["ruby"], yjit: rounds.first["yjit"],
        bundler: rounds.first["bundler"], **threads.compact,
        heap_live_slots: median(rounds.filter_map { |round| round["heap_live_slots"] }),
        heap_available_slots: median(rounds.filter_map { |round| round["heap_available_slots"] }),
        inner: rounds.map { |round| round["inner"] },
        allocs: median(rounds.flat_map { |round| round["allocs"] }),
        allocs_range: rounds.flat_map { |round| round["allocs"] }.minmax,
        gc_count: median(rounds.flat_map { |round| round["gc_count"] }),
        gc_major: median(rounds.flat_map { |round| round["gc_major"] || [] }),
        gc_ms: median(rounds.flat_map { |round| round["gc_ms"] }),
        gc_share: gc_share(rounds),
        rss_peak_mb: peak && (peak / 1024.0).round(1),
        rss_scan_mb: peak && loaded && ((peak - loaded) / 1024.0).round(1),
        rss_peak_timed_mb: timed_peak && (timed_peak / 1024.0).round(1),
        rss_peaks_mb: check["rss_kb_seen"]&.map { |kb| kb && (kb / 1024.0).round(1) },
        stalls_ms: check["stalls_ms_seen"],
        checksum: check["checksum"], check: verdict(kase, impl, check),
        shape: check["shape"], gvl: check["gvl"],
        **(kase.writes ? written(rounds, check) : {})
      )
    end

    # +threads+ is the count the floor planned for, as `threads:` of
    # `Parket.open`, and +workers+ the threads it decoded on: none for the
    # calling thread, and never more than it had tasks. +dictionary+ names
    # the columns it read as keys into dictionaries, and +scans+ says how
    # many scans the case is (one per column for buffers read apart).
    def floor_result(kase, name, batch)
      entry = @floors[Bench.floor_key(kase, name, batch, @layouts)]
      return nil unless entry && entry[:status] == "ok" && entry[:rounds].any?
      return write_floor_result(kase, name, batch, entry) if kase.writes

      rounds = entry[:rounds]
      first = rounds.first
      peak = entry[:rss_kb].compact.max
      { impl: "floor", status: "ok", call: batch == 8192 ? name : "#{name}, batch #{batch}", case: name,
        batch_size: batch, threads: first["threads"], workers: first["workers"], scans: first["scans"],
        tasks: first["tasks"], dictionary: first["dictionary"],
        rows: first["rows"], batches: first["batches"], inner: rounds.map { |round| round["inner"] },
        rss_peak_mb: peak && (peak / 1024.0).round(1) }.compact.merge(stats(rounds.map { |round| round["times_s"] }))
    end

    # Of a case's floors, the decode on the calling thread: the last of
    # them, and the only one of a case that parket runs without threads.
    def serial_floor(floors)
      floors.reverse.find { |floor| floor[:threads].to_i.zero? }
    end

    # The threads a floor decoded on. A result without the count (it names
    # only the threads the floor was asked for) is taken at its word.
    def floor_workers(floor)
      (floor[:workers] || floor[:threads]).to_i
    end

    def on_threads(count)
      case count
      when 0 then "on the calling thread"
      when 1 then "on one thread"
      else "on #{count} threads"
      end
    end

    # How a floor decoded, for the detail table: its threads, its tasks and
    # the columns it read as dictionary keys.
    def floor_plan(floor)
      return "" unless floor[:tasks]

      scans = floor[:scans].to_i > 1 ? "#{floor[:scans]} scans, " : ""
      keys = floor[:dictionary].to_a.empty? ? "" : ", keys: #{floor[:dictionary].join(' ')}"
      "#{scans}#{floor[:tasks]} #{floor[:tasks] == 1 ? 'task' : 'tasks'} #{on_threads(floor_workers(floor))}#{keys}"
    end

    # The part of the timed reps that was garbage collection.
    def gc_share(rounds)
      seconds = rounds.sum { |round| round["times_s"].sum * round["inner"].to_i }
      return nil unless seconds.positive?

      (rounds.sum { |round| round["gc_ms"].sum } / 1000.0 / seconds).round(3)
    end

    def stats(times_by_round)
      times = times_by_round.flatten
      { best_s: times.min, median_s: median(times), spread_pct: ((times.max - times.min) / times.min * 100).round(1),
        times_s: times_by_round }
    end

    def median(values)
      return nil if values.empty?

      sorted = values.sort
      middle = sorted.size / 2
      sorted.size.odd? ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2.0
    end

    # "ok" matches the closed form. On a shape that has no closed form
    # here, "agree" means the gems match each other, "mapped" that they
    # differ in nothing but the columns the matrix declares as read
    # differently by design, and "DIFFER" that they differ in more.
    def verdict(kase, impl, check)
      checksum = check["checksum"]
      return nil unless checksum

      expected = @expected[kase.id]
      return checksum == expected ? "ok" : "WRONG" if expected

      others = (kase.scans.keys - [impl]).filter_map { |other| @checks[[other, kase.id]] }
      others = others.select { |other| other["checksum"] }
      return "alone" if others.empty?
      return "agree" if others.all? { |other| other["checksum"] == checksum }

      designed = others.all? { |other| state_differences(kase, check, other).all? { |found| found[:by_design] } }
      designed ? "mapped" : "DIFFER"
    end

    # The columns in which parket's check of a case differs from
    # parquet-ruby's; nil unless both ran.
    def checksum_differences(kase)
      parket, other = %w[parket parquet-ruby].map { |impl| @checks[[impl, kase.id]] }
      return nil unless parket && other && parket["checksum"] && other["checksum"]

      state_differences(kase, parket, other).map do |found|
        found.merge(parket: found[:states][0], parquet_ruby: found[:states][1]).except(:states)
      end
    end

    # The columns whose digests differ between two checks of one case, by
    # name. One is +by_design+ if the matrix declares it mapped and both
    # checks digest it alike in the common form. Checks that cannot be
    # compared column by column give one difference that names no column.
    def state_differences(kase, mine, theirs)
      rows = [mine, theirs].map { |check| check["checksum"].to_s[/\A\d+/] }
      names = mine["columns"]
      unless names && names == theirs["columns"] && rows.uniq.size == 1
        return [{ column: nil, states: [mine["checksum"], theirs["checksum"]], by_design: false }]
      end

      names.each_index.filter_map do |index|
        states = [mine["states"][index], theirs["states"][index]]
        next if states.uniq.size == 1

        name = names[index]
        mapping = (kase.mapped || {})[name]
        common = [mine, theirs].map { |check| (check["canonical"] || {})[name] }
        { column: name, states: states, mapping: mapping&.why, common: (common if mapping),
          by_design: mapping && common.all? && common.uniq.size == 1 ? true : false }.compact
      end
    end

    def checksums(verdict)
      @summary.flat_map do |kase|
        kase[:results].select { |r| r[:check] == verdict }.map do |r|
          "#{kase[:id]} #{r[:impl]}: #{r[:checksum]}" \
            "#{", the closed form gives #{kase[:expected_checksum]}" if kase[:expected_checksum]}"
        end
      end
    end

    # One line per case whose gems differ in more than the matrix declares.
    def differing
      @summary.filter_map do |kase|
        found = (kase[:checksum_differences] || []).reject { |difference| difference[:by_design] }
        next if found.empty?

        parts = found.map do |difference|
          text = "#{difference[:column] ? "column #{difference[:column]}" : 'not comparable by column'}: " \
                 "parket #{difference[:parket]}, parquet-ruby #{difference[:parquet_ruby]}"
          if difference[:common]
            text += " (declared as mapped by design, but the common form differs too: " \
                    "#{difference[:common].map { |state| state || 'none' }.join(' against ')})"
          end
          text
        end
        "#{kase[:id]}, #{parts.join('; ')}"
      end
    end

    # --- what the results say about the measurement ----------------------

    def measured
      @summary.flat_map { |kase| kase[:results].select { |r| r[:status] == "ok" }.map { |r| [kase, r] } }
    end

    # A timed number whose checksum was never compared with the closed form
    # the case has. Whatever lost the checksum, the number is unchecked.
    def unverified
      measured.filter_map do |kase, r|
        next unless kase[:expected_checksum] && !%w[ok WRONG].include?(r[:check])
        # The loop of a stream case builds the rows and writes no file.
        next if kase[:writes] && r[:impl] == "ruby"

        "#{r[:impl]} #{kase[:id]}: timed, but its checksum was not compared with the closed form " \
          "#{kase[:expected_checksum]}"
      end
    end

    # How the Ruby workers were started: whether Bundler was loaded, and
    # the range of their live heap slots, and of all their heap slots,
    # before the first scan.
    def launches
      started = measured.map(&:last)
      { bundler: started.map { |r| r[:bundler] }.uniq,
        heap_live_slots: started.filter_map { |r| r[:heap_live_slots] }.minmax,
        heap_available_slots: started.filter_map { |r| r[:heap_available_slots] }.minmax }
    end

    # Ruby workers that did not start alike. How often a scan collects
    # depends on the heap it starts on, so a time from a process under
    # Bundler and one from a plain process are not comparable: the row
    # cases differ by about 5%, and parket's batches of every column, which
    # collect four times as often in a plain process, by more than that.
    def unlike_launches
      found = []
      modes = measured.group_by { |_kase, r| r[:bundler] }
      if modes.size > 1
        listed = modes.map { |mode, pairs| "#{mode.inspect} in #{pairs.first[1][:impl]} #{pairs.first[0][:id]}" }
        found << "workers were not started alike: Bundler loaded is #{listed.join(', ')}"
      end
      heaps = measured.filter_map { |kase, r| r[:heap_live_slots] && [r[:heap_live_slots], r[:impl], kase[:id]] }
      low, high = heaps.minmax
      if low && high[0] > low[0] * HEAP_TOLERANCE
        found << "workers did not start on the same heap: #{high[1]} #{high[2]} held #{high[0].round} live slots " \
                 "before its first scan, #{low[1]} #{low[2]} #{low[0].round}"
      end
      found
    end

    # A floor that did not run parket's plan, as far as the results of
    # both can tell: the ratio to it compares two different amounts of
    # work. The floor copies the rules of parket's plan (see
    # benchmark/tools/src/bin/floor.rs); this is what shows when one of
    # them changed in parket alone.
    def unlike_floors
      @summary.flat_map do |kase|
        floor = kase[:floors].first
        parket = parket_of(kase)
        # A write floor is held to the file, not to a plan: `write_faults`.
        next [] unless floor && parket && !kase[:writes]

        found = [unlike_batches(kase, floor, parket), unlike_threads(kase, floor, parket),
                 unlike_decode_threads(kase, floor, parket), *unlike_strings(kase, floor, parket)]
        found.compact.map { |text| "floor #{kase[:file]}:#{floor[:case]}: #{text}, so it did not run parket's plan" }
      end
    end

    # One reader per row group, and pieces of whole batches: the floor
    # decodes the batches parket yields, on any number of threads.
    def unlike_batches(kase, floor, parket)
      shape = parket[:shape]
      return unless shape && shape["unit"].to_s.start_with?("batch")
      # 8192 is the batch size of every `each_batch` in the matrix.
      return unless floor[:batch_size] == 8192 && floor[:batches] != shape["units"]

      "decoded #{floor[:batches]} batches where parket #{kase[:id]} yields #{shape['units']}"
    end

    # The matrix picks the floor of a case that names no `threads:` from
    # what it takes parket's default to be (`Bench.default_threads`).
    def unlike_threads(kase, floor, parket)
      wanted = kase[:threads] || parket[:default_threads]
      # Opening a file decodes on no thread, whatever the count.
      return unless wanted && floor[:threads] && floor[:case] != "open" && floor[:threads] != wanted

      "planned for threads: #{floor[:threads]} where parket #{kase[:id]} is opened with #{wanted}"
    end

    # The worker counts the decode threads of a scan of every column in
    # batches of 8192 rows, so only the floor of such a scan can be held to
    # that count.
    def unlike_decode_threads(kase, floor, parket)
      return unless kase[:threads] && parket[:decode_threads] && floor[:workers]
      return unless floor[:case] =~ /\A(all|range_par\d+)\z/ && floor[:batch_size] == 8192
      return if floor[:workers] == parket[:decode_threads]

      "decoded #{on_threads(floor[:workers])} where a scan of parket #{kase[:id]} starts #{parket[:decode_threads]} " \
        "decode threads"
    end

    # parket makes one String per cell of a string column, except where
    # its plan has the column decoded as keys into dictionaries: there
    # equal cells share one object. So the check pass shows which columns
    # parket read that way, wherever its sample holds a value twice.
    def unlike_strings(kase, floor, parket)
      shape = parket[:shape]
      # Positions name the columns of an Array unit, and a floor names them.
      return [] unless floor[:dictionary] && shape && shape["unit"].to_s.end_with?("_hash")

      (shape["columns"] || []).filter_map do |column|
        strings = column["strings"]
        next unless strings && strings["values"] < strings["cells"]

        shared = strings["objects"] < strings["cells"]
        keys = floor[:dictionary].include?(column["name"])
        if keys && !shared
          "decoded #{column['name']} as dictionary keys where parket #{kase[:id]} makes a String for every cell"
        elsif shared && !keys
          "decoded #{column['name']} cell by cell where parket #{kase[:id]} read it as dictionary keys"
        end
      end
    end

    # Worth a line under Problems, but no reason to distrust the run.
    def notes
      short_reps + below_floor + slower_with_threads + buffers_over_floor + major_collections + unverified_shapes +
        stale_flags + write_notes
    end

    # Reps start after a full collection and a scan keeps nothing, so its
    # garbage is all young and minor collections are all it should need.
    # Ruby runs a major one when a minor one leaves a pool of the heap
    # nearly without free slots, which depends on how full the process's
    # heap was to begin with: the same scan takes half the time in a
    # process that loaded a little less. Such a time is real but not stable.
    #
    # One or two major collections in a rep are Ruby's ordinary course (the
    # old generation grew past its limit); it takes many, and a good part
    # of the time spent collecting, to be this.
    #
    # It is the stronger of two statements. A time depends on the heap
    # without one major collection too, wherever most of it is collection
    # of any kind; `collection` lists those results.
    MAJOR_COLLECTIONS = 10
    MAJOR_SHARE = 0.1
    GC_SHARE = 0.25

    def major_collections
      measured.filter_map do |kase, r|
        major = r[:gc_major]
        next unless major && major >= MAJOR_COLLECTIONS && major >= MAJOR_SHARE * r[:gc_count]
        next unless r[:gc_share] && r[:gc_share] >= GC_SHARE

        "  MAJOR GC #{kase[:id]} #{r[:impl]}: #{major.round} of the #{r[:gc_count].round} collections in a rep were " \
          "major ones and #{(r[:gc_share] * 100).round}% of its time was garbage collection; the time depends on " \
          "how full the heap of the process was, not only on the scan"
      end
    end

    # A rep far shorter than MIN_REP_SECONDS is a few calls of a process
    # that is not warm yet. Not reported for `--warmup 0`, which asks for
    # exactly that.
    def short_reps
      return [] if @options.warmup.zero?

      lines = @summary.flat_map do |kase|
        (kase[:results] + kase[:floors]).filter_map do |r|
          next unless r[:status] == "ok"

          lengths = r[:inner].zip(r[:times_s]).filter_map do |inner, times|
            inner * times.min if inner && inner < MAX_INNER
          end
          shortest = lengths.min
          next unless shortest && shortest < 0.5 * MIN_REP_SECONDS

          file = kase[:writes] ? "#{kase[:write][:shape]}:#{r[:case]}:t#{r[:threads]}" : "#{kase[:file]}:#{r[:case]}"
          name = r[:impl] == "floor" ? "floor #{file}" : "#{r[:impl]} #{kase[:id]}"
          "  SHORT REPS #{name}: a rep lasted #{Report.ms(shortest)} ms where #{Report.ms(MIN_REP_SECONDS)} ms " \
            "is the aim; its time is that of a process still warming up"
        end
      end
      lines.uniq
    end

    def below_floor
      @summary.filter_map do |kase|
        ratio = kase[:ratios][:parket_x_floor]
        next unless ratio && ratio < 0.97

        floor = kase[:floors].first
        # A write wraps an encode, and has no plan the floor could exceed.
        work, more = kase[:writes] ? %w[encode encoded] : %w[decode decoded]
        "  BELOW FLOOR #{kase[:id]}: parket takes #{Report.ratio(ratio)}x the time of the arrow-rs #{work} it wraps " \
          "(#{floor[:call]}, #{on_threads(floor_workers(floor))}); the " \
          "floor does more than parket's plan, parket #{more} on more threads than the floor, or the run was too " \
          "noisy to say"
      end
    end

    # A `threads:` scan is allowed to gain nothing, where building the
    # objects is all the time for instance, but not to cost: this much over
    # `threads: 0` is beyond what two runs of one case differ by.
    THREADS_TOLERANCE = 1.02

    def slower_with_threads
      thread_groups.merge(thread_groups(writes: true)).flat_map do |_name, cases|
        serial = parket_of(cases.find { |kase| kase[:threads].zero? })
        next [] unless serial

        cases.filter_map do |kase|
          threaded = parket_of(kase)
          next unless threaded && kase[:threads].positive? && threaded[:best_s] > serial[:best_s] * THREADS_TOLERANCE

          cost = Report.ratio(threaded[:best_s] / serial[:best_s])
          "  SLOWER WITH THREADS #{kase[:id]} (#{kase[:title]}): #{cost}x the time of threads: 0 " \
            "(#{Report.ms(threaded[:best_s])} ms against #{Report.ms(serial[:best_s])} ms)"
        end
      end
    end

    # A packed buffer is the decode and one copy, so it has no business
    # being far from its floor.
    BUFFER_CEILING = 1.5

    def buffers_over_floor
      @summary.filter_map do |kase|
        parket = parket_of(kase)
        ratio = kase[:ratios][:parket_x_floor]
        next unless parket && parket.dig(:shape, "buffers") && ratio && ratio > BUFFER_CEILING

        "  BUFFER OVER FLOOR #{kase[:id]} (#{kase[:title]}): #{Report.ratio(ratio)}x the arrow-rs decode of its " \
          "columns (#{kase[:floors].first[:call]}), where a buffer adds one copy to it"
      end
    end

    def parket_of(kase)
      kase && kase[:results].find { |r| r[:impl] == "parket" && r[:status] == "ok" }
    end

    # The `threads:` cases, grouped into one selection on one file each
    # and ordered by thread count: { "P1.B1.rg16" => [t0, t1, t4, t8] }.
    #
    # Of the read cases, or with +writes+ of the write cases, whose
    # `threads:` are encoder threads and are reported in a table of their
    # own (`WriteReport#write_threads`).
    def thread_groups(writes: false)
      counted = @summary.select { |kase| kase[:threads] && kase[:writes] == writes }
      counted.group_by { |kase| kase[:id].sub(/\.t\d+\z/, "") }.transform_values do |cases|
        cases.sort_by { |kase| kase[:threads] }
      end
    end

    def stale_flags
      pending = @cases.to_h { |kase| [kase.id, kase] }
      measured.filter_map do |kase, r|
        next unless pending.fetch(kase[:id]).pending?(r[:impl])

        "  NOT PENDING #{kase[:id]}: #{r[:impl]} runs it, but the matrix still marks it pending; take the flag " \
          "away in benchmark/#{kase[:writes] ? 'write_cases' : 'cases'}.rb so that a skip fails from now on"
      end
    end

    # --- fairness -------------------------------------------------------

    # What a case's ratio to parquet-ruby compares. nil where the case has
    # no such ratio. "unverified" where it has one and the check pass left
    # nothing to compare the two results by: no evidence of a difference is
    # not evidence of a like-for-like comparison.
    def group(shapes, ratio)
      return ("unverified" if ratio) unless shapes

      differences(shapes).empty? ? "like-for-like" : "parket-native"
    end

    # What the two gems hand the caller in a case, parket's first, or nil
    # unless both are known. +pq_case+ is the case parquet-ruby's time is
    # taken from: this one, or the one a case without a parquet-ruby scan
    # borrows it from (`pq_from`). The ratio printed for P1.B1.t4 sets
    # parket's batches against those of parquet-ruby's B1, so that is the
    # shape it is judged by.
    def compared_shapes(impls, pq_case)
      parket = impls.find { |r| r[:impl] == "parket" }&.dig(:shape)
      other = pq_case && @checks.dig(["parquet-ruby", pq_case], "shape")
      shapes = [parket, other].map { |shape| comparable(shape) }
      shapes.all? ? shapes : nil
    end

    # Results of these classes are put together from the cells of a scan.
    COLLECTIONS = %w[Array Hash].freeze

    # The shape a result is compared by, or nil where the check pass has
    # none. A scan that yields is compared by what it yields. One that
    # returns its result has used up its units itself: packed buffers are
    # compared as such, a scan that read rows or batches by the sample of
    # those (`Scan#consumes`), and a single object, a row count for one, by
    # its class. A list of numbers with no such sample says nothing of the
    # objects it was computed from.
    def comparable(shape)
      return shape unless shape && shape["unit"] == "value"
      return shape if shape["buffers"]

      shape["consumes"] || (shape unless COLLECTIONS.include?(shape["container"]))
    end

    # What a parket result is that the parquet-ruby result is not, from
    # `compared_shapes`. A case with any of these is not a like-for-like
    # comparison.
    def differences(shapes)
      return [] unless shapes

      parket, other = shapes
      if parket["buffers"]
        types = parket["buffers"].map { |buffer| buffer["type"] }.uniq.join(", ")
        return ["packed #{types} buffer where parquet-ruby yields one Ruby object per cell"]
      end
      return ["yields #{parket['unit']} where parquet-ruby yields #{other['unit']}"] if parket["unit"] != other["unit"]

      found = []
      if parket["container"] != other["container"]
        found << "container is #{parket['container']} (parquet-ruby: #{other['container']})"
      end
      found << "hash keys differ: #{parket['keys']} (parquet-ruby: #{other['keys']})" if parket["keys"] != other["keys"]
      (parket["columns"] || []).zip(other["columns"] || []).each do |mine, theirs|
        next unless theirs

        found.concat(column_differences(mine, theirs))
      end
      found.uniq
    end

    # A ratio to parquet-ruby that the check pass could not classify.
    def unverified_shapes
      @summary.filter_map do |kase|
        next unless kase[:group] == "unverified"

        "  UNVERIFIED SHAPE #{kase[:id]}: its ratio to parquet-ruby is printed, but the check pass sampled nothing " \
          "to tell whether the two gems hand over the same objects there"
      end
    end

    SHAPE_WORDS = { "like-for-like" => "like", "parket-native" => "native" }.freeze

    # A case's group as the tables print it.
    def shape_word(kase)
      SHAPE_WORDS.fetch(kase[:group], kase[:group].to_s)
    end

    def column_differences(mine, theirs)
      found = []
      if mine["classes"] != theirs["classes"]
        found << "#{mine['name']} is #{mine['classes'].join('/')} (parquet-ruby: #{theirs['classes'].join('/')})"
      end
      strings = mine["strings"]
      others = theirs["strings"]
      return found unless strings && others

      found << "String values are frozen (parquet-ruby: mutable)" if strings["frozen"] && !others["frozen"]
      found << "String values are mutable (parquet-ruby: frozen)" if !strings["frozen"] && others["frozen"]
      if strings["objects"] < strings["cells"] && others["objects"] == others["cells"]
        found << "#{mine['name']}: one String object per distinct value (parquet-ruby: one per cell)"
      end
      found
    end

    # --- text -----------------------------------------------------------

    def header
      git = @stamp[:git]
      cpu = @stamp[:cpu]
      pq = @stamp[:parquet_ruby]
      lines = []
      lines << "parket benchmark, suite #{@options.suite}: #{@options.rounds} rounds x " \
               "(#{@options.warmup} warmup + #{@options.reps} reps), one process per implementation and case"
      lines << "  machine  #{@stamp[:host]}: #{cpu[:model]}, #{cpu[:logical]} logical CPUs, #{@stamp[:os]}"
      lines << "  load     #{@stamp[:loadavg_before].join(' ')} before, #{@stamp[:loadavg_after].join(' ')} after"
      lines << "  ruby     #{worker_ruby || @stamp[:ruby]}"
      lines << "  workers  #{launch_text}" unless measured.empty?
      lines << "  parket   #{parket_version || '(no result)'} at #{git[:sha]}#{' (dirty)' if git[:dirty]}; " \
               "parquet #{@stamp[:crates]['parquet']}, magnus #{@stamp[:crates]['magnus']}, " \
               "rb-sys #{@stamp[:crates]['rb-sys']}; #{@stamp[:rustc]}"
      if parket_default_threads
        lines << "  threads  Parket.default_threads is #{parket_default_threads}: the most decode threads of a case " \
                 "that names no `threads:`"
      end
      if pq
        lines << "  parquet-ruby  #{pq[:version]} #{pq[:platform]}, " \
                 "#{pq[:precompiled] ? 'the precompiled gem' : 'BUILT FROM SOURCE HERE, not the precompiled gem'} " \
                 "(#{pq[:path].delete_prefix("#{ROOT}/")})"
      end
      lines
    end

    # Next to the numbers, because it moves them: under Bundler's larger
    # heap a row case is about 5% faster than in a plain process, and
    # parket's batches of every column collect a quarter as often. The free
    # slots matter as the live ones do, so both are named.
    def launch_text
      state = launches
      slots = state[:heap_live_slots].compact.map(&:round).uniq.join(" to ")
      heap = state[:heap_available_slots].compact.map(&:round).uniq.join(" to ")
      mode = case state[:bundler]
             when [true] then "every Ruby worker under `bundle exec` with benchmark/Gemfile"
             when [false] then "every Ruby worker without Bundler"
             else "NOT STARTED ALIKE (see Problems)"
             end
      "#{mode}; #{slots} live heap slots before the first scan#{", of #{heap} in the heap" unless heap.empty?}"
    end

    def worker_ruby
      @summary.flat_map { |kase| kase[:results] }.filter_map { |r| r[:ruby] }.first
    end

    def parket_version
      @summary.flat_map { |kase| kase[:results] }.filter_map { |r| r[:impl_version] if r[:impl] == "parket" }.first
    end

    def parket_default_threads
      @summary.flat_map { |kase| kase[:results] }.filter_map { |r| r[:default_threads] }.first
    end

    def measured?(kase)
      kase[:results].any? { |r| r[:status] == "ok" }
    end

    def detail_rows
      head = ["case", "impl", "call", "best", "median", "spread", "calls", "x floor", "pq/parket", "allocs",
              "gc (share)", "rss MB (scan)", "stall ms", "check", "shape / plan"]
      rows = [head]
      @summary.select { |kase| measured?(kase) }.each do |kase|
        lines = kase[:results].map { |r| result_row(kase, r) } + kase[:floors].map { |r| result_row(kase, r) }
        lines.each_with_index { |line, index| rows << [index.zero? ? kase[:id] : "", *line] }
      end
      rows
    end

    def result_row(kase, result)
      unless result[:status] == "ok"
        status = result[:status] == "skipped" ? Report.skip_word(result[:reason]) : result[:status]
        return [result[:impl], result[:call], status, *[""] * 11]
      end

      speedup = kase[:ratios][:parquet_ruby_over_parket] if result[:impl] == "parket"
      rss = result[:rss_peak_mb] && "#{result[:rss_peak_mb]}#{" (#{result[:rss_scan_mb]})" if result[:rss_scan_mb]}"
      [result[:impl], result[:call], Report.ms(result[:best_s]), Report.ms(result[:median_s]),
       "#{result[:spread_pct]}%", median(result[:inner].compact).to_i.to_s, Report.ratio(result[:x_floor]),
       Report.ratio(speedup),
       allocations(result[:allocs]), collections(result), rss.to_s, result.dig(:gvl, "max_stall_ms").to_s,
       result[:check].to_s,
       case result[:impl]
       when "parket" then shape_word(kase)
       when "floor" then kase[:writes] ? write_floor_plan(result) : floor_plan(result)
       else ""
       end]
    end

    # The collections of a rep and the part of the time they took, which
    # for the floor, a process without a collector, is nothing to print.
    def collections(result)
      return "" unless result[:gc_count]

      "#{whole(result[:gc_count])}#{" (#{(result[:gc_share] * 100).round}%)" if result[:gc_share]}"
    end

    # A median of counts: a whole number, or half of one between two reps.
    def whole(count)
      count == count.round ? count.round.to_s : count.round(1).to_s
    end

    def allocations(count)
      return "" unless count

      count >= 100 ? count.round.to_s : count.round(1).to_s
    end

    def ratio_rows
      rows = [["case", "what", "parket ms", "parquet-ruby ms", "floor ms", "serial floor ms", "pq/parket", "shape",
               "parket x floor", "parquet-ruby x floor"]]
      @summary.each do |kase|
        parket = kase[:results].find { |r| r[:impl] == "parket" && r[:status] == "ok" }
        pq = kase[:results].find { |r| r[:impl] == "parquet-ruby" && r[:status] == "ok" }
        next unless parket || pq

        ratios = kase[:ratios]
        borrowed = ratios[:parquet_ruby_from] && ratios[:parquet_ruby_from] != kase[:id]
        floor = kase[:floors].first
        rows << [kase[:id], kase[:title], parket ? Report.ms(parket[:best_s]) : skip_word(kase, "parket"),
                 if pq then Report.ms(pq[:best_s])
                 elsif borrowed then "(#{ratios[:parquet_ruby_from]})"
                 else skip_word(kase, "parquet-ruby")
                 end,
                 floor ? Report.ms(floor[:best_s]) : "-",
                 ratios[:serial_floor_s] ? Report.ms(ratios[:serial_floor_s]) : "-",
                 Report.ratio(ratios[:parquet_ruby_over_parket]), shape_word(kase),
                 Report.ratio(ratios[:parket_x_floor]), Report.ratio(ratios[:parquet_ruby_x_floor])]
      end
      rows
    end

    def skip_word(kase, impl)
      result = kase[:results].find { |r| r[:impl] == impl }
      return "-" unless result

      result[:status] == "skipped" ? Report.skip_word(result[:reason]) : result[:status]
    end

    def table(rows, right: [])
      widths = rows.transpose.map { |column| column.map { |cell| cell.to_s.size }.max }
      rows.map do |row|
        cells = row.each_with_index.map do |cell, index|
          right.include?(index) ? cell.to_s.rjust(widths[index]) : cell.to_s.ljust(widths[index])
        end
        cells.join("  ").rstrip
      end
    end

    def time_of(id, impl, key = :best_s)
      @summary.find { |kase| kase[:id] == id }&.dig(:results)&.find { |r| r[:impl] == impl }&.dig(key)
    end

    # What `threads:` buys, per selection and file.
    def threads
      rows = [["case", "threads:", "decode threads", "best ms", "median ms", "x faster than threads: 0", "floor",
               "floor ms", "x floor", "serial floor ms"]]
      thread_groups.each_value do |cases|
        serial = parket_of(cases.find { |kase| kase[:threads].zero? })
        cases.each do |kase|
          parket = parket_of(kase)
          next unless parket

          floor = kase[:floors].first
          on_caller = kase[:ratios][:serial_floor_s]
          rows << [kase[:id], kase[:threads].to_s, parket[:decode_threads].to_s, Report.ms(parket[:best_s]),
                   Report.ms(parket[:median_s]), (Report.ratio(serial[:best_s] / parket[:best_s]) if serial).to_s,
                   floor ? floor[:call] : "-", floor ? Report.ms(floor[:best_s]) : "", Report.ratio(parket[:x_floor]),
                   on_caller ? Report.ms(on_caller) : ""]
        end
      end
      return [] if rows.size == 1

      ["== Decode threads (P1): parket opened with threads: 0, 1, 4 and 8 ==",
       *table(rows, right: [1, 2, 3, 4, 5, 7, 8, 9]),
       "decode threads is how many threads the operating system shows a scan of every column of the file to " \
       "start: no more than",
       "it has tasks, which are its row groups and, past one thread, the pieces a long row group is cut into.",
       "The floor is arrow-rs under the plan parket makes for that count; the serial floor is the same decode on " \
       "the calling thread."]
    end

    # Medians, because beside a busy thread the best rep is the one that
    # happened to fit inside the scan's own time slice.
    def contention
      lines = [%w[C1.R1 R1], %w[C1.B2 B2]].filter_map do |contended, alone|
        slow = time_of(contended, "parket", :median_s)
        fast = time_of(alone, "parket", :median_s)
        next unless slow && fast

        "  #{contended}: median #{Report.ms(slow)} ms beside a busy Ruby thread, #{Report.ms(fast)} ms alone " \
          "(#{Report.ratio(slow / fast)}x)"
      end
      lines.empty? ? [] : ["== Contention (C1): parket beside one CPU-bound Ruby thread ==", *lines]
    end

    # The pure-Ruby loops of each row case: the case, the loop that makes a
    # String for every cell, the loop that makes one per distinct `cat`, and
    # what they build.
    OBJECT_FLOORS = [%w[R2 F1 F1s arrays], %w[R1 F2 F2s hashes]].freeze

    # Each gem against the Ruby loop that builds the objects the gem
    # yields. They differ in `cat`: a gem whose sample holds fewer String
    # objects than cells shares them, and a loop that copies `cat` for
    # every row builds two million objects more than such a gem does. Set
    # against that loop it looks about a tenth better than it is.
    #
    # Where the loop of a gem's kind did not run, the gem is set against
    # the other one, and the line says what that does to the ratio.
    def object_floors
      lines = OBJECT_FLOORS.flat_map do |id, per_cell, shared, what|
        ran = [per_cell, shared].select { |floor| time_of(floor, "ruby") }
        ran.map do |floor|
          parts = %w[parket parquet-ruby].filter_map { |impl| against_loop(id, impl, floor, floor == shared, ran) }
          strings = floor == shared ? "one String per distinct `cat`" : "a String for every cell"
          "  #{floor}: a Ruby loop builds the 2M rows as #{what}, #{strings}, in " \
            "#{Report.ms(time_of(floor, 'ruby'))} ms#{"; #{parts.join(', ')}" unless parts.empty?}"
        end
      end
      return [] if lines.empty?

      ["== Ruby-object floors (F1, F2, and F1s, F2s with `cat` shared) ==", *lines,
       "A gem stands beside the loop that makes as many String objects as the check pass saw the gem yield."]
    end

    # The ratio of +impl+'s +id+ to the loop +floor+, as text, or nil where
    # the gem did not run or belongs beside the other loop.
    def against_loop(id, impl, floor, floor_shares, ran)
      time = time_of(id, impl)
      return nil unless time

      shares = shares_strings?(id, impl)
      text = "#{impl} #{id} is #{Report.ratio(time / time_of(floor, 'ruby'))}x"
      return text if shares == floor_shares
      # Its own loop ran: the ratio is on that line.
      return nil if ran.size > 1

      if shares
        "#{text} (it yields one String per distinct value of a column, so this loop builds more objects than it does)"
      else
        "#{text} (it yields a String for every cell, so this loop builds fewer objects than it does)"
      end
    end

    # Whether the sample of a result holds a column with fewer String
    # objects than String cells.
    def shares_strings?(id, impl)
      columns = time_of(id, impl, :shape)&.fetch("columns", nil) || []
      columns.any? { |column| (strings = column["strings"]) && strings["objects"] < strings["cells"] }
    end

    # R1, B1 and T1 as both gems run them, then parket's rows, batches and
    # buffer at each thread count.
    GVL_CASES = /\A(R1|B1|T1|P1\.(R1|B1|T1)(\.rg16)?\.t\d+)\z/

    def gvl
      rows = [["case", "impl", "threads:", "scan ms", "ticks", "longest stall ms"]]
      # One selection on one file after the other, each by thread count.
      probed = @summary.select { |kase| kase[:id] =~ GVL_CASES }
      grouped = thread_groups.values.flatten.select { |kase| probed.include?(kase) }
      probed = probed.reject { |kase| kase[:threads] } + grouped
      probed.each do |kase|
        kase[:results].each do |r|
          probe = r[:gvl]
          next unless probe

          opened = if r[:impl] != "parket" then "-"
                   elsif kase[:threads] then kase[:threads].to_s
                   else "default (#{r[:default_threads]})"
                   end
          rows << [kase[:id], r[:impl], opened, Report.ms(probe["elapsed_s"]), probe["ticks"].to_s,
                   probe["max_stall_ms"].to_s]
        end
      end
      return [] if rows.size == 1

      ["== GVL (G1): one untimed scan beside a thread that wants to run every 1 ms ==",
       *table(rows, right: [3, 4, 5]),
       "A scan that never releases the GVL stalls the ticker for a whole 100 ms time slice, or for as long as it " \
       "takes if that is less."]
    end

    # A result this much garbage collection is a time of the collector as
    # much as of the scan.
    GC_BOUND = 1.0 / 3

    # The results that are mostly collection, whatever kind of collection:
    # a scan of every column in batches is half minor collections and not
    # one major one. How many it runs steps with the free slots its process
    # starts with, and not in step for the two gems, so its time and every
    # ratio taken from it hold for the heap of this run. The workers of a
    # run all start alike, which makes the run fair; it does not make the
    # ratio the one a script without Bundler would see. These are also the
    # cases a baseline must not pin.
    def collection
      lines = measured.filter_map do |kase, r|
        next unless r[:gc_share] && r[:gc_share] >= GC_BOUND

        calls = median(r[:inner].compact).to_i
        "  GC BOUND #{kase[:id]} #{r[:impl]}: #{(r[:gc_share] * 100).round}% of its time was garbage collection, " \
          "in #{whole(r[:gc_count])} collections per rep#{" of #{calls} calls" if calls > 1}" \
          "#{", #{whole(r[:gc_major])} of them major" if r[:gc_major].to_f.positive?}"
      end
      return [] if lines.empty?

      ["== Garbage collection: results that are a third or more collection ==", *lines,
       "Such a time, and a ratio taken from it, depends on the heap its process started on (the workers line above) " \
       "as much as on the scan.",
       "Measured on B1: parket collects 60 times per call under `bundle exec`, 243 times in a plain `ruby -Ilib` " \
       "process and 3 times on a",
       "heap of 600,000 slots; parquet-ruby 80, 121 and 6 times. Compare these results within one run, and do not " \
       "pin them in a baseline."]
    end

    def shapes
      by_difference = Hash.new { |hash, key| hash[key] = [] }
      @summary.each { |kase| kase[:shape_differences].each { |text| by_difference[text] << kase[:id] } }
      return [] if by_difference.empty?

      ["== parket-native shapes: these cases are not like for like ==",
       *by_difference.map { |text, ids| "  #{text}: #{ids.join(', ')}" }]
    end

    # Columns the gems read as different objects by design: said here, so
    # that a checksum that differs for this reason is not a problem line.
    def mappings
      by_column = Hash.new { |hash, key| hash[key] = [] }
      @summary.each do |kase|
        (kase[:checksum_differences] || []).each do |difference|
          by_column["#{difference[:column]} #{difference[:mapping]}"] << kase[:id] if difference[:by_design]
        end
      end
      return [] if by_column.empty?

      ["== Type mappings: columns the gems read as different objects by design ==",
       *by_column.map { |text, ids| "  #{text}: #{ids.join(', ')}" },
       "  Every other column of these cases has the same checksum from both gems."]
    end

    def skipped
      by_reason = Hash.new { |hash, key| hash[key] = [] }
      @summary.each do |kase|
        kase[:results].each { |r| by_reason["#{r[:impl]}: #{r[:reason]}"] << kase[:id] if r[:status] == "skipped" }
      end
      return [] if by_reason.empty?

      ["== Skipped: pending in the case matrix (this build does not implement them yet), or a `threads:` case " \
       "whose threads cannot be counted here ==",
       *by_reason.map { |reason, ids| "  #{reason}\n    #{ids.join(', ')}" }]
    end

    def problems
      slower = @summary.filter_map do |kase|
        ratio = kase[:ratios][:parquet_ruby_over_parket]
        next unless ratio && ratio < 1

        "  SLOWER #{kase[:id]} (#{kase[:title]}): parket takes #{Report.ratio(1 / ratio)}x parquet-ruby's time"
      end
      lines = failures.map { |failure| "  FAILED #{failure}" } +
              checksums("WRONG").map { |text| "  WRONG CHECKSUM #{text}" } +
              differing.map { |text| "  CHECKSUMS DIFFER between the gems, #{text}" } + slower + notes
      return ["== Problems ==", *lines] unless lines.empty?

      ["== No failed worker, no wrong or differing checksum, and no case where parket is slower than parquet-ruby =="]
    end
  end

  def self.main(argv)
    options = Run::Options.new(suite: :quick, rounds: 3, reps: 5, warmup: 1, only: nil,
                               impls: [*RUBY_IMPLS, "floor"], data_dir: DATA_DIR, results_dir: RESULTS_DIR,
                               out_dir: OUT_DIR)
    action = :run
    OptionParser.new do |parser|
      parser.banner = "usage: ruby benchmark/run.rb [options]"
      parser.on("--suite NAME", SUITES.map(&:to_s), "quick (the base shape and its variants), full, write (the " \
                                                   "headline write cases) or write-full") do |v|
        options.suite = v.to_sym
      end
      parser.on("--rounds N", Integer, "processes per implementation and case (3)") { |v| options.rounds = v }
      parser.on("--reps N", Integer, "timed reps per process (5)") { |v| options.reps = v }
      parser.on("--warmup N", Integer, "untimed calls before them (1)") { |v| options.warmup = v }
      parser.on("--only GLOBS", Array, "case ids to run, e.g. R1,B*,P1.*") { |v| options.only = v }
      parser.on("--impls LIST", Array, "of #{options.impls.join(',')}") { |v| options.impls = v }
      parser.on("--data DIR", "benchmark data directory") { |v| options.data_dir = File.expand_path(v) }
      parser.on("--results DIR", "where the JSON goes") { |v| options.results_dir = File.expand_path(v) }
      parser.on("--out DIR", "where the write cases put their files (benchmark/data/out)") do |v|
        options.out_dir = File.expand_path(v)
      end
      parser.on("--own-layout", "write cases: the floor cuts row groups and picks encodings by its own reading of " \
                                "parket's rules, and does not copy them from the file parket wrote") do
        options.own_layout = true
      end
      parser.on("--list", "print the case matrix and exit") { action = :list }
      parser.on("--setup", "install the workers' bundles (parquet-ruby, and the same with bigdecimal 3) into " \
                           "benchmark/vendor/bundle and exit") { action = :setup }
    end.parse!(argv)
    abort "run: unexpected argument #{argv.first}" unless argv.empty?
    unknown = options.impls - [*RUBY_IMPLS, "floor"]
    abort "run: unknown implementation #{unknown.join(', ')}" unless unknown.empty?
    abort "run: --rounds and --reps must be at least 1" if options.rounds < 1 || options.reps < 1

    case action
    when :list then list(options.suite)
    when :setup then exit(setup(Launcher.new) ? 0 : 1)
    else exit(Run.new(options, Launcher.new).call ? 0 : 1)
    end
  end

  def self.list(suite)
    rows = [%w[case file parket parquet-ruby floor]]
    cases_for(suite).each do |kase|
      floors = kase.floors.map do |name, second|
        if kase.writes then "#{name}, threads #{second}"
        else second == 8192 ? name : "#{name}, batch #{second}"
        end
      end.join(" / ")
      rows << [kase.id, kase.shape || "-", (kase.scans["parket"] || kase.scans["ruby"])&.call || "-",
               kase.scans["parquet-ruby"]&.call || (kase.pq_from ? "(#{kase.pq_from})" : "-"),
               floors.empty? ? "-" : floors]
    end
    widths = rows.transpose.map { |column| column.map(&:size).max }
    rows.each { |row| puts row.each_with_index.map { |cell, index| cell.ljust(widths[index]) }.join("  ").rstrip }
  end
end

Bench.main(ARGV.dup) if $PROGRAM_NAME == __FILE__
