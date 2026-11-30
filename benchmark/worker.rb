# frozen_string_literal: true

# Runs one (implementation, case) pair in a process of its own and prints one
# JSON line. `run.rb` starts it; by hand:
#
#   ruby -Ilib benchmark/worker.rb parket R1 [--reps 5] [--warmup 1] [--data DIR]
#   ruby -Ilib benchmark/worker.rb parket R1 --check
#   ruby -Ilib benchmark/worker.rb parket R1 --probe
#   ruby -Ilib benchmark/worker.rb parquet-ruby WR.base.snappy [--check [--keep FILE]] [--spin] [--out DIR]
#   ruby -Ilib benchmark/worker.rb parket WR.base.snappy --digest FILE
#
# `run.rb` starts every implementation the same way, under `bundle exec` with
# benchmark/Gemfile. Started as above the worker runs too, but on a smaller
# heap (Bundler leaves some 30,000 objects alive), so it collects several
# times as often. On a row case that costs a few percent. On a scan of every
# column in batches it costs parket more, because half of such a scan's time
# is collection: B1 collects 243 times per call here against 60 under
# `bundle exec` (parquet-ruby 121 against 80), and in the one comparison
# made, on a busy machine, took 10 to 25% more CPU time (parquet-ruby 5%).
# Such a number is not comparable with one from `run.rb`. The JSON line says
# how the process was started (`bundler`, `heap_live_slots`,
# `heap_available_slots`).
#
# Timing two implementations in one process couples them (the second runs on
# the heap and the allocator state the first left behind), so a process
# measures exactly one thing and exits.
#
# By default it times the case: warmup calls, then reps, each after a full
# GC. The two untimed passes are processes of their own:
#
# --check  digests every cell the scan yields and describes the objects.
# --probe  runs the scan exactly once, beside a 1 ms ticker thread, and
#          starts no other scan. Run under `/usr/bin/time`, this is also
#          where the peak RSS of one scan comes from: a timed process repeats
#          a short case many times per rep, so its peak depends on how fast
#          the case is, and it counts the threads of a `threads:` case with
#          two more scans.
#
# A write case builds what it is given first, outside every clock, and
# writes each call to a path of its own under `--out` (benchmark/data/out),
# which is removed again outside the clock. Its passes:
#
# --check  writes once and reads the file back through parket's reader,
#          whichever gem wrote it: the checksum of its cells, its schema,
#          its row groups and encodings. `--keep FILE` writes it there and
#          leaves it, for the floor to copy its layout from.
# --probe  as above: one write beside the ticker.
# --spin   a few writes beside a Ruby thread that only counts, and what that
#          thread lost to each. It is what `--probe` runs for a case beside
#          a busy thread, where a ticker would measure that thread.
# --digest FILE  writes nothing: reads FILE back as --check does. This is
#          how the floor's file is held to the same closed form.

# Before anything else is loaded, so that every method is compiled the same
# way in every worker.
RubyVM::YJIT.enable if defined?(RubyVM::YJIT) && RubyVM::YJIT.respond_to?(:enable)

require "json"
require_relative "cases"

module Bench
  class Worker
    def initialize(argv)
      @impl, @case_id = argv.shift(2)
      @mode = :time
      @reps = 5
      @warmup = 1
      @data_dir = DATA_DIR
      @out_dir = nil
      @keep = nil
      @digest = nil
      until argv.empty?
        case (option = argv.shift)
        when "--check" then @mode = :check
        when "--probe" then @mode = :probe
        when "--spin" then @mode = :spin
        when "--digest"
          @mode = :digest
          @digest = File.expand_path(argv.shift)
        when "--keep" then @keep = File.expand_path(argv.shift)
        when "--out" then @out_dir = File.expand_path(argv.shift)
        when "--reps" then @reps = Integer(argv.shift)
        when "--warmup" then @warmup = Integer(argv.shift)
        when "--data" then @data_dir = File.expand_path(argv.shift)
        else abort "worker: unknown option #{option}"
        end
      end
      unless @case_id
        abort "usage: worker.rb <#{RUBY_IMPLS.join('|')}> <case> [--check [--keep FILE]|--probe|--spin|" \
              "--digest FILE] [--reps N] [--warmup N] [--data DIR] [--out DIR]"
      end
      @case = Bench.find_case(@case_id) || abort("worker: unknown case #{@case_id}")
      write_only = @mode == :spin || @digest || @keep || @out_dir
      abort "worker: --spin, --digest, --keep and --out are for write cases" if write_only && !@case.writes
      @scan = @case.scans.fetch(@impl) { abort "worker: case #{@case_id} has no #{@impl} scan" } unless @digest
      @path = @case.path(@data_dir)
      @written = 0
    end

    def run
      version = load_implementation
      head = { impl: @impl, case: @case_id, call: @scan&.call, file: @path && File.basename(@path),
               impl_version: version, ruby: RUBY_DESCRIPTION, yjit: yjit?, **launch_state }
      # Which bundle the process runs in shows in the library a decimal
      # cell is read through.
      head[:bigdecimal] = BigDecimal::VERSION if @case.writes && defined?(BigDecimal::VERSION)
      # parket's own default: what a case that names no count runs on.
      head[:default_threads] = Parket.default_threads if @impl == "parket"
      body = measure
      body = counted(body) if @mode == :time && !body[:skipped]
      # The most this process ever held, where the operating system keeps
      # count of it: the orchestrator reads the peak from `/usr/bin/time`,
      # and a machine that has no such tool (many Linux installations) has
      # this.
      body[:rss_peak_kb] = peak_kb if peak_kb
      puts JSON.generate(head.merge(body))
    end

    private

    def measure
      return __send__(@mode) unless @case.writes

      # The passes of a write case are loaded for a write case only, so
      # that the worker of a read case starts on the heap it always did.
      require_relative "write_worker"
      extend WritePasses
      # Before the input is built: a build that cannot write would build
      # two million rows to learn it.
      Bench.need_writer! if @impl == "parket" && @mode != :digest
      __send__(:"write_#{@mode}")
    rescue *Bench.skip_errors(@case, @impl) => e
      # Of a pending case only, and with what the matrix says it waits for.
      reason = @case.writes && Bench.pending_reason(@case.id)
      { skipped: "#{e.class}: #{"#{reason}: " if reason}#{e.message}" }
    ensure
      remove_scratch if @scratch
    end

    # The timed result with the decode threads of a `threads:` case, or the
    # skip of a process that cannot count them.
    #
    # Only the timed process counts. Counting takes the start of two scans
    # of every column, and the threaded one fills its read-ahead before it
    # is stopped: in the `--probe` process, whose peak RSS the report prints
    # as that of one scan, that added some 20 MB at four threads and 40 MB
    # at eight to every case that names a count. The report reads the count
    # from the timed process and from nowhere else. That process's own peak
    # (`rss_peak_timed_mb`) does include the counting scans.
    #
    # After the reps, not before: a process that has scanned collects
    # differently from then on (a row case 274 times per call where it was
    # 159). A `threads:` case would be timed on another heap than
    # `threads: 0` and than every case that names no count.
    def counted(body)
      threads = Bench.thread_state(@case, @impl, @path)
      threads[:skipped] ? threads : body.merge(threads)
    end

    # The heap this process starts its first scan on. How often a scan
    # collects depends on how much the process already holds, and that is
    # set by how it was started (under Bundler or not), not by the gem; the
    # orchestrator refuses to compare workers that differ here.
    def launch_state
      GC.start(full_mark: true, immediate_sweep: true)
      { bundler: defined?(Bundler) ? true : false, heap_live_slots: GC.stat(:heap_live_slots),
        heap_available_slots: GC.stat(:heap_available_slots) }
    end

    def load_implementation
      case @impl
      when "parket"
        require "parket"
        Parket::VERSION
      when "parquet-ruby"
        require "parquet"
        Parquet::VERSION
      when "ruby"
        RUBY_VERSION
      else
        abort "worker: unknown implementation #{@impl}"
      end
    end

    def yjit?
      defined?(RubyVM::YJIT) && RubyVM::YJIT.enabled? ? true : false
    end

    # Resident memory with the implementation loaded and no scan run yet,
    # in KiB, or nil where it cannot be learned. The peak that
    # `/usr/bin/time` reports includes the interpreter and Bundler; this is
    # what to subtract.
    #
    # It only feeds an informational column, so a machine without `ps` (a
    # slim container image has no procps) gets a blank there, not a failed
    # worker.
    def resident_kb
      if File.readable?("/proc/self/status")
        kb = File.read("/proc/self/status")[/^VmRSS:\s+(\d+)\s+kB/, 1]
        return Integer(kb) if kb
      end
      Integer(`ps -o rss= -p #{Process.pid}`.strip, exception: false)
    rescue SystemCallError
      nil
    end

    # The peak resident memory of this process so far in KiB, from the
    # kernel's own high-water mark (`VmHWM`, Linux), or nil where there is
    # none to read: macOS keeps it for `getrusage` only, which
    # `/usr/bin/time -l` prints.
    def peak_kb
      return nil unless File.readable?("/proc/self/status")

      kb = File.read("/proc/self/status")[/^VmHWM:\s+(\d+)\s+kB/, 1]
      kb && Integer(kb)
    rescue SystemCallError
      nil
    end

    # Starts the kernel's high-water mark over at what the process holds
    # now, where that can be done (Linux: `clear_refs`). The probe pass of
    # a write does it once its input is built: building twenty million
    # rows of buffers peaks 150 MB over what is left of it when the write
    # begins, and without this the peak of the process is that of its
    # preparation, not of its write. Where it cannot be done (macOS) the
    # peak is of the whole process, which there is no lower once the
    # input stands: freed pages stay resident.
    def reset_peak
      File.write("/proc/self/clear_refs", "5") if File.writable?("/proc/self/clear_refs")
    rescue SystemCallError
      nil
    end

    def call
      @scan.run.call(@path, &NOOP)
    end

    def time
      loaded_kb = resident_kb
      body = nil
      run = lambda do
        inner = warm_up
        reps = Array.new(@reps) { rep(inner) }
        body = { inner: inner, warmup: @warmup, rss_loaded_kb: loaded_kb,
                 times_s: reps.map { |r| r[:seconds] }, allocs: reps.map { |r| r[:allocs] },
                 gc_count: reps.map { |r| r[:gc_count] }, gc_major: reps.map { |r| r[:gc_major] },
                 gc_ms: reps.map { |r| r[:gc_ms] } }
      end
      @case.contended ? Bench.beside_busy_thread(&run) : run.call
      body
    end

    # Runs the untimed calls and returns how many calls make one rep.
    #
    # `--warmup 0` asks for no untimed call at all, so nothing is calibrated
    # and a rep is one call.
    def warm_up
      return 1 if @warmup.zero?

      seconds = 0.0
      @warmup.times do
        started = Bench.now
        call
        seconds = Bench.now - started
      end
      calibrated(Bench.inner_for(seconds)) do |inner|
        started = Bench.now
        inner.times { call }
        (Bench.now - started) / inner
      end
    end

    # The count of calls per rep, corrected from whole passes: the block
    # runs one pass at a count and returns the mean seconds of a call.
    def calibrated(inner)
      CALIBRATION_PASSES.times do
        break if inner == 1

        # A whole pass at the current count: it lets the JIT see a short
        # case as often as one rep will, and its mean is a warm call's time.
        # The count from the first call alone is several times too low,
        # because that call paid for everything a process pays for once.
        mean = yield(inner)
        break if mean * inner >= REP_LONG_ENOUGH * MIN_REP_SECONDS

        inner = Bench.inner_for(mean)
      end
      inner
    end

    def rep(inner)
      GC.start(full_mark: true, immediate_sweep: true)
      allocated = GC.stat(:total_allocated_objects)
      collections = GC.stat(:count)
      # A scan whose rows die young gives Ruby no reason for a major
      # collection; one that runs many is on a heap with no room to spare,
      # and its time says more about that heap than about the scan.
      major = GC.stat(:major_gc_count)
      gc_ms = GC.stat(:time)
      started = Bench.now
      inner.times { call }
      seconds = Bench.now - started
      { seconds: (seconds / inner).round(9),
        allocs: ((GC.stat(:total_allocated_objects) - allocated) / inner.to_f).round(1),
        gc_count: GC.stat(:count) - collections,
        gc_major: GC.stat(:major_gc_count) - major,
        gc_ms: GC.stat(:time) - gc_ms }
    end

    def check
      canon = @case.canon(@impl)
      if @scan.unit == :value
        checked = Bench.value_check(call, canon)
        # What it returns says nothing of the units it read and used up.
        checked[:shape][:consumes] = Bench.consumed_shape(@scan.consumes, @path) if @scan.consumes
        return checked
      end

      pass = Check.new(@scan.unit, canon)
      @scan.run.call(@path, &pass)
      pass.result
    end

    def probe
      loaded_kb = resident_kb
      if @case.contended
        # Beside a busy thread the ticker would measure that thread, not
        # the scan.
        Bench.beside_busy_thread { call }
        { rss_loaded_kb: loaded_kb }
      else
        { rss_loaded_kb: loaded_kb, gvl: Bench.gvl_probe { call } }
      end
    end
  end
end

Bench::Worker.new(ARGV.dup).run
