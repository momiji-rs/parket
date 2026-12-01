# frozen_string_literal: true

# The passes of `worker.rb` for a write case. The worker loads this file when
# its case is one, and extends itself with the module; see `Worker#measure`.

require "fileutils"
require_relative "write_cases"

module Bench
  module WritePasses
    private

    # The directory of this process's files: every call writes a path of
    # its own in it, and it is gone when the process ends.
    def scratch
      @scratch ||= File.join(@out_dir || File.join(@data_dir, "out"), "w#{Process.pid}").tap do |directory|
        FileUtils.mkdir_p(directory)
      end
    end

    def remove_scratch
      FileUtils.rm_rf(@scratch)
    end

    # What the write is given, built once and before any clock.
    def input
      return @input if defined?(@input)

      @input = @case.build_input(@impl, scratch)
    end

    # One write to a fresh path: the seconds and the allocations of the
    # call alone, and the bytes it wrote. The file is removed here, outside
    # the clock: the next call creates its file instead of replacing one,
    # and no rep leaves hundreds of files for the next to write beside.
    def write_once(keep: nil)
      path = keep || File.join(scratch, "#{@written += 1}.parquet")
      given = input
      allocated = GC.stat(:total_allocated_objects)
      started = Bench.now
      result = @scan.run.call(path, given)
      seconds = Bench.now - started
      allocated = GC.stat(:total_allocated_objects) - allocated
      # A StringIO destination holds the file; the check pass reads it
      # from the path as it reads every other.
      File.binwrite(path, result.string) if keep && result.is_a?(StringIO)
      bytes = if result.is_a?(StringIO) then result.string.bytesize
              elsif File.exist?(path) then File.size(path)
              end
      File.delete(path) if !keep && File.exist?(path)
      { seconds: seconds, allocs: allocated, bytes: bytes }
    end

    def write_time
      input
      loaded_kb = resident_kb
      body = nil
      run = lambda do
        first = nil
        seconds = 0.0
        @warmup.times do
          seconds = write_once[:seconds]
          first ||= seconds
        end
        inner = @warmup.zero? ? 1 : calibrated(Bench.inner_for(seconds)) { |count| write_rep(count)[:seconds] }
        reps = Array.new(@reps) { write_rep(inner) }
        # The first call of the process, timed or not: what a small file
        # costs a process that writes one.
        first ||= reps.first[:seconds]
        body = { inner: inner, warmup: @warmup, rss_loaded_kb: loaded_kb, first_s: first.round(9),
                 bytes: reps.last[:bytes],
                 times_s: reps.map { |r| r[:seconds] }, allocs: reps.map { |r| r[:allocs] },
                 gc_count: reps.map { |r| r[:gc_count] }, gc_major: reps.map { |r| r[:gc_major] },
                 gc_ms: reps.map { |r| r[:gc_ms] } }
      end
      @case.contended ? Bench.beside_busy_thread(&run) : run.call
      body
    end

    # As `rep`, for writes: the mean of +inner+ calls, each timed alone.
    def write_rep(inner)
      GC.start(full_mark: true, immediate_sweep: true)
      collections = GC.stat(:count)
      major = GC.stat(:major_gc_count)
      gc_ms = GC.stat(:time)
      calls = Array.new(inner) { write_once }
      { seconds: (calls.sum { |call| call[:seconds] } / inner).round(9),
        allocs: (calls.sum { |call| call[:allocs] } / inner.to_f).round(1),
        bytes: calls.last[:bytes],
        gc_count: GC.stat(:count) - collections,
        gc_major: GC.stat(:major_gc_count) - major,
        gc_ms: GC.stat(:time) - gc_ms }
    end

    # Writes the file once and reads it back through parket, whichever gem
    # wrote it.
    def write_check
      given = { unit: "write", container: @scan.given, container_frozen: false }
      # A loop that only builds rows and a conversion-only run leave no
      # file: there is nothing to read back, only what they were given.
      return { shape: given } if @impl == "ruby" || @case.write.conversion

      path = @keep || File.join(scratch, "check.parquet")
      write_once(keep: path)
      require "parket"
      checked = Bench.read_back(path)
      File.delete(path) unless @keep
      # What the gem was handed, for the fairness report: the file it
      # wrote says nothing of that.
      checked.merge(shape: given)
    end

    def write_digest
      Bench.read_back(@digest)
    end

    # The resident size before the write is what the input takes: the
    # write's own memory is the peak over that, counted from here where
    # the kernel lets the count be started over (`Worker#reset_peak`).
    def write_probe
      return write_spin if @case.contended

      input
      before_kb = resident_kb
      reset_peak
      written = nil
      gvl = Bench.gvl_probe { written = write_once }
      found = { rss_loaded_kb: before_kb, gvl: gvl, bytes: written[:bytes] }
      # After the write, and of no case whose memory a gate holds: the
      # loops allocate nothing, but they are not the write.
      found.merge!(Bench.ruby_probe(gvl[:elapsed_s])) if Bench.against_ruby?(@case, @impl)
      found
    end

    # What the write costs a Ruby thread that only counts, write by write
    # (`Bench::SPIN_WRITES` of them), and the median of each number.
    def write_spin
      input
      before_kb = resident_kb
      reset_peak
      written = nil
      samples = Array.new(Bench::SPIN_WRITES) { Bench.spin_probe { written = write_once } }
      middle = ->(key) { samples.map { |sample| sample[key] }.sort[samples.size / 2] }
      spin = { elapsed_s: middle.call(:elapsed_s), lost_s: middle.call(:lost_s), spins: middle.call(:spins),
               spins_per_s_alone: middle.call(:spins_per_s_alone), samples: samples }
      found = { rss_loaded_kb: before_kb, spin: spin, bytes: written[:bytes] }
      # Once the writes are over and their busy thread has ended.
      found[:time_slice_ms] = Bench.time_slice_ms if Bench.against_ruby?(@case, @impl)
      found.compact
    end
  end
end
