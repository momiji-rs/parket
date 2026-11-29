#!/usr/bin/env ruby
# frozen_string_literal: true

# The benchmark guard: compares one run of benchmark/run.rb with
# benchmark/baseline.json and says what moved.
#
#   bundle exec rake bench bench:guard      # run the quick suite, then compare it
#   bundle exec rake bench:guard            # compare the newest run in benchmark/results
#   RESULT=path/to/run.json bundle exec rake bench:guard
#   bundle exec rake bench:baseline         # write the baseline from a run (a quiet machine, the whole suite)
#
# It compares three things, and never a time in seconds: the same code
# differs by 20% between sessions on one machine.
#
# - Allocations: the Ruby objects parket allocates per call. The count is a
#   property of the code, the same on every machine and under any load.
# - Ratios within the run: parket's time over the arrow-rs floor's, and
#   parquet-ruby's over parket's. Both sides of a ratio were measured
#   minutes apart on one machine.
# - GVL stalls: the longest a second Ruby thread waited during the scan,
#   against a ceiling over the baseline's.
#
# Ratios and stalls are times all the same, and some times are not stable
# enough to pin: see `Guard.unstable`. Allocations are compared for every
# case.

require "json"
require "optparse"
require_relative "run"

module Bench
  module Guard
    BASELINE = File.join(ROOT, "benchmark", "baseline.json")
    # Of the file, bumped when a baseline written by an older guard can no
    # longer be read.
    FORMAT = 1

    # An allocation count is exact for a given build of parket and Ruby;
    # this much is room for another Ruby's bookkeeping, not for parket's.
    ALLOCS_TOLERANCE = 0.001
    # Two runs of the same code agree on a ratio within a few percent on a
    # quiet machine and within about ten on a busy one.
    RATIO_TOLERANCE = 0.15
    # A stall is one sample of one scan, and a scheduler's decision as much
    # as parket's. The ceiling is for the difference between a scan that
    # lets other threads run and one that does not: a time slice is 100 ms.
    STALL_FACTOR = 2.0
    STALL_SLACK_MS = 10.0

    RATIOS = { "parket_x_floor" => "x floor", "parquet_ruby_over_parket" => "pq/parket" }.freeze

    # The outcome of a comparison: what moved, and what is worth knowing
    # about the comparison itself.
    Verdict = Struct.new(:deviations, :notes, :compared, keyword_init: true) do
      def ok?
        deviations.empty?
      end
    end

    class << self
      # The newest run in +dir+, by the UTC time its name starts with.
      def newest(dir = RESULTS_DIR)
        Dir[File.join(dir, "*.json")].max_by { |path| File.basename(path) }
      end

      def read(path)
        JSON.parse(File.read(path))
      end

      # --- which times are pinned ---------------------------------------

      # Why the time of +impl+ in +kase+ is no baseline, or nil if it is
      # one. These are the cases whose best time has more than one mode:
      #
      # - every case of the temporal and decimal shape: the same build gave
      #   745 ms and 830 ms in alternate processes, with the same number of
      #   collections in both;
      # - a scan of every column in batches, which is half minor
      #   collections: how many it runs steps with the free slots its
      #   process starts with;
      # - whatever the run itself reports as GC BOUND or MAJOR GC, by the
      #   rules of the report.
      def unstable(kase, impl)
        return "the temporal and decimal shape has two times per process" if kase["id"].start_with?("X.temporal_decimal.")

        result = result_of(kase, impl)
        return nil unless result
        return "a scan of every column in batches is half garbage collection" if every_column_in_batches?(result)

        collection(result)
      end

      def every_column_in_batches?(result)
        result["impl"] == "parket" && result["call"].to_s.match?(/\beach_batch(?!\()/)
      end

      # The report's two verdicts on a result that is mostly collection.
      def collection(result)
        share = result["gc_share"]
        return nil unless share

        major = result["gc_major"].to_f
        if major >= Report::MAJOR_COLLECTIONS && major >= Report::MAJOR_SHARE * result["gc_count"].to_f &&
           share >= Report::GC_SHARE
          "MAJOR GC: #{major.round} major collections per rep"
        elsif share >= Report::GC_BOUND
          "GC BOUND: #{(share * 100).round}% of its time was garbage collection"
        end
      end

      def result_of(kase, impl)
        kase["results"].find { |result| result["impl"] == impl && result["status"] == "ok" }
      end

      # The case whose parquet-ruby time the pq/parket ratio of +kase+ is
      # taken from: the `threads:` cases borrow that of the plain case.
      def parquet_ruby_case(kase, cases)
        cases[kase.dig("ratios", "parquet_ruby_from")] || kase
      end

      # Why each time-based measure of +kase+ is not pinned, as
      # { measure => reason }; a measure that is pinned is not a key.
      def unpinned(kase, cases)
        parket = unstable(kase, "parket")
        other = unstable(parquet_ruby_case(kase, cases), "parquet-ruby")
        { "parket_x_floor" => parket, "stall_ms" => parket,
          "parquet_ruby_over_parket" => parket || (other && "parquet-ruby: #{other}") }.compact
      end

      # --- the baseline -------------------------------------------------

      # What one case contributes to a baseline, or nil if parket did not
      # run it (the pure-Ruby floors, a failed worker).
      def entry(kase, cases)
        parket = result_of(kase, "parket")
        return nil unless parket

        skipped = unpinned(kase, cases)
        measures = { "allocs" => parket.dig("allocs_range", 0) }
        RATIOS.each_key { |name| measures[name] = kase.dig("ratios", name)&.round(4) }
        measures["stall_ms"] = parket.dig("gvl", "max_stall_ms")
        measures.reject! { |name, value| value.nil? || skipped.key?(name) }
        measures["unpinned"] = skipped.values.uniq.join("; ") unless skipped.empty?
        measures
      end

      # The baseline that +run+ (a result file of run.rb, parsed) makes.
      def baseline(run, source)
        stamp = run.fetch("stamp")
        cases = run.fetch("cases").to_h { |kase| [kase["id"], kase] }
        {
          "format" => FORMAT,
          "about" => "Written by `bundle exec rake bench:baseline` and read by `bundle exec rake bench:guard`; see " \
                     "benchmark/guard.rb. Per case: the objects parket allocates per call, its time over the " \
                     "arrow-rs floor, parquet-ruby's time over parket's, and the longest GVL stall in ms. No seconds.",
          "from" => {
            "result" => File.basename(source), "started_at" => stamp["started_at"], "host" => stamp["host"],
            "os" => stamp["os"], "cpu" => stamp.dig("cpu", "model"), "ruby" => stamp["ruby"], "git" => stamp["git"],
            "parket" => stamp["parket"], "parket_default_threads" => stamp["parket_default_threads"],
            "parquet_ruby" => stamp.dig("parquet_ruby", "version"), "crates" => stamp["crates"],
            "params" => stamp["params"], "loadavg_before" => stamp["loadavg_before"],
            "loadavg_after" => stamp["loadavg_after"]
          },
          "cases" => cases.filter_map { |id, kase| (found = entry(kase, cases)) && [id, found] }.to_h
        }
      end

      # What stands against making a baseline of +run+: an empty list, or
      # the reasons, the first of which are refusals.
      def objections(run)
        stamp = run.fetch("stamp")
        refusals = []
        refusals << "the run is unsound: #{run['failures'].first(3).join('; ')}" unless run["sound"]
        warnings = [busy(stamp)].compact
        warnings << "the run was of #{stamp.dig('params', 'only').join(',')} only" if stamp.dig("params", "only")
        [refusals, warnings]
      end

      # What to say of a run made beside other work, or nil: with more
      # processes wanting a core than half the cores there are, the two
      # sides of a ratio were not measured under the same conditions.
      def busy(stamp)
        load = [stamp["loadavg_before"], stamp["loadavg_after"]].compact.filter_map(&:first).max
        cores = stamp.dig("cpu", "performance_cores") || stamp.dig("cpu", "logical")
        return nil unless load && cores && load > cores / 2.0

        "the machine was busy during the run (load average #{load} on #{cores} cores): its ratios and stalls are noisy"
      end

      # --- the comparison -----------------------------------------------

      def compare(baseline, run)
        cases = run.fetch("cases").to_h { |kase| [kase["id"], kase] }
        pinned = baseline.fetch("cases")
        verdict = Verdict.new(deviations: [], notes: environment(baseline.fetch("from"), run.fetch("stamp")),
                              compared: Hash.new(0))
        unless run["sound"]
          verdict.deviations << "UNSOUND: the run says its numbers are not to be trusted: " \
                                "#{run['failures'].first(3).join('; ')}"
        end
        unstable = []
        pinned.each do |id, was|
          kase = cases[id]
          next unless kase

          parket = result_of(kase, "parket")
          unless parket
            verdict.deviations << "MISSING #{id}: parket did not run it"
            next
          end
          skipped = unpinned(kase, cases)
          unstable << id unless (skipped.keys & was.keys).empty?
          check_allocs(verdict, id, was, parket)
          check_ratios(verdict, id, was, kase, skipped)
          check_stall(verdict, id, was, parket, skipped)
        end
        coverage(verdict, pinned, cases, unstable)
        # A guard that compared nothing has not passed.
        verdict.deviations << "NOTHING COMPARED: no case of the baseline is in this run" unless pinned.keys.intersect?(cases.keys)
        verdict
      end

      private

      # A mean over the calls of a rep, so not always whole.
      def count(objects)
        objects == objects.round ? objects.round.to_s : objects.round(1).to_s
      end

      def percent(now, was)
        was.zero? ? "from none" : format("%+.1f%%", (now - was) / was.to_f * 100)
      end

      def check_allocs(verdict, id, was, parket)
        base = was["allocs"]
        now = parket.dig("allocs_range", 0)
        return unless base && now

        verdict.compared["allocation counts"] += 1
        return if (now - base).abs <= base * ALLOCS_TOLERANCE

        verdict.deviations << "ALLOCS #{id}: #{count(now)} objects per call where the baseline has " \
                              "#{count(base)} (#{percent(now, base)}; the tolerance is " \
                              "#{ALLOCS_TOLERANCE * 100}%)"
      end

      def check_ratios(verdict, id, was, kase, skipped)
        RATIOS.each do |name, label|
          base = was[name]
          now = kase.dig("ratios", name)
          next unless base && now && !skipped.key?(name)

          verdict.compared[label] += 1
          next if (now - base).abs <= base * RATIO_TOLERANCE

          better = name == "parket_x_floor" ? now < base : now > base
          verdict.deviations << "RATIO #{id} #{label}: #{Report.ratio(now)} where the baseline has " \
                                "#{Report.ratio(base)} (#{percent(now, base)}, #{better ? 'better' : 'worse'} for " \
                                "parket; the tolerance is #{(RATIO_TOLERANCE * 100).round}%)"
        end
      end

      def check_stall(verdict, id, was, parket, skipped)
        base = was["stall_ms"]
        now = parket.dig("gvl", "max_stall_ms")
        return unless base && now && !skipped.key?("stall_ms")

        verdict.compared["stalls"] += 1
        ceiling = [base * STALL_FACTOR, base + STALL_SLACK_MS].max
        return if now <= ceiling

        verdict.deviations << "STALL #{id}: another thread waited #{now} ms where the ceiling is " \
                              "#{ceiling.round(2)} ms (#{base} ms in the baseline)"
      end

      # Notes on what the two runs do not share. None of it fails the
      # guard: a count of objects is comparable all the same.
      def environment(from, stamp)
        notes = [busy(stamp)].compact
        { "cpu" => stamp.dig("cpu", "model"), "ruby" => stamp["ruby"],
          "parket_default_threads" => stamp["parket_default_threads"] }.each do |what, now|
          next if from[what] == now

          notes << "the baseline was taken with #{what} #{from[what].inspect} and this run with #{now.inspect}: " \
                   "ratios and stalls are those of another setup"
        end
        notes
      end

      def coverage(verdict, pinned, cases, unstable)
        absent = pinned.keys - cases.keys
        added = cases.select { |id, kase| !pinned.key?(id) && result_of(kase, "parket") }.keys
        unless absent.empty?
          verdict.notes << "#{absent.size} cases of the baseline are not in this run: #{absent.join(', ')}"
        end
        verdict.notes << "#{added.size} cases are not in the baseline: #{added.join(', ')}" unless added.empty?
        never = pinned.select { |id, was| was["unpinned"] && cases.key?(id) }.keys
        times = (never | unstable)
        return if times.empty?

        verdict.notes << "allocations only, their times are not stable enough to pin (#{times.size}): " \
                         "#{times.join(', ')}"
      end
    end

    USAGE = <<~TEXT
      usage: ruby benchmark/guard.rb [--baseline FILE] [RESULT.json]           compare a run with the baseline
             ruby benchmark/guard.rb --write [--baseline FILE] [RESULT.json]   write the baseline from a run
      RESULT.json defaults to the newest file in benchmark/results.
    TEXT

    MISSING = <<~TEXT
      guard: %<path>s is not there, so nothing was compared.
      The baseline is written from one run of the whole suite on a quiet machine, and then committed:
        bundle exec rake bench:full
        bundle exec rake bench:baseline
    TEXT

    def self.main(argv)
      path = BASELINE
      write = false
      parser = OptionParser.new do |o|
        o.banner = USAGE
        o.on("--baseline FILE") { |value| path = File.expand_path(value) }
        o.on("--write") { write = true }
      end
      rest = parser.parse(argv)
      abort USAGE if rest.size > 1
      result = rest.first ? File.expand_path(rest.first) : newest
      abort "guard: there is no run in #{RESULTS_DIR}; `bundle exec rake bench` makes one" unless result
      abort "guard: no such file: #{result}" unless File.file?(result)

      write ? write_baseline(path, result) : guard(path, result)
    end

    def self.write_baseline(path, result)
      run = read(result)
      refusals, warnings = objections(run)
      abort "guard: no baseline from #{result}: #{refusals.join('; ')}" unless refusals.empty?

      made = baseline(run, result)
      File.write(path, "#{JSON.pretty_generate(made)}\n")
      puts "#{path}: #{made['cases'].size} cases from #{File.basename(result)}"
      warnings.each { |warning| puts "  WARNING: #{warning}" }
      true
    end

    def self.guard(path, result)
      unless File.file?(path)
        warn format(MISSING, path: path)
        exit 2
      end
      baseline = read(path)
      unless baseline["format"] == FORMAT
        abort "guard: #{path} has format #{baseline['format'].inspect}, this guard reads #{FORMAT}"
      end

      verdict = compare(baseline, read(result))
      from = baseline.fetch("from")
      puts "== bench:guard: #{File.basename(result)} against #{File.basename(path)} " \
           "(#{from['result']}, #{from['host']}, #{from.dig('git', 'sha')}) =="
      compared = verdict.compared.map { |what, count| "#{count} #{what}" }
      puts "compared: #{compared.empty? ? 'nothing' : compared.join(', ')}"
      verdict.notes.each { |note| puts "note: #{note}" }
      verdict.deviations.each { |deviation| puts "  #{deviation}" }
      puts verdict.ok? ? "guard: nothing moved" : "guard: #{verdict.deviations.size} deviations"
      verdict.ok?
    end
  end
end

exit(Bench::Guard.main(ARGV.dup) ? 0 : 1) if $PROGRAM_NAME == __FILE__
