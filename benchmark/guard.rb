#!/usr/bin/env ruby
# frozen_string_literal: true

# The benchmark guard: compares one run of benchmark/run.rb with
# benchmark/baseline.json and says what moved; and holds a run of the write
# cases to the gates of the writer as benchmark/write_gates.json pins them.
#
#   bundle exec rake bench bench:guard      # run the quick suite, then compare it
#   bundle exec rake bench:write bench:guard   # the same for the write cases
#   bundle exec rake bench:guard            # compare the newest run in benchmark/results
#   RESULT=path/to/run.json bundle exec rake bench:guard
#   bundle exec rake bench:baseline         # write the baseline from a run (a quiet machine, the whole suite)
#
# Both files are kept by platform ("arm64-darwin", "x86_64-linux"), and the
# baseline by read and write cases within it: a run is compared with what
# was measured on its own platform, and `bench:baseline` replaces the part
# its run is of and keeps the rest. Neither file names a machine, a
# processor or a directory.
#
# It compares these, and never a time in seconds: the same code differs by
# 20% between sessions on one machine.
#
# - Allocations: the Ruby objects parket allocates per call. The count is a
#   property of the code, the same on every machine and under any load.
# - Ratios within the run: parket's time over the arrow-rs floor's, and
#   parquet-ruby's over parket's. Both sides of a ratio were measured
#   minutes apart on one machine.
# - GVL stalls (read cases): the longest a second Ruby thread waited during
#   the scan, against a ceiling over the baseline's.
# - Bytes (write cases): the size of the file parket wrote, which is a
#   property of the code as the allocations are.
# - The gates (write cases): every gate of the writer's specification that
#   the run can be judged by, against its bound and against the threshold
#   pinned for the platform (`write_gates.rb`).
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
    PINS = File.join(ROOT, "benchmark", "write_gates.json")
    # Of the file, bumped when a baseline written by an older guard can no
    # longer be read. 2: by platform, and by read and write cases; nothing
    # of the machine but its platform and the number of its cores.
    FORMAT = 2

    # An allocation count is exact for a given build of parket and Ruby;
    # this much is room for another Ruby's bookkeeping, not for parket's.
    ALLOCS_TOLERANCE = 0.001
    # Of a write. A write to an IO hands over a String per call of its
    # `write`, and how many calls a file takes moves by one with the
    # timing of its encoders; a `<<` per row of two hundred columns was
    # seen to allocate 1,230 to 1,430 objects in the reps of one process.
    # So a write may differ from its baseline by this many objects where
    # that is more than the tolerance: the per-row counts, which are what
    # a change in the conversion moves, are thousands of times this.
    WRITE_ALLOCS_SLACK = 2
    # Two runs of the same code agree on a ratio within a few percent on a
    # quiet machine and within about ten on a busy one.
    RATIO_TOLERANCE = 0.15
    # A stall is one sample of one scan, and a scheduler's decision as much
    # as parket's. The ceiling is for the difference between a scan that
    # lets other threads run and one that does not: a time slice is 100 ms.
    STALL_FACTOR = 2.0
    STALL_SLACK_MS = 10.0
    # The same rows under the same rules are the same file. This much is
    # for a footer that names another version of the writer.
    BYTES_TOLERANCE = 0.01

    RATIOS = { "parket_x_floor" => "x floor", "parquet_ruby_over_parket" => "pq/parket" }.freeze
    # The suites that are a part of another: a baseline is replaced by
    # the run it is written from, so one of these leaves the rest of the
    # whole suite without a baseline.
    PART_OF = { "quick" => "full", "write" => "write-full" }.freeze
    SIDES = { "read" => "read cases", "write" => "write cases" }.freeze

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

      # --- what a run is of ---------------------------------------------

      # The platform a run was measured on, as both files are kept by it,
      # or nil where its stamp does not say.
      def platform(run)
        stamp = run.fetch("stamp")
        WriteGates.platform(worker_ruby: stamp["worker_ruby"], ruby: stamp["ruby"])
      end

      # "write" for a run of write cases, "read" for any other: a suite
      # holds one kind.
      def side(run)
        cases = run.fetch("cases")
        !cases.empty? && cases.all? { |kase| kase["writes"] } ? "write" : "read"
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
      # - a write beside a busy thread, which takes its own time and a
      #   time slice for every release of the GVL it happens to make;
      # - whatever the run itself reports as GC BOUND or MAJOR GC, by the
      #   rules of the report.
      def unstable(kase, impl)
        return "the temporal and decimal shape has two times per process" if kase["id"].start_with?("X.temporal_decimal.")
        return "a write beside a busy thread takes a time slice per release of the GVL" if kase["writes"] && kase["contended"]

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
      # run it (the pure-Ruby floors, a failed worker, a case of
      # parquet-ruby alone).
      #
      # Of a write case the bytes of parket's file in place of a stall:
      # what a write costs the other threads is a gate's to judge.
      def entry(kase, cases)
        parket = result_of(kase, "parket")
        return nil unless parket

        skipped = unpinned(kase, cases)
        measures = { "allocs" => parket.dig("allocs_range", 0) }
        RATIOS.each_key { |name| measures[name] = kase.dig("ratios", name)&.round(4) }
        if kase["writes"]
          measures["bytes"] = parket["bytes"]
        else
          measures["stall_ms"] = parket.dig("gvl", "max_stall_ms")
        end
        measures.reject! { |name, value| value.nil? || skipped.key?(name) }
        measures["unpinned"] = skipped.values.uniq.join("; ") unless skipped.empty?
        measures
      end

      # Where the numbers of +run+ come from, without anything that names
      # the machine: not its host, which is also in the name of the result
      # file, not its processor, and no path. The platform, the number of
      # cores, the commit, the versions, the parameters and the load.
      def origin(run)
        stamp = run.fetch("stamp")
        params = (stamp["params"] || {}).slice("suite", "rounds", "reps", "warmup", "only", "impls", "own_layout")
        { "platform" => platform(run), "started_at" => stamp["started_at"],
          "cores" => stamp["cpu"]&.slice("logical", "performance_cores"), "ruby" => stamp["ruby"], "git" => stamp["git"],
          "parket" => stamp["parket"], "parket_default_threads" => stamp["parket_default_threads"],
          "parquet_ruby" => stamp.dig("parquet_ruby", "version"), "crates" => stamp["crates"], "params" => params,
          "loadavg_before" => stamp["loadavg_before"], "loadavg_after" => stamp["loadavg_after"] }
      end

      # The part of a baseline that +run+ (a result file of run.rb,
      # parsed) makes: that of its platform and of its kind of cases.
      def section(run)
        cases = run.fetch("cases").to_h { |kase| [kase["id"], kase] }
        { "from" => origin(run),
          "cases" => cases.filter_map { |id, kase| (found = entry(kase, cases)) && [id, found] }.to_h }
      end

      ABOUT = "Written by `bundle exec rake bench:baseline` and read by `bundle exec rake bench:guard`; see " \
              "benchmark/guard.rb. By platform, and by read and write cases. Per case: the objects parket allocates " \
              "per call, its time over the arrow-rs floor, parquet-ruby's time over parket's, and for a read the " \
              "longest GVL stall in ms, for a write the bytes of the file. No seconds, and nothing that names a machine."

      # The baseline with the part of +run+ in it: +before+ (a baseline of
      # this format, or nil) with that part replaced.
      def baseline(run, before = nil)
        platforms = before && before["format"] == FORMAT ? before.fetch("platforms", {}) : {}
        name = platform(run)
        mine = platforms.fetch(name, {}).merge(side(run) => section(run))
        { "format" => FORMAT, "about" => ABOUT,
          "platforms" => platforms.merge(name => mine.sort.to_h).sort.to_h }
      end

      # What stands against making a baseline of +run+: an empty list, or
      # the reasons, the first of which are refusals.
      def objections(run)
        stamp = run.fetch("stamp")
        refusals = []
        refusals << "the run is unsound: #{run['failures'].first(3).join('; ')}" unless run["sound"]
        refusals << "its stamp does not say what platform it was measured on" unless platform(run)
        warnings = [busy(stamp)].compact
        warnings << "the run was of #{stamp.dig('params', 'only').join(',')} only" if stamp.dig("params", "only")
        whole = PART_OF[stamp.dig("params", "suite")]
        if whole
          warnings << "the run was the #{stamp.dig('params', 'suite')} suite, which is a part of #{whole}: the baseline " \
                      "of its platform holds the cases of this run and no others"
        end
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

      # +baseline+ is the part of a baseline that is of the platform and
      # the kind of cases of +run+ (`section`).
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
          check_allocs(verdict, id, was, kase, parket)
          check_bytes(verdict, id, was, parket)
          check_ratios(verdict, id, was, kase, skipped)
          check_stall(verdict, id, was, parket, skipped)
        end
        coverage(verdict, pinned, cases, unstable)
        # A guard that compared nothing has not passed.
        verdict.deviations << "NOTHING COMPARED: no case of the baseline is in this run" unless pinned.keys.intersect?(cases.keys)
        verdict
      end

      # --- the gates of a write run --------------------------------------

      # A run of write cases against the gates as they are pinned for its
      # platform: +pinned+ is the `gates` of that platform in
      # benchmark/write_gates.json. Three things fail it:
      #
      # - GATE: a gate the run fails by its own bound (the table of the
      #   specification, or what `WriteGates::RESTATED` says), unless it
      #   failed when it was pinned and is no worse now, which is listed
      #   as known;
      # - PIN: a gate that passes its bound and has fallen behind the
      #   threshold pinned for it, 0.7 of what was measured;
      # - an unsound run.
      #
      # A gate that the run cannot judge (a case it takes a time from was
      # not run), one that is not pinned, and a pinned case that is not in
      # the run are notes: a run of some cases is compared on those.
      def gates(pinned, run)
        cases = JSON.parse(JSON.generate(run.fetch("cases")), symbolize_names: true)
        pins = pinned.to_h { |gate| [gate.values_at("gate", "id", "what"), gate] }
        verdict = Verdict.new(deviations: [], notes: [], compared: Hash.new(0))
        unless run["sound"]
          verdict.deviations << "UNSOUND: the run says its numbers are not to be trusted: " \
                                "#{run['failures'].first(3).join('; ')}"
        end
        judged = WriteGates.judge(cases).reject(&:reported)
        new = []
        known = []
        judged.each do |found|
          was = pins[[found.gate, found.id, found.what]]
          verdict.compared["gates"] += 1
          new << "#{found.gate} #{found.id}" unless was
          if !found.pass?
            failed_before?(found, was) ? known << gate_line(found, was) : verdict.deviations << "GATE #{gate_line(found, was)}"
          elsif was && behind?(found, was)
            verdict.deviations << "PIN #{gate_line(found, was)}"
          end
        end
        verdict.notes.concat(known.map { |line| "known, it failed when it was pinned and is no worse: #{line}" })
        gate_coverage(verdict, pins, judged, cases, new)
        verdict.deviations << "NOTHING COMPARED: this run can be judged by no gate" if judged.empty?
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

      def check_allocs(verdict, id, was, kase, parket)
        base = was["allocs"]
        now = parket.dig("allocs_range", 0)
        return unless base && now

        verdict.compared["allocation counts"] += 1
        room = base * ALLOCS_TOLERANCE
        room = [room, WRITE_ALLOCS_SLACK].max if kase["writes"]
        return if (now - base).abs <= room

        verdict.deviations << "ALLOCS #{id}: #{count(now)} objects per call where the baseline has " \
                              "#{count(base)} (#{percent(now, base)}; the tolerance is " \
                              "#{ALLOCS_TOLERANCE * 100}%#{", or #{WRITE_ALLOCS_SLACK} objects" if kase['writes']})"
      end

      def check_bytes(verdict, id, was, parket)
        base = was["bytes"]
        now = parket["bytes"]
        return unless base && now

        verdict.compared["file sizes"] += 1
        return if (now - base).abs <= base * BYTES_TOLERANCE

        verdict.deviations << "BYTES #{id}: parket's file is #{now} bytes where the baseline has #{base} " \
                              "(#{percent(now, base)}; the tolerance is #{(BYTES_TOLERANCE * 100).round}%)"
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
        { "cores" => stamp["cpu"]&.slice("logical", "performance_cores"), "ruby" => stamp["ruby"],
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
          verdict.notes << "#{absent.size} cases of the baseline are not in this run: #{listed(absent)}"
        end
        verdict.notes << "#{added.size} cases are not in the baseline: #{listed(added)}" unless added.empty?
        never = pinned.select { |id, was| was["unpinned"] && cases.key?(id) }.keys
        times = (never | unstable)
        return if times.empty?

        verdict.notes << "allocations only, their times are not stable enough to pin (#{times.size}): " \
                         "#{listed(times)}"
      end

      # A list of ids as a note holds it: all of a short one, and the
      # start of one that would fill the screen (a write board is three
      # hundred cases).
      LISTED = 12

      def listed(ids)
        ids.size > LISTED ? "#{ids.first(LISTED).join(', ')}, and #{ids.size - LISTED} more" : ids.join(", ")
      end

      # Whether a gate that fails now failed when it was pinned, and has
      # not gone further from its bound than a pin allows a ratio to move.
      def failed_before?(found, was)
        return false unless was && was["pass"] == false && was["measured"] && found.measured

        if found.direction == :min then found.measured >= was["measured"] * WriteGates::PIN
        else found.measured <= was["measured"] / WriteGates::PIN
        end
      end

      # Whether a gate that passes its bound is behind its pin.
      #
      # Only a pin that is tighter than the bound it was pinned under says
      # more than the gate does. One that is the bound itself (a ratio
      # that was within 0.7 of its bound when it was pinned, and every
      # count, whose number the baseline holds) leaves the verdict to the
      # gate, with the room the gate is judged with: a run that passes
      # G1 to G6 within their 15% is not behind a pin of the same number.
      def behind?(found, was)
        pin = was["pinned"]
        # The file holds a pin to four places, and its bound in full.
        return false unless pin && found.measured && pin.round(4) != was["bound"].round(4)

        found.direction == :min ? found.measured < pin : found.measured > pin
      end

      # "G5 WF.tiny.default pq/parket per file of 100 rows: 2.41 where the
      # gate is >= 3.00 and the pin >= 6.93 (9.90 when it was pinned)".
      def gate_line(found, was)
        sign = found.direction == :min ? ">=" : "<="
        number = ->(value) { WriteGates.number(value) }
        pin = if was && was["pinned"]
                " and the pin #{sign} #{number.call(was['pinned'])} (#{number.call(was['measured'])} when it was pinned)"
              else
                ""
              end
        "#{found.gate} #{found.id} #{found.what}: #{number.call(found.measured)} where the gate is #{sign} " \
          "#{number.call(found.bound)}#{pin}#{" [#{found.note}]" if found.note}"
      end

      def gate_coverage(verdict, pins, judged, cases, new)
        ids = cases.map { |kase| kase[:id] }
        seen = judged.map { |found| [found.gate, found.id, found.what] }
        held = pins.select { |_key, was| was["pinned"] }
        unjudged = held.keys.select { |_gate, id, _what| ids.include?(id) } - seen
        absent = held.keys.map { |_gate, id, _what| id }.uniq - ids
        unless unjudged.empty?
          verdict.notes << "#{unjudged.size} pinned gates of cases in this run could not be judged, or are stated " \
                           "otherwise now (a case they take a time from is not in the run): " \
                           "#{listed(unjudged.map { |gate, id, _what| "#{gate} #{id}" }.uniq)}"
        end
        verdict.notes << "#{absent.size} cases with pinned gates are not in this run: #{listed(absent)}" unless absent.empty?
        verdict.notes << "#{new.size} gates are not pinned, and were held to their bound alone: #{listed(new.uniq)}" unless new.empty?
      end
    end

    USAGE = <<~TEXT
      usage: ruby benchmark/guard.rb [--baseline FILE] [--pins FILE] [RESULT.json]           compare a run with the baseline
             ruby benchmark/guard.rb --write [--baseline FILE] [--pins FILE] [RESULT.json]   write the baseline from a run
      RESULT.json defaults to the newest file in benchmark/results. A run of write cases is also held to the gates
      pinned in benchmark/write_gates.json (--pins), and --write pins them from it.
    TEXT

    MISSING = <<~TEXT
      guard: %<path>s is not there, so nothing was compared.
      The baseline is written from one run of the whole suite on a quiet machine, and then committed:
        bundle exec rake bench:full
        bundle exec rake bench:baseline
    TEXT

    # A baseline that has no part for the run: another platform, or the
    # other kind of cases.
    NO_PART = <<~TEXT
      guard: %<path>s has no %<what>s measured on %<platform>s, so nothing was compared.
      They are written from one run of the whole suite on a quiet machine of that platform, and then committed:
        bundle exec rake %<task>s
        bundle exec rake bench:baseline
    TEXT

    WHAT_TO_DO = <<~TEXT
      what to do: run it again before believing it, on a machine that does nothing else (`bundle exec rake %<task>s
      bench:guard`): a ratio moves by ten percent beside other work. If it stands and the change is not meant, the
      line names the case to look at (`ruby benchmark/run.rb --suite %<suite>s --only ID` runs it alone). If it is
      meant, `bundle exec rake bench:baseline` takes the run as the new baseline%<pins>s; commit what it writes.
    TEXT

    def self.main(argv)
      path = BASELINE
      pins = PINS
      write = false
      parser = OptionParser.new do |o|
        o.banner = USAGE
        o.on("--baseline FILE") { |value| path = File.expand_path(value) }
        o.on("--pins FILE") { |value| pins = File.expand_path(value) }
        o.on("--write") { write = true }
      end
      rest = parser.parse(argv)
      abort USAGE if rest.size > 1
      result = rest.first ? File.expand_path(rest.first) : newest
      abort "guard: there is no run in #{RESULTS_DIR}; `bundle exec rake bench` makes one" unless result
      abort "guard: no such file: #{result}" unless File.file?(result)

      write ? write_baseline(path, pins, result) : guard(path, pins, result)
    end

    def self.write_baseline(path, pins, result)
      run = read(result)
      refusals, warnings = objections(run)
      abort "guard: no baseline from #{result}: #{refusals.join('; ')}" unless refusals.empty?

      before = File.file?(path) ? read(path) : nil
      made = baseline(run, before)
      File.write(path, "#{JSON.pretty_generate(made)}\n")
      name = platform(run)
      puts "#{path}: #{made.dig('platforms', name, side(run), 'cases').size} #{SIDES.fetch(side(run))} of #{name}"
      pin(pins, result) if side(run) == "write"
      warnings.each { |warning| puts "  WARNING: #{warning}" }
      true
    end

    # The gates of a write run, pinned for its platform from that run.
    # Several runs as one board are pinned by hand:
    # `ruby benchmark/write_gates.rb --pin FILE RESULT.json MORE.json`.
    def self.pin(path, result)
      all = WriteGates.all_cases([result])
      verdicts = WriteGates.judge(WriteGates.board(all), all)
      before = File.file?(path) ? JSON.parse(File.read(path), symbolize_names: true) : nil
      File.write(path, "#{WriteGates.pins_text(WriteGates.pins([result], verdicts, before))}\n")
      failed = verdicts.reject(&:pass?)
      puts "#{path}: #{verdicts.count(&:pinned)} gates of #{verdicts.map(&:id).uniq.size} cases pinned" \
           "#{", of which #{failed.size} fail their bound" unless failed.empty?}"
    end

    def self.guard(path, pins, result)
      unless File.file?(path)
        warn format(MISSING, path: path)
        exit 2
      end
      baseline = read(path)
      unless baseline["format"] == FORMAT
        abort "guard: #{path} has format #{baseline['format'].inspect}, this guard reads #{FORMAT}; " \
              "`bundle exec rake bench:baseline` writes one"
      end

      run = read(result)
      name = platform(run) || abort("guard: the stamp of #{result} does not say what platform it was measured on")
      kind = side(run)
      task = kind == "write" ? "bench:write:full" : "bench:full"
      part = baseline.dig("platforms", name, kind)
      pinned = kind == "write" ? pinned_gates(pins, name) : nil
      unless part || pinned
        warn format(NO_PART, path: path, what: SIDES.fetch(kind), platform: name, task: task)
        exit 2
      end

      verdicts = []
      puts "== bench:guard: #{File.basename(result)} against #{File.basename(path)} =="
      if part
        from = part.fetch("from")
        puts "the #{SIDES.fetch(kind)} of #{name}, measured #{from['started_at']} at #{from.dig('git', 'sha')}"
        verdicts << report(compare(part, run))
      else
        puts "note: #{path} has no #{SIDES.fetch(kind)} measured on #{name}: only the gates were compared"
      end
      if pinned
        puts "== bench:guard: the gates of the writer against #{File.basename(pins)}, #{name} =="
        verdicts << report(gates(pinned, run))
      elsif kind == "write"
        puts "note: #{pins} has no gates pinned for #{name}: the gates were not compared"
      end
      deviations = verdicts.sum { |verdict| verdict.deviations.size }
      if deviations.zero?
        puts "guard: nothing moved"
      else
        puts "guard: #{deviations} deviations"
        puts format(WHAT_TO_DO, task: task, suite: kind == "write" ? "write-full" : "full",
                                pins: (" and pins the gates from it" if kind == "write"))
      end
      deviations.zero?
    end

    def self.pinned_gates(path, platform)
      return nil unless File.file?(path)

      found = read(path)
      found["format"] == WriteGates::PINS_FORMAT ? found.dig("platforms", platform, "gates") : nil
    end

    def self.report(verdict)
      compared = verdict.compared.map { |what, count| "#{count} #{what}" }
      puts "compared: #{compared.empty? ? 'nothing' : compared.join(', ')}"
      verdict.notes.each { |note| puts "note: #{note}" }
      verdict.deviations.each { |deviation| puts "  #{deviation}" }
      verdict
    end
  end
end

exit(Bench::Guard.main(ARGV.dup) ? 0 : 1) if $PROGRAM_NAME == __FILE__
