#!/usr/bin/env ruby
# frozen_string_literal: true

# The gates of the write benchmark (section 5 of the writer's specification),
# judged from the ratios of one run, and the thresholds a later run is held
# to. `run.rb` prints the verdicts of its own run; by hand:
#
#   ruby benchmark/write_gates.rb RESULT.json [MORE.json ...]
#   ruby benchmark/write_gates.rb --pin benchmark/write_gates.json RESULT.json [MORE.json ...]
#
# `--pin` writes the measured ratio and the proposed threshold of every gate
# to a data file: what `guard.rb` is to check write runs against once it
# learns to (the full board, step B2 of the plan). Nothing here compares a
# run with that file.
#
# A gate is a ratio of two `best` times, or of two file sizes, within one
# run. Several result files are read as one board, a later file replacing
# the cases it has in common with an earlier one, but no ratio is ever
# taken across two of them.

require "json"

module Bench
  module WriteGates
    # G1 to G6 are judged with this much room for the noise of a run.
    TOLERANCE = 0.15
    # A threshold is pinned at this part of the measured ratio, and never
    # below (for a ratio that must stay under a bound: above) the table's.
    PIN = 0.7
    # "Batched conversion within 1.5x of 28-38 ns per row on base": the
    # condition of checkpoint 1 on `append_rows` and `append_batch`.
    CONVERSION_NS = 38 * 1.5
    BYTES_OVER_FLOOR = 1.01

    # The speed-ups over parquet-ruby the specification's table asks for,
    # by call and then by shape (`nil`: every other shape).
    SPEEDUP = {
      "WA" => { nil => 4.0, "wide" => 3.0 },
      "WR" => { nil => 6.0, "wide" => 3.0, "payrails" => 4.0, "str1k" => 2.0, "blob" => 2.0 },
      "WH" => { nil => 3.0 },
      "WC" => { nil => 6.0, "wide" => 4.5, "numeric" => 12.0 }
    }.freeze
    GATE_OF = { "WA" => "G1", "WR" => "G1", "WH" => "G1", "WC" => "G2" }.freeze

    # Proposed at checkpoint 1, and not in the specification's table: the
    # speed-up over parquet-ruby that the shapes of long strings can be
    # held to, by run. Their time is the encoder's and the codec's, which
    # both gems share: in a like run parquet-ruby itself is only 1.4 to
    # 1.6 times the serial floor on them, so no binding reaches the
    # table's 6, or its 2 for str1k and blob, there. Checkpoint 1 measured
    # parket at 1.00 to 1.07 times the serial floor and 1.33 to 1.51 times
    # as fast as parquet-ruby in the like run, of which 0.7 is under 1:
    # all the like run can carry is G0, faster than parquet-ruby, and what
    # holds parket there is its distance from the floor (G0t). In a
    # default run parket's own codec and row groups are in the ratio as
    # well: 2.42 to 2.61 on fatrow, 2.09 to 2.33 on str1k and 2.42 to 2.46
    # on blob, encoding on the calling thread, and the numbers here are
    # 0.7 of the lowest of each.
    PROPOSED = {
      "like" => { "fatrow" => 1.0, "str1k" => 1.0, "blob" => 1.0 },
      "default" => { "fatrow" => 1.65, "str1k" => 1.45, "blob" => 1.65 }
    }.freeze

    # One verdict: +measured+ against +bound+, which it has to reach
    # (:min) or stay under (:max). +room+ is the tolerance it is judged
    # with, +binds+ the checkpoint from which the gate binds.
    Verdict = Struct.new(:gate, :id, :what, :measured, :bound, :direction, :room, :binds, :note, keyword_init: true) do
      def pass?
        return false unless measured

        direction == :min ? measured >= bound * (1 - room) : measured <= bound * (1 + room)
      end

      # Passed, but only with the tolerance.
      def narrow?
        pass? && (direction == :min ? measured < bound : measured > bound)
      end

      # The threshold a later run is held to.
      def pinned
        return nil unless measured

        direction == :min ? [bound, measured * PIN].max : [bound, measured / PIN].min
      end

      def word
        if !pass? then "FAIL"
        elsif narrow? then "pass (within #{(room * 100).round}%)"
        else "pass"
        end
      end

      def to_h
        super.merge(pass: pass?, pinned: pinned&.round(4)).compact
      end
    end

    module_function

    def ok(kase, impl)
      kase[:results].find { |result| result[:impl] == impl && result[:status] == "ok" }
    end

    # The cases of the board that have a parket side that ran and wrote a
    # file.
    def written(cases)
      cases.select { |kase| kase[:writes] && !kase.dig(:write, :conversion) && ok(kase, "parket") }
    end

    # Every verdict the board allows, in the order of the table.
    def judge(cases)
      found = written(cases)
      by_id = cases.to_h { |kase| [kase[:id], kase] }
      found.flat_map { |kase| across_the_board(kase) } +
        found.flat_map { |kase| inline(kase, by_id) } +
        found.flat_map { |kase| speedup(kase) } +
        found.flat_map { |kase| stream(kase) } +
        found.flat_map { |kase| tiny(kase) } +
        found.flat_map { |kase| output(kase) } +
        found.flat_map { |kase| size(kase, by_id) } +
        cases.flat_map { |kase| conversion(kase) }
    end

    # G0: parket is faster than parquet-ruby wherever both ran.
    def across_the_board(kase)
      ratio = kase[:ratios][:parquet_ruby_over_parket]
      return [] unless ratio

      [Verdict.new(gate: "G0", id: kase[:id], what: "pq/parket", measured: ratio, bound: 1.0, direction: :min, room: 0,
                   binds: "CP1")]
    end

    # What the conversion-only run of a case would take, put together from
    # the estimate: the conversion itself (+pure+, the writers that were
    # given up less as many that were given nothing) and one of those
    # empty writers, since the conversion-only run opens a file and ends
    # it as every write does. On two million rows that is nothing; on a
    # file of a hundred rows it is nearly all of the run, and a bound
    # without it would hold parket to a file that costs nothing to open.
    #
    # +opened+ is the time of the WO case of the shape and +writers+ how
    # many writers it opens.
    def conversion_only_estimate(pure, opened, writers)
      pure && opened && writers.to_i.positive? ? pure + (opened / writers) : nil
    end

    # How many writers the conversion estimate of a shape opens: one per
    # hand-off's worth of its rows.
    def estimate_writers(shape, rows)
      require_relative "write_cases" unless defined?(Bench::WriteData)
      rows.fdiv(Bench::WriteData::HANDOFF_ROWS[shape]).ceil
    end

    # parket's time over its estimated conversion-only run plus the serial
    # floor, from the cases of the board; nil where one of them is not
    # there.
    def x_estimate_plus_floor(kase, by_id)
      write = kase[:write]
      parket = ok(kase, "parket")
      opened = by_id[write[:open]] && ok(by_id[write[:open]], "parket")
      serial = kase[:ratios][:serial_floor_s]
      only = conversion_only_estimate(kase[:ratios][:conversion_est_s], opened && opened[:best_s],
                                      estimate_writers(write[:shape], write[:rows]))
      parket && only && serial ? parket[:best_s] / (only + serial) : nil
    end

    # G0t: at `threads: 0` parket takes no more than 1.3 times its
    # conversion-only run plus the serial floor. With the conversion-only
    # hook that run is measured; without it, it is the estimate.
    #
    # Not of a stream case: its rows are built inside the clock, and G4
    # holds it to the loop that builds them.
    def inline(kase, by_id)
      return [] unless kase[:threads]&.zero? && kase[:write][:kind] != "WS"

      ratios = kase[:ratios]
      measured, what = if ratios[:parket_x_conversion_plus_floor]
                         [ratios[:parket_x_conversion_plus_floor], "x (conversion + serial floor)"]
                       else
                         [x_estimate_plus_floor(kase, by_id), "x (conversion est. + serial floor)"]
                       end
      return [] unless measured

      [Verdict.new(gate: "G0t", id: kase[:id], what: what, measured: measured, bound: 1.3, direction: :max, room: 0,
                   binds: "CP1")]
    end

    # G1 and G2: the speed-up over parquet-ruby of the row and the column
    # calls, at the default threads.
    def speedup(kase)
      write = kase[:write]
      table = SPEEDUP[write[:kind]]
      ratio = kase[:ratios][:parquet_ruby_over_parket]
      return [] unless table && ratio && kase[:threads].nil? && !kase[:contended]

      shape = (write[:data] || write[:shape]).to_s
      bound = table.fetch(shape, table[nil])
      proposed = PROPOSED.dig(write[:run], shape)
      [Verdict.new(gate: GATE_OF.fetch(write[:kind]), id: kase[:id], what: "pq/parket", measured: ratio,
                   bound: proposed || bound, direction: :min, room: TOLERANCE, binds: "CP3",
                   note: (if proposed
                            "proposed at CP1 in place of the table's #{bound}: the encoder and the codec are most " \
                            "of the time of both gems on long strings"
                          end))]
    end

    # G4: a stream, whose rows are built inside the clock, against
    # parquet-ruby and against the loop that builds the rows plus the
    # serial floor.
    def stream(kase)
      return [] unless kase[:write][:kind] == "WS" && kase[:threads].nil?

      ratios = kase[:ratios]
      [[ratios[:parquet_ruby_over_parket], "pq/parket", 2.0, :min],
       [ratios[:parket_x_ruby_plus_floor], "x (ruby loop + serial floor)", 1.35, :max]].filter_map do |measured, what, bound, direction|
        next unless measured

        Verdict.new(gate: "G4", id: kase[:id], what: what, measured: measured, bound: bound, direction: direction,
                    room: TOLERANCE, binds: "CP2")
      end
    end

    # G5: a file of 100 rows, per file and against the floor.
    def tiny(kase)
      write = kase[:write]
      return [] unless write[:kind] == "WF" && write[:shape] == "tiny" && kase[:threads].nil?

      ratios = kase[:ratios]
      [[ratios[:parquet_ruby_over_parket], "pq/parket per file", 8.0, :min],
       [ratios[:parket_x_floor], "x floor", 4.0, :max]].filter_map do |measured, what, bound, direction|
        next unless measured

        Verdict.new(gate: "G5", id: kase[:id], what: what, measured: measured, bound: bound, direction: direction,
                    room: TOLERANCE, binds: "CP1")
      end
    end

    # G9: the file reads back as the closed form, and is no larger than
    # the floor's.
    def output(kase)
      parket = ok(kase, "parket")
      read = Verdict.new(gate: "G9", id: kase[:id], what: "digest equals the closed form",
                         measured: parket[:check] == "ok" ? 1.0 : 0.0, bound: 1.0, direction: :min, room: 0,
                         binds: "CP1")
      bytes = kase[:ratios][:parket_bytes_over_floor]
      return [read] unless bytes

      [read, Verdict.new(gate: "G9", id: kase[:id], what: "bytes over the floor's", measured: bytes,
                         bound: BYTES_OVER_FLOOR, direction: :max, room: 0, binds: "CP1")]
    end

    # G10: the file against parquet-ruby's. In a default run that is the
    # file parquet-ruby writes told nothing, which is its file of the
    # snappy case the time is borrowed from.
    def size(kase, by_id)
      ratio = kase[:ratios][:parket_bytes_over_parquet_ruby]
      return [] unless ratio

      default = kase[:write][:run] == "default"
      bound = if !default then 1.1
              elsif kase[:write][:shape] == "strmid" then 1.25
              else 1.0
              end
      from = kase[:ratios][:parquet_ruby_from]
      note = "parquet-ruby's file of #{from}" if from && from != kase[:id] && by_id.key?(from)
      [Verdict.new(gate: "G10", id: kase[:id], what: "bytes over parquet-ruby's#{' default file' if default}",
                   measured: ratio, bound: bound, direction: :max, room: 0, binds: "CP1", note: note)]
    end

    # The condition of checkpoint 1 on the conversion layer: what the
    # batched calls spend per row of the base shape before anything is
    # encoded. From the conversion-only run where the build has the hook,
    # from the estimate where it has not; once per call and shape, at the
    # case that names no run of its own (the like run under snappy).
    def conversion(kase)
      write = kase[:write]
      return [] unless kase[:writes] && %w[WR WC].include?(write[:kind]) && write[:shape] == "base"
      return [] unless kase[:id] == "#{write[:kind]}.base.snappy"

      seconds = kase[:ratios][:conversion_s] || kase[:ratios][:conversion_est_s]
      return [] unless seconds

      how = kase[:ratios][:conversion_s] ? "conversion-only run" : "estimate"
      [Verdict.new(gate: "CP1", id: kase[:id], what: "conversion ns per row (#{how})",
                   measured: seconds / write[:rows] * 1e9, bound: CONVERSION_NS, direction: :max, room: 0,
                   binds: "CP1")]
    end

    def number(value)
      value >= 100 ? format("%.0f", value) : format("%.2f", value)
    end

    # The lines of the report: per gate how many cases pass, every case
    # that fails, and the narrowest margins.
    def lines(verdicts, narrowest: 5)
      verdicts.group_by(&:gate).flat_map do |gate, found|
        failed = found.reject(&:pass?)
        margin = ->(v) { v.direction == :min ? v.measured / v.bound : v.bound / v.measured }
        close = (found - failed).select { |v| v.what != "digest equals the closed form" }.min_by(narrowest, &margin)
        head = "  #{gate} (binds from #{found.first.binds}): #{found.size - failed.size} of #{found.size} pass" \
               "#{', within the tolerance only: ' + found.count(&:narrow?).to_s if found.any?(&:narrow?)}"
        [head,
         *failed.map { |v| "    FAIL    #{line(v)}" },
         *close.map { |v| "    #{v.narrow? ? 'narrow ' : 'closest'} #{line(v)}" }]
      end
    end

    def line(verdict)
      bound = "#{verdict.direction == :min ? '>=' : '<='} #{number(verdict.bound)}"
      "#{verdict.id}: #{verdict.what} #{number(verdict.measured)} (#{bound}; pin #{number(verdict.pinned)})" \
        "#{" [#{verdict.note}]" if verdict.note}"
    end

    # The board of several result files: the cases of each, a later file
    # replacing those it shares with an earlier one.
    def board(paths)
      paths.each_with_object({}) do |path, cases|
        run = JSON.parse(File.read(path), symbolize_names: true)
        run[:cases].each { |kase| cases[kase[:id]] = kase.merge(run_file: File.basename(path)) }
      end.values
    end

    # The data file of `--pin`.
    def pins(paths, verdicts)
      stamps = paths.map do |path|
        stamp = JSON.parse(File.read(path), symbolize_names: true)[:stamp]
        { file: File.basename(path), started_at: stamp[:started_at], host: stamp[:host], git: stamp[:git],
          loadavg_before: stamp[:loadavg_before], loadavg_after: stamp[:loadavg_after], params: stamp[:params] }
      end
      { note: "Measured ratios of the write benchmark and the thresholds proposed from them: #{PIN} of the " \
              "measured ratio, never below the table of the specification (section 5). Written by " \
              "benchmark/write_gates.rb --pin; nothing checks a run against this file yet (guard.rb, step B2).",
        tolerance: TOLERANCE, pin: PIN, proposed: PROPOSED, runs: stamps, gates: verdicts.map(&:to_h) }
    end

    def main(argv)
      pin = argv.index("--pin") && argv.slice!(argv.index("--pin"), 2).last
      abort "usage: write_gates.rb [--pin FILE] RESULT.json [MORE.json ...]" if argv.empty?

      verdicts = judge(board(argv))
      puts "== Writing: the gates, from #{argv.map { |path| File.basename(path) }.join(' and ')} =="
      puts lines(verdicts, narrowest: 8)
      if pin
        File.write(pin, "#{JSON.pretty_generate(pins(argv, verdicts))}\n")
        puts "pinned: #{pin}"
      end
      verdicts.select { |verdict| verdict.binds == "CP1" }.all?(&:pass?)
    end
  end
end

exit(Bench::WriteGates.main(ARGV.dup) ? 0 : 1) if $PROGRAM_NAME == __FILE__
