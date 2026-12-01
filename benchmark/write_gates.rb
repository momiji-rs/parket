#!/usr/bin/env ruby
# frozen_string_literal: true

# The gates of the write benchmark (section 5 of the writer's specification),
# judged from the ratios of one run, and the thresholds a later run is held
# to. `run.rb` prints the verdicts of its own run; by hand:
#
#   ruby benchmark/write_gates.rb RESULT.json [MORE.json ...]
#   ruby benchmark/write_gates.rb --pin benchmark/write_gates.json RESULT.json [MORE.json ...]
#
# `--pin` writes the measured value and the threshold of every gate to a
# data file, benchmark/write_gates.json: what `guard.rb` holds a later write
# run to (`bundle exec rake bench:guard`; `bench:baseline` pins from one
# run). The pins are kept by platform ("arm64-darwin", "x86_64-linux"):
# `--pin` replaces those of the platform its runs were measured on and
# keeps the rest. The file names no machine, no processor and no directory,
# so that it can be committed: it says which commit and which load its
# numbers were measured under, and nothing of where.
#
# Three gates are not the table's any more. The full board on two platforms
# showed each to ask for something that is not the writer's to give, and
# each was restated with its reason, which `RESTATED` holds and the report
# prints under the gate: G5 (a file of a hundred rows), G6 (what a write
# costs the other Ruby threads) and G7 (the memory of a file that grows).
#
# A gate is a ratio of two times, of two file sizes or of two peaks of
# memory within one run, or a count of one run. Several result files are
# read as one board, a later file replacing the cases it has in common with
# an earlier one (where it knows as much of them), but nothing is ever
# compared across two of them: a case that takes a number from another case
# takes it from the file it is in itself.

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
    # G7: what a stream write may add to the loop that builds its rows.
    RSS_MB = 48.0
    # G7: four times the rows may raise the memory of the write by this,
    # or by this many MB where that is more.
    GROWTH = 1.25
    GROWTH_MB = 8.0
    # G7: the row groups of a default run, in MiB, and what a writer may
    # hold of them and beside them (`held_mb`).
    ROW_GROUP_MB = 64.0
    BESIDE_MB = 64.0
    # G7: the least memory a write is taken to hold on the smaller of two
    # files, in MB. The budget of the queue: what a writer may hold at any
    # moment whatever its rows. Under it a ratio compares the noise of two
    # processes: the peak of one write of the same file moved between
    # 42.5 and 47.9 MB in ten processes, of which the write's own part is
    # some twelve, and a write of buffers to a fast sink holds 0.5 MB on
    # two million rows and 3 on eight.
    GROWTH_FLOOR_MB = 8.0
    # G8: the objects a write may allocate per row beyond one per decimal
    # cell, and the rows from which on a count per row says anything: a
    # file allocates some sixty objects before its first row (its options,
    # its writer, what `close` returns), which is more than a thousandth
    # of a row on a file of fifty thousand.
    ALLOCS_PER_ROW = 0.001
    ALLOCS_ROWS = 100_000
    # G5: the speed-up over parquet-ruby of a file of a hundred rows, on
    # every platform, in place of the table's 8.
    TINY_SPEEDUP = 3.0
    # G6: the longest a thread that wants to run every millisecond may be
    # kept waiting by a write of buffers, in ms.
    STALL_MS = 10.0
    # G6: an `append_batch` of buffers runs with the GVL released from
    # this many bytes of values on. Under it the writer holds the GVL as it
    # does for rows and Arrays.
    UNHELD_BYTES = 32 << 20
    # G6: what a write that never waits may stall another thread for, over
    # what a Ruby loop of the same duration stalls it for.
    AGAINST_RUBY = 1.25
    # G6: what the busy thread beside a write may lose, over the write's
    # conversion-only time; or that time and one time slice, if more.
    LOSS = 1.5
    # G6: "never the whole write" is asked of a write longer than this
    # many time slices.
    SLICES = 2
    # The time slice Ruby's timer asks for, in ms, for a result that did
    # not measure what its platform gives (100 to 105 ms on x86_64-linux,
    # 111 to 120 ms on arm64-darwin).
    TIME_SLICE_MS = 100.0
    # G6, "on wide, never the whole write": the longest stall over the
    # time of the write. A write that never lets go of the GVL stalls the
    # ticker for all of it: the ratio is then 1 within the ticker's own
    # millisecond (0.96 to 1.02 were measured on such writes), and a write
    # that let go once in the middle is far under it (0.29 and 0.35 on the
    # like runs of the wide shape). Nine tenths or more is the whole write.
    WHOLE_WRITE = 0.9

    # The speed-ups over parquet-ruby the specification's table asks for,
    # by call and then by shape (`nil`: every other shape).
    SPEEDUP = {
      "WA" => { nil => 4.0, "wide" => 3.0 },
      "WR" => { nil => 6.0, "wide" => 3.0, "payrails" => 4.0, "str1k" => 2.0, "blob" => 2.0 },
      "WH" => { nil => 3.0 },
      "WC" => { nil => 6.0, "wide" => 4.5, "numeric" => 12.0 }
    }.freeze
    GATE_OF = { "WA" => "G1", "WR" => "G1", "WH" => "G1", "WC" => "G2" }.freeze

    # The bytes of one value of a column that has a packed form, by the
    # start of its type text.
    PACKED_BYTES = { "int64" => 8, "int32" => 4, "float64" => 8, "float32" => 4, "timestamp" => 8, "date" => 4 }.freeze

    # The gates that are not the table's, each with what it is now and why:
    # printed under the gate, and written into the pins.
    RESTATED = {
      "G5" => [
        "pq/parket per file of 100 rows is held to >= #{TINY_SPEEDUP} on every platform, in place of the table's 8, and " \
        "to the pin of its platform (#{PIN} of what was measured there): parquet-ruby's own cost of such a file " \
        "differs 4.5x between platforms (0.43 ms on x86_64-linux, 1.9 ms on arm64-darwin), so one number cannot " \
        "bind both. The ratio to the floor (<= 4) is the table's."
      ],
      "G6" => [
        "(a) the ticker on the wide shape: a write that never waits is Ruby code to the other threads, so its " \
        "longest stall is held to #{AGAINST_RUBY} times the ticker's stall beside a Ruby loop of the same duration, " \
        "in place of \"never the whole write\", which is asked only of a write longer than #{SLICES} time slices " \
        "(the slice is measured in the probe: 100 ms on x86_64-linux, some 118 ms on arm64-darwin): a shorter write " \
        "that converts and never waits has no wait to release the GVL in.",
        "(b) beside a busy thread, rows and Array columns: that thread may lose max(#{LOSS} x conversion only, " \
        "conversion only + one time slice), in place of 1.3 x conversion only: a write that waits once for its " \
        "encoders hands the GVL over for a whole time slice, whatever its own conversion took.",
        "(c) buffers: an append of #{UNHELD_BYTES >> 20} MiB or more runs with the GVL released and is held to the " \
        "table's 10 ms stall and to #{LOSS} x conversion only; a smaller one holds the GVL as Arrays do, is held by " \
        "(b), and its stall is reported (the `.b64k` cases)."
      ],
      "G7" => [
        "four times the rows may raise the write's own memory to #{GROWTH} times or by #{GROWTH_MB.round} MiB, " \
        "whichever allows more, in place of #{GROWTH} times alone: a write that holds 12 MiB grows by 3 to 5 MiB of " \
        "allocator on arm64-darwin and is flat on x86_64-linux. What it holds is also held to the bound of the " \
        "writer, max(2 G, G + min(3 G, 64 MiB)) + 64 MiB for row groups of G bytes (192 MiB at the default 64 MiB; " \
        "with fewer than 4 threads at most max(threads, 2) x G + 64 MiB). The 48 MiB of a stream stand."
      ]
    }.freeze

    # Proposed at checkpoint 1 and measured again with encoder threads at
    # checkpoints 2 to 4, and not in the specification's table: the
    # speed-up over parquet-ruby that the shapes of long strings can be
    # held to, by run. Their time is the encoder's and the codec's, which
    # both gems share: in a like run parquet-ruby itself is only 1.4 to
    # 1.8 times the serial floor on them, so no binding reaches the
    # table's 6, or its 2 for str1k and blob, there. A like run of these
    # shapes is one row group (the fat rows: two) of one column that
    # carries the bytes, and a column chunk is encoded by one thread:
    # threads change nothing in it, and parket is at 0.98 to 1.07 times
    # the floor. Measured there: 1.55 to 1.79 on fatrow, 1.44 to 1.73 on
    # str1k and 1.38 to 1.71 on blob, of which 0.7 is under 1 for the
    # last. So all the like run can carry is G0, faster than parquet-ruby.
    #
    # In a default run parket's own codec and row groups are in the ratio
    # as well: 2.79 to 3.13 on fatrow, 2.52 to 2.83 on str1k and 2.48 to
    # 3.09 on blob, over two platforms (arm64-darwin and x86_64-linux),
    # the row and the column call, at the default threads. The numbers
    # here are 0.7 of the lowest of each. Threads buy little there as the
    # writer stands: the queue holds 8 MiB and a row group of these shapes
    # is 64 MiB, so one column chunk is encoded at a time.
    PROPOSED = {
      "like" => { "fatrow" => 1.0, "str1k" => 1.0, "blob" => 1.0 },
      "default" => { "fatrow" => 1.95, "str1k" => 1.75, "blob" => 1.7 }
    }.freeze

    # One verdict: +measured+ against +bound+, which it has to reach
    # (:min) or stay under (:max). +room+ is the tolerance it is judged
    # with. A +reported+ verdict is a number the specification asks to be
    # shown and holds to nothing (buffers on eight threads). +count+ is
    # the count a ratio was taken from, where a later run is to be held to
    # the count itself (the allocations of a call, at 0.1%).
    Verdict = Struct.new(:gate, :id, :what, :measured, :bound, :direction, :room, :note, :reported, :count,
                         keyword_init: true) do
      def pass?
        return true if reported
        return false unless measured

        direction == :min ? measured >= bound * (1 - room) : measured <= bound * (1 + room)
      end

      # Passed, but only with the tolerance.
      def narrow?
        !reported && pass? && (direction == :min ? measured < bound : measured > bound)
      end

      # How far the measured value is from the bound: above 1 on the right
      # side of it.
      def margin
        return Float::INFINITY unless measured && measured.positive? && bound.positive?

        direction == :min ? measured / bound : bound / measured
      end

      # The threshold a later run is held to. Of a count, the table's
      # bound: the count itself is what is pinned.
      def pinned
        return nil if reported || !measured
        return bound if count

        direction == :min ? [bound, measured * PIN].max : [bound, measured / PIN].min
      end

      def word
        if reported then "reported"
        elsif !pass? then "FAIL"
        elsif narrow? then "pass (within #{(room * 100).round}%)"
        else "pass"
        end
      end

      def to_h
        super.merge(measured: measured&.round(4), pass: pass?, pinned: pinned&.round(4)).compact
      end
    end

    module_function

    def ok(kase, impl)
      kase && kase[:results].find { |result| result[:impl] == impl && result[:status] == "ok" }
    end

    # The cases of the board that have a parket side that ran and wrote a
    # file.
    def written(cases)
      cases.select { |kase| kase[:writes] && !kase.dig(:write, :conversion) && ok(kase, "parket") }
    end

    # A number of a probe pass. The report holds what the worker printed,
    # with String keys; a result file read back has Symbols throughout.
    def field(hash, key)
      hash && (hash[key] || hash[key.to_s])
    end

    # A case as every other case of its own result file names it.
    def peers(cases)
      cases.to_h { |kase| [[kase[:run_file], kase[:id]], kase] }
    end

    def peer(by_id, kase, id)
      id && by_id[[kase[:run_file], id]]
    end

    # A case as it is: on the rows of its shape, at the threads the case
    # names, alone and to a sink that does not pause.
    def plain?(kase)
      !kase[:contended] && !kase.dig(:write, :scale) && !kase.dig(:write, :sink_delay)
    end

    # Every verdict the board allows, in the order of the table. +all+ is
    # every case of every result file read, where +cases+ holds one of
    # each id.
    def judge(cases, all = cases)
      found = written(cases)
      by_id = peers(all)
      found.flat_map { |kase| across_the_board(kase) } +
        found.flat_map { |kase| inline(kase) } +
        found.flat_map { |kase| speedup(kase) } +
        found.flat_map { |kase| buffers(kase) } +
        found.flat_map { |kase| stream(kase) } +
        found.flat_map { |kase| tiny(kase) } +
        found.flat_map { |kase| beside(kase, by_id) + stalls(kase) } +
        found.flat_map { |kase| memory(kase, by_id) + growth(kase, by_id) + held(kase) } +
        found.flat_map { |kase| allocations(kase) } +
        found.flat_map { |kase| output(kase) } +
        found.flat_map { |kase| size(kase, by_id) } +
        cases.flat_map { |kase| conversion(kase) }
    end

    # G0: parket is faster than parquet-ruby wherever both ran.
    def across_the_board(kase)
      ratio = kase[:ratios][:parquet_ruby_over_parket]
      return [] unless ratio

      [Verdict.new(gate: "G0", id: kase[:id], what: "pq/parket", measured: ratio, bound: 1.0, direction: :min, room: 0)]
    end

    # G0t: at `threads: 0` parket takes no more than 1.3 times its
    # conversion-only run plus the serial floor.
    #
    # Not of a stream case: its rows are built inside the clock, and G4
    # holds it to the loop that builds them.
    def inline(kase)
      return [] unless kase[:threads]&.zero? && kase[:write][:kind] != "WS"

      measured = kase[:ratios][:parket_x_conversion_plus_floor]
      return [] unless measured

      [Verdict.new(gate: "G0t", id: kase[:id], what: "x (conversion only + serial floor)", measured: measured,
                   bound: 1.3, direction: :max, room: 0)]
    end

    # G1 and G2: the speed-up over parquet-ruby of the row and the column
    # calls, at the default threads.
    def speedup(kase)
      write = kase[:write]
      table = SPEEDUP[write[:kind]]
      ratio = kase[:ratios][:parquet_ruby_over_parket]
      return [] unless table && ratio && kase[:threads].nil? && plain?(kase)

      shape = (write[:data] || write[:shape]).to_s
      bound = table.fetch(shape, table[nil])
      proposed = PROPOSED.dig(write[:run], shape)
      [Verdict.new(gate: GATE_OF.fetch(write[:kind]), id: kase[:id], what: "pq/parket", measured: ratio,
                   bound: proposed || bound, direction: :min, room: TOLERANCE,
                   note: (if proposed
                            "in place of the table's #{bound}: the encoder and the codec are most of the time of " \
                            "both gems on long strings"
                          end))]
    end

    # G3: packed buffers against the floor on as many threads. Bound at
    # the default threads; on eight the ratio is reported.
    def buffers(kase)
      ratio = kase[:ratios][:parket_x_floor]
      return [] unless kase[:write][:kind] == "WT" && ratio && plain?(kase) && !kase[:threads]&.zero?

      [Verdict.new(gate: "G3", id: kase[:id], what: "x floor#{", threads: #{kase[:threads]}" if kase[:threads]}",
                   measured: ratio, bound: 1.25, direction: :max, room: TOLERANCE, reported: kase[:threads] ? true : nil)]
    end

    # G4: a stream, whose rows are built inside the clock, against
    # parquet-ruby and against the loop that builds the rows plus the
    # serial floor.
    def stream(kase)
      return [] unless kase[:write][:kind] == "WS" && kase[:threads].nil? && plain?(kase)

      ratios = kase[:ratios]
      [[ratios[:parquet_ruby_over_parket], "pq/parket", 2.0, :min],
       [ratios[:parket_x_ruby_plus_floor], "x (ruby loop + serial floor)", 1.35, :max]].filter_map do |measured, what, bound, direction|
        next unless measured

        Verdict.new(gate: "G4", id: kase[:id], what: what, measured: measured, bound: bound, direction: direction,
                    room: TOLERANCE)
      end
    end

    # G5: a file of 100 rows, per file and against the floor, and a file
    # of 20,000. The first is restated (`RESTATED`): what binds it beyond
    # the bound here is the pin of the platform.
    def tiny(kase)
      write = kase[:write]
      return [] unless write[:kind] == "WF" && kase[:threads].nil?

      ratios = kase[:ratios]
      bounds = if write[:shape] == "tiny"
                 [[ratios[:parquet_ruby_over_parket], "pq/parket per file of 100 rows", TINY_SPEEDUP, :min],
                  [ratios[:parket_x_floor], "x floor", 4.0, :max]]
               else
                 [[ratios[:parquet_ruby_over_parket], "pq/parket per file of #{write[:rows]} rows", 4.0, :min]]
               end
      bounds.filter_map do |measured, what, bound, direction|
        next unless measured

        Verdict.new(gate: "G5", id: kase[:id], what: what, measured: measured, bound: bound, direction: direction,
                    room: TOLERANCE)
      end
    end

    # The bytes of values one `append_batch` of buffers of the case hands
    # over, or nil for a case that hands over something else.
    def append_bytes(kase)
      write = kase[:write]
      return nil unless write[:kind] == "WT"

      row = write[:schema].sum { |_name, type| PACKED_BYTES.fetch(type[/\A[a-z0-9]+/], 0) }
      (write[:batch_rows] || write[:rows]) * row
    end

    # Whether the case appends buffers with the GVL released.
    def released?(kase)
      (append_bytes(kase) || 0) >= UNHELD_BYTES
    end

    # The time slice the probe of +result+ measured, in ms, and whether it
    # did: a result of before the probe measured one is taken at the 100
    # ms Ruby's timer asks for.
    def time_slice(result)
      measured = field(result, :time_slice_ms)
      [measured || TIME_SLICE_MS, measured ? true : false]
    end

    # G6, beside a Ruby thread that never yields: what that thread loses
    # to the write against parket's conversion-only time, and parket's
    # time against parquet-ruby's beside the same thread.
    #
    # By medians. Beside such a thread a write takes its own time plus a
    # time slice for every release of the GVL it makes, and the best of
    # its reps is the one that made none: a number a user sees one time
    # in a few.
    #
    # The loss is restated (`RESTATED`, b and c). A write that holds the
    # GVL while it converts and waits once for its encoders has handed
    # the other thread a time slice, 100 ms or more, however short its
    # conversion was: against a conversion of 60 ms that alone is 2.7
    # times. Only an append of buffers that runs released from its first
    # row to its last costs the other thread nothing but its own
    # conversion.
    def beside(kase, by_id)
      return [] unless kase[:contended]

      parket = ok(kase, "parket")
      other = ok(kase, "parquet-ruby") || ok(peer(by_id, kase, kase[:ratios][:parquet_ruby_from]), "parquet-ruby")
      spin = parket[:spin]
      lost = field(spin, :lost_s)
      conversion = kase[:ratios][:conversion_s]
      found = []
      if lost && conversion&.positive?
        bound, why = loss_bound(kase, parket, conversion)
        found << Verdict.new(gate: "G6", id: kase[:id], what: "the other thread's loss over conversion only",
                             measured: lost / conversion, bound: bound, direction: :max, room: TOLERANCE,
                             note: format("%.1f ms lost, the median of %d writes, against %.1f ms; %s", lost * 1e3,
                                          (field(spin, :samples) || [1]).size, conversion * 1e3, why))
      end
      if other
        found << Verdict.new(gate: "G6", id: kase[:id], what: "parket over parquet-ruby beside the same thread, medians",
                             measured: parket[:median_s] / other[:median_s], bound: 0.5, direction: :max,
                             room: TOLERANCE,
                             note: format("%.1f against %.1f ms; by the best of each %.2f", parket[:median_s] * 1e3,
                                          other[:median_s] * 1e3, parket[:best_s] / other[:best_s]))
      end
      found
    end

    # What the busy thread may lose over the conversion-only time of the
    # write, and why.
    def loss_bound(kase, parket, conversion)
      bytes = append_bytes(kase)
      if released?(kase)
        return [LOSS, "appends of #{bytes >> 20} MiB run with the GVL released"]
      end

      slice, measured = time_slice(parket)
      with_slice = 1 + (slice / 1e3 / conversion)
      held = bytes ? "appends of #{format('%.2f', bytes / 1048576.0)} MiB hold the GVL; " : ""
      if with_slice > LOSS
        [with_slice, "#{held}the bound is conversion only + one time slice of #{slice.round(1)} ms" \
                     "#{' (not measured)' unless measured}"]
      else
        [LOSS, "#{held}the bound is #{LOSS} x conversion only"]
      end
    end

    # G6, beside a thread that wants to run every millisecond: its longest
    # stall during a write of twenty million rows of buffers, and on the
    # wide shape against Ruby code.
    #
    # Both restated (`RESTATED`, a and c). The stall of buffers that are
    # appended in pieces too small to release the GVL for is reported.
    def stalls(kase)
      parket = ok(kase, "parket")
      probe = parket[:gvl]
      write = kase[:write]
      return [] unless probe && plain?(kase) && !kase[:threads]&.zero?

      stall = field(probe, :max_stall_ms)
      elapsed = field(probe, :elapsed_s)
      ticks = "#{field(probe, :ticks)} ticks in #{(elapsed * 1e3).round(1)} ms"
      if write[:kind] == "WT" && write[:shape] == "numeric20m"
        small = !released?(kase)
        [Verdict.new(gate: "G6", id: kase[:id],
                     what: "the ticker's longest stall in ms#{", threads: #{kase[:threads]}" if kase[:threads]}" \
                           "#{", appends of #{write[:batch_rows]} rows" if small}",
                     measured: stall, bound: STALL_MS, direction: :max, room: TOLERANCE, note: ticks,
                     reported: kase[:threads] || small ? true : nil)]
      elsif write[:shape] == "wide" && kase[:threads].nil? && elapsed.positive?
        against_ruby(kase, parket, stall, elapsed, ticks)
      else
        []
      end
    end

    # The ticker beside a write of the wide shape: against the same ticker
    # beside a Ruby loop that ran as long, in the same process; and, of a
    # write longer than two time slices, that its stall is not the whole
    # write.
    def against_ruby(kase, parket, stall, elapsed, ticks)
      ruby = field(parket[:gvl_ruby], :max_stall_ms)
      slice, measured = time_slice(parket)
      found = []
      if ruby&.positive?
        found << Verdict.new(gate: "G6", id: kase[:id],
                             what: "the ticker's longest stall over its stall beside a Ruby loop of the same duration",
                             measured: stall / ruby, bound: AGAINST_RUBY, direction: :max, room: TOLERANCE,
                             note: "#{stall} against #{ruby} ms, #{ticks}")
      end
      if elapsed * 1e3 > SLICES * slice
        found << Verdict.new(gate: "G6", id: kase[:id], what: "the ticker's longest stall over the time of the write",
                             measured: stall / (elapsed * 1e3), bound: WHOLE_WRITE, direction: :max, room: 0,
                             note: "#{stall} ms, #{ticks}; longer than #{SLICES} time slices of #{slice.round(1)} ms" \
                                   "#{' (not measured)' unless measured}")
      end
      found
    end

    # G7: what a stream write adds to the loop that builds its rows,
    # against what parquet-ruby adds told nothing and told to flush every
    # 8 MiB, and in MiB.
    #
    # All three of a default run, which is parket as it is. A like run
    # tells parket to write parquet-ruby's one row group, however large:
    # there the file is the row group and the row group is the memory, by
    # the option the run passes. Against parquet-ruby told nothing, which
    # writes that row group too, that is like for like and it is judged;
    # against parquet-ruby cutting a row group every 8 MiB and against the
    # 48 MiB of parket's own row groups it is not, and the two numbers are
    # reported.
    def memory(kase, by_id)
      write = kase[:write]
      mine = kase[:ratios][:parket_rss_over_loop_mb]
      return [] unless write[:kind] == "WS" && kase[:threads].nil? && plain?(kase) && mine

      told_nothing = peer(by_id, kase, kase[:ratios][:parquet_ruby_from])&.dig(:ratios, :parquet_ruby_rss_over_loop_mb)
      # Not of a case under another bundle: the tuned run is not repeated
      # there.
      tuned = (peer(by_id, kase, "WS.#{write[:shape]}.pq8m")&.dig(:ratios, :parquet_ruby_rss_over_loop_mb) unless write[:bundle])
      held = [mine, 0.0].max
      like = write[:run] == "like" ? true : nil
      one_group = ("one row group of #{write[:rows]} rows, as the like run asks: " if like)
      found = [[told_nothing, "RSS over the loop, over parquet-ruby's told nothing", 0.5, nil],
               [tuned, "RSS over the loop, over parquet-ruby's at flush_threshold: 8 MiB", 1.0, like]]
      found.filter_map do |theirs, what, bound, reported|
        next unless theirs&.positive?

        Verdict.new(gate: "G7", id: kase[:id], what: what, measured: held / theirs, bound: bound, direction: :max,
                    room: 0, reported: reported, note: "#{one_group if reported}#{mine} against #{theirs} MB")
      end + [Verdict.new(gate: "G7", id: kase[:id], what: "RSS over the loop in MB", measured: held, bound: RSS_MB,
                         direction: :max, room: 0, reported: like, note: one_group&.delete_suffix(": "))]
    end

    # What the write of a case holds by itself, in MB, and what it is
    # taken over: the peak of the loop that builds its rows where they
    # are built inside the clock, and otherwise what the process held
    # when the write began.
    def own_memory(kase)
      parket = ok(kase, "parket")
      return nil unless parket

      if kase[:write][:kind] == "WS"
        over = kase[:ratios][:parket_rss_over_loop_mb]
        over && [over, "over the loop"]
      else
        parket[:rss_scan_mb] && [parket[:rss_scan_mb], "over the input"]
      end
    end

    # G7: at the row groups of the default run, four times the rows raise
    # the memory of the write by a quarter at most or by 8 MB at most,
    # behind a slow sink too (restated: `RESTATED`).
    #
    # Of the write's own memory, and not of the peak of the process: that
    # holds the interpreter and, for buffers, the input, which is four
    # times as large by itself.
    #
    # One number for the two allowances: how much of what it may grow by
    # the write did grow by, taking the allowance that leaves it more
    # room. At 1 it has used one of them up.
    def growth(kase, by_id)
      base = peer(by_id, kase, kase.dig(:write, :base))
      mine = own_memory(kase)
      theirs = base && own_memory(base)
      return [] unless mine && theirs

      slow = kase[:write][:sink_delay]
      floored = theirs.first < GROWTH_FLOOR_MB
      ratio = [mine.first, 0.0].max / [theirs.first, GROWTH_FLOOR_MB].max
      more = mine.first - theirs.first
      [Verdict.new(gate: "G7", id: kase[:id],
                   what: "RSS #{mine.last} at #{kase[:write][:scale]}x the rows#{', behind a slow sink' if slow}, " \
                         "of what it may grow by",
                   measured: [[ratio / GROWTH, more / GROWTH_MB].min, 0.0].max, bound: 1.0, direction: :max, room: 0,
                   note: "#{mine.first} against #{theirs.first} MB (#{base[:id]})" \
                         "#{", taken as #{GROWTH_FLOOR_MB} MB: the queue's budget" if floored}: " \
                         "#{format('%.2f', ratio)}x where #{GROWTH}x is allowed, " \
                         "#{format('%+.1f', more)} MB where #{GROWTH_MB.round} are")]
    end

    # What a writer may hold beyond the rows it is given, in MB, at the
    # row groups of the default run and on +threads+ encoder threads: two
    # row groups of values, or one and 64 MiB if that is less, and 64 MiB
    # besides; with fewer than four threads no more row groups than
    # max(threads, 2).
    def held_mb(threads)
      groups = [2 * ROW_GROUP_MB, ROW_GROUP_MB + [3 * ROW_GROUP_MB, 64.0].min].max
      groups = [groups, [threads, 2].max * ROW_GROUP_MB].min if threads < 4
      groups + BESIDE_MB
    end

    # G7: what the write of a file that grows holds, against the bound of
    # the writer. Of the cases the growth is judged on and the cases they
    # are compared with: the rows of the shape and four times as many, as
    # they are and behind a slow sink.
    def held(kase)
      write = kase[:write]
      mine = own_memory(kase)
      return [] unless mine && (write[:scale] || write[:sink_delay]) && write[:run] == "default"

      threads = kase[:threads] || ok(kase, "parket")[:default_threads] || 4
      [Verdict.new(gate: "G7", id: kase[:id], what: "RSS #{mine.last} in MB, against the writer's bound",
                   measured: [mine.first, 0.0].max, bound: held_mb(threads), direction: :max, room: 0,
                   note: "max(2 G, G + min(3 G, 64)) + 64 at G = #{ROW_GROUP_MB.round} MiB, #{threads} threads")]
    end

    # G8: the objects a call allocates per row: none for integers, floats,
    # strings, Times and Dates, and one per BigDecimal cell at most.
    #
    # Of the calls whose rows exist before the clock, and of files large
    # enough for a count per row; the count of a smaller file is reported.
    def allocations(kase)
      write = kase[:write]
      allocs = ok(kase, "parket")[:allocs]
      return [] unless %w[WR WC WA WH WT].include?(write[:kind]) && allocs && kase[:threads].nil? && plain?(kase)

      decimals = write[:schema].count { |_name, type| type.start_with?("decimal") }
      [Verdict.new(gate: "G8", id: kase[:id],
                   what: "allocations per row#{", #{decimals} decimal #{decimals == 1 ? 'column' : 'columns'}" if decimals.positive?}",
                   measured: allocs / write[:rows], bound: decimals + ALLOCS_PER_ROW, direction: :max, room: 0,
                   count: allocs, reported: write[:rows] < ALLOCS_ROWS ? true : nil,
                   note: "#{allocs.round} per call of #{write[:rows]} rows")]
    end

    # G9: the file reads back as the closed form, and is no larger than
    # the floor's.
    def output(kase)
      parket = ok(kase, "parket")
      read = Verdict.new(gate: "G9", id: kase[:id], what: "digest equals the closed form",
                         measured: parket[:check] == "ok" ? 1.0 : 0.0, bound: 1.0, direction: :min, room: 0)
      bytes = kase[:ratios][:parket_bytes_over_floor]
      return [read] unless bytes

      [read, Verdict.new(gate: "G9", id: kase[:id], what: "bytes over the floor's", measured: bytes,
                         bound: BYTES_OVER_FLOOR, direction: :max, room: 0)]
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
      note = "parquet-ruby's file of #{from}" if from && from != kase[:id] && peer(by_id, kase, from)
      [Verdict.new(gate: "G10", id: kase[:id], what: "bytes over parquet-ruby's#{' default file' if default}",
                   measured: ratio, bound: bound, direction: :max, room: 0, note: note)]
    end

    # The condition of checkpoint 1 on the conversion layer: what the
    # batched calls spend per row of the base shape before anything is
    # encoded, from the conversion-only run; once per call, at the case
    # that names no run of its own (the like run under snappy).
    def conversion(kase)
      write = kase[:write]
      return [] unless kase[:writes] && %w[WR WC].include?(write[:kind]) && write[:shape] == "base"
      return [] unless kase[:id] == "#{write[:kind]}.base.snappy" && kase[:ratios][:conversion_s]

      [Verdict.new(gate: "CP1", id: kase[:id], what: "conversion only, ns per row",
                   measured: kase[:ratios][:conversion_s] / write[:rows] * 1e9, bound: CONVERSION_NS, direction: :max,
                   room: 0)]
    end

    def number(value)
      return "-" unless value

      if value >= 100 then format("%.0f", value)
      elsif value >= 0.1 then format("%.2f", value)
      else format("%.4f", value)
      end
    end

    # The lines of the report: per gate how many cases pass, every case
    # that fails, the narrowest margins, and what is only reported.
    def lines(verdicts, narrowest: 5)
      verdicts.group_by(&:gate).flat_map do |gate, found|
        shown, gated = found.partition(&:reported)
        failed = gated.reject(&:pass?)
        close = (gated - failed).reject { |v| v.what == "digest equals the closed form" }.min_by(narrowest, &:margin)
        head = "  #{gate}: #{gated.size - failed.size} of #{gated.size} pass" \
               "#{", within the tolerance only: #{gated.count(&:narrow?)}" if gated.any?(&:narrow?)}" \
               "#{", #{shown.size} reported and not held to the bound" unless shown.empty?}"
        [head,
         *RESTATED.fetch(gate, []).map { |text| "    restated #{text}" },
         *failed.map { |v| "    FAIL     #{line(v)}" },
         *close.map { |v| "    #{v.narrow? ? 'narrow  ' : 'closest '} #{line(v)}" },
         *shown.select { |v| v.gate != "G8" }.map { |v| "    reported #{line(v)}" },
         *reported_counts(shown.select { |v| v.gate == "G8" })]
      end
    end

    # The files too small for a count per row, in one line.
    def reported_counts(shown)
      return [] if shown.empty?

      counts = shown.map { |v| v.count.round }.minmax
      ["    reported #{shown.size} files of fewer than #{ALLOCS_ROWS} rows allocate #{counts.uniq.join(' to ')} " \
       "objects per call, their decimal cells included"]
    end

    def line(verdict)
      bound = "#{verdict.direction == :min ? '>=' : '<='} #{number(verdict.bound)}"
      pin = if verdict.pinned.nil? then ""
            elsif verdict.count then "; pin #{verdict.count.round} per call"
            else "; pin #{number(verdict.pinned)}"
            end
      "#{verdict.id}: #{verdict.what} #{number(verdict.measured)} (#{bound}#{pin})#{" [#{verdict.note}]" if verdict.note}"
    end

    # Every case of several result files, each with the file it is from.
    def all_cases(paths)
      paths.flat_map do |path|
        run = JSON.parse(File.read(path), symbolize_names: true)
        run[:cases].map { |kase| kase.merge(run_file: File.basename(path)) }
      end
    end

    # The board of several result files: one case of each id, a later file
    # replacing those it shares with an earlier one.
    #
    # Unless the later file can judge less of the case: a run of a few
    # cases (the cases beside a busy thread, measured again on a quieter
    # machine) may hold a case without the case it borrows parquet-ruby's
    # time from, or without its conversion-only run, and would take the
    # gates that are stated in those off the board. Such a case stays as
    # the earlier file has it.
    def board(cases)
      judged = cases.group_by { |kase| kase[:run_file] }.flat_map do |_file, found|
        marks = judge(found, cases).group_by(&:id).transform_values { |verdicts| verdicts.map { |v| [v.gate, v.what] } }
        found.map { |kase| [kase, marks.fetch(kase[:id], [])] }
      end
      judged.each_with_object({}) do |(kase, marks), found|
        before = found[kase[:id]]
        found[kase[:id]] = [kase, marks] unless before && !(before.last - marks).empty?
      end.values.map(&:first)
    end

    # The platform a run was measured on, as the pins are kept by it:
    # "arm64-darwin", "x86_64-linux". From the Ruby its workers ran on,
    # with the version of the operating system taken off.
    def platform(stamp)
      found = (stamp[:worker_ruby] || stamp[:ruby]).to_s[/\[([^\]]+)\]\z/, 1]
      found&.sub(/[\d.]+\z/, "")
    end

    # What a result file says of where its numbers come from, without
    # anything that names the machine: the file's own name holds the host,
    # and the stamp its processor and the path of every data file and of
    # the bundle. What is kept is the platform, the commit, the versions
    # and the load.
    def origin(path)
      stamp = JSON.parse(File.read(path), symbolize_names: true)[:stamp]
      params = (stamp[:params] || {}).slice(:suite, :rounds, :reps, :warmup, :impls, :own_layout)
      { platform: platform(stamp), started_at: stamp[:started_at], git: stamp[:git],
        ruby: (stamp[:worker_ruby] || stamp[:ruby]).to_s[/\Aruby [\d.]+/], parket: stamp[:parket],
        parket_default_threads: stamp[:parket_default_threads], parquet_ruby: stamp.dig(:parquet_ruby, :version),
        crates: stamp[:crates]&.slice(:parquet), loadavg_before: stamp[:loadavg_before],
        loadavg_after: stamp[:loadavg_after], cases: stamp.dig(:params, :only)&.size,
        params: params }.compact
    end

    PINS_FORMAT = 2

    # The data file of `--pin`: per platform, the runs and the gates. The
    # ratios of a run are those of its machine (how many cores it has,
    # how fast its memory is against its processor, what its allocator
    # does with freed pages), so a later run is held to the pins of its
    # own platform.
    def pins(paths, verdicts, before = nil)
      origins = paths.map { |path| origin(path) }
      platforms = origins.map { |found| found[:platform] }.uniq
      abort "write_gates: the runs are of #{platforms.join(' and ')}; pin one platform at a time" unless platforms.size == 1

      kept = before && before[:format] == PINS_FORMAT ? before[:platforms] || {} : {}
      { format: PINS_FORMAT,
        note: "Measured values of the write benchmark's gates and the thresholds proposed from them, by platform: " \
              "#{PIN} of the measured ratio (for a bound from above: the ratio over #{PIN}), never looser than the " \
              "table of the specification (section 5) or, for the three gates under `restated`, than what is said " \
              "there. A gate with a `count` is held to the count, at 0.1%. Written by benchmark/write_gates.rb --pin " \
              "(`bundle exec rake bench:baseline` after a write run), which replaces the platform of the runs it is " \
              "given and keeps the others; `bundle exec rake bench:guard` holds a write run to the pins of its platform.",
        tolerance: TOLERANCE, pin: PIN, proposed: PROPOSED, restated: RESTATED,
        platforms: kept.merge(platforms.first.to_sym => { runs: origins, gates: verdicts.map(&:to_h) }) }
    end

    # The pins as the file holds them: laid out to be read and compared,
    # with every gate on a line of its own. A board is fifteen hundred
    # gates, and one key to a line would be twenty thousand lines.
    def pins_text(pins)
      JSON.pretty_generate(pins).gsub(/\{\s*\n\s*"gate":.*?\n\s*\}/m) { |gate| gate.gsub(/\s*\n\s*/, " ") }
    end

    def main(argv)
      pin = argv.index("--pin") && argv.slice!(argv.index("--pin"), 2).last
      abort "usage: write_gates.rb [--pin FILE] RESULT.json [MORE.json ...]" if argv.empty?

      all = all_cases(argv)
      verdicts = judge(board(all), all)
      puts "== Writing: the gates, from #{argv.map { |path| File.basename(path) }.join(' and ')} =="
      puts lines(verdicts, narrowest: 8)
      if pin
        before = File.file?(pin) ? JSON.parse(File.read(pin), symbolize_names: true) : nil
        File.write(pin, "#{pins_text(pins(argv, verdicts, before))}\n")
        puts "pinned: #{pin}"
      end
      verdicts.all?(&:pass?)
    end
  end
end

exit(Bench::WriteGates.main(ARGV.dup) ? 0 : 1) if $PROGRAM_NAME == __FILE__
