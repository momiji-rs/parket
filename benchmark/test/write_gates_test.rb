# frozen_string_literal: true

require_relative "helper"
require_relative "../write_gates"

# The gates of the write benchmark, judged from the summary of a run that is
# written out by hand. Nothing here starts a process.
class WriteGatesTest < Minitest::Test
  GATES = Bench::WriteGates

  BASE_SCHEMA = [%w[id int64], %w[age int32], %w[score float64], %w[name string], %w[cat string]].freeze
  PAY_SCHEMA = [["id", "int64 not null"], ["amount", "decimal(12, 2)"]].freeze

  # One case of a board, as `run.rb` summarizes it and as its JSON reads
  # back with symbols for keys. +parket+ and +pq+ are merged into the two
  # results; +write+ into what the case is about.
  def board_case(id, kind:, shape:, run: "like", threads: nil, check: "ok", conversion: false, rows: 2_000_000,
                 contended: false, parket: {}, pq: nil, write: {}, **ratios)
    results = [{ impl: "parket", status: "ok", check: check }.merge(parket)]
    results << { impl: "parquet-ruby", status: "ok" }.merge(pq) if pq
    { id: id, writes: true, threads: threads, contended: contended,
      write: { kind: kind, shape: shape, run: run, rows: rows, conversion: conversion, schema: BASE_SCHEMA }.merge(write),
      ratios: ratios, results: results }
  end

  def verdicts(*cases, gate: nil)
    found = GATES.judge(cases)
    gate ? found.select { |verdict| verdict.gate == gate } : found
  end

  def test_parket_has_to_be_faster_than_parquet_ruby_wherever_both_ran
    slow, fast, alone = verdicts(
      board_case("WR.blob.snappy.t0", kind: "WR", shape: "blob", threads: 0, parquet_ruby_over_parket: 0.97),
      board_case("WR.base.snappy.t0", kind: "WR", shape: "base", threads: 0, parquet_ruby_over_parket: 9.0),
      board_case("WR.base.conv", kind: "WR", shape: "base", conversion: true), gate: "G0"
    )
    assert_nil alone, "a case that leaves no file has no gate"
    assert_equal ["WR.blob.snappy.t0", false, "FAIL"], [slow.id, slow.pass?, slow.word]
    assert_equal [true, "pass"], [fast.pass?, fast.word]
    # 0.7 of what was measured, and never under the table's 1.0.
    assert_in_delta 6.3, fast.pinned, 1e-9
    assert_in_delta 1.0, slow.pinned, 1e-9
  end

  def test_threads_0_is_held_to_the_conversion_only_run_plus_the_serial_floor
    within, over, threaded, stream, unlinked = verdicts(
      board_case("WR.base.snappy.t0", kind: "WR", shape: "base", threads: 0, parket_x_conversion_plus_floor: 1.04),
      board_case("WC.base.snappy.t0", kind: "WC", shape: "base", threads: 0, parket_x_conversion_plus_floor: 1.35),
      board_case("WR.base.snappy", kind: "WR", shape: "base", parket_x_conversion_plus_floor: 0.4),
      board_case("WS.base.snappy.t0", kind: "WS", shape: "base", threads: 0, parket_x_conversion_plus_floor: 1.0),
      board_case("WR.wide.snappy.t0", kind: "WR", shape: "wide", threads: 0),
      gate: "G0t"
    )
    assert_nil threaded, "only the cases at threads: 0"
    assert_nil stream, "a stream is held to the loop that builds its rows"
    assert_nil unlinked, "and only where the conversion-only run and the serial floor ran"
    assert_equal ["x (conversion only + serial floor)", true], [within.what, within.pass?]
    assert_equal [false, 0], [over.pass?, over.room], "no tolerance"
    # A ratio that must stay under its bound is pinned over what was
    # measured, and never over the table's.
    assert_in_delta 1.3, within.pinned, 1e-9
    close = GATES::Verdict.new(gate: "G0t", id: "x", measured: 0.8, bound: 1.3, direction: :max, room: 0)
    assert_in_delta 0.8 / 0.7, close.pinned, 1e-9
  end

  def test_the_speed_ups_of_the_table_by_call_and_shape_with_their_tolerance
    found = verdicts(
      board_case("WR.base.snappy", kind: "WR", shape: "base", parquet_ruby_over_parket: 9.0),
      board_case("WR.numeric.default", kind: "WR", shape: "numeric", run: "default", parquet_ruby_over_parket: 5.5),
      board_case("WR.strlow.snappy", kind: "WR", shape: "strlow", parquet_ruby_over_parket: 5.0),
      board_case("WR.wide.snappy", kind: "WR", shape: "wide", parquet_ruby_over_parket: 3.1),
      board_case("WR.payrails.snappy", kind: "WR", shape: "pay500k", write: { data: "payrails" },
                                       parquet_ruby_over_parket: 4.2),
      board_case("WA.base.snappy", kind: "WA", shape: "base", parquet_ruby_over_parket: 4.5),
      board_case("WH.base.str.snappy", kind: "WH", shape: "base", parquet_ruby_over_parket: 3.5),
      board_case("WC.wide.snappy", kind: "WC", shape: "wide", parquet_ruby_over_parket: 4.6),
      board_case("WC.numeric.snappy", kind: "WC", shape: "numeric", parquet_ruby_over_parket: 20.0),
      board_case("WC.base.snappy.t0", kind: "WC", shape: "base", threads: 0, parquet_ruby_over_parket: 7.0),
      board_case("WB.WC.base.snappy", kind: "WC", shape: "base", contended: true, parquet_ruby_over_parket: 7.0),
      board_case("WI.base.file.snappy", kind: "WI", shape: "base", parquet_ruby_over_parket: 7.0)
    ).select { |verdict| %w[G1 G2].include?(verdict.gate) }
    assert_equal %w[WR.base.snappy WR.numeric.default WR.strlow.snappy WR.wide.snappy WR.payrails.snappy WA.base.snappy
                    WH.base.str.snappy WC.wide.snappy WC.numeric.snappy], found.map(&:id),
                 "the row and column calls, alone and at the default threads"
    assert_equal %w[G1 G1 G1 G1 G1 G1 G1 G2 G2], found.map(&:gate)
    assert_equal [6.0, 6.0, 6.0, 3.0, 4.0, 4.0, 3.0, 4.5, 12.0], found.map(&:bound)
    assert_equal ["pass", "pass (within 15%)", "FAIL", "pass", "pass", "pass", "pass", "pass", "pass"], found.map(&:word)
    assert_in_delta 14.0, found.last.pinned, 1e-9
    assert_in_delta 6.0, found[1].pinned, 1e-9
  end

  # The shapes of long strings are held to what the checkpoints proposed,
  # by run, and the verdict says that this is no gate of the table.
  def test_the_long_strings_are_held_to_the_proposed_gates
    like, default = verdicts(
      board_case("WR.fatrow.snappy", kind: "WR", shape: "fatrow", parquet_ruby_over_parket: 1.6),
      board_case("WC.blob.default", kind: "WC", shape: "blob", run: "default", parquet_ruby_over_parket: 2.5)
    ).select { |verdict| %w[G1 G2].include?(verdict.gate) }
    assert_equal GATES::PROPOSED.dig("like", "fatrow"), like.bound
    assert_equal GATES::PROPOSED.dig("default", "blob"), default.bound
    assert_match(/\Ain place of the table's 6\.0:/, like.note)
    assert_match(/\Ain place of the table's 6\.0:/, default.note)
  end

  # G3: bound on the default threads, reported on eight, and G0t's on none.
  def test_buffers_are_held_to_the_floor_on_the_default_threads_and_reported_on_eight
    bound, far, eight, serial, beside, more = verdicts(
      board_case("WT.numeric.snappy", kind: "WT", shape: "numeric", parket_x_floor: 1.1),
      board_case("WT.numeric20m.default", kind: "WT", shape: "numeric20m", run: "default", parket_x_floor: 1.5),
      board_case("WT.numeric.snappy.t8", kind: "WT", shape: "numeric", threads: 8, parket_x_floor: 1.6),
      board_case("WT.numeric.snappy.t0", kind: "WT", shape: "numeric", threads: 0, parket_x_floor: 1.0),
      board_case("WB.WT.numeric20m.snappy", kind: "WT", shape: "numeric20m", contended: true, parket_x_floor: 9.0),
      board_case("WT.numeric.default.x4", kind: "WT", shape: "numeric", write: { scale: 4 }, parket_x_floor: 9.0),
      gate: "G3"
    )
    assert_nil serial
    assert_nil beside
    assert_nil more
    assert_equal ["x floor", "pass", 1.25], [bound.what, bound.word, bound.bound]
    assert_equal "FAIL", far.word
    assert_equal ["x floor, threads: 8", "reported", true, nil], [eight.what, eight.word, eight.pass?, eight.pinned]
  end

  def test_a_stream_is_held_to_parquet_ruby_and_to_its_loop_plus_the_serial_floor
    found = verdicts(
      board_case("WS.base.snappy", kind: "WS", shape: "base", parquet_ruby_over_parket: 4.0, parket_x_ruby_plus_floor: 1.2),
      board_case("WS.base.default", kind: "WS", shape: "base", run: "default", parquet_ruby_over_parket: 1.8,
                                    parket_x_ruby_plus_floor: 1.6),
      board_case("WS.base.snappy.t0", kind: "WS", shape: "base", threads: 0, parquet_ruby_over_parket: 3.0),
      board_case("WS.base.default.x4", kind: "WS", shape: "base", write: { scale: 4 }, parquet_ruby_over_parket: 3.0),
      gate: "G4"
    )
    assert_equal [["WS.base.snappy", "pq/parket", "pass"], ["WS.base.snappy", "x (ruby loop + serial floor)", "pass"],
                  ["WS.base.default", "pq/parket", "pass (within 15%)"],
                  ["WS.base.default", "x (ruby loop + serial floor)", "FAIL"]],
                 found.map { |verdict| [verdict.id, verdict.what, verdict.word] }
  end

  def test_a_small_file_is_held_per_file_and_to_the_floor
    found = verdicts(
      board_case("WF.tiny.snappy", kind: "WF", shape: "tiny", rows: 100, parquet_ruby_over_parket: 11.0,
                                   parket_x_floor: 1.9),
      board_case("WF.tiny.default", kind: "WF", shape: "tiny", rows: 100, run: "default", parquet_ruby_over_parket: 7.0,
                                    parket_x_floor: 4.8),
      board_case("WF.tiny.snappy.t0", kind: "WF", shape: "tiny", rows: 100, threads: 0, parquet_ruby_over_parket: 11.0,
                                      parket_x_floor: 1.9),
      board_case("WF.pay20k.snappy", kind: "WF", shape: "pay20k", rows: 20_000, parquet_ruby_over_parket: 7.6,
                                     parket_x_floor: 4.2), gate: "G5"
    )
    assert_equal [["WF.tiny.snappy", "pq/parket per file of 100 rows", "pass"], ["WF.tiny.snappy", "x floor", "pass"],
                  ["WF.tiny.default", "pq/parket per file of 100 rows", "pass (within 15%)"],
                  ["WF.tiny.default", "x floor", "FAIL"],
                  ["WF.pay20k.snappy", "pq/parket per file of 20000 rows", "pass"]],
                 found.map { |verdict| [verdict.id, verdict.what, verdict.word] }
    assert_equal 4.0, found.last.bound
    assert_in_delta 1.9 / 0.7, found[1].pinned, 1e-9
  end

  # G6 beside a thread that never yields: by medians, the loss against the
  # conversion-only run and the time against parquet-ruby's, whose result
  # a default run takes from the like run of the same file.
  def test_a_write_beside_a_busy_thread_is_held_by_its_medians
    spin = { lost_s: 0.070, elapsed_s: 0.2, samples: [{ lost_s: 0.05 }, { lost_s: 0.07 }, { lost_s: 0.2 }] }
    cases = [
      board_case("WB.WR.pay500k.snappy", kind: "WR", shape: "pay500k", contended: true, conversion_s: 0.060,
                                         parquet_ruby_from: "WB.WR.pay500k.snappy",
                                         parket: { median_s: 0.2, best_s: 0.1, spin: spin },
                                         pq: { median_s: 1.6, best_s: 1.5 }),
      board_case("WB.WR.pay500k.default", kind: "WR", shape: "pay500k", run: "default", contended: true,
                                          conversion_s: 0.040, parquet_ruby_from: "WB.WR.pay500k.snappy",
                                          parket: { median_s: 1.0, best_s: 0.1, spin: spin })
    ]
    lost, wall, lost_default, wall_default = verdicts(*cases, gate: "G6")
    assert_equal ["the other thread's loss over conversion only", "pass"], [lost.what, lost.word]
    assert_in_delta 0.070 / 0.060, lost.measured, 1e-9
    assert_equal "70.0 ms lost, the median of 3 writes, against 60.0 ms", lost.note
    assert_equal ["parket over parquet-ruby beside the same thread, medians", 0.125, "pass"],
                 [wall.what, wall.measured, wall.word]
    assert_equal "200.0 against 1600.0 ms; by the best of each 0.07", wall.note
    assert_equal "FAIL", lost_default.word
    assert_in_delta 1.0 / 1.6, wall_default.measured, 1e-9
    assert_equal "FAIL", wall_default.word, "the best rep would have passed"
    # As the report holds a probe: with the worker's String keys.
    cases.first[:results].first[:spin] = { "lost_s" => 0.070, "elapsed_s" => 0.2 }
    assert_in_delta 0.070 / 0.060, verdicts(*cases, gate: "G6").first.measured, 1e-9
  end

  # G6 beside a ticker: its longest stall on twenty million rows of
  # buffers, and on the wide shape that the stall is not the whole write.
  def test_the_ticker_is_held_on_the_large_buffers_and_on_the_wide_shape
    probe = ->(stall, ms, ticks) { { gvl: { max_stall_ms: stall, elapsed_s: ms / 1000.0, ticks: ticks } } }
    short, long, eight, wide, whole, narrow, serial = verdicts(
      board_case("WT.numeric20m.snappy", kind: "WT", shape: "numeric20m", parket: probe.call(7.5, 110.0, 60)),
      board_case("WT.numeric20m.default", kind: "WT", shape: "numeric20m", run: "default", parket: probe.call(17.0, 90.0, 40)),
      board_case("WT.numeric20m.snappy.t8", kind: "WT", shape: "numeric20m", threads: 8, parket: probe.call(30.0, 80.0, 9)),
      board_case("WC.wide.snappy", kind: "WC", shape: "wide", parket: probe.call(12.0, 30.0, 6)),
      board_case("WR.wide.default", kind: "WR", shape: "wide", run: "default", parket: probe.call(39.6, 40.0, 2)),
      board_case("WR.base.snappy", kind: "WR", shape: "base", parket: probe.call(60.0, 60.0, 1)),
      board_case("WC.wide.snappy.t0", kind: "WC", shape: "wide", threads: 0, parket: probe.call(90.0, 90.0, 1)),
      gate: "G6"
    )
    assert_nil narrow, "only the two shapes the gate names"
    assert_nil serial, "a writer without threads holds the GVL by design"
    assert_equal ["the ticker's longest stall in ms", 7.5, 10.0, "pass", "60 ticks in 110.0 ms"],
                 [short.what, short.measured, short.bound, short.word, short.note]
    assert_equal "FAIL", long.word
    assert_equal ["the ticker's longest stall in ms, threads: 8", "reported"], [eight.what, eight.word]
    assert_equal ["the ticker's longest stall over the time of the write", 0.4, "pass"], [wide.what, wide.measured, wide.word]
    # A tick as the write closes is not a write that let go of the GVL.
    assert_equal ["FAIL", 0.9, "39.6 ms, 2 ticks in 40.0 ms"], [whole.word, whole.bound, whole.note]
  end

  # G7 on a stream: what the write adds to its loop, against parquet-ruby
  # told nothing (its result of the like run) and told to flush every
  # 8 MiB (a case of its own), and in MB.
  def test_the_memory_of_a_stream_is_held_to_parquet_ruby_s_and_to_48_mb
    cases = [
      board_case("WS.pay500k.snappy", kind: "WS", shape: "pay500k", parquet_ruby_from: "WS.pay500k.snappy",
                                      parket_rss_over_loop_mb: 30.0, parquet_ruby_rss_over_loop_mb: 200.0),
      board_case("WS.pay500k.default", kind: "WS", shape: "pay500k", run: "default",
                                       parquet_ruby_from: "WS.pay500k.snappy", parket_rss_over_loop_mb: 50.0),
      board_case("WS.pay500k.pq8m", kind: "WS", shape: "pay500k", parquet_ruby_rss_over_loop_mb: 29.0)
        .tap { |kase| kase[:results].first[:status] = "skipped" },
      board_case("WS.pay500k.snappy.t0", kind: "WS", shape: "pay500k", threads: 0, parket_rss_over_loop_mb: 99.0),
      board_case("WR.pay500k.snappy", kind: "WR", shape: "pay500k", parket_rss_over_loop_mb: 99.0)
    ]
    found = verdicts(*cases, gate: "G7")
    assert_equal [["WS.pay500k.snappy", "RSS over the loop, over parquet-ruby's told nothing", 0.15, 0.5, "pass"],
                  ["WS.pay500k.snappy", "RSS over the loop, over parquet-ruby's at flush_threshold: 8 MiB", 30.0 / 29.0, 1.0, "reported"],
                  ["WS.pay500k.snappy", "RSS over the loop in MB", 30.0, 48.0, "reported"],
                  ["WS.pay500k.default", "RSS over the loop, over parquet-ruby's told nothing", 0.25, 0.5, "pass"],
                  ["WS.pay500k.default", "RSS over the loop, over parquet-ruby's at flush_threshold: 8 MiB", 50.0 / 29.0, 1.0, "FAIL"],
                  ["WS.pay500k.default", "RSS over the loop in MB", 50.0, 48.0, "FAIL"]],
                 found.map { |v| [v.id, v.what, v.measured, v.bound, v.word] }
    assert_equal "30.0 against 200.0 MB", found.first.note
    # A like run is one row group of the whole file, by the option it
    # passes: like for like against parquet-ruby told nothing, which
    # writes that row group too, and against nothing else.
    assert_equal "one row group of 2000000 rows, as the like run asks: 30.0 against 29.0 MB", found[1].note
    assert_equal [0], found.map(&:room).uniq, "no tolerance on memory"
  end

  # G7 on a file that grows: the write's own memory on four times the
  # rows over that of the case it names, and never the peak of the process.
  def test_four_times_the_rows_may_add_a_quarter_to_the_memory_of_the_write
    cases = [
      board_case("WS.base.default", kind: "WS", shape: "base", run: "default", parket_rss_over_loop_mb: 20.0),
      board_case("WS.base.default.x4", kind: "WS", shape: "base", run: "default", rows: 8_000_000,
                                       write: { scale: 4, base: "WS.base.default" }, parket_rss_over_loop_mb: 24.0),
      board_case("WT.numeric.default.slow", kind: "WT", shape: "numeric", run: "default", write: { sink_delay: 40 },
                                            parket: { rss_scan_mb: 30.0, rss_peak_mb: 80.0 }),
      board_case("WT.numeric.default.slow.x4", kind: "WT", shape: "numeric", run: "default", rows: 8_000_000,
                                               write: { scale: 4, sink_delay: 40, base: "WT.numeric.default.slow" },
                                               parket: { rss_scan_mb: 45.0, rss_peak_mb: 250.0 })
    ]
    stream, buffers = verdicts(*cases, gate: "G7").select { |verdict| verdict.what.include?("x the rows") }
    assert_equal ["RSS over the loop at 4x the rows", 1.2, 1.25, "pass", "24.0 against 20.0 MB (WS.base.default)"],
                 [stream.what, stream.measured, stream.bound, stream.word, stream.note]
    assert_equal ["RSS over the input at 4x the rows, behind a slow sink", 1.5, "FAIL"],
                 [buffers.what, buffers.measured, buffers.word]
    assert_equal [45.0, "over the input"], GATES.own_memory(cases.last)
    # A write that held next to nothing on the smaller file is taken to
    # hold the queue's budget there: a ratio of two samples' noise says
    # nothing, and what the larger file holds is still held to a bound.
    cases[2][:results].first[:rss_scan_mb] = 0.5
    floored = verdicts(*cases, gate: "G7").last
    assert_in_delta 45.0 / 8.0, floored.measured, 1e-9
    assert_equal "45.0 against 0.5 MB (WT.numeric.default.slow), taken as 8.0 MB: the queue's budget", floored.note
    cases[3][:results].first[:rss_scan_mb] = 3.0
    assert verdicts(*cases, gate: "G7").last.pass?
  end

  # G8: per row, with one object allowed per decimal cell; a file of
  # fewer than 100,000 rows is reported with its count.
  def test_the_allocations_are_held_per_row_with_one_per_decimal_cell
    plain, extra, decimal, over, small, stream, serial = verdicts(
      board_case("WR.base.snappy", kind: "WR", shape: "base", parket: { allocs: 60.0 }),
      board_case("WH.base.sym.snappy", kind: "WH", shape: "base", parket: { allocs: 2_000_060.0 }),
      board_case("WC.pay500k.snappy", kind: "WC", shape: "pay500k", rows: 500_000, write: { schema: PAY_SCHEMA },
                                      parket: { allocs: 500_076.0 }),
      board_case("WA.pay500k.snappy", kind: "WA", shape: "pay500k", rows: 500_000, write: { schema: PAY_SCHEMA },
                                      parket: { allocs: 1_000_076.0 }),
      board_case("WR.blob.snappy", kind: "WR", shape: "blob", rows: 1000, parket: { allocs: 61.0 }),
      board_case("WS.base.snappy", kind: "WS", shape: "base", parket: { allocs: 4_000_000.0 }),
      board_case("WR.base.snappy.t0", kind: "WR", shape: "base", threads: 0, parket: { allocs: 60.0 }),
      gate: "G8"
    )
    assert_nil stream, "the rows of a stream are allocated inside the clock"
    assert_nil serial
    assert_equal ["allocations per row", 0.00003, 0.001, "pass", 60.0], [plain.what, plain.measured, plain.bound, plain.word, plain.count]
    # The count is what a later run is held to, at the table's bound.
    assert_equal 0.001, plain.pinned
    assert_equal "FAIL", extra.word
    assert_equal ["allocations per row, 1 decimal column", 1.001, "pass"], [decimal.what, decimal.bound, decimal.word]
    assert_equal "FAIL", over.word
    assert_equal ["reported", "61 per call of 1000 rows"], [small.word, small.note]
    assert_equal 60.0, plain.to_h[:count]
  end

  def test_the_output_is_held_to_the_closed_form_and_to_the_floor_s_bytes
    read, bytes, wrong, large = verdicts(
      board_case("WR.base.default", kind: "WR", shape: "base", run: "default", parket_bytes_over_floor: 1.0),
      board_case("WR.base.snappy", kind: "WR", shape: "base", check: "WRONG", parket_bytes_over_floor: 1.02),
      gate: "G9"
    )
    assert_equal [true, true, false, false], [read, bytes, wrong, large].map(&:pass?)
    assert_equal ["digest equals the closed form", "bytes over the floor's"], [wrong.what, large.what]
    assert_in_delta 1.01, bytes.pinned, 1e-9
  end

  def test_the_size_is_held_to_parquet_ruby_s_file_by_run_and_shape
    found = verdicts(
      board_case("WR.base.default", kind: "WR", shape: "base", run: "default", parket_bytes_over_parquet_ruby: 0.1,
                                    parquet_ruby_from: "WR.base.snappy"),
      board_case("WR.base.snappy", kind: "WR", shape: "base", parket_bytes_over_parquet_ruby: 1.05,
                                   parquet_ruby_from: "WR.base.snappy"),
      board_case("WR.strmid.default", kind: "WR", shape: "strmid", run: "default", parket_bytes_over_parquet_ruby: 1.2),
      board_case("WR.strhigh.default", kind: "WR", shape: "strhigh", run: "default",
                                       parket_bytes_over_parquet_ruby: 1.01), gate: "G10"
    )
    assert_equal [1.0, 1.1, 1.25, 1.0], found.map(&:bound)
    assert_equal [true, true, true, false], found.map(&:pass?)
    assert_equal "parquet-ruby's file of WR.base.snappy", found.first.note
    assert_nil found[1].note
    assert_in_delta 0.1 / 0.7, found.first.pinned, 1e-9
  end

  # Once per batched call, on the base shape, from the conversion-only run.
  def test_the_conversion_of_the_batched_calls_is_held_per_row
    rows, columns, twin, each, none = verdicts(
      board_case("WR.base.snappy", kind: "WR", shape: "base", conversion_s: 0.062),
      board_case("WC.base.snappy", kind: "WC", shape: "base", conversion_s: 0.120),
      board_case("WR.base.snappy.t0", kind: "WR", shape: "base", threads: 0, conversion_s: 0.062),
      board_case("WA.base.snappy", kind: "WA", shape: "base", conversion_s: 0.137),
      board_case("WC.base.default", kind: "WC", shape: "base", run: "default"), gate: "CP1"
    )
    assert_nil twin
    assert_nil each
    assert_nil none
    assert_equal ["conversion only, ns per row", true], [rows.what, rows.pass?]
    assert_in_delta 31.0, rows.measured, 1e-9
    assert_equal false, columns.pass?
    assert_in_delta 57.0, rows.bound, 1e-9
  end

  def test_the_lines_name_every_failure_the_narrowest_margins_and_what_is_only_reported
    lines = GATES.lines(verdicts(
                          board_case("WR.base.snappy", kind: "WR", shape: "base", parquet_ruby_over_parket: 9.0),
                          board_case("WR.numeric.snappy", kind: "WR", shape: "numeric", parquet_ruby_over_parket: 0.97),
                          board_case("WR.strlow.snappy", kind: "WR", shape: "strlow", parquet_ruby_over_parket: 5.5),
                          board_case("WT.numeric.snappy.t8", kind: "WT", shape: "numeric", threads: 8, parket_x_floor: 1.6),
                          board_case("WR.blob.snappy", kind: "WR", shape: "blob", rows: 1000, parket: { allocs: 61.0 })
                        ), narrowest: 1)
    assert_includes lines, "  G0: 2 of 3 pass"
    assert_includes lines, "    FAIL     WR.numeric.snappy: pq/parket 0.97 (>= 1.00; pin 1.00)"
    assert_includes lines, "    FAIL     WR.numeric.snappy: pq/parket 0.97 (>= 6.00; pin 6.00)"
    assert_includes lines, "    closest  WR.strlow.snappy: pq/parket 5.50 (>= 1.00; pin 3.85)"
    assert_includes lines, "  G1: 2 of 3 pass, within the tolerance only: 1"
    assert_includes lines, "    narrow   WR.strlow.snappy: pq/parket 5.50 (>= 6.00; pin 6.00)"
    assert_includes lines, "  G3: 0 of 0 pass, 1 reported and not held to the bound"
    assert_includes lines, "    reported WT.numeric.snappy.t8: x floor, threads: 8 1.60 (<= 1.25)"
    assert_includes lines, "    reported 1 files of fewer than 100000 rows allocate 61 objects per call, their decimal cells included"
    assert(lines.none? { |line| line.include?("digest") && !line.include?("FAIL") })
  end

  # Several runs are one board: a later file replaces the cases it shares
  # with an earlier one, a case takes the numbers of another case from its
  # own file only, and the pins name the runs they come from by platform,
  # without the machine, its processor or a directory.
  def test_the_pins_are_written_by_platform_from_the_board_of_several_runs
    Dir.mktmpdir do |dir|
      stamp = { started_at: "2026-11-30T00:00:00Z", host: "somehost", git: { sha: "abc" }, loadavg_before: [1.0],
                loadavg_after: [2.0], cpu: { model: "Some CPU 9000", logical: 12 }, os: "SomeOS 1.2 arch", parket: "0.2.0",
                worker_ruby: "ruby 3.4.13 (2026-11-19 revision 48857d6f2e) +YJIT +PRISM [arm64-darwin25]",
                parquet_ruby: { version: "0.9.0", path: "/somewhere/gems/parquet-0.9.0" },
                params: { suite: "write-full", rounds: 3, only: %w[a b], out_dir: "/somewhere/out" },
                files: [{ file: "/somewhere/base.parquet" }] }
      first = File.join(dir, "20261130T000000Z-somehost-abc.json")
      second = File.join(dir, "20261130T010000Z-somehost-abc.json")
      stream = lambda do |mine, theirs|
        [board_case("WS.base.default", kind: "WS", shape: "base", run: "default", parquet_ruby_from: "WS.base.snappy",
                                       parket_rss_over_loop_mb: mine),
         board_case("WS.base.snappy", kind: "WS", shape: "base", parquet_ruby_from: "WS.base.snappy",
                                      parket_rss_over_loop_mb: mine * 2, parquet_ruby_rss_over_loop_mb: theirs),
         board_case("WS.base.pq8m", kind: "WS", shape: "base", parquet_ruby_rss_over_loop_mb: theirs / 4)]
      end
      File.write(first, JSON.generate(stamp: stamp, cases: [
                                        board_case("WR.base.snappy", kind: "WR", shape: "base", parquet_ruby_over_parket: 9.0),
                                        board_case("WR.wide.snappy", kind: "WR", shape: "wide", parquet_ruby_over_parket: 4.0),
                                        *stream.call(10.0, 100.0)
                                      ]))
      File.write(second, JSON.generate(stamp: stamp, cases: [
                                         board_case("WR.base.snappy", kind: "WR", shape: "base", parquet_ruby_over_parket: 10.0),
                                         *stream.call(15.0, 400.0).first(2)
                                       ]))
      all = GATES.all_cases([first, second])
      board = GATES.board(all)
      # A later file that can judge less of a case does not replace it.
      more = board_case("WR.base.snappy", kind: "WR", shape: "base", parquet_ruby_over_parket: 9.0, parket_bytes_over_floor: 1.0)
      less = board_case("WR.base.snappy", kind: "WR", shape: "base", parket_bytes_over_floor: 1.0).merge(run_file: "later")
      assert_same more, GATES.board([more, less]).first
      assert_same more, GATES.board([less, more]).first
      assert_equal %w[WR.base.snappy WR.wide.snappy WS.base.default WS.base.snappy WS.base.pq8m], board.map { |kase| kase[:id] }
      # The second file replaces the case it can judge as well, and not
      # the stream, whose tuned parquet-ruby it has not got.
      assert_equal [File.basename(second), File.basename(first), File.basename(first), File.basename(first),
                    File.basename(first)], board.map { |kase| kase[:run_file] }
      verdicts = GATES.judge(board, all)
      # Judged alone, the stream of the second file takes no tuned
      # parquet-ruby from the first: nothing is compared across two files.
      alone = GATES.judge(all.select { |kase| kase[:run_file] == File.basename(second) }, all)
      assert_equal ["RSS over the loop, over parquet-ruby's told nothing", "RSS over the loop in MB"],
                   alone.select { |verdict| verdict.gate == "G7" && verdict.id == "WS.base.default" }.map(&:what)
      assert_equal 3, verdicts.count { |verdict| verdict.gate == "G7" && verdict.id == "WS.base.default" }
      pins = GATES.pins([first, second], verdicts)
      text = JSON.generate(pins)
      ["somehost", "/somewhere", "Some CPU", "SomeOS", "darwin25"].each { |word| refute_includes text, word }
      assert_equal [:"arm64-darwin"], pins[:platforms].keys
      mine = pins[:platforms][:"arm64-darwin"]
      assert_equal [1.0, 2.0], mine[:runs].first.values_at(:loadavg_before, :loadavg_after).flatten
      assert_equal ["arm64-darwin", "2026-11-30T00:00:00Z", "ruby 3.4.13", "0.9.0", 2, { suite: "write-full", rounds: 3 }],
                   mine[:runs].first.values_at(:platform, :started_at, :ruby, :parquet_ruby, :cases, :params)
      base = mine[:gates].find { |gate| gate[:gate] == "G1" && gate[:id] == "WR.base.snappy" }
      assert_equal [10.0, 6.0, 7.0, true, "min"], [*base.values_at(:measured, :bound, :pinned, :pass), base[:direction].to_s]
      assert_equal GATES::PROPOSED, pins[:proposed]

      file = File.join(dir, "pins.json")
      out, = capture_io { assert GATES.main(["--pin", file, first, second]) }
      assert_includes out, "== Writing: the gates, from #{File.basename(first)} and #{File.basename(second)} =="
      written = JSON.parse(File.read(file))
      assert_equal [2, 0.7], written.values_at("format", "pin")
      assert_equal mine[:gates].size, written.dig("platforms", "arm64-darwin", "gates").size

      # Another platform is pinned beside the first, which stays; the
      # same platform again replaces its own.
      linux = File.join(dir, "20261130T020000Z-otherhost-abc.json")
      other = stamp.merge(worker_ruby: "ruby 3.4.13 (2026-11-19 revision 48857d6f2e) +YJIT +PRISM [x86_64-linux]")
      File.write(linux, JSON.generate(stamp: other, cases: [
                                        board_case("WR.base.snappy", kind: "WR", shape: "base", parquet_ruby_over_parket: 20.0)
                                      ]))
      capture_io { assert GATES.main(["--pin", file, linux]) }
      written = JSON.parse(File.read(file))
      assert_equal %w[arm64-darwin x86_64-linux], written["platforms"].keys
      assert_equal mine[:gates].size, written.dig("platforms", "arm64-darwin", "gates").size
      assert_equal [20.0], written.dig("platforms", "x86_64-linux", "gates").select { |gate| gate["gate"] == "G0" }.map { |gate| gate["measured"] }
      capture_io { assert GATES.main(["--pin", file, second]) }
      assert_equal %w[arm64-darwin x86_64-linux], JSON.parse(File.read(file))["platforms"].keys
      assert_equal 1, JSON.parse(File.read(file)).dig("platforms", "arm64-darwin", "runs").size
      # Runs of two platforms are not one board.
      assert_raises(SystemExit) { capture_io { GATES.pins([first, linux], verdicts) } }
    end
  end
end
