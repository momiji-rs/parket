# frozen_string_literal: true

require_relative "helper"
require_relative "../write_gates"

# The gates of the write benchmark, judged from the summary of a run that is
# written out by hand. Nothing here starts a process.
class WriteGatesTest < Minitest::Test
  GATES = Bench::WriteGates

  # One case of a board, as `run.rb` summarizes it and as its JSON reads
  # back with symbols for keys.
  def board_case(id, kind:, shape:, run: "like", threads: nil, check: "ok", conversion: false, best: nil, open: nil,
                 rows: 2_000_000, **ratios)
    { id: id, writes: true, threads: threads, contended: false,
      write: { kind: kind, shape: shape, run: run, rows: rows, conversion: conversion, open: open }.compact,
      ratios: ratios, results: [{ impl: "parket", status: "ok", check: check, best_s: best }.compact] }
  end

  def verdicts(*cases, gate: nil)
    found = GATES.judge(cases)
    gate ? found.select { |verdict| verdict.gate == gate } : found
  end

  def test_parket_has_to_be_faster_than_parquet_ruby_wherever_both_ran
    slow, fast, alone = verdicts(
      board_case("WR.blob.snappy.t0", kind: "WR", shape: "blob", threads: 0, parquet_ruby_over_parket: 0.97),
      board_case("WR.base.snappy.t0", kind: "WR", shape: "base", threads: 0, parquet_ruby_over_parket: 9.0),
      board_case("WO.base", kind: "WO", shape: "base", conversion: true), gate: "G0"
    )
    assert_nil alone, "a case that leaves no file has no gate"
    assert_equal ["WR.blob.snappy.t0", false, "FAIL"], [slow.id, slow.pass?, slow.word]
    assert_equal [true, "pass"], [fast.pass?, fast.word]
    # 0.7 of what was measured, and never under the table's 1.0.
    assert_in_delta 6.3, fast.pinned, 1e-9
    assert_in_delta 1.0, slow.pinned, 1e-9
  end

  # Without the conversion-only hook the estimate stands in for it; with
  # it, the hook's run is what the gate names.
  def test_threads_0_is_held_to_the_conversion_plus_the_serial_floor
    estimated, hooked, tiny, threaded, stream = verdicts(
      board_case("WR.base.snappy.t0", kind: "WR", shape: "base", threads: 0, best: 0.208, open: "WO.base",
                                      conversion_est_s: 0.06, serial_floor_s: 0.14),
      board_case("WC.base.snappy.t0", kind: "WC", shape: "base", threads: 0, best: 0.2, open: "WO.base",
                                      conversion_est_s: 0.06, serial_floor_s: 0.14, parket_x_conversion_plus_floor: 1.35),
      # A file of a hundred rows: its conversion is nothing, and the file
      # a conversion-only run opens is half of the write.
      board_case("WF.tiny.snappy.t0", kind: "WF", shape: "tiny", threads: 0, rows: 100, best: 0.000170, open: "WO.tiny",
                                      conversion_est_s: 0.000003, serial_floor_s: 0.000089),
      board_case("WR.base.snappy", kind: "WR", shape: "base", best: 0.2, open: "WO.base", conversion_est_s: 0.06,
                                   serial_floor_s: 0.14),
      board_case("WS.base.snappy.t0", kind: "WS", shape: "base", threads: 0, best: 0.6, open: "WO.base",
                                      conversion_est_s: 0.06, serial_floor_s: 0.14),
      board_case("WO.base", kind: "WO", shape: "base", conversion: true, best: 0.0123),
      board_case("WO.tiny", kind: "WO", shape: "tiny", rows: 100, conversion: true, best: 0.000080),
      gate: "G0t"
    )
    assert_nil threaded, "only the cases at threads: 0"
    assert_nil stream, "a stream is held to the loop that builds its rows"
    assert_equal ["x (conversion est. + serial floor)", true], [estimated.what, estimated.pass?]
    # One of the 123 writers of the base shape's estimate, 0.1 ms, is in the bound.
    assert_in_delta 0.208 / (0.06 + 0.0001 + 0.14), estimated.measured, 1e-9
    assert_equal ["x (conversion + serial floor)", false], [hooked.what, hooked.pass?]
    assert_in_delta 0.000170 / (0.000003 + 0.000080 + 0.000089), tiny.measured, 1e-9
    assert tiny.pass?
    assert_equal [123, 1, 17, 13], [GATES.estimate_writers("base", 2_000_000), GATES.estimate_writers("tiny", 100),
                                    GATES.estimate_writers("wide", 50_000), GATES.estimate_writers("blob", 1_000)]
    # A ratio that must stay under its bound is pinned over what was
    # measured, and never over the table's.
    assert_in_delta 1.3, estimated.pinned, 1e-9
    close = GATES::Verdict.new(gate: "G0t", id: "x", measured: 0.8, bound: 1.3, direction: :max, room: 0)
    assert_in_delta 0.8 / 0.7, close.pinned, 1e-9
  end

  def test_the_speed_ups_of_the_table_by_call_and_shape_with_their_tolerance
    found = verdicts(
      board_case("WR.base.snappy", kind: "WR", shape: "base", parquet_ruby_over_parket: 9.0),
      board_case("WR.numeric.default", kind: "WR", shape: "numeric", run: "default", parquet_ruby_over_parket: 5.5),
      board_case("WR.strlow.snappy", kind: "WR", shape: "strlow", parquet_ruby_over_parket: 5.0),
      board_case("WR.wide.snappy", kind: "WR", shape: "wide", parquet_ruby_over_parket: 3.1),
      board_case("WA.base.snappy", kind: "WA", shape: "base", parquet_ruby_over_parket: 4.5),
      board_case("WC.wide.snappy", kind: "WC", shape: "wide", parquet_ruby_over_parket: 4.6),
      board_case("WC.numeric.snappy", kind: "WC", shape: "numeric", parquet_ruby_over_parket: 20.0),
      board_case("WC.base.snappy.t0", kind: "WC", shape: "base", threads: 0, parquet_ruby_over_parket: 7.0)
    ).select { |verdict| %w[G1 G2].include?(verdict.gate) }
    assert_equal %w[WR.base.snappy WR.numeric.default WR.strlow.snappy WR.wide.snappy WA.base.snappy WC.wide.snappy
                    WC.numeric.snappy], found.map(&:id), "at the default threads only"
    assert_equal %w[G1 G1 G1 G1 G1 G2 G2], found.map(&:gate)
    assert_equal [6.0, 6.0, 6.0, 3.0, 4.0, 4.5, 12.0], found.map(&:bound)
    assert_equal ["pass", "pass (within 15%)", "FAIL", "pass", "pass", "pass", "pass"], found.map(&:word)
    assert_equal %w[CP3], found.map(&:binds).uniq
    assert_in_delta 14.0, found.last.pinned, 1e-9
    assert_in_delta 6.0, found[1].pinned, 1e-9
  end

  # The shapes of long strings are held to what checkpoint 1 proposed, by
  # run, and the verdict says that this is no gate of the table.
  def test_the_long_strings_are_held_to_the_proposed_gates
    like, default = verdicts(
      board_case("WR.fatrow.snappy", kind: "WR", shape: "fatrow", parquet_ruby_over_parket: 1.6),
      board_case("WC.blob.default", kind: "WC", shape: "blob", run: "default", parquet_ruby_over_parket: 2.5)
    ).select { |verdict| %w[G1 G2].include?(verdict.gate) }
    assert_equal GATES::PROPOSED.dig("like", "fatrow"), like.bound
    assert_equal GATES::PROPOSED.dig("default", "blob"), default.bound
    assert_match(/\Aproposed at CP1 in place of the table's 6\.0:/, like.note)
    assert_match(/\Aproposed at CP1 in place of the table's 6\.0:/, default.note)
  end

  def test_a_tiny_file_is_held_per_file_and_to_the_floor
    found = verdicts(
      board_case("WF.tiny.snappy", kind: "WF", shape: "tiny", parquet_ruby_over_parket: 11.0, parket_x_floor: 1.9),
      board_case("WF.tiny.default", kind: "WF", shape: "tiny", run: "default", parquet_ruby_over_parket: 7.0,
                                    parket_x_floor: 4.8),
      board_case("WF.tiny.snappy.t0", kind: "WF", shape: "tiny", threads: 0, parquet_ruby_over_parket: 11.0,
                                      parket_x_floor: 1.9), gate: "G5"
    )
    assert_equal [["WF.tiny.snappy", "pq/parket per file", "pass"], ["WF.tiny.snappy", "x floor", "pass"],
                  ["WF.tiny.default", "pq/parket per file", "pass (within 15%)"], ["WF.tiny.default", "x floor", "FAIL"]],
                 found.map { |verdict| [verdict.id, verdict.what, verdict.word] }
    assert_in_delta 1.9 / 0.7, found[1].pinned, 1e-9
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

  # Once per batched call, on the base shape, from the hook's run where
  # there is one.
  def test_the_conversion_of_the_batched_calls_is_held_per_row
    rows, columns, twin, stream = verdicts(
      board_case("WR.base.snappy", kind: "WR", shape: "base", conversion_est_s: 0.062),
      board_case("WC.base.snappy", kind: "WC", shape: "base", conversion_est_s: 0.058, conversion_s: 0.120),
      board_case("WR.base.snappy.t0", kind: "WR", shape: "base", threads: 0, conversion_est_s: 0.062),
      board_case("WA.base.snappy", kind: "WA", shape: "base", conversion_est_s: 0.137), gate: "CP1"
    )
    assert_nil twin
    assert_nil stream
    assert_equal ["conversion ns per row (estimate)", true], [rows.what, rows.pass?]
    assert_in_delta 31.0, rows.measured, 1e-9
    assert_equal ["conversion ns per row (conversion-only run)", false], [columns.what, columns.pass?]
    assert_in_delta 60.0, columns.measured, 1e-9
    assert_in_delta 57.0, rows.bound, 1e-9
  end

  def test_the_lines_name_every_failure_and_the_narrowest_margins
    lines = GATES.lines(verdicts(
                          board_case("WR.base.snappy", kind: "WR", shape: "base", parquet_ruby_over_parket: 9.0),
                          board_case("WR.numeric.snappy", kind: "WR", shape: "numeric", parquet_ruby_over_parket: 0.97),
                          board_case("WR.strlow.snappy", kind: "WR", shape: "strlow", parquet_ruby_over_parket: 5.5)
                        ), narrowest: 1)
    assert_includes lines, "  G0 (binds from CP1): 2 of 3 pass"
    assert_includes lines, "    FAIL    WR.numeric.snappy: pq/parket 0.97 (>= 1.00; pin 1.00)"
    assert_includes lines, "    FAIL    WR.numeric.snappy: pq/parket 0.97 (>= 6.00; pin 6.00)"
    assert_includes lines, "    closest WR.strlow.snappy: pq/parket 5.50 (>= 1.00; pin 3.85)"
    assert_includes lines, "  G1 (binds from CP3): 2 of 3 pass, within the tolerance only: 1"
    assert_includes lines, "    narrow  WR.strlow.snappy: pq/parket 5.50 (>= 6.00; pin 6.00)"
    assert(lines.none? { |line| line.include?("digest") && !line.include?("FAIL") })
  end

  # Several runs are one board: a later file replaces the cases it shares
  # with an earlier one, and the pins name the runs they come from.
  def test_the_pins_are_written_from_the_board_of_several_runs
    Dir.mktmpdir do |dir|
      stamp = { started_at: "2026-11-30T00:00:00Z", host: "host", git: { sha: "abc" }, loadavg_before: [1.0],
                loadavg_after: [2.0], params: { rounds: 3 } }
      first = File.join(dir, "first.json")
      second = File.join(dir, "second.json")
      File.write(first, JSON.generate(stamp: stamp, cases: [
                                        board_case("WR.base.snappy", kind: "WR", shape: "base", parquet_ruby_over_parket: 9.0),
                                        board_case("WR.wide.snappy", kind: "WR", shape: "wide", parquet_ruby_over_parket: 4.0)
                                      ]))
      File.write(second, JSON.generate(stamp: stamp, cases: [
                                         board_case("WR.base.snappy", kind: "WR", shape: "base", parquet_ruby_over_parket: 10.0)
                                       ]))
      board = GATES.board([first, second])
      assert_equal %w[WR.base.snappy WR.wide.snappy], board.map { |kase| kase[:id] }
      assert_equal %w[second.json first.json], board.map { |kase| kase[:run_file] }
      pins = GATES.pins([first, second], GATES.judge(board))
      assert_equal %w[first.json second.json], pins[:runs].map { |run| run[:file] }
      assert_equal [1.0, 2.0], pins[:runs].first.values_at(:loadavg_before, :loadavg_after).flatten
      base = pins[:gates].find { |gate| gate[:gate] == "G1" && gate[:id] == "WR.base.snappy" }
      assert_equal [10.0, 6.0, 7.0, true, "min"], [*base.values_at(:measured, :bound, :pinned, :pass), base[:direction].to_s]
      assert_equal GATES::PROPOSED, pins[:proposed]

      out, = capture_io { assert GATES.main(["--pin", File.join(dir, "pins.json"), first, second]) }
      assert_includes out, "== Writing: the gates, from first.json and second.json =="
      written = JSON.parse(File.read(File.join(dir, "pins.json")))
      assert_equal 0.7, written["pin"]
      assert_equal pins[:gates].size, written["gates"].size
    end
  end
end
