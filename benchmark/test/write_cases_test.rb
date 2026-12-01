# frozen_string_literal: true

require_relative "helper"
require_relative "../write_cases"
require "parket"

# The write half of the matrix: the data, the cases, and the floor's
# command line. Only the tests that say so start a process.
class WriteCasesTest < Minitest::Test
  include BenchTest

  CASES = Bench.write_cases
  DATA = Bench::WriteData

  def wfloor(*arguments)
    skip "wfloor is not built; `bundle exec rake bench:test` builds it" unless File.executable?(Bench::WFLOOR)
    out, err, status = Open3.capture3(Bench::WFLOOR, *arguments)
    [out.lines.map { |line| JSON.parse(line) }, err, status]
  end

  def kase(id)
    Bench.find_case(id) || flunk("no case #{id}")
  end

  # --- the two halves of the matrix ---------------------------------------

  # A worker that times a read starts on the heap it was always timed on:
  # the write cases are not built until one is asked for.
  def test_the_read_suites_hold_no_write_case
    assert_equal Bench::CASES, Bench.cases_for(:full)
    assert(Bench.cases_for(:quick).none?(&:writes))
    assert_empty Bench::CASE_BY_ID.keys & CASES.map(&:id)
    assert_same Bench::CASE_BY_ID.fetch("R1"), Bench.find_case("R1")
    assert_equal "WR.base.snappy", Bench.find_case("WR.base.snappy").id
    assert_nil Bench.find_case("no such case")
  end

  def test_the_worker_of_a_read_case_does_not_load_the_write_cases
    code = 'require "./benchmark/cases"; Bench.find_case("R1"); ' \
           'print $LOADED_FEATURES.grep(/write_(cases|worker|report)/).size'
    out, err, status = Open3.capture3(RbConfig.ruby, "-e", code, chdir: ROOT)
    assert status.success?, err
    assert_equal "0", out
  end

  def test_the_write_suite_is_the_headline_and_write_full_is_everything
    headline = Bench.cases_for(:write)
    assert_equal CASES, Bench.cases_for(:"write-full")
    assert_empty headline - CASES
    shapes = headline.map { |found| found.write.shape }.uniq
    assert_equal (Bench::HEADLINE + %w[tiny]).sort, shapes.sort
    # Rows and columns of every headline shape, in both runs.
    Bench::HEADLINE.each do |name|
      %w[WR WC].each do |kind|
        assert_includes headline.map(&:id), "#{kind}.#{name}.snappy"
        assert_includes headline.map(&:id), "#{kind}.#{name}.default"
      end
    end
    assert_equal %i[quick full write write-full], Bench::SUITES
  end

  # Section 5 of the specification, case by case.
  def test_every_case_of_the_plan_is_in_the_matrix
    kinds = CASES.map { |found| found.id.split(".").first }.uniq
    assert_equal %w[WA WB WC WF WH WI WP WR WS WT], kinds.sort
    ids = CASES.map(&:id)
    assert_equal ids.uniq, ids

    rows = %w[pay100k pay500k payrails base numeric strhigh strmid strlow drift fatrow str1k blob wide basenull20]
    rows.each do |name|
      %w[WR WC].each { |kind| assert_includes ids, "#{kind}.#{name}.snappy" }
      assert_includes ids, "WR.#{name}.s10k.snappy"
    end
    %w[pay100k pay500k base wide].each { |name| assert_includes ids, "WA.#{name}.snappy" }
    %w[pay500k base wide].each { |name| %w[sym str].each { |keys| assert_includes ids, "WH.#{name}.#{keys}.snappy" } }
    %w[pay500k base].each do |name|
      assert_includes ids, "WS.#{name}.snappy"
      %w[stringio file].each { |to| assert_includes ids, "WI.#{name}.#{to}.snappy" }
      # The codecs, and parquet-ruby told to cut a row group every 8 MiB.
      %w[WR WC WA].each { |kind| %w[zstd none].each { |codec| assert_includes ids, "#{kind}.#{name}.#{codec}" } }
      %w[WR WC WS].each { |kind| assert_includes ids, "#{kind}.#{name}.pq8m" }
    end
    %w[numeric numeric20m temporal].each { |name| assert_includes ids, "WT.#{name}.snappy" }
    %w[tiny tiny.cols pay20k].each { |name| assert_includes ids, "WF.#{name}.snappy" }
    %w[WR WC].each do |kind|
      %w[snappy default].each { |run| [0, 1, 4, 8].each { |n| assert_includes ids, "WP.#{kind}.base.#{run}.t#{n}" } }
    end
    %w[WR.pay500k WC.base WT.numeric20m WT.numeric20m.b64k].each do |name|
      %w[snappy default].each { |run| assert_includes ids, "WB.#{name}.#{run}" }
    end
    %w[WR WC WA WS].each { |kind| assert_includes ids, "#{kind}.pay500k.snappy.bd3" }
    # The conversion-only run of every call the gates name one for.
    %w[WR.base WC.wide WA.pay100k WH.base.str WS.pay500k WT.numeric20m WF.tiny.cols WF.pay20k].each do |name|
      assert kase("#{name}.conv").write.conversion, name
    end
    assert_empty ids.grep(/aconv|\AWO\./), "the estimate of checkpoint 1 is gone: the hook is measured"
  end

  # Buffers in batches of 65,536 rows: an append too small for the writer
  # to release the GVL for. Alone, beside a busy thread, and with the
  # encoders off, on the twenty million rows of the whole columns, so that
  # the board shows the two side by side.
  def test_the_small_batches_of_buffers_have_their_cases
    ids = %w[WT.numeric20m.b64k.snappy WT.numeric20m.b64k.default WB.WT.numeric20m.b64k.snappy
             WB.WT.numeric20m.b64k.default WT.numeric20m.b64k.conv]
    found = ids.map { |id| kase(id) }
    assert_equal [65_536], found.map { |c| c.write.batch_rows }.uniq
    assert_equal %w[numeric20m], found.map { |c| c.write.shape }.uniq
    assert_equal [nil, nil, true, true, nil], found.map(&:contended)
    assert_equal %w[like default like default like], found.map { |c| c.write.run }
    assert_equal [13_333_320, nil, 13_333_320, nil], found.first(4).map { |c| c.write.rg_rows }
    # parquet-ruby is handed batches of 65,536 either way: its time is
    # that of the whole columns, alone and beside the same busy thread.
    assert_equal %w[WT.numeric20m.snappy WT.numeric20m.snappy WB.WT.numeric20m.snappy WB.WT.numeric20m.snappy],
                 found.first(4).map(&:pq_from)
    assert_equal [%w[parket]] * 5, found.map { |c| c.scans.keys }
    assert_equal ["WT.numeric20m.b64k.conv"] * 4, found.first(4).map { |c| c.write.conv }
    assert found.last.write.conversion
    assert_equal "write { batches.each { |buffers| w.append_batch(buffers) } }", found[1].scans["parket"].call
    assert_equal "Parket::Buffer columns in batches of 65536 rows", found[1].scans["parket"].given
    assert_equal [["default", 4], ["default", 0]], found[1].floors if Bench.default_threads == 4
    assert_equal found[1].floors, found[3].floors
    # The whole columns name no size: one append of all their rows.
    assert_nil kase("WT.numeric20m.default").write.batch_rows
    assert_nil kase("WB.WT.numeric20m.default").write.batch_rows
    refute_includes Bench.cases_for(:write).map(&:id), "WT.numeric20m.b64k.default"
  end

  # The batches are the whole columns cut every so many rows, each a
  # buffer of its own bytes, and a writer makes the same file of them.
  def test_the_batches_of_buffers_are_the_columns_in_pieces
    shape = DATA::Shape.new("pieces", :numeric3, 150_000, 0, DATA.shape("numeric").columns).freeze
    Dir.mktmpdir do |dir|
      whole = Bench::ParketWrites.packed(shape, dir)
      batches = Bench::ParketWrites.packed_batches(shape, dir, 65_536)
      assert_equal [65_536, 65_536, 18_928], batches.map { |buffers| buffers.first.size }
      assert_equal [%i[int64 int32 float64]] * 3, batches.map { |buffers| buffers.map(&:type) }
      assert_equal whole.map(&:to_s), batches.transpose.map { |pieces| pieces.map(&:to_s).join }
      assert(batches.flatten.all? { |buffer| buffer.frozen? && buffer.field.nil? && buffer.null_count.zero? })
      files = [->(w) { w.append_batch(whole) }, ->(w) { batches.each { |buffers| w.append_batch(buffers) } }].map do |append|
        path = File.join(dir, "out.parquet")
        Parket.write(path, schema: DATA.schema(shape), &append)
        File.binread(path)
      end
      assert_equal files.first, files.last
      assert_empty Dir.children(dir) - %w[out.parquet]
    end
  end

  # Every comparison runs twice, and each run again without threads.
  def test_a_comparison_case_has_a_like_and_a_default_run_with_and_without_threads
    %w[WR.base WC.pay500k WA.wide WH.base.sym WT.numeric WF.tiny WI.base.file WS.base].each do |name|
      like, like0, default, default0 = %w[snappy snappy.t0 default default.t0].map { |run| kase("#{name}.#{run}") }
      assert_equal %w[like like default default], [like, like0, default, default0].map { |c| c.write.run }, name
      assert_equal [nil, 0, nil, 0], [like, like0, default, default0].map(&:threads), name
      assert_equal "snappy", like.write.codec
      assert_nil default.write.codec
      # parquet-ruby told nothing is parquet-ruby told "snappy".
      borrowed = like.scans.key?("parquet-ruby") ? like.id : like.pq_from
      assert_equal [borrowed] * 3, [like0, default, default0].map(&:pq_from), name
      # On parket's threads first, then on one; without threads on one.
      threads = Bench.default_threads
      assert_equal [["like.snappy", threads], ["like.snappy", 0]], like.floors.map { |n, t| [n.sub(/\.rg\d+/, ""), t] }
      assert_equal [["default", threads], ["default", 0]], default.floors
      assert_equal [0], like0.floors.map(&:last)
      assert_equal [0], default0.floors.map(&:last)
    end
  end

  def test_every_borrowed_time_and_every_linked_case_exists
    CASES.each do |found|
      refute_nil found.write, found.id
      assert DATA::SHAPES.key?(found.write.shape), found.id
      if found.pq_from
        assert kase(found.pq_from).scans.key?("parquet-ruby"), "#{found.id} borrows from #{found.pq_from}"
        refute found.scans.key?("parquet-ruby"), found.id
      end
      assert kase(found.write.conv).write.conversion, found.id if found.write.conv
      assert_equal %w[ruby], kase(found.write.enum).scans.keys, found.id if found.write.enum
      assert kase(found.write.loop).scans.key?("ruby"), found.id if found.write.loop
      assert kase(found.write.base).scans.key?("parket"), found.id if found.write.base
    end
    # What the gates name a conversion-only run for.
    assert_equal "WR.base.conv", kase("WR.base.snappy.t0").write.conv
    assert_equal "WR.base.conv", kase("WR.base.s10k.snappy").write.conv
    assert_equal "WR.base.conv", kase("WP.WR.base.default.t4").write.conv
    assert_equal "WR.pay500k.conv", kase("WB.WR.pay500k.snappy").write.conv
    assert_equal "WT.numeric20m.conv", kase("WB.WT.numeric20m.default").write.conv
    assert_equal "WH.wide.str.conv", kase("WH.wide.str.default.t0").write.conv
    assert_equal "WH.wide.fresh.conv", kase("WH.wide.fresh.snappy").write.conv
    assert_equal "WR.pay500k.conv", kase("WI.pay500k.stringio.snappy").write.conv
    assert_equal "WS.base.enum", kase("WS.base.default.t0").write.enum
    assert_nil kase("WR.base.conv").write.conv
    assert_nil kase("WR.base.pq8m").write.conv, "parquet-ruby alone converts nothing of parket's"
    # A decimal is read by another route under bigdecimal 3: such a case
    # is set against the conversion of its own bundle.
    assert_equal "WR.pay500k.conv.bd3", kase("WR.pay500k.snappy.bd3").write.conv
    assert_equal "bigdecimal3", kase("WR.pay500k.conv.bd3").bundle
    assert_nil kase("WS.pay500k.snappy.bd3").write.conv
    assert_nil kase("WS.pay500k.snappy.bd3").write.enum
  end

  # A stream is set against the loop that builds its rows: its own, or
  # the one of the case that runs the same loop.
  def test_a_stream_names_the_loop_that_builds_its_rows
    loops = ->(id) { kase(id).write.loop }
    assert_equal "WS.base.snappy", loops.call("WS.base.snappy")
    assert_equal "WS.base.snappy", loops.call("WS.base.default")
    assert_equal "WS.base.snappy", loops.call("WS.base.snappy.t0")
    assert_equal "WS.pay500k.snappy", loops.call("WS.pay500k.pq8m")
    assert_equal "WS.base.snappy", loops.call("WS.base.default.slow")
    assert_equal "WS.base.default.x4", loops.call("WS.base.default.x4")
    assert_equal "WS.base.default.x4", loops.call("WS.base.default.slow.x4")
    assert_equal "WS.pay500k.snappy.bd3", loops.call("WS.pay500k.snappy.bd3")
    assert_nil loops.call("WR.base.snappy")
    assert_nil loops.call("WS.base.enum")
  end

  # G7: the stream and the buffers on four times the rows, as they are
  # and behind a slow sink, each naming the case it is compared with.
  def test_the_memory_of_a_file_that_grows_has_its_cases
    { "WS.base.default.x4" => [4, nil, "WS.base.default", 8_000_000],
      "WS.base.default.slow" => [nil, 40, nil, 2_000_000],
      "WS.base.default.slow.x4" => [4, 40, "WS.base.default.slow", 8_000_000],
      "WT.numeric.default.x4" => [4, nil, "WT.numeric.default", 8_000_000],
      "WT.numeric.default.slow" => [nil, 40, nil, 2_000_000],
      "WT.numeric.default.slow.x4" => [4, 40, "WT.numeric.default.slow", 8_000_000] }.each do |id, expected|
      found = kase(id)
      write = found.write
      assert_equal expected, [write.scale, write.sink_delay, write.base, write.shape_of.rows], id
      assert_equal "default", write.run, id
      assert_empty found.floors, id
      refute found.scans.key?("parquet-ruby"), id
      assert_equal id.include?("slow"), found.scans.fetch("parket").call.end_with?("_write_tuning(sink_delay: 40)"), id
    end
    assert_equal "write { 8000000.times { |i| w << row(i) } }", kase("WS.base.default.x4").scans.fetch("parket").call
    assert_equal "8000000.times { |i| row(i) }", kase("WS.base.default.x4").scans.fetch("ruby").call
    # The shape itself is not touched, and the checksum is of the rows of
    # the case.
    assert_equal 2_000_000, DATA.shape("base").rows
    spec = Bench::WriteSpec.new(kind: "WF", shape: "tiny", run: "default", scale: 4)
    assert_equal [400, "tiny"], [spec.shape_of.rows, spec.shape_of.name]
    refute_equal DATA.checksum(DATA.shape("tiny")), DATA.checksum(spec.shape_of)
    assert_equal "400:", DATA.checksum(spec.shape_of)[0, 4]
  end

  # The writer runs every case of the plan: none is pending, so a case
  # that cannot run fails. A case that is listed as pending is a skip for
  # the two errors a build raises for what it has not got, and for parket
  # alone.
  def test_no_case_is_pending_and_a_listed_one_would_be
    assert_empty Bench::PENDING
    assert_empty CASES.select { |found| Bench::RUBY_IMPLS.any? { |impl| found.pending?(impl) } }.map(&:id)
    assert_operator CASES.count { |found| found.scans.key?("parket") }, :>, 300
    assert_empty Bench.skip_errors(kase("WR.pay500k.snappy"), "parket")
    assert_nil Bench.pending_reason("WT.numeric.snappy")

    listed = [["WT.*.for.{snappy,default}{,.t0}", "Parket::Buffer.for (step A7)"]]
    assert_equal "Parket::Buffer.for (step A7)", Bench.pending_reason("WT.numeric.for.snappy.t0", listed)
    assert_nil Bench.pending_reason("WT.numeric.snappy", listed)
    assert_nil Bench.pending_reason("WT.numeric.for.conv", listed)
    pending = kase("WT.numeric.snappy").dup.tap { |copy| copy.pending = %w[parket] }
    assert_equal [NotImplementedError, Parket::UnsupportedError], Bench.skip_errors(pending, "parket")
    assert_empty Bench.skip_errors(pending, "parquet-ruby")
  end

  # In a process of its own, with `Parket.write` taken away: this one may
  # hold a writer by now.
  def test_a_build_without_the_writer_is_asked_for_nothing
    code = 'require "./benchmark/write_cases"; begin; Bench.need_writer!; print "a writer"; ' \
           'rescue NotImplementedError => e; print e.message; end'
    without = File.join(__dir__, "support", "no_writer.rb")
    out, err, status = Open3.capture3(RbConfig.ruby, "-I#{LIB}", "-r#{without}", "-e", code, chdir: ROOT)
    assert status.success?, err
    assert_equal "Parket.write is not implemented in this build", out
  end

  def test_the_parquet_ruby_side_says_where_it_cannot_be_given_the_same
    given = ->(id) { kase(id).scans.transform_values(&:given) }
    assert_equal({ "parket" => "Array rows", "parquet-ruby" => "Array rows" }, given.call("WR.base.snappy"))
    assert_equal({ "parket" => "Array columns", "parquet-ruby" => "Array columns" }, given.call("WC.base.snappy"))
    assert_equal "Array rows from hashes.lazy.map(&:values)", given.call("WH.base.sym.snappy")["parquet-ruby"]
    assert_equal "Hash rows, String keys", given.call("WH.base.str.snappy")["parket"]
    assert_equal "Parket::Buffer columns", given.call("WT.numeric20m.snappy")["parket"]
    assert_equal({ "parket" => "Parket::Buffer columns in batches of 65536 rows" }, given.call("WT.numeric20m.b64k.snappy"))
    assert_equal "Array columns", given.call("WT.numeric20m.snappy")["parquet-ruby"]
    assert_match(/parquet-ruby refuses a TimeWithZone/, given.call("WR.payrails.snappy")["parquet-ruby"])
    assert_match(/parquet-ruby refuses a Date/, given.call("WT.temporal.snappy")["parquet-ruby"])
    assert_equal %w[rows\ built\ inside\ the\ clock] * 3, given.call("WS.base.snappy").values
  end

  def test_the_calls_are_the_ones_of_the_specification
    call = ->(id, impl) { kase(id).scans.fetch(impl).call }
    assert_equal "write(like snappy) { rows.each { |row| w << row } }", call.call("WA.base.snappy", "parket")
    assert_equal "write { w.append_rows(rows) }", call.call("WR.base.default", "parket")
    assert_equal "write(threads: 0) { w.append_rows(rows) }", call.call("WR.base.default.t0", "parket")
    assert_equal "write(like zstd, threads: 0) { batches.each { |columns| w.append_batch(columns) } }",
                 call.call("WC.base.zstd.t0", "parket")
    assert_equal "write(like snappy) { rows.each_slice(10_000) { |part| w.append_rows(part) } }",
                 call.call("WR.base.s10k.snappy", "parket")
    assert_equal "write(like snappy) { w.append_batch(buffers) }", call.call("WT.numeric.snappy", "parket")
    assert_equal "write(StringIO, like snappy) { w.append_rows(rows) }", call.call("WI.base.stringio.snappy", "parket")
    assert_equal "write(like snappy) { w.append_rows(rows) }, _write_tuning(encode: false)",
                 call.call("WR.base.conv", "parket")
    assert_equal 'write_rows(rows.each, compression: "snappy")', call.call("WR.base.snappy", "parquet-ruby")
    assert_equal 'write_columns(batches.each, compression: "none")', call.call("WC.base.none", "parquet-ruby")
    assert_equal 'write_rows(rows.each, compression: "snappy", flush_threshold: 8 MiB)',
                 call.call("WR.base.pq8m", "parquet-ruby")
    assert_equal 'write_rows(hashes.lazy.map(&:values), compression: "snappy")',
                 call.call("WH.base.sym.snappy", "parquet-ruby")
    assert_equal "2000000.times { |i| row(i) }", call.call("WS.base.snappy", "ruby")
  end

  # What `Parket.write` is told in each run.
  def test_a_like_run_pins_what_parquet_ruby_cannot_change
    options = ->(id) { Bench::ParketWrites.options(kase(id).write, kase(id).threads) }
    # One row group: a limit no file reaches, and not the rows of the
    # file, which would end the row group at the last row.
    assert_equal({ compression: :snappy, dictionary: true, delta: false, row_group_rows: 1 << 40,
                   row_group_bytes: 1 << 40 }, options.call("WR.base.snappy"))
    assert_equal({ compression: :uncompressed, dictionary: true, delta: false, row_group_rows: 1 << 40,
                   row_group_bytes: 1 << 40, threads: 0 }, options.call("WR.pay500k.none.t0"))
    assert_equal 1 << 40, options.call("WF.tiny.snappy")[:row_group_rows]
    assert_equal 15_000, options.call("WC.wide.snappy")[:row_group_rows]
    assert_equal({}, options.call("WR.base.default"))
    assert_equal({ threads: 8 }, options.call("WP.WC.base.default.t8"))
    assert_equal({ id: "int64 not null", user_id: "int32 not null", state: "string", amount: "decimal(12, 2)",
                   currency: "string", paid_at: "timestamp(us, UTC)" }, DATA.schema(DATA.shape("pay500k")))
    pq = ->(id) { Bench::ParquetRubyWrites.options(kase(id).write) }
    assert_equal({ compression: "zstd" }, pq.call("WR.base.zstd"))
    assert_equal({ compression: "snappy", flush_threshold: 8 << 20 }, pq.call("WS.base.pq8m"))
  end

  def test_the_floor_of_a_case_is_told_its_run_its_codec_and_its_row_groups
    arguments = ->(id, index, like = nil) { Bench.wfloor_arguments(kase(id).shape, *kase(id).floors[index], like) }
    assert_equal %w[--shape base --run like --threads 4 --codec snappy], arguments.call("WR.base.snappy", 0)
    assert_equal %w[--shape base --run like --threads 1 --codec snappy], arguments.call("WR.base.snappy", 1)
    assert_equal %w[--shape wide --run like --threads 4 --codec snappy --rg-rows 15000],
                 arguments.call("WC.wide.snappy", 0)
    assert_equal %w[--shape base --run default --threads 1], arguments.call("WR.base.default.t0", 0)
    assert_equal %w[--shape base --run default --threads 8], arguments.call("WP.WR.base.default.t8", 0)
    assert_equal %w[--shape pay500k --run like --threads 4 --codec zstd], arguments.call("WA.pay500k.zstd", 0)
    # The payments with TimeWithZone cells are the same arrays to the floor.
    assert_equal %w[--shape pay500k --run like --threads 4 --codec snappy], arguments.call("WR.payrails.snappy", 0)
    # A file to copy replaces the row groups the case names.
    assert_equal %w[--shape wide --run like --threads 4 --codec snappy --like /x.parquet],
                 arguments.call("WC.wide.snappy", 0, "/x.parquet")
    assert_equal %w[--shape base --run default --threads 4 --like /x.parquet],
                 arguments.call("WR.base.default", 0, "/x.parquet")
    # The writer the floor stands for, named in its footer.
    named = Bench.wfloor_arguments("tiny", "default", 0, nil, "parket version 1.2.3 (parquet-rs version 60.2.0)")
    assert_equal ["--shape", "tiny", "--run", "default", "--threads", "1", "--created-by",
                  "parket version 1.2.3 (parquet-rs version 60.2.0)"], named
  end

  def test_a_decimal_case_runs_again_under_the_bigdecimal_3_bundle
    bundled = CASES.select(&:bundle)
    assert_equal %w[WA.pay500k.conv.bd3 WA.pay500k.snappy.bd3 WC.pay500k.conv.bd3 WC.pay500k.snappy.bd3
                    WR.pay500k.conv.bd3 WR.pay500k.snappy.bd3 WS.pay500k.snappy.bd3], bundled.map(&:id).sort
    assert_equal %w[bigdecimal3], bundled.map(&:bundle).uniq
    assert_equal({ nil => "Gemfile", "bigdecimal3" => "Gemfile.bigdecimal3" }, Bench::GEMFILES)
    Bench::GEMFILES.each_value do |gemfile|
      assert_path_exists File.join(ROOT, "benchmark", gemfile)
      assert_path_exists File.join(ROOT, "benchmark", "#{gemfile}.lock")
    end
    launcher = Bench::Launcher.new
    env, command = launcher.worker("parket", "WR.pay500k.snappy.bd3", gemfile: "bigdecimal3")
    assert_equal File.join(ROOT, "benchmark", "Gemfile.bigdecimal3"), env["BUNDLE_GEMFILE"]
    # Both bundles install into one directory, named absolutely: Bundler
    # reads a relative BUNDLE_PATH from the directory of the Gemfile.
    assert_equal File.join(ROOT, "benchmark", "vendor", "bundle"), env["BUNDLE_PATH"]
    assert_equal %w[parket WR.pay500k.snappy.bd3], command.last(2)
    assert_equal Bench::BUNDLE_ENV["BUNDLE_GEMFILE"], launcher.worker("parket", "R1").first["BUNDLE_GEMFILE"]
  end

  # --- the data -----------------------------------------------------------

  def test_the_shapes_are_the_ones_the_floor_builds
    listed, err, status = wfloor("--list")
    assert status.success?, err
    assert_equal DATA::SHAPES.keys, listed.map { |shape| shape["shape"] }
    listed.each do |found|
      shape = DATA.shape(found["shape"])
      assert_equal [shape.kind.to_s, shape.rows, shape.null_pct], found.values_at("kind", "rows", "null_pct")
      columns = found["columns"].map { |name, type, nullable| [name, nullable ? type : "#{type} not null"] }
      assert_equal shape.columns, columns, shape.name
    end
  end

  def test_scatter_is_the_one_of_the_floor_and_stays_in_fixnums
    assert_equal [3_105_442_829, 470_346_627, 3_809_107_102, 2_232_315_812],
                 [[0, 0], [1, 0], [3, 12_345], [5, 499_999]].map { |column, row| DATA.scatter(column, row) }
    # The largest product on the way, for the last row and column it is for.
    assert_operator ((1 << 29) + (64 * 0x9E_3779)) * 0x9E37_79B1, :<, 1 << 62
  end

  def test_a_payment_is_what_the_export_scenario_declares
    row = DATA::ROWS.fetch(:pay).call(12_345)
    assert_equal [Integer, Integer, String, BigDecimal, String, Time], row.map(&:class)
    assert_equal 12_345, row[0]
    assert_includes 0...60_000, row[1]
    assert_equal row[3], row[3].round(2)
    assert_includes BigDecimal("1")..BigDecimal("50000.99"), row[3]
    assert_equal BigDecimal("1.05"), DATA.amount((0..).find { |i| DATA.scatter(3, i) % 5_000_000 == 5 })
    assert row[5].utc?
    # Sorted on paid_at: five seconds apart and less than one late.
    times = Array.new(1000) { |i| DATA.paid_at(i) }
    assert_equal times.sort, times
    assert_equal Time.utc(2026, 11, 1), Time.at(DATA::PAID_BASE).utc
  end

  def test_the_written_out_rows_are_the_cells
    DATA::ROWS.each do |kind, build|
      next if kind == :payrails

      [0, 1, 99, 16_383, 16_384, 123_456].each do |row|
        assert_equal DATA::CELLS.fetch(kind).map { |cell| cell.call(row) }, build.call(row), "#{kind}, row #{row}"
      end
    end
    DATA::SHAPES.each_value do |shape|
      builder = DATA.row_builder(shape)
      assert_equal shape.width, builder.call(7).size, shape.name
      assert_equal builder.call(7), Array.new(shape.width) { |index| DATA.column(shape, index, 7, 8).first }, shape.name
    end
  end

  def test_a_fifth_of_the_cells_of_the_null_shape_are_nil_where_the_base_shape_has_them
    shape = DATA.shape("basenull20")
    rows = Array.new(5000, &DATA.row_builder(shape))
    nulls = rows.sum { |row| row.count(&:nil?) }
    assert_in_delta 0.2, nulls / 25_000.0, 0.01
    rows.each_with_index do |row, index|
      5.times { |column| assert_equal Bench::Oracle.h(column, index) % 100 < 20, row[column].nil? }
    end
    assert_equal(rows.map { |row| row[3] }, DATA.column(shape, 3, 0, 5000))
  end

  def test_the_batches_are_the_rows_in_columns_of_65536
    shape = DATA.shape("pay100k")
    batches = DATA.batches(shape)
    assert_equal [65_536, 34_464], batches.map { |columns| columns.first.size }
    assert_equal 6, batches.first.size
    assert_equal DATA.row_builder(shape).call(65_537), batches.last.map { |column| column[1] }
    hashes = DATA.hashes(DATA.shape("tiny"), :sym)
    assert_equal %i[id age score name cat], hashes.first.keys
    assert_equal [99, 99, 49.5, "user-99", "epsilon"], hashes.last.values
    assert_equal %w[id age score name cat], DATA.hashes(DATA.shape("tiny"), :str).first.keys
  end

  # String keys as a Hash literal, `JSON.parse` and `Hash#[]=` with an
  # unfrozen String leave them: interned, whatever the names of the shape
  # are (those of the wide shape are built, and are not). The keys of the
  # third kind are frozen and not interned; both are one object per column.
  def test_the_string_keys_are_interned_and_the_fresh_ones_are_not
    interned = ->(key) { key.frozen? && key.equal?(-key) }
    %w[tiny wide].each do |name|
      shape = DATA.shape(name).dup.tap { |copy| copy.rows = 3 }
      keyed, fresh = %i[str fresh].map { |keys| DATA.hashes(shape, keys) }
      assert keyed.first.keys.all?(&interned), name
      assert fresh.first.keys.none?(&interned), name
      assert fresh.first.keys.all?(&:frozen?), name
      assert_equal keyed, fresh, name
      [keyed, fresh].each { |rows| assert_same rows.first.keys.first, rows.last.keys.first, name }
    end
    assert_equal "Hash rows, String keys that are not interned", kase("WH.wide.fresh.snappy").scans.fetch("parket").given
    assert_equal "WH.wide.sym.snappy", kase("WH.wide.fresh.default").pq_from
    assert_nil Bench.find_case("WH.base.fresh.snappy"), "only the widest shape: the most a key can cost"
  end

  def test_a_long_value_is_a_slice_of_the_text_block_behind_its_row_number
    block = DATA.text_block
    assert_equal DATA::TEXT_BLOCK_BYTES, block.bytesize
    assert block.start_with?("k0=v0;k31=v7919;k62=v15838;")
    value = DATA.long_text(3, 12_345, DATA::PAYLOAD_BYTES)
    assert_equal 4096, value.bytesize
    assert value.start_with?("12345:")
    assert_equal block.byteslice(Bench::Oracle.h(3, 12_345) % (DATA::TEXT_BLOCK_BYTES - 4096), 4090), value[6..]
    assert_equal Encoding::BINARY, DATA::CELLS.fetch(:blob).first.call(1).encoding
    assert_equal 102_400, DATA::CELLS.fetch(:blob).first.call(1).bytesize
  end

  def test_a_rails_payment_holds_a_time_with_zone_at_the_same_instant
    begin
      require "active_support"
    rescue LoadError
      skip "ActiveSupport is not in this bundle"
    end
    plain = DATA::ROWS.fetch(:pay).call(4321)
    rails = DATA::ROWS.fetch(:payrails).call(4321)
    assert_equal plain.first(5), rails.first(5)
    assert_instance_of ActiveSupport::TimeWithZone, rails[5]
    assert_equal plain[5], rails[5].utc
    assert_equal 28_800, rails[5].utc_offset
  end

  # parquet-ruby's types, from the type text of a column.
  def test_a_column_is_declared_to_parquet_ruby_from_its_type_text
    field = ->(type) { Bench::ParquetRubyWrites.field(type) }
    assert_equal [:int64, { nullable: false }], field.call("int64 not null")
    assert_equal [:double, { nullable: true }], field.call("float64")
    assert_equal [:decimal, { precision: 12, scale: 2, nullable: true }], field.call("decimal(12, 2)")
    assert_equal [:timestamp_micros, { has_timezone: true, nullable: true }], field.call("timestamp(us, UTC)")
    assert_equal [:timestamp_nanos, { has_timezone: false, nullable: true }], field.call("timestamp(ns)")
    assert_equal [:date32, { nullable: true }], field.call("date")
    assert_raises(ArgumentError) { field.call("uuid") }
    DATA::SHAPES.each_value { |shape| shape.columns.each { |_name, type| field.call(type) } }
  end

  # --- the floor's file against the closed forms here ---------------------

  # Every kind, a few thousand rows of it: the arrays `wfloor` builds in
  # Rust, written by it and read back through parket, are the cells the
  # Ruby side builds for the two gems. Both runs, so that every encoding
  # the floor picks is read back too.
  def test_the_floor_writes_the_rows_the_gems_are_given
    Dir.mktmpdir do |dir|
      DATA::SHAPES.values.uniq(&:kind).each do |full|
        shape = full.dup.tap { |copy| copy.rows = [full.rows, full.kind == :blob ? 120 : 20_000].min }
        %w[like default].each do |run|
          path = File.join(dir, "#{shape.name}-#{run}.parquet")
          written, err, status = wfloor("--shape", shape.name, "--rows", shape.rows.to_s, "--run", run, "--keep", path)
          assert status.success?, err
          found = Bench.read_back(path)
          assert_equal DATA.checksum(shape), found[:checksum], "#{shape.name}, #{run}"
          assert_equal shape.columns, found[:schema], shape.name
          assert_equal written.first["row_groups"], found[:row_group_rows]
          assert_equal written.first["bytes"], found[:bytes]
          assert_equal [run == "like" ? "snappy" : "zstd"], found[:compression]
          assert_equal "parket-bench wfloor", found[:created_by]
        end
      end
      # And the nulls of the one shape that has them.
      shape = DATA.shape("basenull20").dup.tap { |copy| copy.rows = 30_000 }
      path = File.join(dir, "nulls.parquet")
      _written, err, status = wfloor("--shape", "basenull20", "--rows", "30000", "--keep", path)
      assert status.success?, err
      assert_equal DATA.checksum(shape), Bench.read_back(path)[:checksum]
    end
  end

  def test_the_checksum_of_the_base_shape_is_the_read_oracle_s
    shape = DATA.shape("tiny")
    read = Bench::Oracle.new.checksum(Bench::CASE_BY_ID.fetch("L1").dup.tap { |copy| copy.expect = copy.expect.merge(rows: 0...100) },
                                      BASE_PARAMS)
    assert_equal read, DATA.checksum(shape)
  end

  # --- wfloor --like ------------------------------------------------------

  # The floor is told to write like a file: here one it wrote itself under
  # the default run, which has two row groups and a dictionary where the
  # sample found repeats. Told to run like that file, a like run (one row
  # group, dictionaries everywhere) writes the same bytes instead.
  def test_like_copies_the_row_groups_and_the_encodings_of_a_file
    Dir.mktmpdir do |dir|
      model = File.join(dir, "model.parquet")
      copy = File.join(dir, "copy.parquet")
      written, err, status = wfloor("--shape", "base", "--rows", "200000", "--run", "default", "--keep", model)
      assert status.success?, err
      assert_equal ["rule", "sampled", [131_072, 68_928]], written.first.values_at("layout", "policy", "row_groups")
      dictionary = written.first["columns"].to_h { |column| [column["name"], column["dictionary_groups"]] }
      assert_equal({ "id" => 0, "age" => 2, "score" => 0, "name" => 0, "cat" => 2 }, dictionary)

      plain, err, status = wfloor("--shape", "base", "--rows", "200000", "--run", "like", "--codec", "zstd", "--plan")
      assert status.success?, err
      assert_equal ["one", "fixed", [200_000]], plain.first.values_at("layout", "policy", "row_groups")

      copied, err, status = wfloor("--shape", "base", "--rows", "200000", "--run", "like", "--codec", "zstd",
                                   "--threads", "4", "--like", model, "--keep", copy)
      assert status.success?, err
      assert_equal ["like", "copied", [131_072, 68_928], 4],
                   copied.first.values_at("layout", "policy", "row_groups", "workers")
      assert_equal written.first["columns"], copied.first["columns"]
      assert_equal File.binread(model), File.binread(copy)

      planned, err, status = wfloor("--shape", "base", "--rows", "200000", "--like", model, "--plan")
      assert status.success?, err
      assert_equal [[false, true, false, false, true]] * 2, planned.first["groups"].map { |group| group["dictionary"] }
      assert_equal [16_384] * 8, planned.first["groups"].first["handoffs"]
    end
  end

  # A file that no part of the write harness made, as the floor of a case
  # is handed parket's or parquet-ruby's: here the base shape in 16 row
  # groups, which the read benchmark's generator wrote.
  def test_like_reads_a_file_the_floor_did_not_write
    base = data("base_rg16.parquet")
    planned, err, status = wfloor("--shape", "base", "--run", "like", "--like", base, "--plan")
    assert status.success?, err
    assert_equal [125_000] * 16, planned.first["row_groups"]
    assert_equal [[16_384] * 7 + [10_312]], planned.first["groups"].map { |group| group["handoffs"] }.uniq
  end

  def test_like_refuses_a_file_that_is_not_the_shape
    Dir.mktmpdir do |dir|
      model = File.join(dir, "model.parquet")
      _written, err, status = wfloor("--shape", "tiny", "--run", "like", "--keep", model)
      assert status.success?, err
      { ["--shape", "tiny", "--rows", "99"] => "holds 100 rows where the shape has 99",
        ["--shape", "pay20k", "--rows", "100"] => "holds the columns id, age, score, name, cat where the shape has",
        ["--shape", "tiny", "--codec", "zstd"] => "is compressed with SNAPPY where the floor was asked for zstd",
        ["--shape", "tiny", "--rg-rows", "10"] => "--rg-rows and --like both say what the row groups are" }.each do |args, text|
        out, err, status = wfloor(*args, "--run", "like", "--like", model)
        refute status.success?, args.join(" ")
        assert_empty out
        assert_includes err, text
      end
      _out, err, status = wfloor("--shape", "tiny", "--run", "like", "--like", File.join(dir, "missing.parquet"))
      refute status.success?
      assert_includes err, "missing.parquet"
    end
  end

  def test_the_floor_removes_its_timed_files_and_repeats_a_short_write
    Dir.mktmpdir do |dir|
      result, err, status = wfloor("--shape", "tiny", "--run", "default", "--out", dir)
      assert status.success?, err
      assert_empty Dir.children(dir)
      line = result.first
      assert_operator line["inner"] * line["times_s"].min, :>=, 0.5 * Bench::MIN_REP_SECONDS
      assert_operator line["first_s"], :>, 0
      assert_equal [100], line["row_groups"]
      assert_equal [1, 0], line.values_at("handoffs", "workers")
    end
  end
end
