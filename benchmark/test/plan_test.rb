# frozen_string_literal: true

require_relative "helper"
require "etc"
require "parket"

# The floor is only a floor if it decodes under the plan parket makes. It
# cannot ask parket for that plan (nothing public says how a scan was cut),
# so the floor binary and the case matrix hold copies of parket's rules.
# These tests are what notices a rule that was changed in parket alone.
class PlanTest < Minitest::Test
  include BenchTest

  FLOOR_SOURCE = File.join(ROOT, "benchmark", "tools", "src", "bin", "floor.rs")
  PARKET_SOURCES = %w[plan.rs pipeline.rs reader.rs].to_h do |name|
    [name, File.join(ROOT, "ext", "parket", "src", name)]
  end.freeze

  # The numbers parket's plan is tuned with, and the file that holds each.
  TUNING = { "PIECE_ROWS" => "plan.rs", "PIECE_BATCHES" => "plan.rs", "MAX_TASK_PIECES" => "plan.rs",
             "MIN_PAGE_BYTES" => "plan.rs", "MIN_ROWS_PER_FIELD" => "plan.rs", "OCCURRENCES" => "plan.rs",
             "FEW_VALUES" => "plan.rs", "MANY_REPEATS" => "plan.rs", "KEY_SLACK" => "plan.rs",
             "SAMPLE_PAGES" => "pipeline.rs", "INLINE_BYTES" => "pipeline.rs" }.freeze

  # The value of `const NAME: T = <product>;`, or of the product a
  # `static NAME: Atomic = Atomic::new(<product>);` starts as.
  def constant(source, name)
    text = source[/^(?:pub(?:\(crate\))? )?const #{name}: \w+ = ([^;]+);/, 1] ||
           source[/^(?:pub(?:\(crate\))? )?static #{name}: \w+ = \w+::new\(([^)]+)\);/, 1]
    flunk "no constant #{name}" unless text
    text.split("*").map { |factor| Float(factor.strip.delete("_")) }.reduce(:*)
  end

  def test_the_way_a_constant_is_read
    source = "const A: usize = 131_072;\npub(crate) const B: u128 = 64 * 1024;\nconst C: f64 = 75_000.0;\n" \
             "static D: AtomicU64 = AtomicU64::new(128 * 1024);\n"
    assert_equal [131_072.0, 65_536.0, 75_000.0, 131_072.0], %w[A B C D].map { |name| constant(source, name) }
    assert_raises(Minitest::Assertion) { constant(source, "E") }
  end

  def test_the_floor_holds_the_numbers_parkets_plan_is_tuned_with
    floor = File.read(FLOOR_SOURCE)
    mine = TUNING.keys.to_h { |name| [name, constant(floor, name)] }
    theirs = TUNING.to_h { |name, file| [name, constant(File.read(PARKET_SOURCES.fetch(file)), name)] }
    assert_equal theirs, mine
    # As they stood when the floor was last brought up to date: a change
    # here is a reminder to read the rule again, not only the number.
    assert_equal({ "PIECE_ROWS" => 131_072.0, "PIECE_BATCHES" => 4.0, "MAX_TASK_PIECES" => 16.0,
                   "MIN_PAGE_BYTES" => 65_536.0, "MIN_ROWS_PER_FIELD" => 64.0, "OCCURRENCES" => 2.0,
                   "FEW_VALUES" => 1024.0, "MANY_REPEATS" => 75_000.0, "KEY_SLACK" => 4.0, "SAMPLE_PAGES" => 16.0,
                   "INLINE_BYTES" => 131_072.0 }, mine)
  end

  # `each_row` decodes fewer rows at a time the more columns it reads.
  def test_the_matrix_holds_the_batch_size_of_a_row_scan
    reader = File.read(PARKET_SOURCES.fetch("reader.rs"))
    assert_equal 262_144.0, constant(reader, "ROW_BATCH_CELLS")
    assert_includes reader, "(ROW_BATCH_CELLS / columns.max(1)).clamp(64, 8192)"
    assert_equal [8192, 8192, 8192, 7943, 1310, 262, 64, 64, 8192],
                 [1, 5, 32, 33, 200, 1000, 4096, 100_000, 0].map { |columns| Bench.row_batch(columns) }
  end

  def test_the_matrix_knows_how_many_columns_each_shape_has
    Bench::WIDTHS.each do |shape, width|
      assert_equal width, Parket.open(data("#{shape}.parquet")) { |file| file.schema.names.size }, shape
    end
    assert_equal Bench::CASES.filter_map(&:shape).uniq.sort, Bench::WIDTHS.keys.sort
    wide = Bench::CASE_BY_ID.fetch("X.wide.R1")
    assert_equal [["range_par#{Bench.default_threads}", 1310], ["all", 1310]], wide.floors if Bench.default_threads.positive?
    assert_equal [8192], Bench::CASE_BY_ID.fetch("X.wide.B1").floors.map(&:last).uniq
  end

  def test_the_matrix_takes_parkets_default_for_the_threads_of_a_case_that_names_none
    processors = [Etc.nprocessors, 4].min
    assert_equal processors, Bench.default_threads({})
    assert_equal processors, Bench.default_threads("PARKET_THREADS" => "")
    assert_equal 0, Bench.default_threads("PARKET_THREADS" => "0")
    assert_equal 8, Bench.default_threads("PARKET_THREADS" => "8")
    # parket refuses to load with these; the matrix has to load regardless.
    assert_equal processors, Bench.default_threads("PARKET_THREADS" => "-1")
    assert_equal processors, Bench.default_threads("PARKET_THREADS" => "four")
    assert_equal Parket.default_threads, Bench.default_threads, "this process loaded parket with the same environment"
  end

  def test_the_floors_of_a_scan_are_its_plan_and_the_decode_on_the_calling_thread
    assert_equal [["all", 8192]], Bench.floors_for("all", 0)
    assert_equal [["range_par1", 8192], ["all", 8192]], Bench.floors_for("all", 1)
    assert_equal [["range_par4", 8192], ["all", 8192]], Bench.floors_for("all", 4)
    assert_equal [["numeric3_range_par8", 8192], ["numeric3", 8192]], Bench.floors_for("numeric3", 8)
    assert_equal [["score_range_par4", 65_536], ["score", 65_536]], Bench.floors_for("score", 4, 65_536)
    assert_equal [["numeric3_apart_range_par4", 65_536], ["numeric3_apart", 65_536]],
                 Bench.floors_for("numeric3_apart", 4, 65_536)
  end

  # Every case with a file has a floor under the plan for its threads
  # first and the decode on the calling thread last, O1 and the projection
  # the floor has no selection for aside.
  def test_every_case_is_measured_against_the_plan_for_its_threads
    default = Bench.default_threads
    without = Bench::CASES.select { |kase| kase.shape && kase.floors.empty? }.map(&:id)
    assert_equal %w[X.temporal_decimal.T], without
    assert_equal [["open", 8192]], Bench::CASE_BY_ID.fetch("O1").floors
    Bench::CASES.each do |kase|
      next if kase.floors.empty? || kase.id == "O1"

      threads = kase.threads || default
      names = kase.floors.map(&:first)
      assert_equal 1, kase.floors.map(&:last).uniq.size, kase.id
      if threads.zero?
        assert_equal 1, names.size, kase.id
        refute_match(/par\d+\z/, names.first, kase.id)
      else
        assert_equal 2, names.size, kase.id
        assert_match(/(\A|_)range_par#{threads}\z/, names.first, kase.id)
        assert_equal names.last == "all" ? "range_par#{threads}" : "#{names.last}_range_par#{threads}", names.first
      end
    end
    # The selections, by case.
    serial = %w[R1 R2 R1c B1 B1c B2 B3 B4 T1 T2 T3 L1 L2 L2.rg16 L3 C1.R1 C1.B2 X.numeric.T].to_h do |id|
      [id, Bench::CASE_BY_ID.fetch(id).floors.last]
    end
    assert_equal({ "R1" => ["all", 8192], "R2" => ["all", 8192], "R1c" => ["all", 8192], "B1" => ["all", 8192],
                   "B1c" => ["all", 8192], "B2" => ["numeric3", 8192], "B3" => ["age", 8192], "B4" => ["name", 8192],
                   "T1" => ["score", 65_536], "T2" => ["id", 65_536], "T3" => ["numeric3_apart", 65_536],
                   "L1" => ["limit_1000", 8192], "L2" => ["offset_1m_limit_1000", 8192],
                   "L2.rg16" => ["offset_1m_limit_1000", 8192], "L3" => ["row_group_15", 8192],
                   "C1.R1" => ["all", 8192], "C1.B2" => ["numeric3", 8192],
                   "X.numeric.T" => ["all_apart", 65_536] }, serial)
  end

  # Every floor the matrix names is one the binary knows, on the file of
  # its case: `--plan` resolves it without decoding anything.
  def test_the_floor_binary_serves_every_floor_of_the_matrix
    wanted = Bench::CASES.flat_map { |kase| kase.floors.map { |name, batch| [kase.shape, name, batch] } }.uniq
    wanted.group_by { |shape, _name, batch| [shape, batch] }.each do |(shape, batch), floors|
      names = floors.map { |_shape, name, _batch| name }
      command = [Bench::FLOOR, "--file", data("#{shape}.parquet"), "--batch", batch.to_s, "--plan",
                 *names.flat_map { |name| ["--case", name] }]
      out, err, status = Open3.capture3(*command)
      assert status.success?, "#{shape} at #{batch}: #{err}"
      assert_equal names, out.lines.map { |line| JSON.parse(line)["case"] }
    end
  end

  # What the floor plans for the base shape, which is what parket plans for
  # it: checked against a build of parket that prints its tasks when the
  # floor was brought up to date, and against parket's own results on
  # every run (`Report#unlike_floors`).
  def test_the_floor_plans_the_base_shape_as_parket_does
    plan = lambda do |name, batch|
      out, err, status = Open3.capture3(Bench::FLOOR, "--file", data("base.parquet"), "--case", name,
                                        "--batch", batch.to_s, "--plan")
      assert status.success?, err
      JSON.parse(out.lines.last).fetch("scans")
    end
    pieces = lambda do |rows|
      offsets = (0...2_000_000).step(rows).to_a
      offsets.map { |offset| [0, offset, [rows, 2_000_000 - offset].min, offset == offsets.last ? "end" : "piece"] }
    end
    whole = [[0, 0, 2_000_000, "asked"]]
    assert_equal [{ "batch_size" => 8192, "workers" => 0, "dictionary" => %w[cat], "tasks" => whole }], plan.call("all", 8192)
    assert_equal [{ "batch_size" => 8192, "workers" => 1, "dictionary" => %w[cat], "tasks" => whole }],
                 plan.call("range_par1", 8192)
    assert_equal [{ "batch_size" => 8192, "workers" => 4, "dictionary" => %w[cat], "tasks" => pieces.call(131_072) }],
                 plan.call("range_par4", 8192)
    assert_equal 16, pieces.call(131_072).size
    assert_equal [{ "batch_size" => 8192, "workers" => 8, "dictionary" => [], "tasks" => pieces.call(131_072) }],
                 plan.call("numeric3_range_par8", 8192)
    # `age` compresses to under 128 KiB, which is not worth a thread.
    assert_equal [{ "batch_size" => 8192, "workers" => 0, "dictionary" => [], "tasks" => whole }],
                 plan.call("age_range_par4", 8192)
    assert_equal [{ "batch_size" => 8192, "workers" => 4, "dictionary" => [], "tasks" => pieces.call(131_072) }],
                 plan.call("name_range_par4", 8192)
    # A buffer is read 65,536 rows at a time, in pieces of four batches.
    assert_equal [{ "batch_size" => 65_536, "workers" => 8, "dictionary" => [], "tasks" => pieces.call(262_144) }],
                 plan.call("score_range_par8", 65_536)
    assert_equal 8, pieces.call(262_144).size
    assert_equal [[8, 4], [1, 0], [8, 4]],
                 plan.call("numeric3_apart_range_par4", 65_536).map { |scan| [scan["tasks"].size, scan["workers"]] }
    # 1000 rows are decoded on the calling thread.
    assert_equal [{ "batch_size" => 8192, "workers" => 0, "dictionary" => %w[cat], "tasks" => [[0, 0, 1000, "asked"]] }],
                 plan.call("limit_1000_range_par4", 8192)
  end

  # The same, for the shape whose columns differ in how they repeat.
  def test_the_floor_reads_the_columns_of_the_dict_shape_as_parket_does
    out, err, status = Open3.capture3(Bench::FLOOR, "--file", data("dict.parquet"), "--case", "range_par4", "--plan")
    assert status.success?, err
    scan = JSON.parse(out.lines.last).fetch("scans").first
    assert_equal [4, %w[c5 c100 c10k], 16], [scan["workers"], scan["dictionary"], scan["tasks"].size]
    # What parket yields for them: equal cells of those three columns are
    # one String, and every cell of the fourth has its own.
    objects = Hash.new { |hash, key| hash[key] = {}.compare_by_identity }
    values = Hash.new { |hash, key| hash[key] = {} }
    Parket.open(data("dict.parquet")) do |file|
      file.each_batch(limit: 20_000) do |batch|
        batch.each do |name, cells|
          cells.each do |cell|
            objects[name][cell] = true
            values[name][cell] = true
          end
        end
      end
    end
    assert_equal({ "c5" => 5, "c100" => 100, "c10k" => 8680, "c100k" => 18_105 }, values.transform_values(&:size))
    assert_equal({ "c5" => 5, "c100" => 100, "c10k" => 8680, "c100k" => 20_000 }, objects.transform_values(&:size))
  end
end
