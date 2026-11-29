# frozen_string_literal: true

require_relative "helper"
require "rake"

# The cargo commands of the rake files. The extension is built by make with
# mkmf's CPPFLAGS and these by rake with the shell's; zstd's build script
# reruns when CPPFLAGS changes, so a tools build in the extension's target
# directory costs a rebuild of zstd and parquet on the next `rake test`, and
# the other way round.
class RakeTest < Minitest::Test
  RAKELIB = File.join(Bench::ROOT, "rakelib")

  Dir[File.join(RAKELIB, "*.rake")].each { |file| load file } unless defined?(::ParketFixtures)

  def test_datagen_for_the_fixtures_builds_into_the_tools_target_directory
    assert_equal "target/bench", ParketBench::TARGET
    assert_equal %w[cargo run --release -p parket-bench --bin datagen --target-dir target/bench --],
                 ParketFixtures.datagen
  end

  # Every cargo command line in rakelib/ names the target directory.
  def test_no_rake_file_runs_cargo_in_the_shared_target_directory
    code = Dir[File.join(RAKELIB, "*.rake")].sum("") do |file|
      File.readlines(file).reject { |line| line.strip.start_with?("#") }.join
    end
    # `"cargo", ...` or `%w[cargo ...`: the start of a command line.
    commands = code.scan(/["\[]cargo["\s]/).size
    assert_equal 3, commands, "bench:build, bench:test:tools and the fixtures' datagen"
    assert_equal commands, code.scan('"--target-dir", ParketBench::TARGET').size
  end

  # `--only 'P1.*,B2'` used to reach run.rb with its quotes, so that the
  # first and the last glob matched nothing.
  def test_bench_args_are_split_as_a_shell_splits_them
    assert_equal ["--only", "P1.*,B2", "--rounds", "2"], ParketBench.arguments("--only 'P1.*,B2' --rounds 2")
    assert_equal ["--only", "R1,B*", "--reps", "3"], ParketBench.arguments(%(--only "R1,B*"   --reps 3))
    assert_equal ["--only", "R1,B*"], ParketBench.arguments("--only R1,B*")
    assert_empty ParketBench.arguments("")
  end

  # RESULT=benchmark/results/x.json is a path from where rake was called;
  # the guard is started in the root of the repository.
  def test_the_guard_tasks_pass_on_the_run_they_are_given
    assert_empty ParketBench.result(nil)
    assert_empty ParketBench.result("")
    assert_equal [File.join(Rake.original_dir, "results/x.json")], ParketBench.result("results/x.json")
    assert_equal ["/tmp/x.json"], ParketBench.result("/tmp/x.json")
    assert_path_exists File.join(Bench::ROOT, ParketBench::GUARD)
    %w[bench:guard bench:baseline].each { |name| assert Rake::Task.task_defined?(name), name }
  end

  def test_the_floor_the_harness_runs_is_the_one_the_tools_are_built_into
    assert_equal File.join(Bench::ROOT, ParketBench::TARGET, "release", "floor"), Bench::FLOOR
  end
end
