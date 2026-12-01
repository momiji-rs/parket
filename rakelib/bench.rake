# frozen_string_literal: true

require "rake/testtask"
require "shellwords"

# The benchmark: parket against parquet-ruby 0.9.0 and the arrow-rs floor on
# the same files, in one invocation. benchmark/run.rb does the measuring;
# these tasks build what it needs first.
module ParketBench
  ROOT = File.expand_path("..", __dir__)
  DATA = "benchmark/data"
  RUN = "benchmark/run.rb"
  GUARD = "benchmark/guard.rb"
  SUITES = { "bench" => "quick", "bench:full" => "full" }.freeze

  # The tools get a target directory of their own. The extension is built by
  # make, which hands cargo mkmf's CPPFLAGS wherever the shell exports one
  # (Homebrew tells people to), and the build script of zstd reruns when
  # CPPFLAGS changes. In a shared directory each of the two builds would
  # invalidate the other's zstd and parquet: a minute of rebuilding on every
  # `rake bench`, and another on the `rake test` after it. benchmark/run.rb
  # looks for the floor binary here, and every other cargo command of these
  # rake files (rakelib/fixtures.rake too) builds here.
  TARGET = "target/bench"
  DATAGEN = "#{TARGET}/release/datagen".freeze

  # Options for benchmark/run.rb, e.g. BENCH_ARGS="--only 'R1,B*' --rounds 1".
  # Split as a shell splits them, so that the quotes someone puts around a
  # glob out of habit are taken off and not handed on as part of it.
  def self.arguments(text = ENV.fetch("BENCH_ARGS", ""))
    Shellwords.split(text)
  end

  # The run that bench:guard and bench:baseline are about, if RESULT names
  # one: a path, taken from where rake was called.
  def self.result(path = ENV.fetch("RESULT", nil))
    path.to_s.empty? ? [] : [File.expand_path(path, Rake.original_dir)]
  end
end

ParketBench::SUITES.each do |name, suite|
  desc "Benchmark parket against parquet-ruby and the arrow floor, #{suite} suite " \
       "(BENCH_ARGS passes options to #{ParketBench::RUN})"
  task name => %w[compile bench:build bench:bundle] do
    # datagen decides for itself what is stale: it rewrites a shape only if
    # the manifest no longer vouches for the file that is there (by its
    # parameters, its size and its sha256).
    sh ParketBench::DATAGEN, "bench", ParketBench::DATA, "--suite", suite, chdir: ParketBench::ROOT
    sh FileUtils::RUBY, ParketBench::RUN, "--suite", suite, *ParketBench.arguments, chdir: ParketBench::ROOT
  end
end

namespace :bench do
  desc "Build the datagen and floor binaries into #{ParketBench::TARGET}"
  task :build do
    # Named by package: a workspace-wide build would link the extension
    # without the linker arguments that `rake compile` passes for Ruby.
    sh "cargo", "build", "--release", "-p", "parket-bench", "--target-dir", ParketBench::TARGET,
       chdir: ParketBench::ROOT
  end

  desc "Install the benchmark workers' bundles (parquet-ruby, on bigdecimal 4 and on 3) into " \
       "benchmark/vendor/bundle, if they are not there"
  task :bundle do
    sh FileUtils::RUBY, ParketBench::RUN, "--setup", chdir: ParketBench::ROOT
  end

  # The write suites need no data files: every case builds its input from a
  # closed form and writes to a scratch directory, so datagen is not run.
  { write: "write", "write:full": "write-full" }.each do |name, suite|
    desc "Benchmark Parket.write against parquet-ruby and the arrow-rs floor, #{suite} suite " \
         "(BENCH_ARGS passes options to #{ParketBench::RUN})"
    task name => %w[compile bench:build bench:bundle] do
      sh FileUtils::RUBY, ParketBench::RUN, "--suite", suite, *ParketBench.arguments, chdir: ParketBench::ROOT
    end
  end

  # Neither task runs the benchmark: a run takes ten minutes or two hours,
  # and which run is compared is for the caller to say. `rake bench
  # bench:guard` is a run and then its comparison, and so is `rake
  # bench:write bench:guard`. The guard tells a run of read cases from one
  # of write cases, and compares it with what was measured on its own
  # platform.
  desc "Compare a benchmark run with benchmark/baseline.json on allocations, ratios within the run, GVL stalls " \
       "and file sizes, never on seconds, and a run of write cases with the gates pinned in " \
       "benchmark/write_gates.json too (RESULT=file names the run; the newest in benchmark/results otherwise)"
  task :guard do
    sh FileUtils::RUBY, ParketBench::GUARD, *ParketBench.result, chdir: ParketBench::ROOT
  end

  desc "Write this platform's part of benchmark/baseline.json from a benchmark run, and from a run of write cases " \
       "its gates in benchmark/write_gates.json too; the run should be the whole suite (bench:full, " \
       "bench:write:full) on a quiet machine (RESULT=file, as for bench:guard)"
  task :baseline do
    sh FileUtils::RUBY, ParketBench::GUARD, "--write", *ParketBench.result, chdir: ParketBench::ROOT
  end

  desc "Test the benchmark harness and its tools (generates the benchmark data if it is stale)"
  task test: %w[bench:test:tools bench:test:harness]

  namespace :test do
    # The Rust tests of datagen and floor. A release build, so that they
    # share the dependencies `bench:build` has already compiled.
    task :tools do
      sh "cargo", "test", "--release", "-p", "parket-bench", "--target-dir", ParketBench::TARGET,
         chdir: ParketBench::ROOT
    end

    # The full suite: one harness test reads the shape with the temporal
    # columns, which the quick suite does not have.
    task data: "bench:build" do
      sh ParketBench::DATAGEN, "bench", ParketBench::DATA, "--suite", "full", chdir: ParketBench::ROOT
    end

    # The harness tests start real workers, the floor binary and run.rb, so
    # they live apart from `rake test`, which needs none of those built.
    Rake::TestTask.new(:harness) do |t|
      t.deps = %w[compile bench:build bench:bundle bench:test:data]
      t.libs << "lib"
      t.test_files = FileList["benchmark/test/**/*_test.rb"]
      t.description = nil
    end
  end
end
