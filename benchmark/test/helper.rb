# frozen_string_literal: true

# Shared by the tests of the benchmark harness. `bundle exec rake bench:test`
# runs them, after building what they start: the extension, the floor binary,
# the workers' bundle and the benchmark data.

require "digest"
require "fileutils"
require "json"
require "minitest/autorun"
require "open3"
require "rbconfig"
require "tmpdir"

require_relative "../run"

module BenchTest
  ROOT = Bench::ROOT
  RUN = File.join(ROOT, "benchmark", "run.rb")
  WORKER = Bench::WORKER
  LIB = File.join(ROOT, "lib")
  FIXTURES = File.join(ROOT, "test", "fixtures", "gen")

  # What datagen writes for the base shape, as the oracle reads it.
  BASE_PARAMS = { "kind" => "base", "rows" => 2_000_000, "row_group_rows" => nil, "codec" => "snappy",
                  "null_pct" => 0 }.freeze

  # The benchmark data, which `rake bench:test` generates first.
  def data(name)
    path = File.join(Bench::DATA_DIR, name)
    skip "#{name} is not in benchmark/data; `bundle exec rake bench:test` generates it" unless File.file?(path)
    path
  end

  # A manifest in +dir+ that vouches for the files there under +params+.
  def write_manifest(dir, params_by_file)
    entries = params_by_file.map do |name, params|
      path = File.join(dir, name)
      { "file" => name, "suite" => "quick", "params" => params, "row_groups" => 1,
        "bytes" => File.size(path), "sha256" => Digest::SHA256.file(path).hexdigest }
    end
    File.write(File.join(dir, "manifest.json"), JSON.generate("generator" => "test", "files" => entries))
  end

  # Runs benchmark/run.rb; returns [stdout, stderr, status, result JSON or nil].
  def run_harness(dir, *arguments)
    results = File.join(dir, "results")
    out, err, status = Open3.capture3(RbConfig.ruby, RUN, *arguments, "--results", results, chdir: ROOT)
    written = Dir[File.join(results, "*.json")]
    [out, err, status, written.empty? ? nil : JSON.parse(File.read(written.first))]
  end

  # Runs benchmark/worker.rb the way a person does by hand, in an
  # environment that holds nothing but +env+. Returns [last stdout line as
  # JSON or nil, stderr, status].
  def run_worker(*arguments, env: {})
    out, err, status = Open3.capture3(env, RbConfig.ruby, "-I#{LIB}", WORKER, *arguments,
                                      unsetenv_others: true, chdir: ROOT)
    line = out.lines.last
    [line && JSON.parse(line), err, status]
  end
end
