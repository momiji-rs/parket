# frozen_string_literal: true

require "open3"
require "rake/testtask"
require "rb_sys/extensiontask"
require "shellwords"
require "rubygems/package_task"

GEMSPEC = Gem::Specification.load("parket.gemspec")

RbSys::ExtensionTask.new("parket", GEMSPEC) do |ext|
  ext.lib_dir = "lib/parket"
end

# `rake gem` builds the source gem into pkg/. The precompiled gems are
# built by rb-sys-dock, which runs `rake native:<platform> gem` inside the
# cross-compiling image of that platform and so needs both tasks; the
# extension task above defines the first when RUBY_TARGET is set.
Gem::PackageTask.new(GEMSPEC).define

# The two files whose every test runs under GC.stress have a process of
# their own. A collection at every allocation takes as long as the heap is
# large, and the process of the whole suite has loaded every test file and
# holds what thousands of tests left behind: there these two files took
# 600 of the 765 seconds of the suite, and the jobs of CI ran out of time.
STRESSED_TESTS = FileList["test/gc_test.rb", "test/write_gc_test.rb"]

Rake::TestTask.new("test:rest") do |t|
  t.libs << "lib" << "test"
  t.test_files = FileList["test/**/*_test.rb"].exclude(*STRESSED_TESTS)
  t.description = "Run the tests but those of test/gc_test.rb and test/write_gc_test.rb (the first process of `rake test`)"
end

Rake::TestTask.new("test:stressed") do |t|
  t.libs << "lib" << "test"
  t.test_files = STRESSED_TESTS
  t.description = "Run the tests of test/gc_test.rb and test/write_gc_test.rb (the second process of `rake test`)"
end

# The suite, in its two processes. The modes of rakelib/test.rake run the
# action of this task with something added to the environment.
#
# TEST= names the files of a run by itself, and one process runs them.
#
# With PARKET_TEST_AT_ONCE=1 the two processes run at the same time,
# which takes two thirds of the time on three processors or more (290 s
# one after the other and 184 to 197 s at once, on four and on three).
# The jobs of CI on Linux set it. It is not the default: the tests that
# time what another thread gets done, or how soon a process exits, are
# measured against a machine that has a processor to spare. On the
# hosted macOS runners of CI one such test failed in one of twelve runs
# at once, and the jobs there run the two one after the other.
desc "Run the tests, in two processes (TEST=file runs that file; PARKET_TEST_AT_ONCE=1 runs the two at once)"
task test: :compile do
  if ENV["TEST"]
    Rake::Task["test:rest"].execute
  elsif ENV["PARKET_TEST_AT_ONCE"] == "1"
    ParketTests.at_once
  else
    Rake::Task["test:rest"].execute
    Rake::Task["test:stressed"].execute
  end
end

module ParketTests
  # What Rake::TestTask runs for the stressed files, as a command: the
  # same loader, the same options.
  def self.stressed
    loader = $LOAD_PATH.map { |directory| File.join(directory, "rake/rake_test_loader.rb") }.find { |path| File.exist?(path) }
    [FileUtils::RUBY, "-w", "-Ilib:test", loader, *STRESSED_TESTS, *Shellwords.split(ENV.fetch("TESTOPTS", ""))]
  end

  # Both processes at the same time. The stressed one runs beside the
  # other with its output kept, which is printed when both are done: two
  # streams of dots in one would say nothing. Both run to their end
  # whichever fails, and the task fails if either did.
  def self.at_once
    beside = Thread.new { Open3.capture2e(*stressed) }
    failure = begin
      Rake::Task["test:rest"].execute
      nil
    rescue RuntimeError => error
      error
    end
    output, status = beside.value
    puts "", "The tests of #{STRESSED_TESTS.join(" and ")}, which ran meanwhile:", output
    raise failure if failure
    raise "Command failed with status (#{status.exitstatus}): the tests of #{STRESSED_TESTS.join(" and ")}" unless status.success?
  end
end

task default: :test
