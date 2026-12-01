# frozen_string_literal: true

require "rake/testtask"
require "rb_sys/extensiontask"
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

Rake::TestTask.new(:test) do |t|
  t.deps << :compile
  t.libs << "lib" << "test"
  t.test_files = FileList["test/**/*_test.rb"].exclude(*STRESSED_TESTS)
end

Rake::TestTask.new("test:stressed") do |t|
  t.deps << :compile
  t.libs << "lib" << "test"
  t.test_files = STRESSED_TESTS
  t.description = "Run the tests of test/gc_test.rb and test/write_gc_test.rb, which `rake test` runs in a process of their own"
end

# The second process of `rake test`, and of every mode of rakelib/test.rake,
# which run the actions of this task. TEST= names the files of a run by
# itself, and the first process has run them.
task :test do
  Rake::Task["test:stressed"].execute unless ENV["TEST"]
end

task default: :test
