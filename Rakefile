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

Rake::TestTask.new(:test) do |t|
  t.deps << :compile
  t.libs << "lib" << "test"
  t.test_files = FileList["test/**/*_test.rb"]
end

task default: :test
