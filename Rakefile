# frozen_string_literal: true

require "rake/testtask"
require "rb_sys/extensiontask"

GEMSPEC = Gem::Specification.load("parket.gemspec")

RbSys::ExtensionTask.new("parket", GEMSPEC) do |ext|
  ext.lib_dir = "lib/parket"
end

Rake::TestTask.new(:test) do |t|
  t.deps << :compile
  t.libs << "lib" << "test"
  t.test_files = FileList["test/**/*_test.rb"]
end

task default: :test
