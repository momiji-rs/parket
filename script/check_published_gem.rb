#!/usr/bin/env ruby
# frozen_string_literal: true

# After a release: installs parket from RubyGems.org with Bundler, as an
# application would, and reads a file with it.
#
#   ruby script/check_published_gem.rb VERSION EXPECTED_PLATFORM
#
# EXPECTED_PLATFORM is the platform of the gem Bundler should choose on this
# machine ("x86_64-linux-musl", "x86_64-linux-gnu", "arm64-darwin", ...). A
# precompiled gem has nothing to compile, so this passes on a machine
# without Rust; choosing the source gem where a precompiled one was
# published is a failure.
#
# The registry's index takes a little while to list a version that was just
# pushed, so the install is tried for a few minutes before it counts as
# failed.

require "rbconfig"
require "tmpdir"

ROOT = File.expand_path("..", __dir__)
FIXTURE = File.join(ROOT, "test/fixtures/gen/rg8.parquet")
ATTEMPTS = 12
PAUSE = 30

CHECK = <<~'RUBY'
  expected, fixture = ARGV
  require "parket"

  spec = Gem.loaded_specs.fetch("parket")
  # By the name of the gem's directory: RubyGems 3.5 reads the platform of a
  # `-linux-gnu` gem back without the "gnu".
  installed = File.basename(spec.full_gem_path).delete_prefix("parket-#{spec.version}").delete_prefix("-")
  installed = "ruby" if installed.empty?
  abort "Bundler chose the #{installed} gem, expected #{expected}" unless installed == expected
  abort "a precompiled gem with extensions to build: #{spec.extensions.inspect}" unless expected == "ruby" || spec.extensions.empty?
  ids = Parket.open(fixture) { |file| file.each_row(columns: %w[id]).map { |row| row.fetch("id") } }
  abort "read #{ids.size} rows of rg8.parquet, or not the ones it holds" unless ids == (0...1000).to_a
  # And a file written and read back, with a decimal and a time in it:
  # those are taken by calling into bigdecimal and Ruby, on threads or not.
  require "tmpdir"
  rows = Array.new(2000) { |i| [i, "name-#{i % 9}", BigDecimal(i) / 100, Time.at(1_700_000_000 + i, in: "UTC")] }
  schema = { id: "int64 not null", name: :string, amount: "decimal(12, 2)", at: "timestamp(us, UTC)" }
  Dir.mktmpdir("parket-check") do |directory|
    [0, 4].each do |threads|
      path = File.join(directory, "t#{threads}.parquet")
      Parket.write(path, schema: schema, threads: threads, row_group_rows: 500) { |writer| writer.append_rows(rows) }
      read = Parket.open(path) { |file| file.each_row(as: :array).to_a }
      abort "threads #{threads}: the rows written do not read back" unless read == rows
    end
  end
  puts "parket #{Parket::VERSION} (#{installed}) from RubyGems.org on #{RUBY_DESCRIPTION}: #{ids.size} rows read, #{rows.size} written"
RUBY

version, expected = ARGV
abort "usage: ruby #{$PROGRAM_NAME} VERSION EXPECTED_PLATFORM" unless version && expected

Dir.mktmpdir("parket-published") do |directory|
  File.write(File.join(directory, "Gemfile"), <<~GEMFILE)
    source "https://rubygems.org"

    gem "parket", "#{version}"
  GEMFILE
  # A bundle of its own, in the scratch directory: nothing is installed
  # into this Ruby, and no setting of an outer bundle leaks in.
  env = { "BUNDLE_GEMFILE" => File.join(directory, "Gemfile"), "BUNDLE_PATH" => File.join(directory, "bundle"),
          "BUNDLE_FROZEN" => nil, "BUNDLE_DEPLOYMENT" => nil, "BUNDLE_WITHOUT" => nil, "RUBYOPT" => nil, "RUBYLIB" => nil }
  bundle = [RbConfig.ruby, "-S", "bundle"]

  installed = ATTEMPTS.times.any? do |attempt|
    sleep PAUSE if attempt.positive?
    puts "bundle install, attempt #{attempt + 1} of #{ATTEMPTS}"
    system(env, *bundle, "install", chdir: directory)
  end
  abort "parket #{version} could not be installed from RubyGems.org" unless installed

  system(env, *bundle, "exec", RbConfig.ruby, "-e", CHECK, expected, FIXTURE, chdir: directory) || abort("the installed gem failed the check")
end
