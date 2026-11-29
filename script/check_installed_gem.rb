#!/usr/bin/env ruby
# frozen_string_literal: true

# Installs parket from a directory of built gems, once with Bundler and once
# with `gem install`, each choosing among the gems as it would among those
# of a registry, and reads files with what was installed.
#
#   ruby script/check_installed_gem.rb GEM_DIR EXPECTED_PLATFORM
#
# GEM_DIR holds the .gem files of one version: the source gem and any number
# of precompiled ones. EXPECTED_PLATFORM is the platform of the gem that
# should win here, for example "x86_64-linux-musl", or "ruby" for the source
# gem. The release workflow runs this once per platform, on a machine of
# that platform, before anything is published: a precompiled gem that was
# cross-compiled has never been loaded until then.
#
# It needs nothing but Ruby and a network connection (for the RubyGems
# command that writes a gem index): no rake, and for a precompiled gem no
# Rust. It installs into temporary gem homes and leaves this Ruby's own
# gems alone.

require "fileutils"
require "rbconfig"
require "tmpdir"

ROOT = File.expand_path("..", __dir__)
FIXTURES = File.join(ROOT, "test/fixtures/gen")

# Run with the scratch gem home, from an empty directory: no -I and no
# checkout on the load path, so `require "parket"` can only find the gem.
CHECK = <<~'RUBY'
  home, expected, fixtures = ARGV
  require "parket"

  spec = Gem.loaded_specs.fetch("parket")
  abort "parket came from #{spec.full_gem_path}, not from #{home}" unless spec.full_gem_path.start_with?(home)
  abort "installed the #{spec.platform} gem, expected #{expected}" unless spec.platform.to_s == expected

  extension = $LOADED_FEATURES.grep(%r{/parket\.(so|bundle)\z})
  abort "loaded #{extension.inspect} as the extension" unless extension.size == 1 && extension[0].start_with?(home)
  if expected != "ruby"
    # A precompiled gem has nothing to compile and one binary per Ruby
    # minor version; the one for this Ruby is the one that must load.
    abort "a precompiled gem that still has extensions to build: #{spec.extensions.inspect}" unless spec.extensions.empty?
    minor = RUBY_VERSION[/\d+\.\d+/]
    abort "loaded #{extension[0]}, not the binary for Ruby #{minor}" unless extension[0].include?("/lib/parket/#{minor}/")
  end

  # rg8: 1000 rows in 8 row groups, `id` the row index, `x` a quarter of it
  # or nil. Read as rows, as batches, as a buffer, with and without threads.
  [0, 4].each do |threads|
    Parket.open(File.join(fixtures, "rg8.parquet"), threads: threads) do |file|
      ids = file.each_row(columns: %w[id]).map { |row| row.fetch("id") }
      abort "threads #{threads}: the id column does not count the #{file.num_rows} rows" unless ids == (0...1000).to_a
      batched = file.each_batch(size: 64).sum { |columns| columns.fetch("id").size }
      abort "threads #{threads}: read #{batched} rows in batches" unless batched == 1000
      buffer = file.column("x").to_buffer
      abort "threads #{threads}: the buffer of x is not the column" unless buffer.to_a == ids.map { |i| i % 11 == 5 ? nil : i * 0.25 }
    end
  end

  # codecs: one column per compression codec, row i of column c being
  # "c-00i". zstd is C code that was cross-compiled along with the rest.
  codecs = Parket.open(File.join(fixtures, "codecs.parquet")) do |file|
    file.column_names.each do |name|
      expected_values = Array.new(file.num_rows) { |i| format("%s-%03d", name, i) }
      abort "the #{name} column of codecs.parquet reads wrong" unless file.column(name).to_a == expected_values
    end
    file.column_names
  end

  # The types that are built by calling into Ruby: Date, Time, BigDecimal,
  # and nested Arrays and Hashes.
  others = %w[temporal.parquet decimals.parquet nested.parquet dict.parquet].select { |name| File.exist?(File.join(fixtures, name)) }
  others.each do |name|
    Parket.open(File.join(fixtures, name)) do |file|
      rows = file.each_row.count
      abort "#{name}: #{rows} rows of #{file.num_rows}" unless rows == file.num_rows
    end
  end

  puts "parket #{Parket::VERSION} (#{spec.platform}) on #{RUBY_DESCRIPTION}"
  puts "  extension: #{extension[0].delete_prefix(home)}"
  puts "  read rg8 as rows, batches and a buffer on 0 and 4 threads; codecs #{codecs.join(", ")}; #{others.join(", ")}"
RUBY

def run(env, *command, **options)
  system(env, *command, **options) || abort("failed: #{command.join(" ")}")
end

gem_dir, expected = ARGV
abort "usage: ruby #{$PROGRAM_NAME} GEM_DIR EXPECTED_PLATFORM" unless gem_dir && expected
gem_dir = File.expand_path(gem_dir)
version = File.read(File.join(ROOT, "lib/parket/version.rb"))[/VERSION = "([^"]+)"/, 1]
gems = Dir[File.join(gem_dir, "parket-#{version}*.gem")]
abort "no parket-#{version} gem in #{gem_dir}" if gems.empty?

puts "gems of #{version} in #{gem_dir}: #{gems.map { |path| File.basename(path) }.sort.join(", ")}"
puts "this Ruby is #{RUBY_DESCRIPTION}; its gem platform is #{Gem::Platform.local}"

Dir.mktmpdir("parket-installed") do |directory|
  directory = File.realpath(directory)
  repo = File.join(directory, "repo")
  FileUtils.mkdir_p(File.join(repo, "gems"))
  FileUtils.cp(gems, File.join(repo, "gems"))
  clean = { "BUNDLE_GEMFILE" => nil, "BUNDLE_PATH" => nil, "BUNDLE_FROZEN" => nil, "BUNDLE_DEPLOYMENT" => nil,
            "BUNDLE_WITHOUT" => nil, "BUNDLE_APP_CONFIG" => File.join(directory, "bundle-config"),
            "RUBYOPT" => nil, "RUBYLIB" => nil }
  rubygems = [RbConfig.ruby, "-S", "gem"]
  # A scratch gem home in front of this Ruby's own gems: what is installed
  # goes into the scratch home, and the dependencies (bigdecimal, and
  # rb_sys for the source gem) are found where they already are.
  scratch = lambda do |name|
    home = File.join(directory, name)
    [home, clean.merge("GEM_HOME" => home, "GEM_PATH" => [home, *Gem.path].uniq.join(File::PATH_SEPARATOR))]
  end

  # The gems are served from a gem index of their own, as a registry
  # serves them. `gem install --local` will not do: among several gems of
  # one version in a directory it takes the first by name, whatever its
  # platform. The command that writes an index is a gem of its own since
  # RubyGems 3.5; it goes into a scratch home too.
  tools, with_tools = scratch.call("tools")
  run(with_tools, *rubygems, "install", "rubygems-generate_index", "--install-dir", tools, "--no-document")
  run(with_tools, *rubygems, "generate_index", "--directory", repo, out: File::NULL)

  # Bundler first: it is how an application installs a gem, and it has
  # its own way of choosing among the platforms of a version.
  home, env = scratch.call("bundled")
  app = File.join(directory, "app")
  FileUtils.mkdir_p(app)
  File.write(File.join(app, "Gemfile"), %(source "file://#{repo}"\n\ngem "parket", "#{version}"\n))
  bundler = env.merge("BUNDLE_GEMFILE" => File.join(app, "Gemfile"))
  puts "--- bundle install"
  run(bundler, RbConfig.ruby, "-S", "bundle", "install", chdir: app)
  run(bundler, RbConfig.ruby, "-S", "bundle", "exec", RbConfig.ruby, "-e", CHECK, home, expected, FIXTURES, chdir: app)

  # Then `gem install`. On musl, RubyGems before 3.6 takes the glibc gem
  # of the same processor when both are offered (seen with 3.5.22 on
  # Alpine; 3.6.9 and 4.0 take the musl one). That is RubyGems' choice
  # and not something a gem can change, the README says what to do about
  # it, and lib/parket.rb says so when the binary fails to load; it is
  # reported here and not counted as a failure of the gems.
  home, env = scratch.call("installed")
  work = File.join(directory, "elsewhere")
  FileUtils.mkdir_p(work)
  puts "--- gem install"
  run(env, *rubygems, "install", "parket", "--version", version, "--clear-sources", "--source", "file://#{repo}", "--no-document")
  picked = Dir[File.join(home, "gems", "parket-#{version}*")].map { |path| File.basename(path).delete_prefix("parket-#{version}").delete_prefix("-") }
  picked = picked.map { |platform| platform.empty? ? "ruby" : platform }
  glibc_sibling = expected.delete_suffix("-musl")
  if expected.end_with?("-musl") && picked == [glibc_sibling] && Gem.rubygems_version < Gem::Version.new("3.6")
    puts "NOTE: RubyGems #{Gem::VERSION} installed the #{glibc_sibling} gem on #{Gem::Platform.local}, a known choice of RubyGems before 3.6."
    puts "      Bundler chose #{expected} above. `gem install parket --platform #{expected}` is the way around it."
  else
    run(env, RbConfig.ruby, "-e", CHECK, home, expected, FIXTURES, chdir: work)
  end
end
