# frozen_string_literal: true

require "fileutils"
require "rbconfig"
require "rubygems/package"
require "tmpdir"

# The gem as someone installs it: built with `gem build --strict`, compiled
# by `gem install` from the files inside it, and used from a directory that
# is not this one. test/packaging_test.rb checks the list of files in every
# test run; this is the proof that the list is enough, and it takes a
# release build of the extension.
module ParketPackage
  ROOT = File.expand_path("..", __dir__)
  FIXTURE = File.join(ROOT, "test/fixtures/gen/rg8.parquet")

  # Run in an empty directory with the scratch gem home to load parket from:
  # no -I, no Bundler, and not the checkout. The file is `rg8`: 1000 rows in
  # 8 row groups, `id` the row index, `x` a quarter of it or nil.
  SCAN = <<~'RUBY'
    require "parket"

    home, fixture = ARGV
    loaded = $LOADED_FEATURES.grep(%r{/parket(\.rb|/parket\.(bundle|so))\z})
    abort "parket was loaded from #{loaded.inspect}, not from #{home}" unless loaded.size == 2 && loaded.all? { |path| path.start_with?(home) }

    Parket.open(fixture) do |file|
      ids = file.each_row(columns: %w[id]).map { |row| row.fetch("id") }
      abort "read #{ids.size} rows of #{file.num_rows}" unless ids.size == file.num_rows && ids.size.positive?
      abort "the id column does not count the rows" unless ids == (0...ids.size).to_a
      batched = file.each_batch(size: 64).sum { |columns| columns.fetch("id").size }
      abort "read #{batched} rows in batches" unless batched == ids.size
      buffer = file.column("x").to_buffer
      abort "the buffer of x is not the column" unless buffer.to_a == ids.map { |i| i % 11 == 5 ? nil : i * 0.25 }
      puts "parket #{Parket::VERSION} from #{File.dirname(loaded.first)}: #{ids.size} rows of #{file.num_row_groups} " \
           "row groups and #{file.column_names.size} columns as rows, as batches and as a buffer"
    end

    # And a file written with the installed gem and read back.
    require "tmpdir"
    rows = Array.new(2000) { |i| [i, "name-#{i % 9}", BigDecimal(i) / 100, Time.at(1_700_000_000 + i, in: "UTC")] }
    schema = { id: "int64 not null", name: :string, amount: "decimal(12, 2)", at: "timestamp(us, UTC)" }
    Dir.mktmpdir("parket-package") do |directory|
      path = File.join(directory, "written.parquet")
      written = Parket.write(path, schema: schema, row_group_rows: 500) { |writer| writer.append_rows(rows) }
      read = Parket.open(path) { |file| file.each_row(as: :array).to_a }
      abort "the rows written do not read back" unless read == rows
      puts "and #{written.num_rows} rows written in #{written.row_groups.size} row groups and read back"
    end
  RUBY

  class << self
    # Yields a scratch directory: PACKAGE_DIR if that is set, which is then
    # left in place for a look at what was built, or a temporary one. By its
    # real path, which is how Ruby names the files it has loaded.
    def scratch
      kept = ENV.fetch("PACKAGE_DIR", nil)
      return Dir.mktmpdir("parket-package") { |directory| yield File.realpath(directory) } unless kept

      FileUtils.mkdir_p(kept)
      yield File.realpath(kept)
    end

    # The environment of the install and of the scan: gems come from the
    # scratch home, and after it from wherever this Ruby finds its own, so
    # that the dependencies of the gem (rb_sys to build it, bigdecimal to
    # load it) are the ones already here and nothing is downloaded.
    def env(home)
      { "GEM_HOME" => home, "GEM_PATH" => [home, *Gem.path].uniq.join(File::PATH_SEPARATOR) }
    end

    # Bundler's settings name the checkout, which is what the scan must not
    # be able to load from.
    def unbundled(&)
      defined?(Bundler) ? Bundler.with_unbundled_env(&) : yield
    end

    # The files of a built gem and their sizes, by unpacking it.
    def contents(gem, into)
      FileUtils.rm_rf(into)
      Gem::Package.new(gem).extract_files(into)
      Dir.glob("**/*", File::FNM_DOTMATCH, base: into).sort.filter_map do |path|
        full = File.join(into, path)
        [path, File.size(full)] if File.file?(full)
      end
    end
  end
end

namespace :package do
  desc "Build the gem (--strict), install it from source into a scratch GEM_HOME and read a file with it " \
       "(PACKAGE_DIR keeps the scratch directory)"
  task :verify do
    ParketPackage.scratch do |directory|
      gem = File.join(directory, "parket.gem")
      home = File.join(directory, "home")
      work = File.join(directory, "elsewhere")
      FileUtils.rm_rf([home, work])
      FileUtils.mkdir_p(work)
      env = ParketPackage.env(home)
      rubygems = [RbConfig.ruby, "-S", "gem"]

      ParketPackage.unbundled do
        sh(*rubygems, "build", "parket.gemspec", "--strict", "--output", gem, chdir: ParketPackage::ROOT)

        files = ParketPackage.contents(gem, File.join(directory, "unpacked"))
        puts "#{File.basename(gem)}: #{File.size(gem)} bytes; #{files.size} files, #{files.sum(&:last)} bytes unpacked"
        files.each { |path, size| puts format("%8d  %s", size, path) }

        # Compiles the extension inside the scratch home, from the files of
        # the gem. Its dependencies are not installed there: an install into
        # a directory of its own would fetch them again, and they are found
        # through GEM_PATH.
        sh(env, *rubygems, "install", gem, "--install-dir", home, "--ignore-dependencies", "--no-document")
        puts "reading #{ParketPackage::FIXTURE} with the installed gem, from #{work}"
        sh(env, RbConfig.ruby, "-e", ParketPackage::SCAN, home, ParketPackage::FIXTURE, chdir: work, verbose: false)
      end
    end
  end
end
