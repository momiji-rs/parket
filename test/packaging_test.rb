# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "open3"
require "rubygems/package"
require "tmpdir"

# What `gem build` puts into the gem, read back from a gem built for the
# purpose: a source gem is compiled where it is installed, from its own files
# and nothing else. The install itself is `rake package:verify`, which takes
# a release build; these tests are the part that is quick enough for every
# run.
class PackagingTest < Minitest::Test
  ROOT = File.expand_path("..", __dir__)

  # Every file of the gem. A file that is added to the gem is added here, on
  # purpose: the gemspec takes whatever its globs match.
  FILES = %w[
    CHANGELOG.md
    Cargo.lock
    Cargo.toml
    LICENSE
    README.md
    benchmark/tools/Cargo.toml
    benchmark/tools/src/lib.rs
    ext/parket/Cargo.toml
    ext/parket/build.rs
    ext/parket/extconf.rb
    ext/parket/src/buffer.rs
    ext/parket/src/convert/bytes.rs
    ext/parket/src/convert/decimal.rs
    ext/parket/src/convert/mod.rs
    ext/parket/src/convert/nested.rs
    ext/parket/src/convert/primitive.rs
    ext/parket/src/convert/temporal.rs
    ext/parket/src/cursor.rs
    ext/parket/src/emit.rs
    ext/parket/src/error.rs
    ext/parket/src/ffi.rs
    ext/parket/src/footer.rs
    ext/parket/src/gvl.rs
    ext/parket/src/int96.rs
    ext/parket/src/lib.rs
    ext/parket/src/meta.rs
    ext/parket/src/pages.rs
    ext/parket/src/pipeline.rs
    ext/parket/src/plan.rs
    ext/parket/src/reader.rs
    ext/parket/src/source.rs
    ext/parket/src/write/batch.rs
    ext/parket/src/write/cell/bytes.rs
    ext/parket/src/write/cell/decimal.rs
    ext/parket/src/write/cell/mod.rs
    ext/parket/src/write/cell/num.rs
    ext/parket/src/write/cell/temporal.rs
    ext/parket/src/write/column.rs
    ext/parket/src/write/engine.rs
    ext/parket/src/write/mod.rs
    ext/parket/src/write/props.rs
    ext/parket/src/write/rows.rs
    ext/parket/src/write/schema.rs
    ext/parket/src/write/sink.rs
    lib/parket.rb
    lib/parket/buffer.rb
    lib/parket/column.rb
    lib/parket/metadata.rb
    lib/parket/reader.rb
    lib/parket/schema.rb
    lib/parket/version.rb
    lib/parket/writer.rb
  ].freeze

  # The benchmark crate is a member of the cargo workspace, and cargo loads
  # no workspace without the manifest and the library file of every member.
  # Those two files are all of the benchmark that the gem carries.
  BENCHMARK = %w[benchmark/tools/Cargo.toml benchmark/tools/src/lib.rs].freeze

  # What `gem build parket.gemspec --strict --output <file>` does, in a
  # child process: the globs of the gemspec are relative to the working
  # directory, and a loaded specification is cached.
  BUILD = <<~'RUBY'
    require "rubygems/package"
    require "rubygems/user_interaction"

    spec = Gem::Specification.load("parket.gemspec")
    Gem::DefaultUserInteraction.use_ui(Gem::SilentUI.new) { Gem::Package.build(spec, false, true, ARGV.fetch(0)) }
  RUBY

  # The gem, built once for all the tests and unpacked beside itself.
  # Returns the directory of the unpacked files.
  def self.unpacked(test)
    @unpacked ||= begin
      directory = Dir.mktmpdir("parket-packaging")
      Minitest.after_run { FileUtils.remove_entry(directory) }
      gem = File.join(directory, "parket.gem")
      output, status = test.run_ruby(BUILD, gem, chdir: ROOT)
      raise "gem build --strict failed: #{output}" unless status.success?

      target = File.join(directory, "parket")
      Gem::Package.new(gem).extract_files(target)
      target
    end
  end

  def setup
    @gem = self.class.unpacked(self)
    @files = Dir.glob("**/*", File::FNM_DOTMATCH, base: @gem).select { |path| File.file?(File.join(@gem, path)) }.sort
  end

  def test_the_gem_holds_these_files_and_no_others
    assert_empty @files - FILES, "files the gem did not use to have; if they belong in it, list them in FILES"
    assert_empty FILES - @files, "files the gem no longer has"
  end

  # Not a build product, a fixture, a test or a lock file of Bundler's.
  def test_the_gem_holds_only_sources_and_documents
    kinds = @files.map { |path| File.extname(path) }.uniq.sort

    assert_equal ["", ".lock", ".md", ".rb", ".rs", ".toml"], kinds
    assert_equal %w[Cargo.lock LICENSE], @files.select { |path| ["", ".lock"].include?(File.extname(path)) }
  end

  # The library file of the benchmark crate held 80 KB of generators when
  # the gem first carried it. It names the modules now, and they stay home.
  def test_the_benchmark_crate_is_two_small_files
    assert_equal BENCHMARK, @files.grep(%r{\Abenchmark/})
    assert_operator BENCHMARK.sum { |path| File.size(File.join(@gem, path)) }, :<, 2048

    code = File.readlines(File.join(@gem, "benchmark/tools/src/lib.rs"), chomp: true)
               .reject { |line| line.empty? || line.start_with?("//") }
    refute_empty code
    code.each do |line|
      assert_match(/\A(?:(?:pub )?mod \w+;|#\[cfg\(test\)\]|pub use [\w:{}, ]+;)\z/, line,
                   "benchmark/tools/src/lib.rs ships with the gem: it declares modules and holds no code")
    end
  end

  # A file that is not shipped fails the install, at the very end of a
  # release build of everything else.
  def test_every_module_of_the_extension_is_in_the_gem
    sources = @files.grep(%r{\Aext/parket/src/.*\.rs\z})
    declared = sources.flat_map do |source|
      # `mod x;` in lib.rs or a mod.rs is a file beside it, and anywhere
      # else a file in the directory named after the declaring one.
      home = %w[lib.rs mod.rs].include?(File.basename(source)) ? File.dirname(source) : source.delete_suffix(".rs")
      File.read(File.join(@gem, source), encoding: "UTF-8").scan(/^\s*(?:pub(?:\([a-z]+\))? )?mod (\w+);/).map { |(name)| [home, name] }
    end

    assert_operator declared.size, :>=, 20
    declared.each do |home, name|
      candidates = ["#{home}/#{name}.rs", "#{home}/#{name}/mod.rs"]

      assert candidates.any? { |path| @files.include?(path) }, "module #{name} of #{home} is not in the gem"
    end
  end

  def test_every_file_the_library_requires_is_in_the_gem
    required = File.read(File.join(@gem, "lib/parket.rb")).scan(/^\s*require_relative "(parket\/\w+)"/).flatten

    assert_operator required.size, :>=, 7
    # The compiled extension is the one file that is made at install time.
    (required - ["parket/parket"]).each { |name| assert_includes @files, "lib/#{name}.rb" }
    assert_includes required, "parket/parket"
    assert_equal ["ext/parket/extconf.rb"], Gem::Specification.load(File.join(ROOT, "parket.gemspec")).extensions
  end

  # The command that failed on a gem without the benchmark crate's files:
  # "failed to load manifest for workspace member". `--no-deps` because the
  # question is whether the workspace loads, not whether every crate of
  # every platform is in cargo's cache.
  def test_cargo_loads_the_workspace_from_the_files_of_the_gem
    command = %w[cargo metadata --format-version 1 --no-deps --offline --manifest-path ext/parket/Cargo.toml]
    output, error, status = Open3.capture3(*command, chdir: @gem)

    assert_predicate status, :success?, error
    packages = output.scan(/"name":"(parket[\w-]*)","version"/).flatten.sort

    assert_equal %w[parket parket-bench], packages
  end

  # Cargo reads the members from the root manifest; each needs its own
  # manifest and the file of one target.
  def test_every_workspace_member_has_a_manifest_and_a_target_in_the_gem
    members = File.read(File.join(@gem, "Cargo.toml"))[/^members = \[(.*)\]$/, 1].scan(/"([^"]+)"/).flatten

    assert_equal %w[ext/parket benchmark/tools], members
    members.each do |member|
      assert_includes @files, "#{member}/Cargo.toml"
      assert_includes @files, "#{member}/src/lib.rs"
    end
  end
end
