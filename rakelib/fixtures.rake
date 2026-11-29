# frozen_string_literal: true

require "open3"

# The test fixtures are checked in, so the test suite needs no build step.
# These tasks regenerate them and prove that the checked-in files still decode
# to what their READMEs say.
module ParketFixtures
  ROOT = File.expand_path("..", __dir__)
  GEN = "test/fixtures/gen"
  PYARROW = "test/fixtures/pyarrow"

  # Only the datagen binary: the tasks must keep working while another
  # binary of the crate is being written.
  #
  # Built into the tools' own target directory, never the one `rake compile`
  # uses: rakelib/bench.rake says why. In the shared directory this build and
  # the extension's would each rebuild zstd and parquet after the other,
  # about a minute on every alternation of `rake fixtures:verify` and
  # `rake test`. A method, not a constant, so that it does not matter which
  # of the two rake files is loaded first.
  def self.datagen
    ["cargo", "run", "--release", "-p", "parket-bench", "--bin", "datagen",
     "--target-dir", ParketBench::TARGET, "--"]
  end

  # Pinned because another pyarrow release may encode the same values into
  # different bytes. gen.py's usage line names the same version.
  PYARROW_VERSION = "26.0.1"

  PYARROW_HEADER = <<~MARKDOWN
    # pyarrow fixtures

    Do not edit anything in this directory by hand except `gen.py`.
    `bundle exec rake fixtures:pyarrow` runs `gen.py` under pyarrow
    #{PYARROW_VERSION} (it needs `uv` and network access) and rewrites this
    README from the files. `bundle exec rake fixtures:verify` fails if the
    README no longer matches them.

    These are files arrow-rs cannot write: an embedded `ARROW:schema` that
    names dictionary, large, view and null types, INT96 timestamps, and a map
    with a repeated key. `gen.py` says why each one exists.

    The sections below are printed by `datagen show`, which decodes each file
    the way parket does (the embedded Arrow schema is ignored) and lists the
    values parket is specified to return. `../gen/README.md` explains the
    layout and the conventions of the Ruby literals.
  MARKDOWN

  # The README text for the pyarrow files now on disk.
  def self.pyarrow_readme
    files = Dir[File.join(PYARROW, "*.parquet"), base: ROOT].sort
    sections, status = Open3.capture2(*datagen, "show", *files, chdir: ROOT)
    raise "datagen show failed on #{PYARROW}" unless status.success?

    "#{PYARROW_HEADER}\n#{sections.chomp}"
  end
end

desc "Regenerate test/fixtures/gen (Parquet files and README.md), decoding each file to check it"
task :fixtures do
  sh(*ParketFixtures.datagen, "fixtures", ParketFixtures::GEN, chdir: ParketFixtures::ROOT)
end

namespace :fixtures do
  desc "Check that the checked-in gen/ and pyarrow/ fixtures still decode to what their READMEs say"
  task :verify do
    sh(*ParketFixtures.datagen, "verify", ParketFixtures::GEN, chdir: ParketFixtures::ROOT)
    readme = File.join(ParketFixtures::ROOT, ParketFixtures::PYARROW, "README.md")
    unless File.read(readme) == ParketFixtures.pyarrow_readme
      abort "#{readme} does not describe the files beside it; run `rake fixtures:pyarrow`"
    end
    puts "#{ParketFixtures::PYARROW}/README.md: ok"
  end

  desc "Regenerate test/fixtures/pyarrow with pyarrow #{ParketFixtures::PYARROW_VERSION} (needs uv and network access)"
  task :pyarrow do
    sh("uv", "run", "--no-project", "--with", "pyarrow==#{ParketFixtures::PYARROW_VERSION}",
       "python", File.join(ParketFixtures::PYARROW, "gen.py"), ParketFixtures::PYARROW,
       chdir: ParketFixtures::ROOT)
    File.write(File.join(ParketFixtures::ROOT, ParketFixtures::PYARROW, "README.md"),
               ParketFixtures.pyarrow_readme)
  end
end
