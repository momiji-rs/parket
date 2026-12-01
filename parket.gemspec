# frozen_string_literal: true

require_relative "lib/parket/version"

Gem::Specification.new do |spec|
  spec.name = "parket"
  spec.version = Parket::VERSION
  spec.authors = ["Lawrence Lin"]

  # Says what this version does: it reads and it writes. That the writer
  # writes flat columns only is said here as well, so that nobody installs
  # the gem to write lists, maps or structs.
  spec.summary = "Performance-first Parquet reader and writer for Ruby"
  spec.description = <<~DESC
    Parket reads and writes Apache Parquet files from Ruby. It is built on
    the Apache arrow-rs parquet crate and puts its effort into the binding
    layer: direct conversion between Arrow and Ruby objects, typed column
    buffers, and decoding and encoding on threads outside the GVL. It
    reads flat and nested columns. It writes flat columns, from rows,
    column batches or packed buffers, checks every value against its
    column, and puts a file at its path only when it is complete.
  DESC
  spec.license = "MIT"
  spec.homepage = "https://github.com/momiji-rs/parket"
  # Releases are pushed by .github/workflows/release.yml as a trusted
  # publisher, which needs no one-time password; the MFA requirement covers
  # everything an owner does by hand (yanking, changing owners, a push from
  # a laptop).
  spec.metadata = {
    "source_code_uri" => "https://github.com/momiji-rs/parket",
    "bug_tracker_uri" => "https://github.com/momiji-rs/parket/issues",
    "changelog_uri" => "https://github.com/momiji-rs/parket/blob/main/CHANGELOG.md",
    "rubygems_mfa_required" => "true"
  }
  spec.required_ruby_version = ">= 3.3.0"
  spec.required_rubygems_version = ">= 3.3.11"

  spec.files = Dir["{ext,lib}/**/*.{rb,rs,toml}", "Cargo.toml", "Cargo.lock", "LICENSE", "README.md", "CHANGELOG.md"]
  # Cargo refuses to load a workspace when a member's manifest or its lib
  # target is missing, so these two files of the benchmark crate ship with
  # the gem even though installing it never compiles them. They are a
  # manifest and a list of modules, 2 KB together; test/packaging_test.rb
  # holds the gem to that, and to its list of files.
  spec.files += ["benchmark/tools/Cargo.toml", "benchmark/tools/src/lib.rs"]
  spec.require_paths = ["lib"]
  spec.extensions = ["ext/parket/extconf.rb"]

  # Decimal columns read as BigDecimal and are written from it. It stopped
  # being a default gem in Ruby 3.4, and so is not loadable under Bundler
  # unless it is declared.
  # Bounded above because RubyGems counts an open-ended requirement as a
  # warning, which `gem build --strict` refuses; "< 5" rather than "~> 3.1"
  # because bigdecimal 4 is current and parses the same literals.
  spec.add_dependency "bigdecimal", ">= 3.1", "< 5"
  spec.add_dependency "rb_sys", "~> 0.9.130"
end
