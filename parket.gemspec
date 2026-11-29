# frozen_string_literal: true

require_relative "lib/parket/version"

Gem::Specification.new do |spec|
  spec.name = "parket"
  spec.version = Parket::VERSION
  spec.authors = ["Lawrence Lin"]

  spec.summary = "Performance-first Parquet reader and writer for Ruby"
  spec.description = <<~DESC
    Parket reads and writes Apache Parquet files from Ruby. It is built on the
    Apache arrow-rs parquet crate and puts its effort into the binding layer:
    direct Arrow-to-Ruby conversion, typed column buffers, and decoding
    outside the GVL.
  DESC
  spec.license = "MIT"
  spec.homepage = "https://github.com/momiji-rs/parket"
  spec.metadata = {
    "source_code_uri" => "https://github.com/momiji-rs/parket",
    "bug_tracker_uri" => "https://github.com/momiji-rs/parket/issues"
  }
  spec.required_ruby_version = ">= 3.3.0"
  spec.required_rubygems_version = ">= 3.3.11"

  spec.files = Dir["{ext,lib}/**/*.{rb,rs,toml}", "Cargo.toml", "Cargo.lock", "LICENSE", "README.md"]
  # Cargo refuses to load a workspace when a member's manifest or its lib
  # target is missing, so these two files of the benchmark crate ship with
  # the gem even though installing it never compiles them. They are a
  # manifest and a list of modules, 2 KB together; test/packaging_test.rb
  # holds the gem to that, and to its list of files.
  spec.files += ["benchmark/tools/Cargo.toml", "benchmark/tools/src/lib.rs"]
  spec.require_paths = ["lib"]
  spec.extensions = ["ext/parket/extconf.rb"]

  # Decimal columns read as BigDecimal, which stopped being a default gem in
  # Ruby 3.4 and so is not loadable under Bundler unless it is declared.
  # Bounded above because RubyGems counts an open-ended requirement as a
  # warning, which `gem build --strict` refuses; "< 5" rather than "~> 3.1"
  # because bigdecimal 4 is current and parses the same literals.
  spec.add_dependency "bigdecimal", ">= 3.1", "< 5"
  spec.add_dependency "rb_sys", "~> 0.9.130"
end
