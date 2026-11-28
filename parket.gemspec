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
  spec.require_paths = ["lib"]
  spec.extensions = ["ext/parket/extconf.rb"]

  spec.add_dependency "rb_sys", "~> 0.9.130"
end
