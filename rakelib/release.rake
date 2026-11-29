# frozen_string_literal: true

# What has to agree before a version is published. The gem and the crate are
# released together from one tag by .github/workflows/release.yml, and
# neither registry lets a version be replaced, so the workflow runs
# `rake release:check` before it publishes anything.
module ParketRelease
  ROOT = File.expand_path("..", __dir__)

  class << self
    def gem_version
      Gem::Specification.load(File.join(ROOT, "parket.gemspec")).version.to_s
    end

    # The version in the [package] table of the extension's manifest.
    def crate_version
      package = File.read(File.join(ROOT, "ext/parket/Cargo.toml"))[/^\[package\]\n(.*?)(?=^\[)/m, 1]
      package.to_s[/^version\s*=\s*"([^"]+)"/, 1]
    end

    # The version Cargo.lock records for the extension. `cargo publish
    # --locked` refuses a lock file that does not match the manifest, and
    # says so only after the test suite has run.
    def locked_version
      File.read(File.join(ROOT, "Cargo.lock"))[/^name = "parket"\nversion = "([^"]+)"/, 1]
    end

    # The version Gemfile.lock records for the gem itself. CI installs the
    # bundle frozen, and a lock file left at the old version fails every
    # job before a test runs (0.1.1 was first pushed that way).
    def bundled_version
      File.read(File.join(ROOT, "Gemfile.lock"))[/^PATH\n.*?^    parket \(([^)]+)\)/m, 1]
    end

    # Tracked files that differ from the last commit, if this is a git
    # checkout. Bundler rewrites Gemfile.lock as soon as it runs after a
    # version change, so the file on disk can agree with the gem while the
    # commit that is about to be tagged does not.
    def uncommitted
      return [] unless File.exist?(File.join(ROOT, ".git"))

      `git -C #{ROOT} status --porcelain --untracked-files=no`.lines.map { |line| line[3..].strip }
    end

    # The body of a version's section in CHANGELOG.md, or nil without one.
    def notes(version)
      section = File.read(File.join(ROOT, "CHANGELOG.md"))[/^## #{Regexp.escape(version)}(?: [^\n]*)?\n(.*?)(?=^## |\z)/m, 1]
      section&.strip
    end

    # Every reason not to release `version` under `tag` (nil: no tag yet).
    def problems(tag)
      version = gem_version
      found = []
      found << "the tag is #{tag}, the gem is #{version}: expected v#{version}" if tag && tag != "v#{version}"
      found << "ext/parket/Cargo.toml is at #{crate_version.inspect}, the gem at #{version}" unless crate_version == version
      found << "Cargo.lock has parket at #{locked_version.inspect}, the gem at #{version}" unless locked_version == version
      found << "Gemfile.lock has parket at #{bundled_version.inspect}, the gem at #{version}" unless bundled_version == version
      found << "CHANGELOG.md has no section for #{version}" if notes(version).to_s.empty?
      found << "uncommitted changes to #{uncommitted.join(", ")}: what is tagged would not be what was checked" unless uncommitted.empty?
      found
    end
  end
end

namespace :release do
  desc "Check that the gem, the crate, both lock files and the changelog agree on the version (and on TAG=v1.2.3, if given), and that it is all committed"
  task :check do
    tag = ENV.fetch("TAG", "")
    tag = nil if tag.empty?
    problems = ParketRelease.problems(tag)
    abort "Not releasable:\n#{problems.map { |problem| "  - #{problem}" }.join("\n")}" unless problems.empty?

    version = ParketRelease.gem_version
    puts "parket #{version}: the gem, the crate, the lock files and the changelog agree#{" with the tag #{tag}" if tag}"
    # For the workflow's later jobs.
    output = ENV.fetch("GITHUB_OUTPUT", "")
    File.write(output, "version=#{version}\n", mode: "a") unless output.empty?
  end

  desc "Print the changelog section of the current version"
  task :notes do
    notes = ParketRelease.notes(ParketRelease.gem_version)
    abort "CHANGELOG.md has no section for #{ParketRelease.gem_version}" if notes.to_s.empty?
    puts notes
  end
end
