#!/usr/bin/env ruby
# frozen_string_literal: true

# Rebuilds a precompiled Linux gem for glibc under the platform name that
# says so: parket-1.2.3-x86_64-linux.gem becomes
# parket-1.2.3-x86_64-linux-gnu.gem, with the same files.
#
#   ruby script/gnu_platform_gem.rb pkg/parket-1.2.3-x86_64-linux.gem
#
# rb-sys builds the glibc gems as `<cpu>-linux`, and RubyGems reads a
# platform without a C library in its name as fitting any Linux. Next to
# the `-linux-musl` gem of the same version that leaves `gem install` on
# Alpine with a choice, and RubyGems 3.5 and 3.6 (Ruby 3.3 and 3.4) take
# the glibc gem, which cannot load there. A `-linux-gnu` gem is not
# offered to a musl system at all. Checked on Alpine and Debian images of
# Ruby 3.3, 3.4 and 4.0: with `-gnu` both `gem install` and Bundler take
# the right gem on all six; without it `gem install` fails on Alpine.
#
# The gem has to be rebuilt by a RubyGems that keeps "gnu" in a platform
# (3.6 does, 3.5 drops it and writes the old name back), so this refuses
# to run on an older one.

require "fileutils"
require "rubygems/package"
require "tmpdir"

path = ARGV[0] or abort "usage: ruby #{$PROGRAM_NAME} GEM"
path = File.expand_path(path)
spec = Gem::Package.new(path).spec
abort "#{File.basename(path)} is for #{spec.platform}, not a glibc Linux gem" unless spec.platform.to_s.match?(/\A\w+-linux\z/)

gnu = Gem::Platform.new("#{spec.platform}-gnu")
abort "RubyGems #{Gem::VERSION} does not keep the C library in a platform name; use 3.6 or later" unless gnu.to_s.end_with?("-linux-gnu")

built = Dir.mktmpdir("parket-gnu") do |directory|
  Gem::Package.new(path).extract_files(directory)
  spec.platform = gnu
  Dir.chdir(directory) do
    file = Gem::DefaultUserInteraction.use_ui(Gem::SilentUI.new) { Gem::Package.build(spec) }
    FileUtils.mv(file, File.dirname(path))
    File.join(File.dirname(path), file)
  end
end

rebuilt = Gem::Package.new(built).spec
abort "#{File.basename(built)} came out as #{rebuilt.platform}" unless rebuilt.platform.to_s == gnu.to_s && rebuilt.files == Gem::Package.new(path).spec.files
FileUtils.rm(path)
puts "#{File.basename(path)} -> #{File.basename(built)} (#{rebuilt.files.size} files)"
