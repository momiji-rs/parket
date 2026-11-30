# frozen_string_literal: true

# The tests that read Parquet files with DuckDB and pyarrow, run so that a
# machine without uv fails them instead of skipping them: what the interop
# job of CI runs. Neither `rake test` nor `test:all` invokes this task.
# Under those the same tests run where uv is installed and skip, with a
# message, where it is not, so `rake test` needs no uv.
#
# Which tests these are is a convention and a list:
#
# - every test/*interop*_test.rb, the tests that are about the two engines
#   (interop_reader_test.rb, write_interop_test.rb);
# - the files of ALSO, which use the engines beside what their names say.
#   A file named there that does not exist is left out, so that the list
#   can name a test before it is written.
#
# A test gets the engines by `require "interop_helper"`; that file says
# what PARKET_INTEROP=require does and which versions are pinned.
module ParketInterop
  ROOT = File.expand_path("..", __dir__)
  PATTERN = "test/*interop*_test.rb"
  ALSO = %w[test/write_acceptance_test.rb test/write_property_test.rb].freeze

  # The test files of the task, relative to the root of the repository.
  def self.tests
    (Dir[PATTERN, base: ROOT] + ALSO.select { |file| File.file?(File.join(ROOT, file)) }).uniq.sort
  end
end

namespace :test do
  desc "Run the tests that read with DuckDB and pyarrow; without uv they fail instead of skipping"
  task interop: :compile do
    tests = ParketInterop.tests
    abort "test:interop: no test matches #{ParketInterop::PATTERN}" if tests.empty?

    before = %w[PARKET_INTEROP TEST].to_h { |name| [name, ENV.fetch(name, nil)] }
    ENV["PARKET_INTEROP"] = "require"
    # TEST= and TESTOPTS= mean what they mean for `rake test`: a TEST given
    # on the command line selects among the files instead.
    # A comma list, not a brace glob: rake splits TEST on commas before it
    # globs, which a brace pattern of two files does not survive.
    ENV["TEST"] ||= tests.join(",")
    Rake::Task[:test].execute
  ensure
    before&.each { |name, value| ENV[name] = value }
  end
end
