# frozen_string_literal: true

require "minitest/autorun"
require "rbconfig"
require "timeout"
require "parket"

module FixtureHelper
  FIXTURE_ROOT = File.expand_path("fixtures", __dir__)

  # Absolute path of a checked-in fixture, e.g. fixture("parquet-ruby", "data.parquet").
  # A misspelt name fails here instead of surfacing later as Errno::ENOENT
  # from the code under test, where it would read as a parket bug.
  def fixture(*parts)
    path = File.join(FIXTURE_ROOT, *parts)
    raise ArgumentError, "no such fixture: #{path}" unless File.file?(path)

    path
  end
end

module ChildProcessHelper
  LIB = File.expand_path("../lib", __dir__)

  # Runs +script+ in a fresh interpreter that can load parket, and returns
  # its output (stdout and stderr together) and its exit status. For the
  # failures that take the process with them: a test of one must fail,
  # not end the run. Warnings are off, so that the output is only what
  # the script prints. +options+ go to Process.spawn.
  def run_ruby(script, *arguments, **options)
    finish_ruby(start_ruby(script, *arguments, **options))
  end

  # The two halves of run_ruby, for running several scripts side by side:
  # start them all, then finish each. +env+ is added to the environment
  # of the script.
  def start_ruby(script, *arguments, env: {}, **options)
    IO.popen([env, RbConfig.ruby, "-W0", "-I", LIB, "-e", script, *arguments.map(&:to_s)], err: %i[child out], **options)
  end

  def finish_ruby(child)
    output = child.read
    child.close
    [output, Process.last_status]
  end

  # run_ruby for a script that may never end, and that nothing in its own
  # process could then stop: it is killed after +seconds+, and the test
  # fails.
  def run_ruby_within(seconds, script, *arguments, **options)
    child = start_ruby(script, *arguments, pgroup: true, **options)
    Timeout.timeout(seconds) { finish_ruby(child) }
  rescue Timeout::Error
    Process.kill("KILL", -child.pid)
    child.close
    flunk "the script was still running after #{seconds} seconds"
  end

  # A script for run_ruby. ARGV: a file, the scan ("hash", "array" or
  # "batch"), and its columns, comma-separated, or "all".
  #
  # Nests scans inside scans until the stack runs out, and reports what
  # each attempt ended in. `shifted` first uses up a little stack, so that
  # the attempts run out at different distances from the end of the stack:
  # whether a frame lands on the guard page depends on that distance, and
  # so does whether the process survives. Every distance is tried three
  # times on the same stack, because where a thread survives its first
  # overflow, the second kills it.
  NESTED_SCANS = <<~'RUBY'
    require "parket"

    COLUMNS = ARGV[2] == "all" ? nil : ARGV[2].split(",")

    def nest(reader, shape)
      case shape
      when "hash" then reader.each_row(columns: COLUMNS) { nest(reader, shape) }
      when "array" then reader.each_row(as: :array, columns: COLUMNS) { nest(reader, shape) }
      else reader.each_batch(columns: COLUMNS) { nest(reader, shape) }
      end
    end

    def shifted(levels, &block)
      return yield if levels.zero?

      [nil].each { shifted(levels - 1, &block) }
    end

    def attempts(reader, shape)
      (0..15).flat_map do |levels|
        Array.new(3) do
          shifted(levels) { nest(reader, shape) }
          "returned"
        rescue SystemStackError
          "SystemStackError"
        end
      end
    end

    Parket.open(ARGV[0]) do |reader|
      stacks = {
        "main" => attempts(reader, ARGV[1]),
        "thread" => Thread.new { attempts(reader, ARGV[1]) }.value,
        "fiber" => Fiber.new { attempts(reader, ARGV[1]) }.resume
      }
      stacks.each do |stack, outcomes|
        puts "#{stack}: #{outcomes.tally.map { |outcome, count| "#{outcome} x#{count}" }.join(", ")}"
      end
      puts "then #{reader.each_row(as: :array, columns: COLUMNS, limit: 2).to_a.size} rows"
    end
  RUBY
end

module DescriptorHelper
  # How many descriptors this process has open, for a test that counts
  # what a scan leaves open: taken once nothing else is about to close
  # one, and with the GC off from then on, which the caller turns back
  # on.
  #
  # A scan that an earlier test abandoned, by leaving an Enumerator
  # half-read, has decode threads that hold the file. The GC run here
  # frees its cursor, which tells those threads to stop and does not wait
  # for them, so each closes its descriptor a moment later. Counted
  # before that, the descriptor would seem to be closed by the scan under
  # test, which then reads as one fewer than it opened.
  def settled_descriptors
    skip "no /dev/fd on this platform" unless File.directory?("/dev/fd")
    GC.start
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    # Not asserted: a cursor that something still refers to keeps its
    # threads, and they keep their descriptor for the whole count.
    sleep 0.001 while Parket.__send__(:_live_workers).positive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    GC.disable
    Dir.children("/dev/fd").size
  end
end

Minitest::Test.include(FixtureHelper)
Minitest::Test.include(DescriptorHelper)
Minitest::Test.include(ChildProcessHelper)
