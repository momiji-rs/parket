# frozen_string_literal: true

require "tmpdir"

# The suite again, in the ways of reading and of writing a file that
# `rake test` does not take by itself. Each task runs what the `test` task of the Rakefile runs
# (the same files, and TEST= and TESTOPTS= mean the same), with something
# added to the environment.
#
# Two of the modes need code in the test processes before anything else
# runs. test/test_helper.rb would be the place for it, but a child process
# that a test starts does not load that, and has to be in the mode as
# well. So the code is a file named in RUBYOPT, which every Ruby process
# of the run loads first. The file is written to a temporary directory for
# the length of the run: its text is PRELOADS below.
module ParketTestModes
  PRELOADS = {
    # Every scan on decode threads, however small the file, and with one
    # byte of room to read ahead, so that every decode thread also goes
    # through waiting for room. PARKET_FORCE_BUDGET sets another budget.
    #
    # And every file written on encoder threads, however small: the rows
    # that a close hands off go to a thread as well, and with one byte of
    # room for rows that are not encoded yet, every hand-off waits for
    # the one before it. A writer that was asked for no threads
    # (`threads: 0`) still has none.
    #
    # A process that cannot load parket (gem, cargo's helpers) is left
    # alone.
    threads: <<~'RUBY',
      begin
        require "parket"
      rescue LoadError
        nil
      else
        Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: Integer(ENV.fetch("PARKET_FORCE_BUDGET", "1")))
        Parket.__send__(:_write_tuning, inline_close: false, queue_bytes: 1)
      end
    RUBY

    # PARKET_GC=stress: the scans of the suite under GC.stress, where
    # that can be afforded.
    #
    # The whole suite under GC.stress would take days: every allocation
    # of every test would run a collection. What has to be stressed is
    # the extension while it turns a batch into Ruby objects, so this
    # switches GC.stress on for the length of a scan (each_row,
    # each_batch, Column#to_a, Column#to_buffer) and off again around
    # every call of the scan's block, which is the test's code.
    #
    # Some tests make thousands of scans, so each test has an allowance,
    # counted in the values its scans build (rows times columns). Its
    # first scans, up to PARKET_GC_FULL_CELLS values, run with
    # GC.stress = true: a full collection at every allocation. The next,
    # up to PARKET_GC_CELLS values, run with GC.stress = 1: a collection
    # of the young objects at every allocation, which is what an object
    # the extension has just made is, at a fraction of the cost. A scan
    # that no allowance has room for runs as it always does. Which scans
    # are stressed therefore depends on nothing but the tests.
    #
    # Only the process that runs the tests does this, not the child
    # processes that some tests start: those nest scans by the hundred
    # and read millions of rows.
    #
    # test/gc_test.rb is the part of the suite that is written to stress
    # the collector, and does so in every run. This mode adds the scans
    # of all the other tests.
    gc: <<~'RUBY'
      if ENV["PARKET_GC"] == "stress" && File.basename($PROGRAM_NAME) == "rake_test_loader.rb"
        require "parket"

        module ParketGCStress
          # GC.stress = 1: no full collection, see GC.stress=.
          YOUNG = 1
          ALLOWANCE = {
            true => Integer(ENV.fetch("PARKET_GC_FULL_CELLS", "256")),
            YOUNG => Integer(ENV.fetch("PARKET_GC_CELLS", "4096"))
          }.freeze

          @left = ALLOWANCE.dup
          @scans = { true => 0, YOUNG => 0, nil => 0 }

          # Gives every test its allowance anew.
          module PerTest
            def run
              ParketGCStress.refill
              super
            end
          end

          class << self
            def refill
              @left.replace(ALLOWANCE)
            end

            # What to set GC.stress to for a scan of +cells+ values, or nil
            # to leave the scan alone: one that the test has no allowance
            # left for, one whose options are refused (+cells+ is nil), and
            # one inside a test that is stressing the collector itself.
            def level(cells)
              watch_tests
              level = (@left.keys.find { |kind| cells <= @left[kind] } unless GC.stress || cells.nil?)
              @left[level] -= cells if level
              @scans[level] += 1
              level
            end

            # Runs a scan with GC.stress at +level+, and every call of
            # +block+ with it off. A scan that is left through its block
            # (break, an exception, an Enumerator that is not asked again)
            # leaves GC.stress off.
            def scan(level, block)
              calm = block && proc do |*arguments|
                GC.stress = false
                begin
                  block.call(*arguments)
                ensure
                  GC.stress = level
                end
              end
              GC.stress = level
              yield calm
            ensure
              GC.stress = false
            end

            def summary
              "PARKET_GC=stress: #{@scans[true]} scans ran under GC.stress = true, " \
                "#{@scans[YOUNG]} under GC.stress = #{YOUNG}, #{@scans[nil]} without"
            end

            private

            # Minitest is loaded after this file, so the tests are hooked
            # at the first scan.
            def watch_tests
              return if @watching || !defined?(::Minitest::Test)

              @watching = true
              ::Minitest::Test.prepend(PerTest)
            end
          end

          module Reader
            def each_row(**options, &block)
              level = block && ParketGCStress.level(cells(options))
              return super unless level

              ParketGCStress.scan(level, block) { |calm| super(**options, &calm) }
            end

            def each_batch(**options, &block)
              level = block && ParketGCStress.level(cells(options))
              return super unless level

              ParketGCStress.scan(level, block) { |calm| super(**options, &calm) }
            end

            private

            # The most values a scan with these options builds, or nil if
            # a scan does not take them: it is then left to say so.
            def cells(options)
              selection = options.slice(:columns, :row_groups, :offset, :limit)
              each_row(**selection).size * (options[:columns] || column_names).size
            rescue StandardError
              nil
            end
          end

          module Column
            def to_a
              level = ParketGCStress.level(cells)
              return super unless level

              ParketGCStress.scan(level, nil) { super() }
            end

            def to_buffer
              level = ParketGCStress.level(cells)
              return super unless level

              ParketGCStress.scan(level, nil) { super() }
            end

            private

            def cells
              @reader.each_row(columns: [name], row_groups: @row_groups, offset: @offset, limit: @limit).size
            rescue StandardError
              nil
            end
          end
        end

        Parket::Reader.prepend(ParketGCStress::Reader)
        Parket::Column.prepend(ParketGCStress::Column)
        at_exit { warn ParketGCStress.summary }
      end
    RUBY
  }.freeze

  class << self
    # Runs the action of the `test` task with +env+ added to the
    # environment, and puts the environment back.
    def run(env)
      before = env.to_h { |name, _| [name, ENV.fetch(name, nil)] }
      env.each { |name, value| ENV[name] = value }
      Rake::Task[:test].execute
    ensure
      before&.each { |name, value| ENV[name] = value }
    end

    # Yields a RUBYOPT under which every Ruby process loads PRELOADS[name]
    # before anything else. RUBYOPT is split at spaces, so the file has to
    # be somewhere without any.
    def preloaded(name)
      Dir.mktmpdir("parket-test") do |directory|
        path = File.join(directory, "#{name}.rb")
        abort "cannot name #{path} in RUBYOPT: it has whitespace in it; set TMPDIR to a directory without" if path.match?(/\s/)

        File.write(path, PRELOADS.fetch(name))
        yield [ENV.fetch("RUBYOPT", nil), "-r#{path}"].compact.join(" ")
      end
    end
  end
end

namespace :test do
  desc "Run the tests with every scan decoded, and every file encoded, on the calling thread (PARKET_THREADS=0)"
  task inline: :compile do
    ParketTestModes.run("PARKET_THREADS" => "0")
  end

  desc "Run the tests with every scan and every write forced onto threads, with no room to run ahead"
  task threaded: :compile do
    ParketTestModes.preloaded(:threads) { |rubyopt| ParketTestModes.run("RUBYOPT" => rubyopt) }
  end

  desc "Run the tests with their first scans under GC.stress (PARKET_GC=stress); takes four times as long"
  task gc: :compile do
    ParketTestModes.preloaded(:gc) { |rubyopt| ParketTestModes.run("PARKET_GC" => "stress", "RUBYOPT" => rubyopt) }
  end

  desc "Run the tests in every mode: test, test:inline, test:threaded, test:gc"
  task all: %w[test test:inline test:threaded test:gc]
end
