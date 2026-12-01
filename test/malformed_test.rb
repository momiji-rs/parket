# frozen_string_literal: true

require "test_helper"
require "digest"
require "malformed_seeds"
require "raw_footer"
require "stringio"
require "tmpdir"

# What parket does with files that are not sound: small fixtures with bits
# flipped, bytes overwritten, taken out and put in, their ends cut off,
# their footer lengths changed, or the footer of another file under their
# pages.
#
# The files that are damaged are the fixtures, which other writers wrote,
# and files of parket's own writer, written for the run by
# test/malformed_seeds.rb: a reader of parket reads those before any
# other, and their pages, encodings and footers are the writer's choice.
#
# Every mutated file is opened and read in every way a file can be read,
# on the calling thread and on four decode threads. Each call has to end
# in one of two ways: it returns, or it raises a Parket::Error (a
# FormatError for the damage, an UnsupportedError or the base class where
# the damage made a file that parket declines). No other exception class
# is let through, an Errno included: none is documented for a file that
# opens, and a file cut short is a FormatError. No call may take more than
# a second, kill the process, or write to stderr, and the two thread
# counts have to agree on how each call ends and on every value read.
#
# The mutations are a function of a seed and a number, so a run is the same
# every time, and a failure names what to run again:
#
#   PARKET_FUZZ_SEED       the seed (the default is pinned below)
#   PARKET_FUZZ_MUTATIONS  how many files (2,000 by default)
#   PARKET_FUZZ_FIRST      the number of the first one (0 by default), so
#                          that FIRST=n MUTATIONS=1 runs mutation n alone
#   PARKET_FUZZ_KEEP       a directory to leave every mutated file in, as
#                          <number>.parquet
#
# The files are read in child processes, a few hundred to each: a crash
# then fails the test that started the child and leaves the suite running,
# and a child that grows past RSS_LIMIT_MB is killed and fails the test
# the same way.
#
# That limit is what stands between a longer run and a known gap. A page
# header that states a huge size makes arrow-rs allocate that much before
# anything looks at the page (see "Robustness and known limitations" in
# the README). No mutation of the default run does it; a run of millions
# may come across one, and will then fail here on memory.
class MalformedTest < Minitest::Test
  SEEDS = File.expand_path("malformed_seeds.rb", __dir__)
  SEED = Integer(ENV.fetch("PARKET_FUZZ_SEED", "20261128"))
  MUTATIONS = Integer(ENV.fetch("PARKET_FUZZ_MUTATIONS", "2000"))
  FIRST = Integer(ENV.fetch("PARKET_FUZZ_FIRST", "0"))
  KEEP = ENV.fetch("PARKET_FUZZ_KEEP", "")

  # Mutations per child process.
  CHUNK = 250
  # What one call into parket may take. The slowest call of 40,000
  # mutations took 0.02 s on a busy machine, and none of 200,000 more
  # took as long as this.
  SECONDS_PER_CALL = 1.0
  # What a child may take as a whole before it is killed. One takes about
  # a second.
  SECONDS_PER_CHILD = 120
  # What a child may hold in memory. One holds about 50 MB.
  RSS_LIMIT_MB = 512
  # How often a child's memory is looked at.
  WATCH_SECONDS = 0.1
  # A run of this many mutations is long enough to say what share of the
  # calls ends in which way, and to come across an arrow-rs panic: of the
  # 42,408 calls of the default run, 102 end in one. 446 of its 2,000
  # mutations are of a file that parket wrote.
  ENOUGH_TO_JUDGE = 1000

  # The child. ARGV: the fixture directory, the seed, the first mutation,
  # how many, the seconds a call may take, a directory for the files that
  # are opened by path, a directory to keep every mutated file in (or ""),
  # what to do wrong on purpose, as "<mutation>:<fault>" (or ""), by
  # which the tests below prove that each kind of failure is noticed, and
  # test/malformed_seeds.rb.
  #
  # It prints "start", the number and the mutation before it reads a file,
  # and "done", the number, the count of calls that returned, that raised
  # FormatError, that raised it for a panic, that raised another
  # Parket::Error, the seconds of the slowest call and then one field per
  # failure.
  CHILD = <<~'RUBY'
    require "parket"
    require "stringio"

    ROOT, SEED, FIRST, COUNT, ALLOWED, SCRATCH, KEEP, FAULT, SEEDS = ARGV
    require SEEDS
    SEED_NUMBER = Integer(SEED)
    SECONDS = Float(ALLOWED)
    FAULT_AT, FAULT_KIND = FAULT.split(":")

    FIXTURES = %w[
      gen/empty gen/dup_names gen/uuid gen/misc gen/legacy_list gen/decimals gen/v2_zstd gen/names
      gen/temporal gen/primitives gen/nested gen/codecs gen/nested_rg gen/dict gen/readme gen/rg8
      pyarrow/null_type pyarrow/ts_int96 pyarrow/large_string pyarrow/string_view
      pyarrow/dictionary_string pyarrow/dictionary_int pyarrow/map_dup_keys
      parquet-ruby/uuid parquet-ruby/binary parquet-ruby/data parquet-ruby/repeated_cols
      parquet-ruby/decimal parquet-ruby/complex parquet-ruby/big-decimal parquet-ruby/numeric
      parquet-ruby/repack_mixed_codecs parquet-ruby/snowflake_export parquet-ruby/3-byte-decimal
    ].freeze
    # The fixtures, and after them the files that parket's writer makes
    # here and now: "written/payments" and the rest.
    FILES = FIXTURES.to_h { |name| [name, File.binread(File.join(ROOT, "#{name}.parquet")).freeze] }
                    .merge(MalformedSeeds.files).freeze
    NAMES = FILES.keys.freeze

    # Listed as often as they are to be drawn.
    KINDS = %i[flip flip flip footer_flip footer_flip byte byte truncate cut footer_length splice zero
               insert].freeze
    BYTES = [0x00, 0x01, 0x7f, 0x80, 0xff].freeze

    # Where the footer of a sound file starts: its length is in the four
    # bytes before the closing magic.
    def footer_start(data)
      data.bytesize - 8 - data.unpack1("V", offset: data.bytesize - 8)
    end

    def flip(data, random, from)
      at = from + random.rand(data.bytesize - from)
      bit = random.rand(8)
      data.setbyte(at, data.getbyte(at) ^ (1 << bit))
      "#{at}.#{bit}"
    end

    # One mutated file, a function of the seed and the mutation's number
    # alone: what was done, and the bytes. Only Random#rand with an
    # Integer and Random#bytes are used, which give the same numbers on
    # every Ruby and platform.
    def mutation(number)
      random = Random.new((SEED_NUMBER * 1_000_003) + number)
      name = NAMES[random.rand(NAMES.size)]
      data = FILES.fetch(name).dup
      size = data.bytesize
      footer = footer_start(data)
      kind = KINDS[random.rand(KINDS.size)]
      detail =
        case kind
        when :flip then Array.new(1 + random.rand(3)) { flip(data, random, 0) }.join(",")
        when :footer_flip then Array.new(1 + random.rand(2)) { flip(data, random, footer) }.join(",")
        when :byte
          at = random.rand(size)
          value = random.rand(2).zero? ? BYTES[random.rand(BYTES.size)] : random.rand(256)
          data.setbyte(at, value)
          "#{at}=#{value}"
        when :truncate
          keep = random.rand(size)
          data = data.byteslice(0, keep)
          keep
        when :cut
          # Bytes taken out of the pages: the footer stays whole and at
          # the end, and every offset in it is now wrong.
          at = random.rand(footer)
          length = 1 + random.rand([footer - at, 64].min)
          data = data.byteslice(0, at) + data.byteslice(at + length, size)
          "#{at}+#{length}"
        when :footer_length
          stated = data.unpack1("V", offset: size - 8)
          value = [0, 1, stated - 1, stated + 1, size - 8, size, (2**31) - 1, (2**32) - 1,
                   random.rand(size + 1), random.rand(2**32)][random.rand(10)]
          data[size - 8, 4] = [value].pack("V")
          value
        when :splice
          # The pages of one file over the footer of another.
          other = NAMES[random.rand(NAMES.size)]
          donor = FILES.fetch(other)
          data = data.byteslice(0, footer) + donor.byteslice(footer_start(donor), donor.bytesize)
          other
        when :zero
          at = random.rand(size)
          length = [1 + random.rand(64), size - at].min
          data[at, length] = "\0".b * length
          "#{at}+#{length}"
        when :insert
          at = random.rand(footer)
          extra = random.bytes(1 + random.rand(16))
          data = data.byteslice(0, at) + extra + data.byteslice(at, size)
          "#{at}+#{extra.unpack1("H*")}"
        end
      ["#{name} #{kind} #{detail}", data]
    end

    # Runs one call into parket and notes how it ended. A call may return
    # or raise a Parket::Error; anything else it does goes to
    # outcomes[:bad], in words. outcomes[:ends] gets what the other
    # thread count has to repeat: the error's class, or what was read.
    def attempt(outcomes, what)
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      ending =
        begin
          read = yield
          outcomes[:ok] += 1
          read
        rescue Parket::FormatError => e
          outcomes[e.message.start_with?("arrow-rs panicked") ? :panic : :format] += 1
          e.class
        rescue Parket::Error => e
          outcomes[:refused] += 1
          e.class
        rescue SignalException, SystemExit
          raise
        rescue Exception => e
          outcomes[:bad] << "#{what} raised #{e.class}: #{e.message[0, 300]}"
          e.class
        end
      elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
      outcomes[:slowest] = elapsed if elapsed > outcomes[:slowest]
      outcomes[:bad] << "#{what} took #{elapsed.round(2)} s" if elapsed > SECONDS
      outcomes[:ends] << [what, ending.is_a?(Class) ? ending : ending.inspect.hash]
    end

    def collect
      seen = []
      yield seen
      seen
    end

    # Every way of reading +source+ with +threads+ decode threads.
    def exercise(outcomes, source, threads)
      reader = nil
      attempt(outcomes, "open") do
        reader = Parket.open(source.call, threads:)
        true
      end
      return unless reader

      names = []
      groups = 0
      attempt(outcomes, "the metadata") do
        names = reader.column_names
        groups = reader.num_row_groups
        [reader.schema.to_s, reader.metadata, reader.created_by, reader.num_rows, reader.row_groups]
      end
      attempt(outcomes, "each_row") { collect { |seen| reader.each_row { |row| seen << row } } }
      attempt(outcomes, "each_row(as: :array)") do
        collect { |seen| reader.each_row(as: :array) { |row| seen << row } }
      end
      attempt(outcomes, "each_batch(size: 7)") do
        collect { |seen| reader.each_batch(size: 7) { |columns| seen << columns } }
      end
      if groups.positive?
        picked = [groups - 1, 0].uniq
        attempt(outcomes, "each_row(row_groups: #{picked}, offset: 1, limit: 5)") do
          collect { |seen| reader.each_row(row_groups: picked, offset: 1, limit: 5) { |row| seen << row } }
        end
        attempt(outcomes, "each_batch(size: 3, as: :array, row_groups: #{groups - 1}, offset: 2)") do
          collect do |seen|
            reader.each_batch(size: 3, as: :array, row_groups: groups - 1, offset: 2) { |columns| seen << columns }
          end
        end
      end
      names.uniq.first(12).each do |name|
        attempt(outcomes, "column(#{name.inspect}).to_a") { reader.column(name).to_a }
        attempt(outcomes, "column(#{name.inspect}).to_buffer") do
          buffer = reader.column(name).to_buffer
          [buffer.type, buffer.size, buffer.null_count, buffer.validity, buffer.to_s]
        end
      end
    ensure
      reader&.close
    end

    # What a test asks the child to do wrong, before it reads a file.
    def fault(outcomes, kind, threads)
      return outcomes[:ends] << ["a call", threads] if kind == "differ"
      return unless threads.zero?

      case kind
      when "crash" then Process.kill("KILL", Process.pid)
      when "raise" then attempt(outcomes, "a call") { raise IOError, "not a Parket::Error" }
      when "stderr" then $stderr.puts "something on stderr"
      when "slow" then attempt(outcomes, "a call") { sleep(SECONDS * 2) }
      when "hang" then sleep
      when "grow"
        held = "x" * (256 << 20)
        sleep
        held.clear
      end
      # Not a call that the other thread count repeats.
      outcomes[:ends].clear
    end

    def told(ending)
      ending.is_a?(Class) ? "raised #{ending}" : "returned"
    end

    # The calls that did not end on four decode threads as they did on the
    # calling thread, in words.
    def differences(inline, threaded)
      return ["the two thread counts made #{inline.size} and #{threaded.size} calls"] if inline.size != threaded.size

      inline.zip(threaded).filter_map do |(what, here), (_, there)|
        next if here == there
        next "#{what} returned other values on 4 decode threads than on the calling thread" if told(here) == told(there)

        "#{what} #{told(here)} on the calling thread and #{told(there)} on 4 decode threads"
      end
    end

    # Every scan on threads, in pieces of a few rows, with next to no room
    # to read ahead: the paths a small file would otherwise never take.
    Parket.__send__(:_tuning, inline_bytes: 0, task_rows: 16, readahead_bytes: 4096)

    $stdout.sync = true
    path = File.join(SCRATCH, "mutated.parquet")
    Integer(FIRST).upto(Integer(FIRST) + Integer(COUNT) - 1) do |number|
      label, data = mutation(number)
      puts "start\t#{number}\t#{label}"
      File.binwrite(File.join(KEEP, "#{number}.parquet"), data) unless KEEP.empty?
      outcomes = { ok: 0, format: 0, panic: 0, refused: 0, slowest: 0.0, bad: [] }
      # By turns from memory and from a file, which are read differently.
      source =
        if number.even?
          -> { StringIO.new(data) }
        else
          File.binwrite(path, data)
          -> { path }
        end
      inline, threaded = [0, 4].map do |threads|
        outcomes[:ends] = []
        fault(outcomes, FAULT_KIND, threads) if FAULT_AT == number.to_s
        exercise(outcomes, source, threads)
        outcomes[:ends]
      end
      outcomes[:bad].concat(differences(inline, threaded))
      puts ["done", number, outcomes[:ok], outcomes[:format], outcomes[:panic], outcomes[:refused],
            outcomes[:slowest].round(3), *outcomes[:bad].map { |line| line.gsub(/[\t\n]/, " ") }].join("\t")
    end
  RUBY

  # What a run of the child came to.
  Run = Struct.new(:labels, :done, :ok, :format, :panic, :refused, :slowest, :failures) do
    def self.empty
      new({}, 0, 0, 0, 0, 0, 0.0, [])
    end

    def merge(other)
      labels.merge!(other.labels)
      self.done += other.done
      self.ok += other.ok
      self.format += other.format
      self.panic += other.panic
      self.refused += other.refused
      self.slowest = [slowest, other.slowest].max
      failures.concat(other.failures)
      self
    end
  end

  # The run that the environment asks for, made once for the tests that
  # look at it.
  RUNS = {} # rubocop:disable Style/MutableConstant
  private_constant :RUNS

  # Reads +count+ mutations from +first+ on in a child process, and
  # returns a Run. Whatever the child does that it should not is in the
  # Run's failures: a call that ended badly, output on stderr, a death, a
  # mutation it never finished, or being killed here for taking too long
  # or too much memory.
  def run_child(first, count, seed: SEED, seconds_per_call: SECONDS_PER_CALL, seconds: SECONDS_PER_CHILD,
                rss_limit_mb: RSS_LIMIT_MB, keep: "", fault: "")
    run = Run.empty
    Dir.mktmpdir("parket-malformed") do |scratch|
      stderr = File.join(scratch, "stderr")
      output, writer = IO.pipe
      pid = Process.spawn(RbConfig.ruby, "-W0", "-I", ChildProcessHelper::LIB, "-e", CHILD,
                          FixtureHelper::FIXTURE_ROOT, seed.to_s, first.to_s, count.to_s, seconds_per_call.to_s,
                          scratch, keep, fault, SEEDS, out: writer, err: stderr, pgroup: true)
      writer.close
      lines = []
      reading = Thread.new { output.each_line { |line| lines << line.chomp.split("\t") } }
      killed = watch(pid, reading, seconds, rss_limit_mb)
      Process.wait(pid)
      status = Process.last_status
      reading.join
      output.close
      tally(run, lines)
      where = "seed #{seed}, mutations #{first} to #{first + count - 1}"
      unfinished = run.labels.keys - lines.filter_map { |kind, number| Integer(number) if kind == "done" }
      at = unfinished.map { |number| "in mutation #{number} (#{run.labels[number]})" }.join(", ")
      at = "between two mutations" if at.empty?
      if killed
        run.failures << "#{where}: the child was killed because it #{killed}, #{at}"
      elsif status.signaled?
        run.failures << "#{where}: the child was ended by SIG#{Signal.signame(status.termsig)} #{at}"
      elsif !status.success?
        run.failures << "#{where}: the child exited with status #{status.exitstatus} #{at}"
      elsif run.done != count
        run.failures << "#{where}: the child finished #{run.done} of #{count} mutations"
      end
      noise = File.read(stderr)
      run.failures << "#{where}: the child wrote to stderr: #{noise[0, 500]}" unless noise.empty?
    end
    run
  end

  private

  # Waits for the child to close its output, and kills it if that takes
  # more than +seconds+ or if it holds more than +rss_limit_mb+. Returns
  # nil, or why it was killed.
  def watch(pid, reading, seconds, rss_limit_mb)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
    until reading.join(WATCH_SECONDS)
      held = resident_mb(pid)
      reason =
        if held && held > rss_limit_mb
          "held #{held} MB, over the limit of #{rss_limit_mb} MB"
        elsif Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
          "was still running after #{seconds} seconds"
        end
      next unless reason

      Process.kill("KILL", -pid)
      return reason
    end
    nil
  end

  # The resident memory of a process in MB, or nil where `ps` cannot say.
  def resident_mb(pid)
    kilobytes = IO.popen(["ps", "-o", "rss=", "-p", pid.to_s], err: File::NULL, &:read)
    Integer(kilobytes.strip, exception: false)&.fdiv(1024)&.round
  rescue SystemCallError
    nil
  end

  def tally(run, lines)
    lines.each do |kind, number, *rest|
      case kind
      when "start" then run.labels[Integer(number)] = rest[0]
      when "done"
        ok, format, panic, refused, slowest, *bad = rest
        run.done += 1
        run.ok += Integer(ok)
        run.format += Integer(format)
        run.panic += Integer(panic)
        run.refused += Integer(refused)
        run.slowest = [run.slowest, Float(slowest)].max
        bad.each { |text| run.failures << "mutation #{number} (#{run.labels[Integer(number)]}): #{text}" }
      end
    end
  end

  def campaign
    RUNS[:asked_for] ||= begin
      run = Run.empty
      FIRST.step(FIRST + MUTATIONS - 1, CHUNK) do |first|
        run.merge(run_child(first, [CHUNK, FIRST + MUTATIONS - first].min, keep: KEEP))
      end
      run
    end
  end

  def explain(failures)
    shown = failures.first(20).join("\n")
    more = failures.size > 20 ? "\n... and #{failures.size - 20} more" : ""
    "#{failures.size} failures. To read one mutation again, and keep its file: " \
      "PARKET_FUZZ_SEED=#{SEED} PARKET_FUZZ_FIRST=<number> PARKET_FUZZ_MUTATIONS=1 PARKET_FUZZ_KEEP=<directory>\n" \
      "#{shown}#{more}"
  end

  public

  def test_every_call_on_a_damaged_file_returns_or_raises_a_parket_error
    run = campaign

    assert_empty run.failures, explain(run.failures)
    assert_equal MUTATIONS, run.done
    assert_operator run.slowest, :<=, SECONDS_PER_CALL
  end

  # A run in which every file is refused at open, or every file reads,
  # would pass the test above and try nothing.
  def test_the_damage_is_neither_always_fatal_nor_never
    skip "a run of under #{ENOUGH_TO_JUDGE} mutations is too short to say" if MUTATIONS < ENOUGH_TO_JUDGE

    run = campaign
    calls = run.ok + run.format + run.panic + run.refused

    assert_operator calls, :>, MUTATIONS * 8, "a mutated file is read in at least four ways on each thread count"
    assert_operator run.ok, :>, calls / 10, "few calls returned"
    assert_operator run.format, :>, calls / 10, "few calls raised FormatError"
    assert_operator run.refused, :>, 0, "no call raised UnsupportedError or Parket::Error"
  end

  # arrow-rs panics on some damage where it should fail. The extension
  # catches that and raises FormatError with "arrow-rs panicked: ..." and
  # where; nothing else in the suite gets there. The panic is also not to
  # be seen on stderr, which the first test holds every child to.
  def test_an_arrow_rs_panic_ends_in_a_format_error
    skip "a run of under #{ENOUGH_TO_JUDGE} mutations may not come across a panic" if MUTATIONS < ENOUGH_TO_JUDGE

    run = campaign

    assert_operator run.panic, :>, 0,
                    "no call ended in a caught arrow-rs panic. If arrow-rs no longer panics on these files, " \
                    "the guard's panic branch needs another test"
    assert_empty run.failures.grep(/stderr/)
  end

  # --- the files of parket's own writer ----------------------------------

  # What test/malformed_seeds.rb says its files are: sound, and written
  # the way Parket.write writes. Checked against the bytes of each, with
  # no reader of Parquet between: data pages of version 1 and no
  # statistics in their headers, a page index for every chunk that has
  # statistics, and nothing in the key-value metadata that the caller
  # did not put there.
  def test_the_writers_files_are_as_a_writer_writes_them
    files = MalformedSeeds.files

    assert_equal %w[all_types brotli dictionaries empty gzip lz4_raw nulls payments plain row_groups],
                 files.keys.map { |name| name.delete_prefix("written/") }.sort
    encodings = []
    codecs = []
    orders = []
    files.each do |name, bytes|
      footer = RawFooter.read(bytes)

      assert_equal [1, "parket version #{Parket::VERSION} (parquet-rs version 60.2.0)"], [footer.version, footer.created_by], name
      refute_includes footer.key_values.keys, "ARROW:schema", name
      orders.concat(footer.column_orders)
      footer.row_groups.flatten.each do |chunk|
        headers = RawFooter.page_headers(bytes, chunk)

        assert_empty headers.map { |header| header[:type] } - %i[data_page dictionary_page], "#{name}, #{chunk.path}"
        assert_equal [nil], headers.map { |header| header[:statistics] }.uniq, "#{name}, #{chunk.path}"
        assert_equal chunk.num_values, headers.select { |header| header[:type] == :data_page }.sum { |header| header[:num_values] }
        assert_equal !chunk.statistics.nil?, !chunk.column_index.nil?, "#{name}, #{chunk.path}"
        encodings.concat(chunk.encodings)
      end
      Parket.open(StringIO.new(bytes)) do |reader|
        assert_equal footer.num_rows, reader.each_row.count, name
        assert_equal footer.group_rows, reader.row_groups.map(&:num_rows), name
        codecs.concat(reader.row_groups.flat_map { |group| group.columns.map(&:compression) })
      end
    end

    assert_equal %i[delta_binary_packed plain rle rle_dictionary], encodings.uniq.sort
    assert_equal %i[brotli gzip lz4_raw snappy uncompressed zstd], codecs.uniq.sort
    assert_equal %i[ieee_754_total_order type_order], orders.uniq.sort
  end

  # The files are the same bytes in every process, which is what makes a
  # mutation of one the same mutation in every child and in every run.
  def test_the_writers_files_are_the_same_in_every_process
    script = 'require ARGV[0]; require "digest"; MalformedSeeds.files.each { |name, bytes| puts "#{name} #{Digest::SHA256.hexdigest(bytes)}" }'
    output, status = run_ruby(script, SEEDS)

    assert_predicate status, :success?, output
    assert_equal MalformedSeeds.files.map { |name, bytes| "#{name} #{Digest::SHA256.hexdigest(bytes)}" }, output.lines(chomp: true)
  end

  # And they are damaged and read like the fixtures: each of them, many
  # times in a run of the default length.
  def test_the_writers_files_are_among_those_that_are_damaged
    skip "a run of under #{ENOUGH_TO_JUDGE} mutations may leave some file out" if MUTATIONS < ENOUGH_TO_JUDGE

    damaged = campaign.labels.values.map { |label| label.split.first }.tally

    assert_empty MalformedSeeds.files.keys - damaged.keys
    assert_operator damaged.select { |name, _| name.start_with?("written/") }.values.sum, :>, MUTATIONS / 10
    assert_operator damaged.reject { |name, _| name.start_with?("written/") }.values.sum, :>, MUTATIONS / 2
  end

  # The numbers Random gives for a seed are the same everywhere, so the
  # files are: these are the first three of seed 1.
  def test_a_seed_gives_the_same_mutations_every_time
    first = run_child(0, 3, seed: 1)
    again = run_child(0, 3, seed: 1)

    assert_empty first.failures
    assert_equal first.labels, again.labels
    assert_equal({ 0 => "parquet-ruby/numeric flip 693.4,63.5,39.0",
                   1 => "parquet-ruby/uuid truncate 122",
                   2 => "parquet-ruby/3-byte-decimal zero 5055+6" }, first.labels)
  end

  def test_the_mutated_files_can_be_kept
    Dir.mktmpdir("parket-malformed-keep") do |directory|
      run = run_child(0, 3, seed: 1, keep: directory)

      assert_empty run.failures
      assert_equal %w[0.parquet 1.parquet 2.parquet], Dir.children(directory).sort
    end
  end

  # The tests above pass when nothing is wrong. These show that each thing
  # that can be wrong is seen: the child does it on purpose in mutation 1
  # of 3.

  def test_a_child_that_dies_fails_with_the_mutation_it_died_in
    run = run_child(0, 3, seed: 1, fault: "1:crash")

    assert_equal 1, run.done
    assert_equal 1, run.failures.size, run.failures.inspect
    assert_match(/\Aseed 1, mutations 0 to 2: the child was ended by SIGKILL in mutation 1 \(/, run.failures[0])
  end

  def test_an_exception_of_another_class_fails
    run = run_child(0, 3, seed: 1, fault: "1:raise")

    assert_equal 3, run.done
    assert_equal 1, run.failures.size, run.failures.inspect
    assert_match(/\Amutation 1 \(.+\): a call raised IOError: not a Parket::Error\z/, run.failures[0])
  end

  def test_output_on_stderr_fails
    run = run_child(0, 3, seed: 1, fault: "1:stderr")

    assert_equal 3, run.done
    assert_equal ["seed 1, mutations 0 to 2: the child wrote to stderr: something on stderr\n"], run.failures
  end

  # The child sleeps for twice what a call may take. Half a second is
  # allowed, so that a busy machine does not make a real call slow too.
  def test_a_slow_call_fails
    run = run_child(0, 3, seed: 1, seconds_per_call: 0.5, fault: "1:slow")

    assert_equal 3, run.done
    assert_equal 1, run.failures.size, run.failures.inspect
    assert_match(/\Amutation 1 \(.+\): a call took 1\.\d+ s\z/, run.failures[0])
  end

  # Four seconds, so that the child has got to mutation 1 by then on a
  # busy machine as well.
  def test_a_child_that_never_ends_is_killed_and_fails
    run = run_child(0, 3, seed: 1, seconds: 4, fault: "1:hang")

    assert_equal 1, run.done
    assert_equal 1, run.failures.size, run.failures.inspect
    assert_match(/\Aseed 1, mutations 0 to 2: the child was killed because it was still running after 4 seconds, in mutation 1 \(/,
                 run.failures[0])
  end

  def test_a_child_that_grows_past_the_limit_is_killed_and_fails
    skip "ps cannot say what a process holds here" unless resident_mb(Process.pid)

    run = run_child(0, 3, seed: 1, rss_limit_mb: 128, fault: "1:grow")

    assert_equal 1, run.done
    assert_equal 1, run.failures.size, run.failures.inspect
    assert_match(/\Aseed 1, mutations 0 to 2: the child was killed because it held \d+ MB, over the limit of 128 MB, in mutation 1 \(/,
                 run.failures[0])
  end

  def test_thread_counts_that_disagree_fail
    run = run_child(0, 3, seed: 1, fault: "1:differ")

    assert_equal 3, run.done
    assert_equal 1, run.failures.size, run.failures.inspect
    assert_match(/\Amutation 1 \(.+\): a call returned other values on 4 decode threads than on the calling thread\z/,
                 run.failures[0])
  end
end
