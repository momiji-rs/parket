# frozen_string_literal: true

# The benchmark's case matrix, and everything a worker needs to run one case:
# the scans of each implementation, the checksum and shape pass, and the GVL
# probe. `run.rb` loads this file for the matrix and the oracle; `worker.rb`
# loads it to run exactly one (implementation, case) pair.
#
# Nothing here requires parket or parquet-ruby: a scan only names their
# constants inside a lambda, so the worker decides which gem its process loads.
#
# The write cases are in `write_cases.rb`, which is loaded when one of them
# is asked for (`Bench.write_cases`).

require "date"
require "etc"
require "zlib"

module Bench
  ROOT = File.expand_path("..", __dir__)
  DATA_DIR = File.join(ROOT, "benchmark", "data")

  # `ruby` is the pure-Ruby object floor: the same rows built by a Ruby loop,
  # with no Parquet involved.
  RUBY_IMPLS = %w[parket parquet-ruby ruby].freeze

  # The base shape, as `benchmark/tools/src/shapes.rs` writes it:
  # row i is [i, i % 100, i * 0.5, "user-#{i}", CATS[i % 5]].
  BASE_COLUMNS = %w[id age score name cat].freeze
  BASE_ROWS = 2_000_000
  # Frozen one by one: the loop that shares them (`RubyScans`) hands out
  # these very objects, as parket hands out one frozen String per value.
  CATS = %w[alpha beta gamma delta epsilon].each(&:freeze).freeze
  NUMERIC3 = %w[id age score].freeze

  # How many top-level columns each shape has. A row scan decodes fewer rows
  # at a time the more columns it reads (see `row_batch`), and its floor has
  # to decode as many.
  WIDTHS = { "base" => 5, "base_rg16" => 5, "base_null20_rg16" => 5, "base_zstd" => 5, "numeric" => 8, "dict" => 4,
             "temporal_decimal" => 7, "nested" => 5, "wide" => 200 }.freeze

  # The rows `each_row` decodes at a time for a scan of +columns+ columns:
  # `row_batch_size` in ext/parket/src/reader.rs. `each_batch` decodes
  # 8192 unless told otherwise, and `to_buffer` 65,536.
  def self.row_batch(columns)
    (262_144 / [columns, 1].max).clamp(64, 8192)
  end

  # What `Parket.default_threads` starts as: `initial_threads` in
  # lib/parket.rb. Computed here, and not asked of parket, because the
  # matrix is built in processes that never load it; the report checks it
  # against what the workers say (`Report#unlike_floors`).
  def self.default_threads(env = ENV)
    count = Integer(env.fetch("PARKET_THREADS", ""), 10, exception: false)
    count && !count.negative? ? count : [Etc.nprocessors, 4].min
  end

  # The arrow floors of a scan of +selection+ that parket runs with
  # +threads+ decode threads allowed, as [floor case, batch size] pairs: the
  # floor under the plan parket makes for that count, then the same decode
  # on the calling thread.
  #
  # The first is what a ratio is taken against. parket's plan decodes a
  # scan too small to be worth a thread on the calling thread, gives one
  # thread whole row groups, and past one thread cuts a long row group into
  # pieces; the `_range_par<N>` cases of the floor follow the same rules
  # (benchmark/tools/src/bin/floor.rs). Without threads the two floors are
  # one.
  def self.floors_for(selection, threads, batch = 8192)
    serial = [selection, batch]
    return [serial] if threads.zero?

    [[selection == "all" ? "range_par#{threads}" : "#{selection}_range_par#{threads}", batch], serial]
  end

  # What each rep hands the scan: the cheapest block that still receives the
  # value, so a scan cannot skip building what it yields.
  NOOP = proc { |unit| unit }

  # A case shorter than this is repeated inside one rep until the rep is
  # this long, because a single call of a few milliseconds mostly measures
  # the clock and the scheduler. The floor binary holds the same numbers
  # (benchmark/tools/src/bin/floor.rs): a ratio is only like for like if both
  # of its sides are the mean of equally many warm calls.
  MIN_REP_SECONDS = 0.05
  MAX_INNER = 10_000
  # The first call of a process is several times slower than a warm one, so
  # the count it suggests is too low. It is corrected from whole passes, at
  # most this many, until one comes within REP_LONG_ENOUGH of the target.
  CALIBRATION_PASSES = 3
  REP_LONG_ENOUGH = 0.8

  def self.now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  # How many calls of a case that takes +seconds+ make one rep.
  def self.inner_for(seconds)
    return 1 if seconds >= MIN_REP_SECONDS

    (MIN_REP_SECONDS / [seconds, 1e-9].max).ceil.clamp(1, MAX_INNER)
  end

  # A scan's result as a list. Not `Array(result)`: that converts anything
  # with `to_a`, and a packed buffer is Enumerable, so one buffer would turn
  # into its two million values instead of a list of one buffer.
  def self.listed(result)
    result.is_a?(Array) ? result : [result]
  end

  # One implementation's side of a case.
  #
  # +unit+ says what the scan yields: +:row_hash+, +:row_array+,
  # +:batch_hash+ or +:batch_array+. A +:value+ scan yields nothing and
  # returns its result. +call+ is the API call as shown in the report, and
  # +run+ takes the file path and the block.
  #
  # +consumes+ is for a +:value+ scan that reads rows or batches and uses
  # them up itself: the scan that yields those same units. The numbers such
  # a scan returns say nothing of the objects it was handed, so the check
  # pass samples them from there (`Bench.consumed_shape`), and the report
  # judges by that sample whether the two gems were given the same work.
  #
  # A write is a +:value+ scan whose +run+ takes the destination path and
  # the input its case builds before the clock. +given+ says what that
  # input is ("Array rows", "Parket::Buffer columns"): two gems that were
  # given different things are not compared like for like.
  Scan = Struct.new(:unit, :call, :run, :consumes, :given)

  # A column the two gems are specified to read as different Ruby objects,
  # so that their checksums differ although both read what the file holds.
  #
  # +why+ finishes the sentence "<column> ..." in the report. +canon+ maps
  # an implementation to a lambda that turns its value into the form the
  # other one yields; a check digests the column a second time through it,
  # and only if those digests agree is the difference the declared one and
  # nothing more.
  Mapping = Struct.new(:why, :canon)

  # Time of day. The specification makes it an Integer (section 2, "Time32,
  # Time64": no fake date); parquet-ruby 0.9.0 builds a Time at that time
  # of day on the day the scan runs, in UTC, so its checksum changes daily.
  TIME_OF_DAY = Mapping.new(
    "is a time of day, which parket yields as Integer nanoseconds since midnight and parquet-ruby as a Time " \
    "on the day of the run; counted as nanoseconds since midnight both hold the same values",
    { "parquet-ruby" => lambda { |time|
      time && ((((time.hour * 60) + time.min) * 60 + time.sec) * 1_000_000_000) + time.nsec
    } }.freeze
  ).freeze

  # One row of the case matrix.
  #
  # +floors+ lists arrow floor cases as [name, batch size], as `floors_for`
  # gives them; ratios use the first. +pq_from+ names the case whose
  # parquet-ruby time this case is
  # compared with when it has no parquet-ruby scan of its own. +expect+
  # describes the selection for the closed-form oracle. +mapped+ names the
  # columns the gems read differently by design, as { name => Mapping }.
  # +pending+ lists the implementations that are not expected to run the
  # case yet; see `Bench.skip_errors`.
  #
  # A write case (+writes+) reads no file: its +shape+ names the data of
  # `WriteData`, which is also the shape the floor builds, and +write+ is
  # its `WriteSpec`. +input+ builds what the write is given, before the
  # clock: a lambda, or one per implementation where the gems are given
  # different things; one that takes an argument is handed the worker's
  # scratch directory. Its floors are [run, threads] pairs for `wfloor`.
  # +bundle+ names the Gemfile of its workers where that is not
  # benchmark/Gemfile ("bigdecimal3").
  Case = Struct.new(:id, :suite, :shape, :title, :scans, :floors, :pq_from, :threads, :contended, :expect, :mapped,
                    :pending, :input, :writes, :write, :bundle, keyword_init: true) do
    def path(data_dir = DATA_DIR)
      shape && !writes ? File.join(data_dir, "#{shape}.parquet") : nil
    end

    # What +impl+ is given to write, built now; nil for a case that builds
    # its rows inside the clock.
    def build_input(impl, directory)
      builder = input.is_a?(Hash) ? input[impl] : input
      return nil unless builder

      builder.arity.zero? ? builder.call : builder.call(directory)
    end

    def pending?(impl)
      (pending || []).include?(impl)
    end

    # For the check pass of +impl+: every mapped column, with the lambda
    # that brings this implementation's values into the common form, or nil
    # where they already are in it.
    def canon(impl)
      (mapped || {}).transform_values { |mapping| mapping.canon[impl] }
    end
  end

  # ---------------------------------------------------------------------
  # Checksums
  # ---------------------------------------------------------------------

  # An order-sensitive digest of a scan's cells, one 32-bit state per
  # column. It depends on the values and their order only, so the same
  # selection gives the same checksum whether it arrives as hash rows, array
  # rows or batches of any size, and from either gem.
  #
  # An Integer and the Float equal to it digest differently, as do nil and
  # 0, and an unsigned 64-bit value and the signed one with the same bits: a
  # type-mapping difference between the gems shows up as a mismatch.
  module Digest
    PRIME = 16_777_619
    MASK = 0xFFFF_FFFF
    NIL = 0x9E37_79B9

    def self.cell(value)
      case value
      # The fold sees the low 64 bits only, so past the signed 64-bit range
      # it would give 2**64 - 1 the digest of -1: a u64 column read as int64
      # would match the correct read. Such a value goes by its digits.
      when Integer then value.bit_length > 63 ? Zlib.crc32(value.to_s) : (value ^ (value >> 32)) & MASK
      when String then Zlib.crc32(value)
      when nil then NIL
      when Float then Zlib.crc32([value].pack("E"))
      when true then 0x7472_7565
      when false then 0x6661_6C73
      when Array then value.reduce(0x6172_7279) { |state, item| mix(state, cell(item)) }
      when Hash then value.reduce(0x6861_7368) { |state, (key, item)| mix(mix(state, cell(key)), cell(item)) }
      # The instant, so that a Time compares equal across zones.
      when Time then mix(cell(value.to_i), value.nsec)
      else Zlib.crc32(value.to_s)
      end
    end

    def self.mix(state, code)
      ((state * PRIME) ^ code) & MASK
    end

    def self.column(values, state = 0)
      values.each { |value| state = mix(state, cell(value)) }
      state
    end

    # A checksum as text: the row count, then one state per column. A wide
    # table's states are folded into one, since nobody reads 200 of them.
    def self.text(rows, states)
      return "#{rows}:#{states.size}x#{hex(states.reduce(0) { |all, state| mix(all, state) })}" if states.size > 8

      "#{rows}:#{states.map { |state| hex(state) }.join('.')}"
    end

    def self.hex(state)
      format("%08x", state)
    end

    # The checksum of a +:value+ scan's result: a number, a list of numbers,
    # or one or more packed buffers. A buffer digests as the column it
    # holds, so it can be compared with the same column read as objects.
    def self.value(result)
      Bench.value_check(result)[:checksum]
    end
  end

  UNITS_PER_SECOND = { ms: 1_000, us: 1_000_000, ns: 1_000_000_000 }.freeze
  # The Julian day number of 1970-01-01, which a date column counts from.
  EPOCH_JULIAN_DAY = 2_440_588

  def self.buffers?(items)
    items.all? { |item| item.respond_to?(:pack_format) }
  end

  # The column a packed buffer holds, as the objects a row or a batch
  # carries for it.
  #
  # The buffer's own `to_a` gives the numbers the file stores: 0 and 1 for
  # a boolean, days for a date, a count of the column's unit for a time or
  # a timestamp. Digested as they are, a buffer of such a column could never
  # match the same column read as objects, by either gem.
  def self.logical(buffer)
    raw = buffer.to_a
    field = buffer.field
    case field.type
    when :boolean then raw.map { |value| value && value == 1 }
    when :date then raw.map { |value| value && Date.jd(value + EPOCH_JULIAN_DAY) }
    when :time
      nanos = 1_000_000_000 / UNITS_PER_SECOND.fetch(field.unit)
      raw.map { |value| value && value * nanos }
    when :timestamp
      per_second = UNITS_PER_SECOND.fetch(field.unit)
      nanos = 1_000_000_000 / per_second
      raw.map do |value|
        next unless value

        # Floored, so that an instant before 1970 keeps a fraction of 0 or more.
        seconds, fraction = value.divmod(per_second)
        Time.at(seconds, fraction * nanos, :nsec, in: "UTC")
      end
    else raw
    end
  end

  # What the check pass reports of a +:value+ scan's result: its checksum
  # and shape, and for buffers one digest per column under the column's
  # name, as `Check#result` gives them for a scan that yields. +canon+ is
  # `Case#canon` for the implementation that made the result.
  def self.value_check(result, canon = {})
    items = listed(result)
    return { checksum: items.join(":"), shape: value_shape(result) } unless buffers?(items)

    names = items.map { |buffer| buffer.field.name.to_s }
    columns = items.map { |buffer| logical(buffer) }
    states = columns.map { |values| Digest.column(values) }
    canonical = names.each_index.filter_map do |index|
      next unless canon.key?(names[index])

      convert = canon[names[index]]
      [names[index], Digest.hex(convert ? Digest.column(columns[index].map(&convert)) : states[index])]
    end
    { checksum: Digest.text(items.first.size, states), columns: names, states: states.map { |s| Digest.hex(s) },
      canonical: canonical.to_h, shape: value_shape(result) }
  end

  # The block of the untimed checksum pass. It digests every cell and
  # describes the objects the scan yields, from its first units.
  class Check
    SAMPLE_CELLS = 200_000
    SAMPLE_ROWS = 10_000

    attr_reader :rows, :units

    # +canon+ is `Case#canon`: the columns to digest a second time, in the
    # form both gems are compared in.
    def initialize(unit, canon = {})
      @unit = unit
      @canon = canon
      @rows = 0
      @units = 0
      @states = nil
      @first = []
      @names = nil
      @converted = []
      @canonical = []
      @sample = nil
      @sample_rows = 0
      @sample_limit = SAMPLE_ROWS
    end

    def to_proc
      case @unit
      when :row_hash then proc { |row| add_row(row, row.values) }
      when :row_array then proc { |row| add_row(row, row) }
      when :batch_hash then proc { |batch| add_batch(batch, batch.values) }
      when :batch_array then proc { |batch| add_batch(batch, batch) }
      else raise ArgumentError, "a #{@unit} scan yields nothing to check"
      end
    end

    def checksum
      Digest.text(@rows, @states || [])
    end

    # The names of the columns: the keys of a Hash unit, positions otherwise.
    def columns
      @names ? @names.map(&:to_s) : Array.new((@states || []).size, &:to_s)
    end

    # One digest per mapped column the scan yields, by name: of the values
    # brought into the common form, which for an implementation that
    # already yields that form is the column's own digest.
    def canonical
      names = columns
      converted = @converted.each_with_index.to_h { |(index, _), at| [index, @canonical[at]] }
      names.each_index.filter_map do |index|
        [names[index], Digest.hex(converted.fetch(index, @states[index]))] if @canon.key?(names[index])
      end.to_h
    end

    # What the worker prints for the check pass.
    def result
      { checksum: checksum, columns: columns, states: (@states || []).map { |state| Digest.hex(state) },
        canonical: canonical, shape: shape }
    end

    # True once the sample of the objects is full: a pass that is only
    # after the shape can stop there.
    def sampled?
      !@states.nil? && @sample_rows >= @sample_limit
    end

    # What the scan yields, for the fairness report: two implementations
    # are only compared like for like if these agree.
    def shape
      first = @first.first
      shape = { unit: @unit.to_s, units: @units, rows: @rows, sampled_rows: @sample_rows,
                container: first.class.name, container_frozen: first.frozen? }
      shape[:keys] = key_shape if first.is_a?(Hash)
      shape[:columns] = (@sample || []).each_with_index.map { |column, index| column_shape(column, index) }
      shape
    end

    private

    def add_row(row, values)
      start(row, values.size)
      states = @states
      index = 0
      width = values.size
      while index < width
        states[index] = Digest.mix(states[index], Digest.cell(values[index]))
        index += 1
      end
      @converted.each_with_index do |(column, convert), at|
        @canonical[at] = Digest.mix(@canonical[at], Digest.cell(convert.call(values[column])))
      end
      if @sample_rows < @sample_limit
        values.each_with_index { |value, column| sample(column, value) }
        @sample_rows += 1
      end
      @rows += 1
      @units += 1
      row
    end

    def add_batch(batch, columns)
      start(batch, columns.size)
      columns.each_with_index { |values, index| @states[index] = Digest.column(values, @states[index]) }
      @converted.each_with_index do |(column, convert), at|
        @canonical[at] = Digest.column(columns[column].map(&convert), @canonical[at])
      end
      wanted = @sample_limit - @sample_rows
      if wanted.positive?
        columns.each_with_index { |values, column| values.first(wanted).each { |value| sample(column, value) } }
        @sample_rows += [wanted, columns.first.size].min
      end
      @rows += columns.first.size
      @units += 1
      batch
    end

    def start(unit, width)
      @first << unit if @first.size < 2
      return if @states

      @states = Array.new(width, 0)
      @names = unit.keys if unit.is_a?(Hash)
      @converted = columns.each_index.filter_map { |index| (convert = @canon[columns[index]]) && [index, convert] }
      @canonical = Array.new(@converted.size, 0)
      # The sample keeps every object alive so that identity can be
      # counted; bounding the cells keeps a 200-column table affordable.
      @sample_limit = [SAMPLE_ROWS, SAMPLE_CELLS / [width, 1].max].min
      @sample = Array.new(width) { { classes: Hash.new(0), strings: {}.compare_by_identity, cells: 0 } }
      @sampled_strings = 0
    end

    def sample(column, value)
      entry = @sample[column]
      entry[:classes][value.class.name] += 1
      sample_strings(entry, value)
    end

    # The Strings of a cell, at any depth: a list or a struct hands the
    # caller Strings too, and whether those are frozen or shared is as much
    # a difference between the gems as it is for a cell that is a String.
    # Not the keys of a Hash: Ruby freezes a String key itself, whichever
    # gem built the Hash.
    #
    # A cell of a nested column may hold any number of Strings, so the rows
    # alone no longer bound the sample: past SAMPLE_CELLS Strings in all,
    # no more are kept.
    def sample_strings(entry, value)
      case value
      when String
        return if @sampled_strings >= SAMPLE_CELLS

        @sampled_strings += 1
        entry[:cells] += 1
        entry[:strings][value] = true
      when Array then value.each { |item| sample_strings(entry, item) }
      when Hash then value.each_value { |item| sample_strings(entry, item) }
      end
    end

    def key_shape
      first, second = @first
      keys = first.keys
      shared = second ? keys.each_with_index.all? { |key, index| key.equal?(second.keys[index]) } : nil
      { classes: keys.map { |key| key.class.name }.uniq, frozen: keys.all?(&:frozen?), same_objects_every_unit: shared }
    end

    def column_shape(column, index)
      shape = { name: @names ? @names[index].to_s : index.to_s, classes: column[:classes].keys.sort }
      strings = column[:strings].keys
      unless strings.empty?
        shape[:strings] = { cells: column[:cells], objects: strings.size, values: strings.uniq.size,
                            frozen: strings.all?(&:frozen?), encodings: strings.map { |s| s.encoding.name }.uniq }
      end
      shape
    end
  end

  # The shape of the units a consuming scan reads, from the first of them:
  # +scan+ is the scan that yields those units (`Scan#consumes`). It stops
  # as soon as the sample is full, so it says how the objects are made and
  # not how many there are.
  def self.consumed_shape(scan, path)
    pass = Check.new(scan.unit)
    sample = pass.to_proc
    scan.run.call(path) do |unit|
      sample.call(unit)
      break if pass.sampled?
    end
    pass.shape.except(:units, :rows)
  end

  # The shape of a +:value+ scan's result.
  def self.value_shape(result)
    items = listed(result)
    shape = { unit: "value", container: result.class.name, container_frozen: result.frozen? }
    if buffers?(items)
      shape[:buffers] = items.map do |buffer|
        { type: buffer.type.to_s, size: buffer.size, null_count: buffer.null_count, bytes: buffer.bytesize }
      end
    end
    shape
  end

  # ---------------------------------------------------------------------
  # GVL probe and contention
  # ---------------------------------------------------------------------

  # Runs the block beside a thread that wants to wake every millisecond,
  # and reports how often it did and the longest it was kept waiting (its
  # own 1 ms sleep included). A scan that holds the GVL throughout stalls
  # the ticker for a whole 100 ms time slice at a time, or for the whole
  # scan if that is shorter.
  def self.gvl_probe
    ticks = 0
    max_gap = 0.0
    stop = false
    ticker = Thread.new do
      last = now
      # The gap is taken before `stop` is read, so a scan too short for
      # the ticker to wake even once still reports how long it held it.
      loop do
        sleep 0.001
        woke = now
        gap = woke - last
        max_gap = gap if gap > max_gap
        last = woke
        ticks += 1
        break if stop
      end
    end
    # Let the ticker reach its sleep first: a thread that has not run yet
    # waits a whole time slice just to start, and that is not a stall.
    sleep 0.01
    ticks = 0
    max_gap = 0.0
    started = now
    yield
    elapsed = now - started
    stop = true
    ticker.join
    { ticks: ticks, elapsed_s: elapsed.round(6), max_stall_ms: (max_gap * 1000).round(2) }
  end

  # Runs the block beside one Ruby thread that never gives up the CPU
  # willingly, which is what a scan meets inside a busy threaded server.
  def self.beside_busy_thread
    stop = false
    spins = 0
    busy = Thread.new { spins += 1 until stop }
    yield
  ensure
    stop = true
    busy&.join
  end

  # ---------------------------------------------------------------------
  # Pending cases, and how many threads a scan decodes on
  # ---------------------------------------------------------------------

  # Errors the worker reports as a skip instead of failing: "this build
  # cannot run the case yet".
  #
  # Only for a case the matrix declares pending. The class of the error
  # cannot say so by itself: `Parket::UnsupportedError` is also what a file
  # with an unreadable column or a build without a codec raises, and on a
  # case that has to work that is a failure, not a skip.
  def self.skip_errors(kase, impl)
    impl == "parket" && kase.pending?(impl) ? [NotImplementedError, Parket::UnsupportedError] : []
  end

  # A `threads:` case whose scan started no decode thread. It is not a
  # skip: the time would be that of `threads: 0` under another name.
  class NoDecodeThreads < StandardError; end

  # What the worker says of the threads of a parket case that names a
  # count: how many decode threads a scan of its file really starts, for
  # the report to print beside the count that was asked for.
  #
  # The two may differ by design. A scan starts no more threads than it
  # has tasks: one per row group, or per piece of a row group that is long
  # enough to be cut. Sixteen row groups of 125,000 rows keep eight threads
  # busy, and so does one of two million rows; one of 200,000 rows would
  # keep one.
  #
  # Returns `{ skipped: reason }` where the process cannot count its own
  # threads, and raises NoDecodeThreads where it can and a count above 0
  # started none.
  def self.thread_state(kase, impl, path)
    # A write has no file to scan, and its encoder threads are gone by the
    # time the call returns.
    return {} unless impl == "parket" && kase.threads && !kase.writes
    return { decode_threads: 0 } if kase.threads.zero?

    count = decode_threads(path, kase.threads)
    if count.nil?
      return { skipped: "cannot count the threads of this process (no /proc/self/task and no `ps`), so " \
                        "`threads: #{kase.threads}` cannot be told from `threads: 0` here" }
    end
    return { decode_threads: count } if count.positive?

    raise NoDecodeThreads, "threads: #{kase.threads} started no decode thread on #{File.basename(path)}: " \
                           "the scan decodes on the calling thread, as `threads: 0` does"
  end

  # How many threads a scan opened with +threads+ decodes on, or nil where
  # that cannot be counted. Asked of the operating system rather than of
  # the gem: a build that accepted `threads:` and ignored it would be timed
  # as "4 threads" and show a speedup of exactly nothing.
  #
  # The probe reads every column and stops inside the first batch, where
  # the threads of the scan are still alive to be counted: decoding, held
  # up by the read-ahead budget (8 MiB per thread, which every benchmark
  # file decodes to more than), or waiting for the consumer to catch up
  # before they take another task.
  #
  # It is a scan of every column, whatever the case selects: a `to_buffer`
  # read yields nothing to stop inside of. For the selections of the
  # matrix the count is the same, since each is cut into at least as many
  # pieces as it is given threads.
  def self.decode_threads(path, threads)
    with = native_threads_during_scan(path, threads)
    without = native_threads_during_scan(path, 0)
    with && without && [with - without, 0].max
  end

  def self.native_threads_during_scan(path, threads)
    count = nil
    Parket.open(path, threads: threads) do |file|
      file.each_batch do
        count = native_thread_count
        break
      end
    end
    count
  end

  # The threads of this process, or nil where there is nothing to ask.
  def self.native_thread_count
    return Dir.children("/proc/self/task").size if File.directory?("/proc/self/task")

    # macOS: one line per thread under a header line.
    lines = `ps -M -p #{Process.pid}`.lines
    lines.size > 1 ? lines.size - 1 : nil
  rescue SystemCallError
    nil
  end

  # ---------------------------------------------------------------------
  # Scans
  # ---------------------------------------------------------------------

  def self.options_text(options)
    options.compact.map do |key, value|
      "#{key}: #{value.is_a?(Array) ? "%w[#{value.join(' ')}]" : value.inspect}"
    end.join(", ")
  end

  # The API call as the report shows it, e.g. `open(threads: 4).each_batch(columns: %w[age])`.
  def self.call_text(method, options, threads)
    arguments = options_text(options)
    "#{"open(threads: #{threads})." if threads}#{method}#{"(#{arguments})" unless arguments.empty?}"
  end

  # parket, through its public API. A rep pays for the open as well, as
  # parquet-ruby's module functions and the arrow floor do.
  module ParketScans
    module_function

    def rows(as: :hash, threads: nil, **options)
      text = Bench.call_text("each_row", { as: (as unless as == :hash), **options }, threads)
      Scan.new(as == :hash ? :row_hash : :row_array, text,
               lambda { |path, &block|
                 Parket.open(path, threads: threads) { |file| file.each_row(as: as, **options, &block) }
               })
    end

    def batches(as: :hash, threads: nil, **options)
      text = Bench.call_text("each_batch", { as: (as unless as == :hash), **options }, threads)
      Scan.new(as == :hash ? :batch_hash : :batch_array, text,
               lambda { |path, &block|
                 Parket.open(path, threads: threads) { |file| file.each_batch(as: as, **options, &block) }
               })
    end

    def buffers(*names, threads: nil)
      call = "#{"open(threads: #{threads})." if threads}column(#{names.join('|')}).to_buffer"
      Scan.new(:value, call, lambda { |path, &_block|
        Parket.open(path, threads: threads) do |file|
          packed = names.map { |name| file.column(name).to_buffer }
          names.size == 1 ? packed.first : packed
        end
      })
    end

    def num_rows
      Scan.new(:value, "open { num_rows }", ->(path, &_block) { Parket.open(path, &:num_rows) })
    end

    # The rows it reads are those of `rows`: `each_row` with no argument.
    def consume_rows
      Scan.new(:value, "each_row { age, name.bytesize }", lambda { |path, &_block|
        age = 0
        bytes = 0
        Parket.open(path) do |file|
          file.each_row do |row|
            age += row["age"]
            bytes += row["name"].bytesize
          end
        end
        [age, bytes]
      }, rows)
    end

    # The batches it reads are those of `batches`.
    def consume_batches
      Scan.new(:value, "each_batch { age.sum, name.bytesize }", lambda { |path, &_block|
        age = 0
        bytes = 0
        Parket.open(path) do |file|
          file.each_batch do |columns|
            age += columns["age"].sum
            columns["name"].each { |name| bytes += name.bytesize }
          end
        end
        [age, bytes]
      }, batches)
    end
  end

  # parquet-ruby 0.9.0. It has no limit, offset or row-group option, so
  # those cases do what its user has to do: count rows and break.
  module ParquetRubyScans
    module_function

    def rows(result_type: :hash, columns: nil)
      shown = { result_type: (result_type unless result_type == :hash), columns: columns }
      text = Bench.call_text("each_row", shown, nil)
      Scan.new(result_type == :hash ? :row_hash : :row_array, text,
               lambda { |path, &block|
                 Parquet.each_row(path, result_type: result_type, columns: columns, &block)
               })
    end

    def batches(columns: nil, size: 8192)
      text = Bench.call_text("each_column", { batch_size: size, columns: columns }, nil)
      Scan.new(:batch_hash, text, lambda { |path, &block|
        Parquet.each_column(path, batch_size: size, columns: columns, &block)
      })
    end

    # Rows skip...skip + take, by counting.
    def window(skip, take)
      call = skip.zero? ? "each_row { break at #{take} }" : "each_row { skip #{skip}, break at +#{take} }"
      Scan.new(:row_hash, call, lambda { |path, &block|
        seen = 0
        stop = skip + take
        Parquet.each_row(path) do |row|
          seen += 1
          next if seen <= skip

          block.call(row)
          break if seen >= stop
        end
      })
    end

    def num_rows
      Scan.new(:value, 'metadata["num_rows"]', ->(path, &_block) { Parquet.metadata(path)["num_rows"] })
    end

    def consume_rows
      Scan.new(:value, "each_row { age, name.bytesize }", lambda { |path, &_block|
        age = 0
        bytes = 0
        Parquet.each_row(path) do |row|
          age += row["age"]
          bytes += row["name"].bytesize
        end
        [age, bytes]
      }, rows)
    end

    def consume_batches
      Scan.new(:value, "each_column { age.sum, name.bytesize }", lambda { |path, &_block|
        age = 0
        bytes = 0
        Parquet.each_column(path, batch_size: 8192) do |columns|
          age += columns["age"].sum
          columns["name"].each { |name| bytes += name.bytesize }
        end
        [age, bytes]
      }, batches)
    end
  end

  # The cost of building the base shape's objects in a Ruby loop, with no
  # Parquet involved.
  #
  # `name` is a new String for every cell, as both gems make it. `cat` has
  # five values, and there the gems differ: parquet-ruby makes a String for
  # every cell, parket one per distinct value wherever it reads the column
  # as keys into its dictionary, which on the base shape it does. A loop
  # that copies `cat` two million times builds two million objects more
  # than parket yields, so there is a loop of each kind, and the report sets
  # a gem against the one that makes as many Strings as the gem was seen to
  # (`Report#object_floors`).
  module RubyScans
    module_function

    # +share_cat+: one String object per distinct `cat`, not one per cell.
    def arrays(share_cat: false)
      if share_cat
        return Scan.new(:row_array, "#{BASE_ROWS}.times { [..] }, cat shared", lambda { |_path, &block|
          BASE_ROWS.times { |i| block.call([i, i % 100, i * 0.5, "user-#{i}", CATS[i % 5]]) }
        })
      end

      Scan.new(:row_array, "#{BASE_ROWS}.times { [..] }", lambda { |_path, &block|
        BASE_ROWS.times { |i| block.call([i, i % 100, i * 0.5, "user-#{i}", CATS[i % 5].dup]) }
      })
    end

    def hashes(share_cat: false)
      if share_cat
        return Scan.new(:row_hash, "#{BASE_ROWS}.times { {..} }, cat shared", lambda { |_path, &block|
          BASE_ROWS.times do |i|
            block.call({ "id" => i, "age" => i % 100, "score" => i * 0.5, "name" => "user-#{i}",
                         "cat" => CATS[i % 5] })
          end
        })
      end

      Scan.new(:row_hash, "#{BASE_ROWS}.times { {..} }", lambda { |_path, &block|
        BASE_ROWS.times do |i|
          block.call({ "id" => i, "age" => i % 100, "score" => i * 0.5, "name" => "user-#{i}",
                       "cat" => CATS[i % 5].dup })
        end
      })
    end
  end

  # ---------------------------------------------------------------------
  # The matrix
  # ---------------------------------------------------------------------

  def self.build_cases
    cases = []
    add = lambda do |id, shape, title, suite: :quick, parket: nil, pq: nil, ruby: nil, floors: [], **rest|
      scans = { "parket" => parket, "parquet-ruby" => pq, "ruby" => ruby }.compact
      cases << Case.new(id: id, suite: suite, shape: shape, title: title, scans: scans, floors: floors, **rest)
    end
    pk = ParketScans
    pq = ParquetRubyScans
    all = { columns: BASE_COLUMNS }
    whole = 0...BASE_ROWS
    # Nothing is pending: the parket under test runs every case. A case
    # that waits for a feature gets `pending: %w[parket]` until the step
    # that lands it, and from then on it has to run.
    #
    # A scan that names no count may start `Parket.default_threads` decode
    # threads, which is 4 wherever there are 4 processors, so its floor is
    # arrow-rs under parket's plan for that count. The decode on the
    # calling thread, which was the only floor while parket started one
    # thread per row group at most, is listed second.
    default = Bench.default_threads
    floors = ->(selection, batch = 8192) { Bench.floors_for(selection, default, batch) }

    # Rows.
    add.call("R1", "base", "rows as hashes",
             parket: pk.rows, pq: pq.rows, floors: floors.call("all"),
             expect: { cells: all, rows: whole })
    add.call("R2", "base", "rows as arrays",
             parket: pk.rows(as: :array), pq: pq.rows(result_type: :array), floors: floors.call("all"),
             expect: { cells: all, rows: whole })
    add.call("R1c", "base", "rows as hashes, consumed",
             parket: pk.consume_rows, pq: pq.consume_rows, floors: floors.call("all"),
             expect: { consume: true })

    # Batches.
    add.call("B1", "base", "batches, all columns",
             parket: pk.batches, pq: pq.batches, floors: floors.call("all"),
             expect: { cells: all, rows: whole })
    add.call("B1c", "base", "batches, consumed",
             parket: pk.consume_batches, pq: pq.consume_batches, floors: floors.call("all"),
             expect: { consume: true })
    add.call("B2", "base", "batches, id+age+score",
             parket: pk.batches(columns: NUMERIC3), pq: pq.batches(columns: NUMERIC3), floors: floors.call("numeric3"),
             expect: { cells: { columns: NUMERIC3 }, rows: whole })
    add.call("B3", "base", "batches, age",
             parket: pk.batches(columns: %w[age]), pq: pq.batches(columns: %w[age]), floors: floors.call("age"),
             expect: { cells: { columns: %w[age] }, rows: whole })
    add.call("B4", "base", "batches, name",
             parket: pk.batches(columns: %w[name]), pq: pq.batches(columns: %w[name]), floors: floors.call("name"),
             expect: { cells: { columns: %w[name] }, rows: whole })

    # Typed buffers. parquet-ruby has none, so its side is the nearest
    # thing its user can write: the same columns as batches of objects.
    #
    # Several buffers are several reads, each planned for its own column,
    # and so is their floor (`_apart`): `age` alone is not worth a thread,
    # where one scan of the three columns would be cut for four.
    add.call("T1", "base", "buffer, score",
             parket: pk.buffers("score"), pq: pq.batches(columns: %w[score]), floors: floors.call("score", 65_536),
             expect: { cells: { columns: %w[score] }, rows: whole })
    add.call("T2", "base", "buffer, id",
             parket: pk.buffers("id"), pq: pq.batches(columns: %w[id]), floors: floors.call("id", 65_536),
             expect: { cells: { columns: %w[id] }, rows: whole })
    add.call("T3", "base", "buffers, id+age+score",
             parket: pk.buffers(*NUMERIC3), pq: pq.batches(columns: NUMERIC3),
             floors: floors.call("numeric3_apart", 65_536),
             expect: { cells: { columns: NUMERIC3 }, rows: whole })

    # Open and pushdown. Opening decodes nothing, on any thread.
    add.call("O1", "base", "open, num_rows",
             parket: pk.num_rows, pq: pq.num_rows, floors: [["open", 8192]],
             expect: { num_rows: true })
    add.call("L1", "base", "first 1000 rows",
             parket: pk.rows(limit: 1000), pq: pq.window(0, 1000), floors: floors.call("limit_1000"),
             expect: { cells: all, rows: 0...1000 })
    add.call("L2", "base", "1000 rows from row 1M",
             parket: pk.rows(offset: 1_000_000, limit: 1000), pq: pq.window(1_000_000, 1000),
             floors: floors.call("offset_1m_limit_1000"),
             expect: { cells: all, rows: 1_000_000...1_001_000 })
    add.call("L2.rg16", "base_rg16", "1000 rows from row 1M, 16 row groups",
             parket: pk.rows(offset: 1_000_000, limit: 1000), pq: pq.window(1_000_000, 1000),
             floors: floors.call("offset_1m_limit_1000"),
             expect: { cells: all, rows: 1_000_000...1_001_000 })
    # base_rg16 has 125,000-row groups, so group 15 is the last 125,000 rows.
    add.call("L3", "base_rg16", "row group 15 of 16",
             parket: pk.rows(row_groups: 15), pq: pq.window(1_875_000, 125_000), floors: floors.call("row_group_15"),
             expect: { cells: all, rows: 1_875_000...2_000_000 })

    # Decode threads. parquet-ruby has no such option; the ratio is taken
    # against its run of the same selection on the same file where the
    # matrix has one.
    add.call("B1.rg16", "base_rg16", "batches, all columns, 16 row groups",
             parket: pk.batches, pq: pq.batches, floors: floors.call("all"),
             expect: { cells: all, rows: whole })
    [["base", ""], ["base_rg16", ".rg16"]].each do |shape, suffix|
      [0, 1, 4, 8].each do |threads|
        add.call("P1.R1#{suffix}.t#{threads}", shape, "rows as hashes, threads: #{threads}",
                 parket: pk.rows(threads: threads), floors: Bench.floors_for("all", threads),
                 pq_from: ("R1" if suffix.empty?), threads: threads, expect: { cells: all, rows: whole })
        add.call("P1.B1#{suffix}.t#{threads}", shape, "batches, all columns, threads: #{threads}",
                 parket: pk.batches(threads: threads), floors: Bench.floors_for("all", threads),
                 pq_from: "B1#{suffix}", threads: threads, expect: { cells: all, rows: whole })
        add.call("P1.B2#{suffix}.t#{threads}", shape, "batches, id+age+score, threads: #{threads}",
                 parket: pk.batches(columns: NUMERIC3, threads: threads),
                 floors: Bench.floors_for("numeric3", threads),
                 pq_from: ("B2" if suffix.empty?), threads: threads,
                 expect: { cells: { columns: NUMERIC3 }, rows: whole })
        add.call("P1.T1#{suffix}.t#{threads}", shape, "buffer, score, threads: #{threads}",
                 parket: pk.buffers("score", threads: threads), floors: Bench.floors_for("score", threads, 65_536),
                 pq_from: ("T1" if suffix.empty?), threads: threads,
                 expect: { cells: { columns: %w[score] }, rows: whole })
      end
    end

    # Contention: the scan beside one CPU-bound Ruby thread.
    add.call("C1.R1", "base", "rows as hashes, beside a busy thread",
             parket: pk.rows, floors: floors.call("all"), contended: true, expect: { cells: all, rows: whole })
    add.call("C1.B2", "base", "batches, id+age+score, beside a busy thread",
             parket: pk.batches(columns: NUMERIC3), floors: floors.call("numeric3"), contended: true,
             expect: { cells: { columns: NUMERIC3 }, rows: whole })

    # Pure-Ruby object floors: a String for every cell, then (`s`) one per
    # distinct `cat`; see `RubyScans`.
    add.call("F1", nil, "Ruby loop building the rows as arrays",
             ruby: RubyScans.arrays, expect: { cells: all, rows: whole })
    add.call("F2", nil, "Ruby loop building the rows as hashes",
             ruby: RubyScans.hashes, expect: { cells: all, rows: whole })
    add.call("F1s", nil, "Ruby loop building the rows as arrays, cat shared",
             ruby: RubyScans.arrays(share_cat: true), expect: { cells: all, rows: whole })
    add.call("F2s", nil, "Ruby loop building the rows as hashes, cat shared",
             ruby: RubyScans.hashes(share_cat: true), expect: { cells: all, rows: whole })

    # The quick shape variants: nulls and another codec.
    variants = [["base_null20_rg16", "null20", "20% nulls, 16 row groups"], ["base_zstd", "zstd", "zstd"]]
    variants.each do |shape, tag, text|
      add.call("R1.#{tag}", shape, "rows as hashes, #{text}",
               parket: pk.rows, pq: pq.rows, floors: floors.call("all"), expect: { cells: all, rows: whole })
      add.call("B1.#{tag}", shape, "batches, all columns, #{text}",
               parket: pk.batches, pq: pq.batches, floors: floors.call("all"), expect: { cells: all, rows: whole })
    end

    # The full suite: the other shapes, read whole. They have no closed
    # form here, so their checksums are only compared between the gems,
    # column by column. Every one of these files has several row groups.
    #
    # parquet-ruby 0.9.0 reads every column of them as parket does, naive
    # timestamps included (both yield a Time in UTC that carries the wall
    # clock), with one exception: the time of day.
    time_of_day = { mapped: { "time_us" => TIME_OF_DAY } }
    %w[numeric dict temporal_decimal nested wide].each do |shape|
      flags = shape == "temporal_decimal" ? time_of_day : {}
      # Rows of the 200 columns of the wide shape are decoded 1,310 at a
      # time; every other shape is narrow enough for 8192.
      add.call("X.#{shape}.R1", shape, "rows as hashes",
               suite: :full, parket: pk.rows, pq: pq.rows,
               floors: floors.call("all", Bench.row_batch(WIDTHS.fetch(shape))), **flags)
      add.call("X.#{shape}.B1", shape, "batches, all columns",
               suite: :full, parket: pk.batches, pq: pq.batches, floors: floors.call("all"), **flags)
    end
    # Eight buffers are eight reads, one column each, and so is their floor.
    numeric = %w[i64 i32 i16 u8 u64 f64 f32 bool]
    add.call("X.numeric.T", "numeric", "buffers, all 8 columns",
             suite: :full, parket: pk.buffers(*numeric), pq: pq.batches(columns: numeric),
             floors: floors.call("all_apart", 65_536))
    # The floor has no case for this projection.
    temporal = %w[ts_utc ts_naive_ns date time_us]
    add.call("X.temporal_decimal.T", "temporal_decimal", "buffers, 4 temporal columns",
             suite: :full, parket: pk.buffers(*temporal), pq: pq.batches(columns: temporal), **time_of_day)

    cases.freeze
  end

  CASES = build_cases
  CASE_BY_ID = CASES.to_h { |kase| [kase.id, kase] }.freeze

  SUITES = %i[quick full write write-full].freeze

  # The write cases, built when something asks for one. Not with the file:
  # the matrix of them is some ten thousand objects, and a worker that
  # times a read would start every scan on a heap that much fuller, and
  # collect at other moments, than the one its baseline was measured on.
  def self.write_cases
    @write_cases ||= begin
      require_relative "write_cases"
      build_write_cases
    end
  end

  # A case of either half of the matrix, or nil.
  def self.find_case(id)
    CASE_BY_ID[id] || (@write_case_by_id ||= write_cases.to_h { |kase| [kase.id, kase] })[id]
  end

  # `full` holds `quick`, and `write-full` holds `write`. The read suites
  # and the write suites share no case.
  def self.cases_for(suite)
    case suite
    when :full then CASES
    when :write then write_cases.select { |kase| kase.suite == :write }
    when :"write-full" then write_cases
    else CASES.select { |kase| kase.suite == :quick }
    end
  end

  # ---------------------------------------------------------------------
  # Oracle
  # ---------------------------------------------------------------------

  # The checksum a case must produce, computed from the base shape's closed
  # form without reading any file. Agreement between the two gems shows they
  # decode alike; agreement with this shows they decode what was written.
  class Oracle
    M64 = 0xFFFF_FFFF_FFFF_FFFF
    GOLDEN = 0x9E37_79B9_7F4A_7C15

    # The stateless splitmix64 of (column, row) that datagen draws nulls
    # from; see `h` in benchmark/tools/src/common.rs.
    def self.h(column, row)
      z = (row + (column * GOLDEN) + GOLDEN) & M64
      z = ((z ^ (z >> 30)) * 0xBF58_476D_1CE4_E5B9) & M64
      z = ((z ^ (z >> 27)) * 0x94D0_49BB_1331_11EB) & M64
      z ^ (z >> 31)
    end

    def self.base_cell(column, row)
      case column
      when 0 then row
      when 1 then row % 100
      when 2 then row * 0.5
      when 3 then "user-#{row}"
      else CATS[row % 5]
      end
    end

    def initialize
      @columns = {}
    end

    # +params+ is what the datagen manifest says of the case's file.
    # Returns nil for a case or a shape that has no closed form here.
    def checksum(kase, params)
      expect = kase.expect
      return nil unless expect
      # A case without a file builds the base shape itself.
      params ||= { "kind" => "base", "rows" => BASE_ROWS, "null_pct" => 0 } unless kase.shape
      return nil unless params && params["kind"] == "base"

      null_pct = params["null_pct"]
      total = params["rows"]
      if expect[:num_rows]
        total.to_s
      elsif expect[:consume]
        null_pct.zero? ? consumed(total) : nil
      else
        rows = expect[:rows]
        states = expect[:cells][:columns].map { |name| column_state(BASE_COLUMNS.index(name), rows, null_pct) }
        Digest.text(rows.size, states)
      end
    end

    private

    def column_state(column, rows, null_pct)
      @columns[[column, rows, null_pct]] ||= begin
        state = 0
        rows.each do |row|
          keep = null_pct.zero? || Oracle.h(column, row) % 100 >= null_pct
          state = Digest.mix(state, Digest.cell(keep ? Oracle.base_cell(column, row) : nil))
        end
        state
      end
    end

    def consumed(total)
      age = 0
      bytes = 0
      total.times do |row|
        age += row % 100
        bytes += 5 + row.to_s.bytesize
      end
      "#{age}:#{bytes}"
    end
  end
end
