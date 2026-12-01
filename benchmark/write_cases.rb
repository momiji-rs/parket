# frozen_string_literal: true

# The write half of the case matrix: the rows and columns handed to a writer,
# the calls of each implementation, and the cases themselves. `cases.rb`
# loads this file when a write case is asked for (`Bench.write_cases`).
#
# As there, nothing here requires parket or parquet-ruby: a write only names
# their constants inside a lambda, and the worker decides which gem its
# process loads.
#
# A write case is a (call, data, run) triple:
#
#   WA  rows.each { |row| w << row }
#   WR  w.append_rows(rows), in one call or in slices of 10,000
#   WH  w.append_rows(hashes), Symbol or String keys
#   WS  n.times { |i| w << row(i) }: the rows are built inside the clock
#   WC  w.append_batch(columns), Arrays of 65,536 values
#   WT  w.append_batch(buffers), packed Parket::Buffers: the columns whole,
#       and (`.b64k`) in batches of 65,536 rows
#   WF  a file of 100 or of 20,000 rows, over and over
#   WI  a StringIO or a File as the destination
#   WP  threads: 0, 1, 4 and 8
#   WB  a write beside a Ruby thread that never yields
#
# Beside these, a `.conv` case is the call with the encoders switched off
# (`Parket._write_tuning(encode: false)`): what parket spends on the calling
# thread with the GVL held. A `.x4` case is its case on four times the rows
# and a `.slow` case its case behind a sink that takes its time
# (`_write_tuning(sink_delay:)`): what the memory gate (G7) compares.
#
# and one of two runs:
#
#   like     both gems write what parquet-ruby 0.9.0 always writes: one
#            codec, a dictionary in every column with PLAIN behind it, and
#            parquet-ruby's row groups. This compares the two bindings.
#   default  each gem as it is when told nothing. This compares what a
#            user gets, file size included.

require "bigdecimal"
require "stringio"
require_relative "cases"

module Bench
  # What the write cases are given: every cell is a closed form of its row,
  # as in `benchmark/tools/src/shapes.rs`, which builds the same columns as
  # arrays for the floor. `benchmark/test/write_cases_test.rb` reads a file
  # the floor wrote against the forms here.
  module WriteData
    STATES = %w[paid paid paid paid paid paid paid pending refunded failed].each(&:freeze).freeze
    CURRENCIES = %w[USD EUR TWD].each(&:freeze).freeze
    # 2026-11-01T00:00:00Z.
    PAID_BASE = 1_793_491_200
    DRIFT_ROWS = 16_384
    MID_VALUES = 20_000
    CITIES = 800
    PAYLOAD_BYTES = 4096
    STR1K_BYTES = 1024
    BLOB_BYTES = 102_400
    TEXT_BLOCK_BYTES = 1 << 22
    # The zone of the rows that hold ActiveSupport::TimeWithZone cells: not
    # UTC, so that a writer has to ask the cell for its instant.
    RAILS_ZONE = "Asia/Taipei"
    BATCH_ROWS = 65_536
    # +kind+ names the closed forms, +columns+ lists [name, type] with the
    # type as `Parket::Field#to_s` prints it and ` not null` behind a
    # required column, which is how a schema is declared to `Parket.write`.
    Shape = Struct.new(:name, :kind, :rows, :null_pct, :columns) do
      def width
        columns.size
      end

      def names
        columns.map(&:first)
      end
    end

    base = [%w[id int64], %w[age int32], %w[score float64], %w[name string], %w[cat string]]
    pay = [["id", "int64 not null"], ["user_id", "int32 not null"], %w[state string], ["amount", "decimal(12, 2)"],
           %w[currency string], ["paid_at", "timestamp(us, UTC)"]]
    wide = Array.new(200) { |column| [format("c%03d", column), "int64"] }
    temporal = [["ts_utc", "timestamp(us, UTC)"], ["ts_naive", "timestamp(ns)"], %w[date date]]
    SHAPES = [
      Shape.new("pay20k", :pay, 20_000, 0, pay),
      Shape.new("pay100k", :pay, 100_000, 0, pay),
      Shape.new("pay500k", :pay, 500_000, 0, pay),
      Shape.new("base", :base, 2_000_000, 0, base),
      Shape.new("basenull20", :base, 2_000_000, 20, base),
      Shape.new("tiny", :base, 100, 0, base),
      Shape.new("numeric", :numeric3, 2_000_000, 0, base.first(3)),
      Shape.new("numeric20m", :numeric3, 20_000_000, 0, base.first(3)),
      Shape.new("strhigh", :strhigh, 2_000_000, 0, [base[3]]),
      Shape.new("strmid", :strmid, 2_000_000, 0, [%w[mid string]]),
      Shape.new("strlow", :strlow, 2_000_000, 0, [base[4]]),
      Shape.new("drift", :drift, 2_000_000, 0, [%w[s string]]),
      Shape.new("fatrow", :fatrow, 50_000, 0, [%w[id int64], %w[city string], %w[cat string], %w[payload string]]),
      Shape.new("str1k", :str1k, 100_000, 0, [%w[text string]]),
      Shape.new("blob", :blob, 1_000, 0, [%w[blob binary]]),
      Shape.new("wide", :wide64, 50_000, 0, wide),
      Shape.new("temporal", :temporal, 2_000_000, 0, temporal)
    ].to_h { |shape| [shape.name, shape.freeze] }.freeze

    module_function

    def shape(name)
      SHAPES.fetch(name)
    end

    # The schema as `Parket.write` takes it: { id: "int64 not null", ... }.
    def schema(shape)
      shape.columns.to_h { |name, type| [name.to_sym, type] }
    end

    # `scatter` of benchmark/tools/src/shapes.rs: 32 well-mixed bits of
    # (column, row) without a Bignum, for rows below 2**29. The payments are
    # built inside the clock in the stream cases, where `Oracle.h` would
    # cost more than the rest of the row.
    def scatter(column, row)
      x = ((row + ((column + 1) * 0x9E_3779)) * 0x9E37_79B1) & 0xFFFF_FFFF
      x ^= x >> 15
      x = (x * 0x85EB) & 0xFFFF_FFFF
      x ^= x >> 13
      x = (x * 0xC2B3) & 0xFFFF_FFFF
      x ^ (x >> 16)
    end

    # Between 1.00 and 50,000.99, from its text, as a value read from a
    # database arrives.
    def amount(row)
      cents = 100 + (scatter(3, row) % 5_000_000)
      BigDecimal("#{cents / 100}.#{cents % 100 < 10 ? '0' : ''}#{cents % 100}")
    end

    def paid_micros(row)
      (row * 5_000_000) + (scatter(5, row) % 1_000_000)
    end

    def paid_at(row)
      micros = paid_micros(row)
      Time.at(PAID_BASE + (micros / 1_000_000), micros % 1_000_000, :usec, in: "UTC")
    end

    # The same instant as an ActiveSupport::TimeWithZone in RAILS_ZONE.
    def paid_at_rails(row)
      micros = paid_micros(row)
      rails_zone.at(PAID_BASE + (micros / 1_000_000), micros % 1_000_000, :usec)
    end

    # ActiveSupport is loaded by the first row that needs it, and so only
    # in the processes of the cases that are about it.
    def rails_zone
      @rails_zone ||= begin
        require "active_support"
        require "active_support/time"
        ActiveSupport::TimeZone[RAILS_ZONE]
      end
    end

    # `k0=v0;k31=v7919;...`: the text every long value is a slice of.
    def text_block
      @text_block ||= begin
        block = +""
        index = 0
        while block.bytesize < TEXT_BLOCK_BYTES
          block << "k#{(index * 31) % 9973}=v#{(index * 7919) % 100_003};"
          index += 1
        end
        block.byteslice(0, TEXT_BLOCK_BYTES).freeze
      end
    end

    # `<row>:` and then as much of the text block as makes +bytes+ in all.
    def long_text(column, row, bytes)
      value = "#{row}:"
      offset = Oracle.h(column, row) % (TEXT_BLOCK_BYTES - bytes)
      value << text_block.byteslice(offset, bytes - value.bytesize)
    end

    # One lambda per column: the cell of a row. Without the nulls, which
    # `cell` and `row` put in.
    CELLS = {
      base: [->(i) { i }, ->(i) { i % 100 }, ->(i) { i * 0.5 }, ->(i) { "user-#{i}" }, ->(i) { CATS[i % 5] }],
      pay: [->(i) { i }, ->(i) { WriteData.scatter(1, i) % 60_000 }, ->(i) { STATES[i % 10] },
            ->(i) { WriteData.amount(i) }, ->(i) { CURRENCIES[i % 3] }, ->(i) { WriteData.paid_at(i) }],
      strmid: [->(i) { format("user-%05d", Oracle.h(7, i) % MID_VALUES) }],
      drift: [->(i) { i < DRIFT_ROWS ? CATS[i % 5] : "user-#{i}" }],
      fatrow: [->(i) { i }, ->(i) { format("city-%04d", Oracle.h(1, i) % CITIES) }, ->(i) { CATS[i % 5] },
               ->(i) { WriteData.long_text(3, i, PAYLOAD_BYTES) }],
      str1k: [->(i) { WriteData.long_text(0, i, STR1K_BYTES) }],
      blob: [->(i) { WriteData.long_text(0, i, BLOB_BYTES).b }],
      wide64: Array.new(200) { |column| ->(i) { i + column } },
      temporal: [lambda { |i|
                   micros = i * 1_000_003
                   Time.at(1_600_000_000 + (micros / 1_000_000), micros % 1_000_000, :usec, in: "UTC")
                 },
                 lambda { |i|
                   nanos = i * 1_000_000_007
                   Time.at(1_600_000_000 + (nanos / 1_000_000_000), nanos % 1_000_000_000, :nsec, in: "UTC")
                 },
                 ->(i) { Date.jd(EPOCH_JULIAN_DAY + 10_000 + (i % 15_000)) }]
    }.tap do |cells|
      cells[:numeric3] = cells[:base].first(3)
      cells[:strhigh] = [cells[:base][3]]
      cells[:strlow] = [cells[:base][4]]
      # The payments as rows plucked from a Rails model hold them.
      cells[:payrails] = cells[:pay].first(5) + [->(i) { WriteData.paid_at_rails(i) }]
    end.freeze

    # Rows written out by hand for the shapes whose rows are built by the
    # million: what an application's own loop looks like, with no lambda
    # call per cell. `write_cases_test.rb` holds them to CELLS.
    ROWS = {
      base: ->(i) { [i, i % 100, i * 0.5, "user-#{i}", CATS[i % 5]] },
      pay: lambda { |i|
        [i, WriteData.scatter(1, i) % 60_000, STATES[i % 10], WriteData.amount(i), CURRENCIES[i % 3],
         WriteData.paid_at(i)]
      },
      payrails: lambda { |i|
        [i, WriteData.scatter(1, i) % 60_000, STATES[i % 10], WriteData.amount(i), CURRENCIES[i % 3],
         WriteData.paid_at_rails(i)]
      },
      numeric3: ->(i) { [i, i % 100, i * 0.5] },
      strhigh: ->(i) { ["user-#{i}"] },
      strlow: ->(i) { [CATS[i % 5]] },
      wide64: ->(i) { Array.new(200) { |column| i + column } }
    }.freeze

    # The column of the base shape a column of +shape+ is: its nulls fall
    # where the base shape has them.
    BASE_COLUMN = { base: [0, 1, 2, 3, 4], numeric3: [0, 1, 2], strhigh: [3], strlow: [4] }.freeze

    def null?(shape, column, row)
      return false if shape.null_pct.zero?

      Oracle.h(BASE_COLUMN.fetch(shape.kind)[column], row) % 100 < shape.null_pct
    end

    # +data+ is the kind whose cells are built: the shape's own, or
    # :payrails for the payments with TimeWithZone cells.
    def row_builder(shape, data = shape.kind)
      build = ROWS[data] || begin
        cells = CELLS.fetch(data)
        ->(i) { cells.map { |cell| cell.call(i) } }
      end
      return build if shape.null_pct.zero?

      width = shape.width
      lambda do |i|
        row = build.call(i)
        column = 0
        while column < width
          row[column] = nil if null?(shape, column, i)
          column += 1
        end
        row
      end
    end

    def rows(shape, data = shape.kind)
      Array.new(shape.rows, &row_builder(shape, data))
    end

    # The rows as Hashes, keyed by Symbols or by Strings: one key object per
    # column, as `pluck` zipped with the column names gives them.
    #
    # +keys+ is :sym, :str or :fresh. The String keys of :str are the
    # interned ones (`-name`, the object a String literal in a file with
    # the frozen-string magic comment is, and the key `JSON.parse` and
    # `ActiveRecord::Base#attributes` hand out): `Hash#[]=` freezes a
    # String key without interning it, and a writer that looks its column
    # names up by identity first finds an interned key at once. :fresh
    # keys are frozen and not interned (a `dup.freeze` of each name), one
    # object per column shared by all rows: equal to the column name and
    # another object, which costs a comparison of the bytes per cell.
    def hashes(shape, keys)
      names = case keys
              when :sym then shape.names.map(&:to_sym)
              when :str then shape.names.map { |name| -name }
              else shape.names.map { |name| name.dup.freeze }
              end
      rows(shape).map { |row| names.zip(row).to_h }
    end

    # Rows +from+...+to+ of one column.
    def column(shape, index, from, to, data = shape.kind)
      cell = CELLS.fetch(data)[index]
      return Array.new(to - from) { |k| cell.call(from + k) } if shape.null_pct.zero?

      Array.new(to - from) { |k| null?(shape, index, from + k) ? nil : cell.call(from + k) }
    end

    # The shape as batches of BATCH_ROWS rows, each an Array of its columns
    # in schema order: what `write_columns` takes and `append_batch` too.
    def batches(shape, data = shape.kind)
      (0...shape.rows).step(BATCH_ROWS).map do |from|
        to = [from + BATCH_ROWS, shape.rows].min
        Array.new(shape.width) { |index| column(shape, index, from, to, data) }
      end
    end

    # The checksum a file of the shape must read back as: one digest per
    # column over the closed form, as `Bench::Check` digests what parket's
    # reader yields.
    def checksum(shape)
      @checksums ||= {}
      # By the rows too: a `.x4` case is its shape on four times the rows.
      @checksums[[shape.name, shape.rows]] ||= begin
        states = Array.new(shape.width) do |index|
          cell = CELLS.fetch(shape.kind)[index]
          state = 0
          shape.rows.times do |row|
            state = Digest.mix(state, Digest.cell(null?(shape, index, row) ? nil : cell.call(row)))
          end
          state
        end
        Digest.text(shape.rows, states)
      end
    end
  end

  # What a write case is about, for the worker, the floor and the report.
  #
  # +kind+ is the call ("WR"), +shape+ the name of the data, +data+ the
  # cells handed over where they are not the shape's own (:payrails), +run+
  # "like" or "default", +codec+ the codec of a like run. +rg_rows+ is the
  # row-group size of a like run where it is not the whole file: what
  # parquet-ruby is seen to write for the shape, which parket is told to
  # write and the floor too. +flush+ is parquet-ruby's `flush_threshold:`.
  #
  # +conversion+ marks a run of parket with its encoders switched off, which
  # leaves no file. +conv+ names the case that is the conversion-only run
  # of this one, +loop+ the case whose `ruby` side is the loop that builds
  # the rows of a stream case and writes nothing, and +enum+ the case that
  # runs that loop behind the Enumerator parquet-ruby is handed: what the
  # report takes its `x (conversion + floor)` and `x (ruby + floor)` ratios
  # and the memory a stream write adds to its loop from.
  #
  # +scale+ multiplies the rows of the shape (a `.x4` case), and
  # +sink_delay+ is the pause in milliseconds before every row group goes
  # into the file (a `.slow` case): the two halves of "four times the rows
  # at a fixed row group raise the memory by no more than a quarter, also
  # behind a slow sink". +base+ names the case such a case is compared
  # with: the same call on the rows of the shape.
  #
  # +probes+ is how many processes the probe pass of the case is run in,
  # where it is more than one: the cases whose peak memory or whose
  # longest stall is held by a gate, which one process is one sample of.
  #
  # +batch_rows+ is the rows of one `append_batch` of buffers where the
  # columns are not handed over whole: a writer lets go of the GVL for an
  # append of 32 MiB or more and holds it through a smaller one, and the
  # gates of the two differ (G6).
  WriteSpec = Struct.new(:kind, :shape, :data, :run, :codec, :rg_rows, :flush, :conversion, :conv, :enum, :loop,
                         :scale, :sink_delay, :base, :probes, :batch_rows, keyword_init: true) do
    def shape_of
      found = WriteData.shape(shape)
      return found unless scale

      found.dup.tap { |copy| copy.rows = found.rows * scale }.freeze
    end

    # The floor's run, as `Bench.wfloor_arguments` reads it back.
    def floor_name
      run == "default" ? "default" : ["like", codec, ("rg#{rg_rows}" if rg_rows)].compact.join(".")
    end
  end

  CODECS = { "snappy" => :snappy, "zstd" => :zstd, "none" => :uncompressed }.freeze
  # A like run has one row group unless the case says otherwise, however
  # large: `row_group_bytes:` out of the way.
  NO_BYTE_LIMIT = 1 << 40
  NO_ROW_LIMIT = 1 << 40

  # The command line of the floor of a write case, without the binary:
  # +name+ is `WriteSpec#floor_name`, +threads+ the `threads:` parket is
  # opened with (0 and 1 both encode on one thread, which `wfloor` calls
  # `--threads 1`), +like+ a file whose layout is copied, +created_by+ what
  # the floor's footer names as its writer.
  def self.wfloor_arguments(shape, name, threads, like = nil, created_by = nil)
    run, codec, groups = name.split(".")
    arguments = ["--shape", shape, "--run", run, "--threads", [threads, 1].max.to_s]
    arguments.push("--codec", codec) if codec
    arguments.push("--created-by", created_by) if created_by
    if like
      arguments.push("--like", like)
    elsif groups
      arguments.push("--rg-rows", groups.delete_prefix("rg"))
    end
    arguments
  end

  # A build of parket without `Parket.write` cannot run a write case, and
  # says so before two million rows are built for it. NotImplementedError
  # is what a pending case may raise (`Bench.skip_errors`); a case that is
  # not pending fails on it.
  def self.need_writer!
    return if defined?(Parket) && Parket.respond_to?(:write)

    raise NotImplementedError, "Parket.write is not implemented in this build"
  end

  # The settings `Parket._write_tuning` has in this build. It is private:
  # the extension keeps it for its tests and for this harness.
  def self.write_tuning
    Parket.respond_to?(:_write_tuning, true) ? Parket.__send__(:_write_tuning) : {}
  end

  # parket, through the API of the specification: `Parket.write` with a
  # block, `<<`, `append_rows`, `append_batch`, `Parket::Buffer`.
  #
  # Every lambda takes the destination path and the input that was built
  # before the clock. A rep pays for the whole call: the options, the open,
  # the appends, and the close that the block's end brings.
  module ParketWrites
    module_function

    # The options of a run. `like` pins what parquet-ruby cannot change.
    #
    # One row group, where the case names no size for them, is asked for
    # with a limit no file reaches, and not with the rows of the file: a
    # row group that is full at the file's last row is handed off as one
    # that more rows follow, by an encoder thread started for it, where
    # the rows of a file that ends short of the limit are encoded by the
    # thread that closes it. On a file of a hundred rows that thread is a
    # fifth to two fifths of the write (255 against 208 us on arm64-darwin,
    # 140 against 84 us on x86_64-linux), and it is the harness's doing: no
    # caller tells a writer the row count of the file it is about to write.
    def options(spec, threads)
      found = if spec.run == "like"
                { compression: CODECS.fetch(spec.codec), dictionary: true, delta: false,
                  row_group_rows: spec.rg_rows || NO_ROW_LIMIT, row_group_bytes: NO_BYTE_LIMIT }
              else
                {}
              end
      threads ? found.merge(threads: threads) : found
    end

    # The options as the report shows them: a like run's are named once,
    # under the table, and not on every line.
    #
    # +first+ is what a call names in front of them: an IO destination.
    def options_text(spec, threads, first = nil)
      shown = [first, spec.run == "like" ? "like #{spec.codec}" : nil, threads && "threads: #{threads}"].compact
      shown.empty? ? "" : "(#{shown.join(', ')})"
    end

    def scan(spec, threads, given, body, &append)
      schema = WriteData.schema(spec.shape_of)
      options = options(spec, threads)
      Scan.new(:value, "write#{options_text(spec, threads)} { #{body} }", lambda { |path, input|
        Parket.write(path, schema: schema, **options) { |writer| append.call(writer, input) }
      }, nil, given)
    end

    def each_row(spec, threads = nil)
      scan(spec, threads, "Array rows", "rows.each { |row| w << row }") do |writer, rows|
        rows.each { |row| writer << row }
      end
    end

    def rows(spec, threads = nil)
      scan(spec, threads, "Array rows", "w.append_rows(rows)") { |writer, rows| writer.append_rows(rows) }
    end

    def row_slices(spec, threads = nil)
      scan(spec, threads, "Array rows", "rows.each_slice(10_000) { |part| w.append_rows(part) }") do |writer, rows|
        rows.each_slice(10_000) { |part| writer.append_rows(part) }
      end
    end

    KEYS = { sym: "Symbol keys", str: "String keys", fresh: "String keys that are not interned" }.freeze

    def hashes(spec, keys, threads = nil)
      scan(spec, threads, "Hash rows, #{KEYS.fetch(keys)}", "w.append_rows(hashes)") { |w, rows| w.append_rows(rows) }
    end

    # The rows are built inside the clock, by the loop of `RubyWrites.loop`.
    def stream(spec, threads = nil)
      count = spec.shape_of.rows
      build = WriteData.row_builder(spec.shape_of)
      scan(spec, threads, "rows built inside the clock", "#{count}.times { |i| w << row(i) }") do |writer, _input|
        count.times { |i| writer << build.call(i) }
      end
    end

    def batches(spec, threads = nil)
      scan(spec, threads, "Array columns", "batches.each { |columns| w.append_batch(columns) }") do |writer, batches|
        batches.each { |columns| writer.append_batch(columns) }
      end
    end

    def buffers(spec, threads = nil)
      scan(spec, threads, "Parket::Buffer columns", "w.append_batch(buffers)") do |writer, buffers|
        writer.append_batch(buffers)
      end
    end

    def buffer_batches(spec, threads = nil)
      scan(spec, threads, "Parket::Buffer columns in batches of #{spec.batch_rows} rows",
           "batches.each { |buffers| w.append_batch(buffers) }") do |writer, batches|
        batches.each { |buffers| writer.append_batch(buffers) }
      end
    end

    # The whole file goes to a StringIO, which the call returns: the check
    # pass reads the file from there.
    def to_stringio(spec, threads = nil)
      schema = WriteData.schema(spec.shape_of)
      options = options(spec, threads)
      Scan.new(:value, "write#{options_text(spec, threads, 'StringIO')} { w.append_rows(rows) }",
               lambda { |_path, rows|
                 io = StringIO.new
                 Parket.write(io, schema: schema, **options) { |writer| writer.append_rows(rows) }
                 io
               }, nil, "Array rows")
    end

    def to_file(spec, threads = nil)
      schema = WriteData.schema(spec.shape_of)
      options = options(spec, threads)
      Scan.new(:value, "write#{options_text(spec, threads, 'File')} { w.append_rows(rows) }",
               lambda { |path, rows|
                 File.open(path, "wb") do |file|
                   Parket.write(file, schema: schema, **options) { |writer| writer.append_rows(rows) }
                 end
               }, nil, "Array rows")
    end

    # A scan with the encoders switched off: the values are converted and
    # handed over, and every hand-off is dropped where it would have been
    # encoded. What is left is the time parket spends on the calling thread
    # with the GVL held, the waits for the encoder threads included.
    #
    # The setting is the process's, and stays: a worker measures one case.
    # It was measured not to depend on `threads:` (58.1 ms at 0 against
    # 58.5 ms at 4 for `append_rows` of the base shape, 126.9 against
    # 126.5 ms for the payments), so one such run stands for both.
    def conversion_only(scan)
      Scan.new(:value, "#{scan.call}, _write_tuning(encode: false)", lambda { |path, input|
        # Private, so through `__send__`.
        Parket.__send__(:_write_tuning, encode: false)
        scan.run.call(path, input)
      }, nil, scan.given)
    end

    # A scan behind a sink that pauses +millis+ before every row group it
    # writes: the encoders are then ahead of the file, which is when the
    # row groups that are encoded and not written yet add up.
    def slow_sink(scan, millis)
      Scan.new(:value, "#{scan.call}, _write_tuning(sink_delay: #{millis})", lambda { |path, input|
        Parket.__send__(:_write_tuning, sink_delay: millis)
        scan.run.call(path, input)
      }, nil, scan.given)
    end

    # The columns of a shape as packed buffers, for the input of a WT case.
    # A buffer comes from `Column#to_buffer`, so the columns are written
    # once, from Arrays, and read back packed: all of it before the clock.
    #
    # The Arrays are built and written a batch at a time. Built all at
    # once, the twenty million rows of the largest shape are 480 MB of
    # Arrays that are garbage before the first timed write, and the peak
    # of the process is then theirs and not the write's.
    def packed(shape, directory)
      Bench.need_writer!
      path = File.join(directory, "buffers-input.parquet")
      Parket.write(path, schema: WriteData.schema(shape)) do |writer|
        (0...shape.rows).step(WriteData::BATCH_ROWS) do |from|
          to = [from + WriteData::BATCH_ROWS, shape.rows].min
          writer.append_batch(Array.new(shape.width) { |index| WriteData.column(shape, index, from, to) })
        end
      end
      Parket.open(path) { |file| shape.names.map { |name| file.column(name).to_buffer } }
    ensure
      File.delete(path) if path && File.exist?(path)
    end

    # The same columns as batches of +rows+ rows, each a buffer of its own
    # bytes (`Parket::Buffer.for`): what a caller has who packs the values
    # as they arrive, and what a writer is handed in pieces too small to
    # let go of the GVL for.
    def packed_batches(shape, directory, rows)
      whole = packed(shape, directory)
      (0...shape.rows).step(rows).map do |from|
        whole.map do |buffer|
          width = buffer.item_size
          Parket::Buffer.for(buffer.type, buffer.to_s.byteslice(from * width, rows * width))
        end
      end
    end
  end

  # parquet-ruby 0.9.0: `write_rows` and `write_columns`. It takes Array
  # rows only, has no typed buffers, and no option for the dictionary, the
  # statistics, the row-group size in rows or the zstd level.
  module ParquetRubyWrites
    module_function

    # A type as `Parquet::Schema.define` takes it, from the type text.
    def field(type)
      nullable = !type.end_with?(" not null")
      case type.delete_suffix(" not null")
      when "int64" then [:int64, { nullable: nullable }]
      when "int32" then [:int32, { nullable: nullable }]
      when "float64" then [:double, { nullable: nullable }]
      when "string" then [:string, { nullable: nullable }]
      when "binary" then [:binary, { nullable: nullable }]
      when "date" then [:date32, { nullable: nullable }]
      when "timestamp(us, UTC)" then [:timestamp_micros, { has_timezone: true, nullable: nullable }]
      when "timestamp(ns)" then [:timestamp_nanos, { has_timezone: false, nullable: nullable }]
      when /\Adecimal\((\d+), (\d+)\)\z/
        precision, scale = Regexp.last_match.captures.map { |digits| Integer(digits) }
        [:decimal, { precision: precision, scale: scale, nullable: nullable }]
      else raise ArgumentError, "no parquet-ruby type for #{type}"
      end
    end

    def schema(shape)
      fields = shape.columns.map { |name, type| [name, *field(type)] }
      Parquet::Schema.define { fields.each { |name, type, options| field name, type, **options } }
    end

    def options(spec)
      # Its default codec is snappy, so a default run names none.
      found = spec.run == "like" ? { compression: spec.codec } : {}
      spec.flush ? found.merge(flush_threshold: spec.flush) : found
    end

    def options_text(spec)
      shown = [spec.run == "like" ? "compression: #{spec.codec.inspect}" : nil,
               spec.flush && "flush_threshold: #{spec.flush / (1 << 20)} MiB"].compact
      shown.map { |text| ", #{text}" }.join
    end

    def scan(spec, method, source_text, given, &source)
      shape = spec.shape_of
      options = options(spec)
      schema = nil
      Scan.new(:value, "#{method}(#{source_text}#{options_text(spec)})", lambda { |path, input|
        # Built once per process, and by the first, untimed, call.
        schema ||= ParquetRubyWrites.schema(shape)
        Parquet.public_send(method, source.call(input), schema: schema, write_to: path, **options)
      }, nil, given)
    end

    def rows(spec)
      scan(spec, :write_rows, "rows.each", "Array rows", &:each)
    end

    # It has no Hash rows (`each row must be an array`): the nearest thing
    # its user can write.
    def hashes(spec)
      scan(spec, :write_rows, "hashes.lazy.map(&:values)", "Array rows from hashes.lazy.map(&:values)") do |hashes|
        hashes.lazy.map(&:values)
      end
    end

    def stream(spec)
      count = spec.shape_of.rows
      build = WriteData.row_builder(spec.shape_of)
      scan(spec, :write_rows, "Enumerator.new { |y| #{count}.times { |i| y << row(i) } }",
           "rows built inside the clock") do |_input|
        Enumerator.new { |yielder| count.times { |i| yielder << build.call(i) } }
      end
    end

    def batches(spec)
      scan(spec, :write_columns, "batches.each", "Array columns", &:each)
    end

    # It refuses an ActiveSupport::TimeWithZone (`Cannot convert
    # ActiveSupport::TimeWithZone to timestamp_micros`), so rows plucked
    # from a Rails model go through what its user has to write: the Time of
    # every cell, taken as the rows are handed over.
    def rails_rows(spec)
      scan(spec, :write_rows, "rows.lazy.map { |row| [*row[0, 5], row[5].utc] }",
           "Array rows, paid_at through #utc as they are handed over (parquet-ruby refuses a TimeWithZone)") do |rows|
        rows.lazy.map { |row| [*row[0, 5], row[5].utc] }
      end
    end

    def rails_batches(spec)
      given = "Array columns, paid_at through #utc as they are handed over (parquet-ruby refuses a TimeWithZone)"
      scan(spec, :write_columns, "batches.lazy.map { |columns| [*columns[0, 5], columns[5].map(&:utc)] }",
           given) do |batches|
        batches.lazy.map { |columns| [*columns[0, 5], columns[5].map(&:utc)] }
      end
    end

    # The temporal shape as it has to be handed over: parquet-ruby refuses
    # a Date for a date column (`Cannot convert Date to date32`) and takes
    # a Time, so its batches hold midnight UTC of each day, built before
    # the clock.
    def temporal_batches(shape)
      WriteData.batches(shape).map do |ts_utc, ts_naive, dates|
        [ts_utc, ts_naive, dates.map { |date| Time.utc(date.year, date.month, date.day) }]
      end
    end

    def dated_batches(spec)
      scan(spec, :write_columns, "batches.each", "Array columns, dates as Times (parquet-ruby refuses a Date)", &:each)
    end

    # The destination is an IO. For a StringIO the call returns it, as
    # parket's does.
    def to_stringio(spec)
      shape = spec.shape_of
      options = options(spec)
      schema = nil
      Scan.new(:value, "write_rows(rows.each, write_to: StringIO#{options_text(spec)})", lambda { |_path, rows|
        schema ||= ParquetRubyWrites.schema(shape)
        io = StringIO.new
        Parquet.write_rows(rows.each, schema: schema, write_to: io, **options)
        io
      }, nil, "Array rows")
    end

    def to_file(spec)
      shape = spec.shape_of
      options = options(spec)
      schema = nil
      Scan.new(:value, "write_rows(rows.each, write_to: File#{options_text(spec)})", lambda { |path, rows|
        schema ||= ParquetRubyWrites.schema(shape)
        File.open(path, "wb") { |file| Parquet.write_rows(rows.each, schema: schema, write_to: file, **options) }
      }, nil, "Array rows")
    end
  end

  # The Ruby half of a stream case alone: the loop that builds each row and
  # writes nothing. No write that is handed rows one at a time is faster
  # than the loop that makes them.
  module RubyWrites
    module_function

    # What parket's caller runs.
    def loop(spec)
      count = spec.shape_of.rows
      build = WriteData.row_builder(spec.shape_of)
      Scan.new(:value, "#{count}.times { |i| row(i) }", lambda { |_path, _input|
        count.times { |i| build.call(i) }
      }, nil, "rows built inside the clock")
    end

    # What parquet-ruby is handed: the same loop behind an Enumerator.
    def enumerator(spec)
      count = spec.shape_of.rows
      build = WriteData.row_builder(spec.shape_of)
      Scan.new(:value, "Enumerator.new { |y| #{count}.times { |i| y << row(i) } }.each { }", lambda { |_path, _input|
        Enumerator.new { |yielder| count.times { |i| yielder << build.call(i) } }.each { |row| row }
      }, nil, "rows built inside the clock")
    end
  end

  # ---------------------------------------------------------------------
  # Reading a written file back
  # ---------------------------------------------------------------------

  DICTIONARY_ENCODINGS = %i[plain_dictionary rle_dictionary].freeze

  # Whether a column chunk has a dictionary page, by its pages' encodings.
  def self.dictionary?(chunk)
    chunk.encodings.intersect?(DICTIONARY_ENCODINGS)
  end

  # What a file holds, through parket's reader, whoever wrote it: the
  # checksum of its cells as `Check` digests any scan, its schema as type
  # texts, its row groups, and per column the encodings its chunks use.
  # The check pass of a write case compares these with what the case
  # declares, so that a time is never printed for a file that holds other
  # rows, other types or another layout than the one it is compared with.
  def self.read_back(path)
    Parket.open(path) do |file|
      pass = Check.new(:batch_hash)
      file.each_batch(&pass)
      groups = file.row_groups
      chunks = groups.map(&:columns).transpose
      pass.result.except(:shape).merge(
        # A file without rows yields no batch, so no column was seen.
        checksum: pass.rows.zero? ? Digest.text(0, Array.new(file.schema.count, 0)) : pass.checksum,
        bytes: File.size(path),
        schema: file.schema.map { |field| [field.name, field.nullable? ? field.to_s : "#{field} not null"] },
        row_group_rows: groups.map(&:num_rows),
        compression: groups.flat_map { |group| group.columns.map(&:compression) }.uniq.map(&:to_s),
        dictionary_groups: chunks.map { |column| column.count { |chunk| dictionary?(chunk) } },
        encodings: chunks.map { |column| column.flat_map(&:encodings).uniq.map(&:to_s).sort },
        # Per row group and column: the encodings of the chunk, and its
        # bytes in the file and decompressed. Two writers that were handed
        # the same arrays under the same properties write the same bytes,
        # so this is how a floor is held to parket's file chunk by chunk.
        chunks: groups.map do |group|
          group.columns.map { |chunk| [chunk.encodings.map(&:to_s).sort, chunk.compressed_size, chunk.uncompressed_size] }
        end,
        created_by: file.created_by
      )
    end
  end

  # ---------------------------------------------------------------------
  # What a write costs the thread beside it
  # ---------------------------------------------------------------------

  # Runs the block beside a Ruby thread that only counts, and reports what
  # that thread lost to it: how long the block took, how far the counter
  # got in that time, and how far it gets in a second with nothing beside
  # it. A write that holds the GVL for all of its time costs the other
  # thread all of that time; one that converts on the calling thread and
  # encodes elsewhere costs it the conversion.
  def self.spin_probe
    spins = 0
    stop = false
    spinner = Thread.new { spins += 1 until stop }
    # Asleep, this thread wants nothing: the counter runs at its own rate.
    sleep 0.05
    before = spins
    started = now
    sleep 0.2
    rate = (spins - before) / (now - started)
    before = spins
    started = now
    yield
    elapsed = now - started
    counted = spins - before
    { elapsed_s: elapsed.round(6), spins: counted, spins_per_s_alone: rate.round,
      lost_s: (elapsed - (counted / rate)).round(6) }
  ensure
    stop = true
    spinner&.join
  end

  # Ruby code that runs for +seconds+ and never waits: what a write that
  # converts on the calling thread and never waits for its encoders is to
  # another thread.
  def self.busy(seconds)
    deadline = now + seconds
    nil while now < deadline
  end

  # The gaps, in ms, between the wake-ups of a thread that wants to run
  # every millisecond, while the block runs: `gvl_probe` with every gap
  # kept, and not the longest alone.
  def self.ticker_gaps
    gaps = []
    stop = false
    ticker = Thread.new do
      last = now
      loop do
        sleep 0.001
        woke = now
        gaps << ((woke - last) * 1000)
        last = woke
        break if stop
      end
    end
    # As in `gvl_probe`: the ticker reaches its sleep before the block.
    sleep 0.01
    gaps.clear
    yield
    stop = true
    ticker.join
    gaps
  end

  # How long the loop of `time_slice_ms` runs: four time slices and a
  # half, so that the ticker is kept waiting a whole one four times.
  SLICE_PROBE_S = 0.45

  # The time slice of this Ruby on this platform, in ms: how long a
  # thread that wants to run every millisecond is kept waiting by Ruby
  # code that never waits. 100 to 105 ms on x86_64-linux and 111 to 120
  # ms on arm64-darwin, in the probes of one board on each. The shortest
  # of the whole slices it waited: a wait is too long by whatever
  # else the machine did meanwhile and never too short. The last wait is
  # not one of them: it ends with the loop, and is the part of a slice
  # that was left.
  def self.time_slice_ms
    whole = ticker_gaps { busy(SLICE_PROBE_S) }[0...-1]
    return nil if whole.empty?

    whole.select { |gap| gap >= 0.75 * whole.max }.min.round(2)
  end

  # What a write that took +seconds+ is judged against where the gate
  # holds it to Ruby code (G6): the ticker beside a Ruby loop of the same
  # duration, and the time slice.
  def self.ruby_probe(seconds)
    { gvl_ruby: gvl_probe { busy(seconds) }, time_slice_ms: time_slice_ms }.compact
  end

  # Whether the probe pass of +impl+ in +kase+ also measures Ruby code: a
  # gate that is stated against it reads it from the same process. The
  # wide shape at its default threads (the ticker, G6) and every write
  # beside a busy thread (what that thread may lose, G6), parket's side.
  def self.against_ruby?(kase, impl)
    return false unless impl == "parket" && kase.writes && !kase.write.conversion

    kase.contended || (kase.write.shape == "wide" && kase.threads.nil?)
  end

  # The writes of a `--spin` pass, each measured alone. One write is one
  # sample of a scheduler: beside a thread that never yields, each release
  # of the GVL costs the writer up to a time slice, and how many it makes
  # varies from write to write.
  SPIN_WRITES = 5

  # ---------------------------------------------------------------------
  # The write matrix
  # ---------------------------------------------------------------------

  # The shapes of the headline: the ones the first measurements were made
  # on. Their like runs under snappy are the `write` suite; `write-full` is
  # every write case.
  HEADLINE = %w[pay100k pay500k base numeric strhigh strlow wide].freeze
  # Every shape that is written as rows and as columns. "payrails" is the
  # 500,000 payments with TimeWithZone cells, which the floor encodes as
  # the same arrays as pay500k.
  ROW_SHAPES = %w[pay100k pay500k payrails base numeric strhigh strmid strlow drift fatrow str1k blob wide
                  basenull20].freeze
  # Where a like run is repeated under zstd and without compression, and
  # against parquet-ruby told to flush every 8 MiB.
  CODEC_SHAPES = %w[pay500k base].freeze
  # The row groups parquet-ruby 0.9.0 writes when it is left alone, where
  # they are not the whole file, in rows: what a like run of the shape has.
  # It cuts by the bytes it has buffered (`flush_threshold:`, 100 MiB) and
  # caps a batch at a million value slots, which for 200 columns is 5,000
  # rows. Where the bytes decide, the count moves by a row or two between
  # processes (the fat rows). `WriteReport#unlike_layouts` fails a run in
  # which it writes another number of row groups, or any of them differs
  # from these by more than a thousandth.
  LIKE_ROW_GROUPS = { "wide" => 15_000, "fatrow" => 46_828, "numeric20m" => 13_333_320 }.freeze
  # With `flush_threshold: 8 MiB` its row groups are of no one size (the
  # base shape's are 75,056 rows, then 131,068, then 131,012, ...), so the
  # floor of such a case copies them from the file parquet-ruby wrote.
  FLUSH_8M = 8 << 20

  # The parket sides the build under test cannot run yet: globs of case
  # ids (matched with braces, `File::FNM_EXTGLOB`), each with what it waits
  # for. The worker reports such a case as not implemented where the build
  # raises NotImplementedError or Parket::UnsupportedError, and that is a
  # skip (`Bench.skip_errors`); every other case fails on the same error.
  # The report lists every case that runs and is still listed here (NOT
  # PENDING), so that the list cannot fall behind unnoticed.
  #
  # Nothing is listed: the writer is finished and runs every case of the
  # plan. A case for something a later build is to bring is listed here
  # until it lands, as ["WT.*.nested.*", "nested columns"].
  #
  # The `time`, `uuid` and `fixed_binary` columns and the per-column
  # `dictionary:` (the last step of the writer, the set the plan allowed
  # to be cut) have no case on the board: the case list of the plan
  # (section 5 of the specification) names none and states no gate for
  # them, so the board says nothing of what such a cell costs.
  # `Parket::Buffer.for` is on it through the `.b64k` cases, whose batches
  # it makes.
  PENDING = [].freeze

  # Why the parket side of case +id+ is not expected to run, or nil.
  def self.pending_reason(id, listed = PENDING)
    listed.find { |glob, _reason| File.fnmatch(glob, id, File::FNM_EXTGLOB) }&.last
  end

  # The pause of a `.slow` case before every row group goes into the file,
  # in milliseconds. Longer than a row group of the default run takes to
  # be made by any of the calls it is used with (the stream builds and
  # converts 131,072 rows of the base shape in about 25 ms, and buffers
  # are copied in a tenth of one), so that the encoders are ahead of the
  # sink throughout, and the row groups that are not in the file yet are
  # as many as the writer lets them be.
  SLOW_SINK_MS = 40
  # What a `.x4` case multiplies the rows of its shape by.
  MORE_ROWS = 4

  def self.build_write_cases
    cases = []
    threads = Bench.default_threads
    data = WriteData

    # The inputs, built in the worker before the clock. One lambda per
    # (shape, form), shared by the cases that are given the same thing.
    inputs = Hash.new do |hash, (form, name)|
      shape = data.shape(name == "payrails" ? "pay500k" : name)
      cells = name == "payrails" ? :payrails : shape.kind
      hash[[form, name]] = case form
                           when :rows then -> { data.rows(shape, cells) }
                           when :batches then -> { data.batches(shape, cells) }
                           when :sym, :str, :fresh then -> { data.hashes(shape, form) }
                           end
    end
    spec = lambda do |kind, name, run, codec = nil, flush: nil, scale: nil, batch_rows: nil|
      shape = name == "payrails" ? "pay500k" : name
      groups = run == "like" && !flush ? LIKE_ROW_GROUPS[shape] : nil
      WriteSpec.new(kind: kind, shape: shape, data: (:payrails if name == "payrails"), run: run, codec: codec,
                    rg_rows: groups, flush: flush, scale: scale, batch_rows: batch_rows)
    end
    # The floors of a case: under the encoder threads parket is given, and
    # then on one thread.
    floors = lambda do |write, count = nil|
      name = write.floor_name
      case count
      when nil then threads.zero? ? [[name, 0]] : [[name, threads], [name, 0]]
      when 0 then [[name, 0]]
      else [[name, count], [name, 0]]
      end
    end
    add = lambda do |id, write, title, suite: :write_full, parket: nil, pq: nil, ruby: nil, input: nil, **rest|
      scans = { "parket" => parket, "parquet-ruby" => pq, "ruby" => ruby }.compact
      pending = parket && Bench.pending_reason(id) ? %w[parket] : nil
      cases << Case.new(id: id, suite: suite, shape: write.shape, title: title, scans: scans, input: input,
                        writes: true, write: write, pending: pending, floors: rest.delete(:floors) || [], **rest)
    end

    # One call on one shape, in every run: the like run under each codec,
    # and the default run; each again with `threads: 0`. parquet-ruby runs
    # the like runs. Told nothing it writes snappy, so its side of a default
    # run is its side of the like run under snappy, which is not run twice.
    #
    # +parket+ and +pq+ are lambdas of (spec, threads) and (spec); +form+
    # names the input; +pq_from+ maps a codec to the case whose
    # parquet-ruby time a case without a parquet-ruby side borrows.
    matrix = lambda do |prefix, name, what, form, parket:, pq: nil, pq_from: nil, headline: false, codecs: %w[snappy],
                        tag: ""|
      kind = prefix
      input = form.is_a?(Symbol) ? inputs[[form, name]] : form
      codecs.each do |codec|
        like = spec.call(kind, name, "like", codec)
        id = "#{prefix}.#{name}#{tag}.#{codec}"
        borrowed = pq ? nil : pq_from&.call(codec)
        add.call(id, like, "#{what}, #{codec}", suite: headline && codec == "snappy" ? :write : :write_full,
                 parket: parket.call(like, nil), pq: pq&.call(like), pq_from: borrowed, input: input,
                 floors: floors.call(like))
        add.call("#{id}.t0", like, "#{what}, #{codec}, threads: 0", parket: parket.call(like, 0),
                 pq_from: pq ? id : borrowed, input: input, threads: 0, floors: floors.call(like, 0))
      end
      default = spec.call(kind, name, "default")
      snappy = pq ? "#{prefix}.#{name}#{tag}.snappy" : pq_from&.call("snappy")
      id = "#{prefix}.#{name}#{tag}.default"
      add.call(id, default, "#{what}, each gem's defaults", suite: headline ? :write : :write_full,
               parket: parket.call(default, nil), pq_from: snappy, input: input, floors: floors.call(default))
      add.call("#{id}.t0", default, "#{what}, each gem's defaults, threads: 0", parket: parket.call(default, 0),
               pq_from: snappy, input: input, threads: 0, floors: floors.call(default, 0))
    end
    # parket's conversion alone, for the cases whose gates are stated
    # against it: no encoder runs, so there is no file and no floor.
    conversion = lambda do |id, write, what, scan, input, bundle: nil|
      only = write.dup.tap { |copy| copy.conversion = true }
      add.call(id, only, "#{what}, conversion only", parket: ParketWrites.conversion_only(scan), input: input,
                                                     bundle: bundle)
    end
    pk = ParketWrites
    pr = ParquetRubyWrites

    # WR and WC: rows and columns that exist before the clock starts.
    ROW_SHAPES.each do |name|
      headline = HEADLINE.include?(name)
      codecs = CODEC_SHAPES.include?(name) ? %w[snappy zstd none] : %w[snappy]
      rails = name == "payrails"
      matrix.call("WR", name, "append_rows(rows)", :rows, parket: ->(s, t) { pk.rows(s, t) },
                                                          pq: ->(s) { rails ? pr.rails_rows(s) : pr.rows(s) },
                                                          headline: headline, codecs: codecs)
      matrix.call("WC", name, "append_batch(columns)", :batches,
                  parket: ->(s, t) { pk.batches(s, t) }, pq: ->(s) { rails ? pr.rails_batches(s) : pr.batches(s) },
                  headline: headline, codecs: codecs)
      like = spec.call("WR", name, "like", "snappy")
      add.call("WR.#{name}.s10k.snappy", like, "append_rows in slices of 10,000, snappy", parket: pk.row_slices(like),
               pq_from: "WR.#{name}.snappy", input: inputs[[:rows, name]], floors: floors.call(like))
      conversion.call("WR.#{name}.conv", like, "append_rows(rows)", pk.rows(like), inputs[[:rows, name]])
      like = spec.call("WC", name, "like", "snappy")
      conversion.call("WC.#{name}.conv", like, "append_batch(columns)", pk.batches(like), inputs[[:batches, name]])
    end
    CODEC_SHAPES.each do |name|
      # parquet-ruby alone, cutting a row group every 8 MiB it buffers: the
      # nearest it comes to parket's row groups, and what its memory is
      # compared at.
      flush = spec.call("WR", name, "like", "snappy", flush: FLUSH_8M)
      add.call("WR.#{name}.pq8m", flush, "write_rows, flush_threshold: 8 MiB", pq: pr.rows(flush),
               input: inputs[[:rows, name]], floors: floors.call(flush))
      flush = spec.call("WC", name, "like", "snappy", flush: FLUSH_8M)
      add.call("WC.#{name}.pq8m", flush, "write_columns, flush_threshold: 8 MiB", pq: pr.batches(flush),
               input: inputs[[:batches, name]], floors: floors.call(flush))
    end

    # WA: one `<<` per row. parquet-ruby has one row path, `write_rows`, so
    # its side is that of the WR case of the shape.
    %w[pay100k pay500k base wide].each do |name|
      codecs = CODEC_SHAPES.include?(name) ? %w[snappy zstd none] : %w[snappy]
      matrix.call("WA", name, "rows.each { |row| w << row }", :rows, parket: ->(s, t) { pk.each_row(s, t) },
                                                                     pq_from: ->(codec) { "WR.#{name}.#{codec}" },
                                                                     codecs: codecs)
      like = spec.call("WA", name, "like", "snappy")
      conversion.call("WA.#{name}.conv", like, "rows.each { |row| w << row }", pk.each_row(like), inputs[[:rows, name]])
    end

    # WH: Hash rows. parquet-ruby takes none; it is given the values of the
    # same Hashes, which is the same work whatever the keys are, so the
    # String-keyed cases borrow the time of the Symbol-keyed one.
    #
    # The String keys are interned, as those of a Hash literal, of
    # `JSON.parse` and of anything that stored an unfrozen String as a key
    # are (`WriteData.hashes`). The widest shape runs once more with keys
    # that are frozen and not interned, which is the most a key can cost:
    # two hundred look-ups a row that each compare the bytes.
    [["pay500k", %i[sym str]], ["base", %i[sym str]], ["wide", %i[sym str fresh]]].each do |name, kinds|
      kinds.each do |keys|
        what = "append_rows(hashes), #{pk::KEYS.fetch(keys)}"
        matrix.call("WH", name, what, keys,
                    parket: ->(s, t) { pk.hashes(s, keys, t) }, pq: (->(s) { pr.hashes(s) } if keys == :sym),
                    pq_from: ->(codec) { "WH.#{name}.sym.#{codec}" }, tag: ".#{keys}")
        like = spec.call("WH", name, "like", "snappy")
        conversion.call("WH.#{name}.#{keys}.conv", like, what, pk.hashes(like, keys), inputs[[keys, name]])
      end
    end

    # WS: the rows are built inside the clock, one `<<` each. Beside each
    # case run the two loops that only build the rows: the one parket's
    # caller writes, and that loop behind the Enumerator parquet-ruby is
    # handed.
    CODEC_SHAPES.each do |name|
      like = spec.call("WS", name, "like", "snappy")
      default = spec.call("WS", name, "default")
      stream = "#{like.shape_of.rows}.times { |i| w << row(i) }, rows built inside the clock"
      add.call("WS.#{name}.snappy", like, "#{stream}, snappy", suite: :write, parket: pk.stream(like),
               pq: pr.stream(like), ruby: RubyWrites.loop(like), floors: floors.call(like))
      add.call("WS.#{name}.snappy.t0", like, "#{stream}, snappy, threads: 0", parket: pk.stream(like, 0),
               pq_from: "WS.#{name}.snappy", threads: 0, floors: floors.call(like, 0))
      add.call("WS.#{name}.default", default, "#{stream}, each gem's defaults", suite: :write,
               parket: pk.stream(default), pq_from: "WS.#{name}.snappy", floors: floors.call(default))
      add.call("WS.#{name}.default.t0", default, "#{stream}, each gem's defaults, threads: 0",
               parket: pk.stream(default, 0), pq_from: "WS.#{name}.snappy", threads: 0, floors: floors.call(default, 0))
      add.call("WS.#{name}.enum", like, "the Enumerator parquet-ruby is handed, and nothing written", suite: :write,
               ruby: RubyWrites.enumerator(like))
      flush = spec.call("WS", name, "like", "snappy", flush: FLUSH_8M)
      add.call("WS.#{name}.pq8m", flush, "write_rows(Enumerator), flush_threshold: 8 MiB", pq: pr.stream(flush),
               floors: floors.call(flush))
      conversion.call("WS.#{name}.conv", like, stream, pk.stream(like), nil)
    end

    # WT: packed buffers. parquet-ruby has none, so its side is the nearest
    # thing its user can write: the same columns as Arrays. For the two
    # million rows that is the WC case of the shape.
    [["numeric", "WC.numeric.snappy"], ["numeric20m", nil], ["temporal", nil]].each do |name, borrowed|
      shape = data.shape(name)
      # Per implementation: parket is given buffers, parquet-ruby Arrays.
      dated = name == "temporal"
      given = { "parket" => ->(directory) { pk.packed(shape, directory) },
                "parquet-ruby" => dated ? -> { pr.temporal_batches(shape) } : inputs[[:batches, name]] }
      matrix.call("WT", name, "append_batch(buffers)", given,
                  parket: ->(s, t) { pk.buffers(s, t) },
                  pq: (->(s) { dated ? pr.dated_batches(s) : pr.batches(s) } unless borrowed),
                  pq_from: ->(_codec) { borrowed })
      like = spec.call("WT", name, "like", "snappy")
      conversion.call("WT.#{name}.conv", like, "append_batch(buffers)", pk.buffers(like), given)
      # Twice the default threads: reported, and bound by no gate.
      [like, spec.call("WT", name, "default")].each do |write|
        add.call("WT.#{name}.#{write.run == 'like' ? 'snappy' : 'default'}.t8", write,
                 "append_batch(buffers), #{write.run == 'like' ? 'snappy' : "each gem's defaults"}, threads: 8",
                 parket: pk.buffers(write, 8), pq_from: borrowed || "WT.#{name}.snappy", input: given, threads: 8,
                 floors: floors.call(write, 8))
      end
    end

    # WT in small batches: the twenty million rows again, handed over
    # 65,536 rows at a time. An append of buffers runs with the GVL
    # released from 32 MiB on; a batch of this shape is 1.25 MiB, so the
    # writer holds the GVL as it does for Arrays, and lets go of it only
    # where it has waited 5 ms for its encoders. Alone that costs nothing;
    # beside a busy thread (the WB cases below) every such release is a
    # time slice, and the board is to show it. parquet-ruby's side is its
    # side of the whole columns: it is handed batches of 65,536 either way.
    small = data.shape("numeric20m")
    pieces = { "parket" => ->(directory) { pk.packed_batches(small, directory, data::BATCH_ROWS) },
               "parquet-ruby" => inputs[[:batches, "numeric20m"]] }
    [%w[like snappy], %w[default default]].each do |run, tag|
      write = spec.call("WT", "numeric20m", run, (tag if run == "like"), batch_rows: data::BATCH_ROWS)
      what = "append_batch(buffers) in batches of 65,536 rows, #{run == 'like' ? 'snappy' : "each gem's defaults"}"
      add.call("WT.numeric20m.b64k.#{tag}", write, what, parket: pk.buffer_batches(write),
               pq_from: "WT.numeric20m.snappy", input: pieces, floors: floors.call(write))
      add.call("WB.WT.numeric20m.b64k.#{tag}", write, "#{what}, beside a busy thread", parket: pk.buffer_batches(write),
               pq_from: "WB.WT.numeric20m.snappy", input: pieces, contended: true, floors: floors.call(write))
    end
    like = spec.call("WT", "numeric20m", "like", "snappy", batch_rows: data::BATCH_ROWS)
    conversion.call("WT.numeric20m.b64k.conv", like, "append_batch(buffers) in batches of 65,536 rows",
                    pk.buffer_batches(like), pieces)

    # What the memory gate (G7) asks of a file that grows: at the row
    # groups of the default run, four times the rows may raise what the
    # write holds by a quarter at most, and behind a slow sink too. The
    # stream and the buffers, each on its rows and on four times as many,
    # as it is and behind a sink that pauses before every row group. The
    # cases are parket's alone and have no floor: nothing is compared but
    # two of them.
    [["WS", "base", ->(s) { pk.stream(s) }, "%d.times { |i| w << row(i) }, each gem's defaults"],
     ["WT", "numeric", ->(s) { pk.buffers(s) }, "append_batch(buffers) of %d rows, each gem's defaults"]
    ].each do |kind, name, call, what|
      plain = "#{kind}.#{name}.default"
      [[nil, nil], [MORE_ROWS, nil], [nil, SLOW_SINK_MS], [MORE_ROWS, SLOW_SINK_MS]].each do |scale, delay|
        next unless scale || delay

        write = spec.call(kind, name, "default", scale: scale)
        write.sink_delay = delay
        # Of a case on more rows: the same call on the rows of the shape.
        write.base = [plain, ("slow" if delay)].compact.join(".") if scale
        shape = write.shape_of
        scan = delay ? pk.slow_sink(call.call(write), delay) : call.call(write)
        input = ({ "parket" => ->(directory) { pk.packed(shape, directory) } } if kind == "WT")
        title = [format(what, shape.rows), ("a sink that pauses #{delay} ms before every row group" if delay)]
        add.call([plain, ("slow" if delay), ("x#{scale}" if scale)].compact.join("."), write, title.compact.join(", "),
                 parket: scan, ruby: (RubyWrites.loop(write) if kind == "WS" && scale && !delay), input: input)
      end
    end

    # WF: small files, written over and over: a rep is as many files as
    # fill 50 ms, each to a path of its own, and the first file of the
    # process is reported beside them.
    matrix.call("WF", "tiny", "a 100-row file, append_rows", :rows, parket: ->(s, t) { pk.rows(s, t) },
                                                                    pq: ->(s) { pr.rows(s) }, headline: true)
    matrix.call("WF", "tiny", "a 100-row file, append_batch", :batches, parket: ->(s, t) { pk.batches(s, t) },
                                                                        pq: ->(s) { pr.batches(s) }, headline: true,
                                                                        tag: ".cols")
    matrix.call("WF", "pay20k", "a 20,000-row file, append_rows", :rows, parket: ->(s, t) { pk.rows(s, t) },
                                                                         pq: ->(s) { pr.rows(s) })
    like = spec.call("WF", "tiny", "like", "snappy")
    conversion.call("WF.tiny.conv", like, "a 100-row file, append_rows", pk.rows(like), inputs[[:rows, "tiny"]])
    conversion.call("WF.tiny.cols.conv", like, "a 100-row file, append_batch", pk.batches(like),
                    inputs[[:batches, "tiny"]])
    like = spec.call("WF", "pay20k", "like", "snappy")
    conversion.call("WF.pay20k.conv", like, "a 20,000-row file, append_rows", pk.rows(like), inputs[[:rows, "pay20k"]])

    # WI: the destination is an IO.
    CODEC_SHAPES.each do |name|
      matrix.call("WI", name, "append_rows(rows) to a StringIO", :rows,
                  parket: ->(s, t) { pk.to_stringio(s, t) }, pq: ->(s) { pr.to_stringio(s) }, tag: ".stringio")
      matrix.call("WI", name, "append_rows(rows) to a File", :rows, parket: ->(s, t) { pk.to_file(s, t) },
                                                                    pq: ->(s) { pr.to_file(s) }, tag: ".file")
    end

    # WP: what `threads:` buys. parquet-ruby has no such option.
    [["WR", :rows, ->(s, t) { pk.rows(s, t) }, "append_rows(rows)"],
     ["WC", :batches, ->(s, t) { pk.batches(s, t) }, "append_batch(columns)"]].each do |kind, form, call, what|
      [spec.call(kind, "base", "like", "snappy"), spec.call(kind, "base", "default")].each do |write|
        run = write.run == "like" ? "snappy" : "default"
        [0, 1, 4, 8].each do |count|
          add.call("WP.#{kind}.base.#{run}.t#{count}", write,
                   "#{what}, #{run == 'snappy' ? 'snappy' : "each gem's defaults"}, threads: #{count}",
                   parket: call.call(write, count), pq_from: "#{kind}.base.snappy", input: inputs[[form, "base"]],
                   threads: count, floors: floors.call(write, count))
        end
      end
    end

    # WB: the write beside one Ruby thread that never yields. The time is
    # the write's; the worker's `--spin` pass says what the other thread
    # lost to it.
    [["WR", "pay500k", :rows, ->(s) { pk.rows(s) }, ->(s) { pr.rows(s) }, "append_rows(rows)"],
     ["WC", "base", :batches, ->(s) { pk.batches(s) }, ->(s) { pr.batches(s) }, "append_batch(columns)"],
     ["WT", "numeric20m", nil, ->(s) { pk.buffers(s) }, ->(s) { pr.batches(s) }, "append_batch(buffers)"]
    ].each do |kind, name, form, parket, other, what|
      shape = data.shape(name)
      packed = { "parket" => ->(directory) { pk.packed(shape, directory) },
                 "parquet-ruby" => inputs[[:batches, name]] }
      input = form ? inputs[[form, name]] : packed
      like = spec.call(kind, name, "like", "snappy")
      default = spec.call(kind, name, "default")
      add.call("WB.#{kind}.#{name}.snappy", like, "#{what}, snappy, beside a busy thread", parket: parket.call(like),
               pq: other.call(like), input: input, contended: true, floors: floors.call(like))
      add.call("WB.#{kind}.#{name}.default", default, "#{what}, each gem's defaults, beside a busy thread",
               parket: parket.call(default), pq_from: "WB.#{kind}.#{name}.snappy", input: input, contended: true,
               floors: floors.call(default))
    end

    # The payments again under bigdecimal 3: parket reads a BigDecimal by
    # another route there (benchmark/Gemfile.bigdecimal3), and parquet-ruby
    # runs in the same bundle so that the two are compared on one library.
    # The conversion-only runs too: what the route itself costs.
    {
      "WR" => [:rows, ->(s, t) { pk.rows(s, t) }, ->(s) { pr.rows(s) }, "append_rows(rows)"],
      "WC" => [:batches, ->(s, t) { pk.batches(s, t) }, ->(s) { pr.batches(s) }, "append_batch(columns)"],
      "WA" => [:rows, ->(s, t) { pk.each_row(s, t) }, nil, "rows.each { |row| w << row }"]
    }.each do |kind, (form, parket, other, what)|
      like = spec.call(kind, "pay500k", "like", "snappy")
      add.call("#{kind}.pay500k.snappy.bd3", like, "#{what}, snappy, bigdecimal 3", parket: parket.call(like, nil),
               pq: other&.call(like), pq_from: ("WR.pay500k.snappy.bd3" unless other), input: inputs[[form, "pay500k"]],
               floors: floors.call(like), bundle: "bigdecimal3")
      conversion.call("#{kind}.pay500k.conv.bd3", like, "#{what}, bigdecimal 3", parket.call(like, nil),
                      inputs[[form, "pay500k"]], bundle: "bigdecimal3")
    end
    like = spec.call("WS", "pay500k", "like", "snappy")
    add.call("WS.pay500k.snappy.bd3", like, "500000.times { |i| w << row(i) }, snappy, bigdecimal 3",
             parket: pk.stream(like), pq: pr.stream(like), ruby: RubyWrites.loop(like), floors: floors.call(like),
             bundle: "bigdecimal3")

    link_write_cases(cases)
    cases.freeze
  end

  # The parts of a case id that say how a call is run and not what it is:
  # "WR.base.snappy.t0" is a run of "WR.base", and "WP.WR.base.default.t4"
  # one too.
  RUN_PARTS = /\A(snappy|zstd|none|default|bd3|s10k|pq8m|slow|t\d+|x\d+)\z/

  # The processes of the probe pass of a case whose memory or whose
  # longest stall a gate holds. The peak of one write of one file moved by
  # 5 MB over ten processes, which is a third of what the write itself
  # holds: the report takes the median of the peaks, and the longest of
  # the stalls.
  PROBES = 5

  # Whether a gate holds the probe pass of +kase+: the memory of a stream
  # and of the files that grow (G7), with the cases those are compared
  # with, and the ticker beside twenty million rows of buffers (G6).
  def self.probed?(kase, bases)
    write = kase.write
    return false if write.conversion || kase.contended

    write.kind == "WS" || write.scale || write.sink_delay || bases.include?(kase.id) ||
      (write.kind == "WT" && write.shape == "numeric20m")
  end

  # Names, in each case, the cases its ratios take a time from: the
  # conversion-only run of its call and data, and for a stream the loop
  # that builds its rows and that loop behind an Enumerator.
  def self.link_write_cases(cases)
    ids = cases.to_h { |kase| [kase.id, kase] }
    bases = cases.filter_map { |kase| kase.write.base }
    cases.each do |kase|
      kase.write = kase.write.dup.tap { |write| write.probes = PROBES } if probed?(kase, bases)
      next if kase.write.conversion

      parts = kase.id.split(".")
      parts.shift if %w[WP WB].include?(parts.first)
      parts.pop while parts.size > 2 && parts.last.match?(RUN_PARTS)
      # A write to an IO converts as the write of the same rows to a path.
      conv = kase.write.kind == "WI" ? "WR.#{parts[1]}.conv" : "#{parts.join('.')}.conv"
      # A decimal is read by another route under bigdecimal 3, so a case
      # of that bundle is set against the conversion of that bundle, and
      # against no loop of the other.
      conv += ".bd3" if kase.bundle
      enum = "WS.#{parts[1]}.enum"
      kase.write = kase.write.dup.tap do |write|
        write.conv = conv if kase.scans.key?("parket") && ids.key?(conv)
        # Of a write, and not of a case that is one of the loops itself.
        next unless write.kind == "WS" && kase.scans.keys != %w[ruby]

        write.enum = enum if ids.key?(enum) && !kase.bundle
        # The loop of a stream: the case's own, or the one of the case
        # that runs the same loop.
        write.loop = [kase.id, write.base, "WS.#{parts[1]}.default.x#{write.scale}",
                      "WS.#{parts[1]}.snappy"].compact.find { |id| ids[id]&.scans&.key?("ruby") }
        write.loop = nil if kase.bundle && write.loop != kase.id
      end
    end
  end
end
