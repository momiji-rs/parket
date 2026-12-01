# frozen_string_literal: true

require "test_helper"
require "interop_helper"
require "payments"
require "raw_footer"
require "fileutils"
require "stringio"
require "tmpdir"

# Issue #1, the reason there is a writer, as its acceptance criterion
# puts it: a Ruby process writes a month of payments (`id` int64,
# `user_id` int32, `state` string, `amount` decimal(12, 2), `currency`
# string, `paid_at` timestamp(us, UTC)) to a file that DuckDB reads with
# identical values and types, and that DuckDB can prune by `paid_at`
# statistics.
#
# Here an export of the kind the issue describes: payments split by
# month in a hive layout, `payments/month=2026-03/part0.parquet`, each
# month streamed in batches by a job that never holds it, with what the
# writer does unless it is told otherwise. The month of March is 267,840
# payments in the order they were paid, in three row groups. A job under
# Rails writes one of the months, whose times are
# ActiveSupport::TimeWithZone; one is written to a path and one to an IO.
#
# Then DuckDB and pyarrow read the export, and have to find the types of
# the issue and every value that was given, to the cent and to the
# microsecond; and DuckDB has to answer for one day of `paid_at` from
# the one row group of the one file that has it. That it reads no other
# is shown twice: by the numbers of its own profile, and by an export in
# which every other row group is overwritten with bytes that no reader
# could make anything of.
#
# What the rows are is in test/payments.rb, worked out from the number
# of each payment and never from the objects that are written.
class WriteAcceptanceTest < Minitest::Test
  include InteropHelper

  MARCH = Payments::MONTHS.fetch("2026-03")
  PAYMENTS = File.expand_path("payments.rb", __dir__)
  MIB = 1 << 20

  # What DuckDB and pyarrow call the six columns.
  DUCKDB_TYPES = { "id" => "BIGINT", "user_id" => "INTEGER", "state" => "VARCHAR", "amount" => "DECIMAL(12,2)", "currency" => "VARCHAR",
                   "paid_at" => "TIMESTAMP WITH TIME ZONE" }.freeze
  PYARROW_TYPES = { "id" => "int64", "user_id" => "int32", "state" => "string", "amount" => "decimal128(12, 2)", "currency" => "string",
                    "paid_at" => "timestamp[us, tz=UTC]" }.freeze

  # The seventeenth of March, in DuckDB's words: its session is not in
  # UTC, so the literals say which instant they mean. Its payments are
  # all in the second row group. Those of the sixteenth are in the first
  # and in the second.
  ONE_DAY = "paid_at >= TIMESTAMPTZ '2026-03-17 00:00:00+00' AND paid_at < TIMESTAMPTZ '2026-03-18 00:00:00+00'"
  DAY_ACROSS = "paid_at >= TIMESTAMPTZ '2026-03-16 00:00:00+00' AND paid_at < TIMESTAMPTZ '2026-03-17 00:00:00+00'"
  THAT_MONTH = "month = '2026-03'"

  def setup
    @dir = Dir.mktmpdir("parket-write")
    @root = File.join(@dir, "payments")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  def part(root, month)
    File.join(root, "month=#{month.name}", "part0.parquet")
  end

  # What a job does for one month: opens the file, appends the payments a
  # batch at a time as they come from the database, and says how far it
  # got in the metadata, which it knows at the last batch.
  def export(destination, month, **options)
    Parket.write(destination, schema: Payments::SCHEMA, metadata: { "export_version" => "3" }, **options) do |w|
      Payments.batches(month) { |rows| w.append_rows(rows) }
      w.metadata["watermark"] = Payments.watermark(month)
    end
  end

  # ARGV: test/payments.rb, the file, the month. The job as it runs under
  # Rails, where a time of a model is an ActiveSupport::TimeWithZone, in
  # the zone of the application or of the user by turns. ActiveSupport is
  # loaded in a process of its own: it changes what Date and Time do for
  # every test of the run.
  RAILS_JOB = <<~'RUBY'
    require "active_support"
    require "active_support/time"
    require "parket"
    require ARGV[0]

    month = Payments::MONTHS.fetch(ARGV[2])
    zones = ["Asia/Taipei", "America/New_York", "UTC"].map { |name| ActiveSupport::TimeZone[name] }
    zoned = ->(micros) { zones[micros % 3].at(micros / 1_000_000, micros % 1_000_000, :usec) }
    classes = {}
    file = Parket.write(ARGV[1], schema: Payments::SCHEMA, metadata: { "export_version" => "3" }) do |w|
      Payments.batches(month, time: zoned) do |rows|
        rows.each { |row| classes[row[5].class.name] = true }
        w.append_rows(rows)
      end
      w.metadata["watermark"] = Payments.watermark(month)
    end
    puts classes.keys.join(","), file.num_rows
  RUBY

  # The export: February by the job under Rails, March to a path, and
  # April row by row to a File that the job opened under another name
  # and moves into place when the writer has closed it. Returns the
  # WrittenFile of March.
  def write_export
    Payments::MONTHS.each_value { |month| FileUtils.mkdir_p(File.dirname(part(@root, month))) }
    february, april = Payments::MONTHS.values_at("2026-02", "2026-04")
    output, status = run_ruby(RAILS_JOB, PAYMENTS, part(@root, february), february.name)

    assert_predicate status, :success?, output
    assert_equal ["ActiveSupport::TimeWithZone", february.rows.to_s], output.lines(chomp: true)
    march = export(part(@root, MARCH), MARCH)
    staged = File.join(@dir, "april.partial")
    File.open(staged, "wb") do |io|
      file = Parket.write(io, schema: Payments::SCHEMA, metadata: { "export_version" => "3" }) do |w|
        Payments.batches(april, size: 1000) { |rows| rows.each { |row| w << row } }
        w.metadata["watermark"] = Payments.watermark(april)
      end

      assert_nil file.path
    end
    File.rename(staged, part(@root, april))
    # Nothing beside the three files: a file that is being written has
    # another name, and is gone when it is done.
    assert_equal %w[month=2026-02/part0.parquet month=2026-03/part0.parquet month=2026-04/part0.parquet],
                 Dir.glob("**/*", File::FNM_DOTMATCH, base: @root).reject { |name| File.directory?(File.join(@root, name)) }.sort
    march
  end

  # A copy of the export in which every row group but +kept+, a row group
  # of March, is overwritten: its pages and their headers are bytes of
  # 0xFF from the first to the last. The footers are whole, so every file
  # still says what it has and where. A reader that goes into such a row
  # group finds no page.
  def poisoned_export(kept)
    root = File.join(@dir, "poisoned")
    Payments::MONTHS.each_value do |month|
      bytes = File.binread(part(@root, month))
      RawFooter.read(bytes).row_groups.each_with_index do |chunks, group|
        next if month == MARCH && group == kept

        chunks.each { |chunk| bytes[chunk.range] = "\xFF".b * chunk.range.size }
      end
      FileUtils.mkdir_p(File.dirname(part(root, month)))
      File.binwrite(part(root, month), bytes)
    end
    root
  end

  def test_a_month_of_payments_reads_in_duckdb_and_is_pruned_by_paid_at
    file = write_export
    groups = [131_072, 131_072, 5696]

    # What the issue asks of the file itself: one statistic per row group
    # to prune by, and the metadata of the export.
    assert_equal [MARCH.rows, 3, groups], [file.num_rows, file.num_row_groups, file.row_groups.map(&:num_rows)]
    assert_equal part(@root, MARCH), file.path
    assert_equal({ "export_version" => "3", "watermark" => "2026-03-31T23:59:50.017041Z" }, file.metadata)
    firsts = [0, 131_072, 262_144]
    bounds = firsts.zip(groups).map { |first, rows| [Payments.micros(MARCH, first), Payments.micros(MARCH, first + rows - 1)] }

    assert_equal(bounds, file.row_groups.map { |group| group["paid_at"].statistics.then { |found| [found.min, found.max] } }
                             .map { |pair| pair.map { |time| (time.to_i * 1_000_000) + time.usec } })
    Parket.open(file.path) do |f|
      assert_equal Payments.row(MARCH, 138_240), f.each_row(as: :array, offset: 138_240, limit: 1).first
      # The amounts to the cent, and the moments to the microsecond.
      assert_equal Payments.rendered(MARCH)[3], f.column("amount").to_a.map { |amount| amount && InteropHelper.decimal_text(amount, 2) }
      assert_equal Payments.rendered(MARCH)[5], f.column("paid_at").to_buffer.to_a
    end

    day = MARCH.day(16)
    across = MARCH.day(15)
    poisoned = poisoned_export(1)
    document = interop_document(
      { path: file.path, limit: 0, where: [ONE_DAY, DAY_ACROSS, "id > 0"] },
      { path: part(poisoned, MARCH), limit: 0, where: [ONE_DAY] },
      { path: part(poisoned, MARCH), limit: 0, where: [DAY_ACROSS] },
      { path: part(poisoned, MARCH), offset: day.begin, limit: day.size },
      datasets: [{ path: @root, where: ["#{THAT_MONTH} AND #{ONE_DAY}", ONE_DAY, THAT_MONTH] },
                 { path: poisoned, limit: 0, where: ["#{THAT_MONTH} AND #{ONE_DAY}", ONE_DAY] },
                 { path: poisoned, limit: 0, where: [THAT_MONTH] }]
    )
    sound, kept, lost, by_position = document.fetch("files")
    export, damaged, unreadable = document.fetch("datasets")

    # --- the file of the month ---
    duckdb, pyarrow = sound.values_at("duckdb", "pyarrow")

    assert_equal DUCKDB_TYPES, InteropHelper.types(duckdb)
    assert_equal PYARROW_TYPES, InteropHelper.types(pyarrow)
    [duckdb, pyarrow].each do |engine|
      assert_equal({ "id" => false, "user_id" => false, "state" => true, "amount" => true, "currency" => true, "paid_at" => true },
                   InteropHelper.nullability(engine))
      assert_equal [MARCH.rows, 3, file.metadata], engine.values_at("num_rows", "num_row_groups", "metadata")
      assert_equal groups, engine.fetch("row_groups").map { |group| group.fetch("num_rows") }
      # The statistics to prune by, as each engine has them.
      assert_equal bounds, engine.fetch("row_groups").map { |group| group.fetch("columns").last.values_at("min", "max") }
      assert_equal [0, 0, 0], engine.fetch("row_groups").map { |group| group.fetch("columns").last.fetch("null_count") }
    end

    # One day of the month is in one of its three row groups, and DuckDB
    # reads no other; a day that two row groups share takes those two;
    # and what the statistics do not decide takes all three.
    one, two, all = duckdb.fetch("prune")

    assert_equal [ONE_DAY, 3, 1, day.to_a, "TABLE_SCAN"], one.values_at("where", "row_groups_total", "row_groups_scanned", "row_numbers", "plan")
    assert_operator one.fetch("row_groups_scanned"), :<, one.fetch("row_groups_total")
    assert_equal [1, 1], [day.begin / 131_072, (day.end - 1) / 131_072]
    assert_equal [2, across.to_a], two.values_at("row_groups_scanned", "row_numbers")
    assert_equal [0, 1], [across.begin / 131_072, (across.end - 1) / 131_072]
    assert_equal [3, MARCH.rows], all.values_at("row_groups_scanned", "rows_matched")
    # It scanned the rows of the day and no more, where a scan of the
    # month scans them all, and read fewer bytes of the file for it.
    assert_equal [8640, MARCH.rows], [one, all].map { |pruned| pruned.fetch("rows_scanned") }
    assert_operator one.fetch("bytes_read"), :<, all.fetch("bytes_read")

    # The same from the file whose other two row groups are no more: the
    # day is read as before, so nothing of them was. The day that needs
    # one of them cannot be read, which is what says they are gone;
    # DuckDB fails on it, in the words it has for bytes that are no page.
    assert_equal [1, day.to_a], kept.fetch("duckdb").fetch("prune")[0].values_at("row_groups_scanned", "row_numbers")
    refute_empty lost.fetch("duckdb").fetch("error")
    # Asked for the payments of the day by their place in the file, both
    # engines go to the row group they are in, and find them there.
    assert_equal Payments.rendered(MARCH, day), by_position.fetch("pyarrow").fetch("values")
    assert_equal Payments.rendered(MARCH, day), by_position.fetch("duckdb").fetch("values")

    # --- the export, as one table ---
    months = Payments::MONTHS.values
    rows = months.sum(&:rows)
    rendered = months.map { |month| Payments.rendered(month) }.transpose.map(&:flatten) << months.flat_map { |month| [month.name] * month.rows }
    listed = months.map do |month|
      { "path" => "month=#{month.name}/part0.parquet", "num_rows" => month.rows, "num_row_groups" => month == MARCH ? 3 : 1 }
    end
    { "duckdb" => DUCKDB_TYPES.merge("month" => "VARCHAR"), "pyarrow" => PYARROW_TYPES.merge("month" => "string") }.each do |name, types|
      engine = export.fetch(name)

      assert_equal [listed, rows], engine.values_at("files", "num_rows"), name
      assert_equal types, InteropHelper.types(engine), name
      assert_equal [false] * 6 + [true], engine.fetch("columns").map { |column| column.fetch("partition") }, name
      # Every value of every payment, as it was given: an amount as its
      # digits, a time as its count of microseconds. February among
      # them, whose times were of another class.
      engine.fetch("columns").zip(engine.fetch("values"), rendered) do |column, found, expected|
        assert_equal expected, found, "#{column.fetch("name")} in #{name}"
      end
    end
    # And as they look, for the first payments of March.
    assert_equal [nil, "9999999999.99", "-9999999999.99", "3141.87"], Payments.rendered(MARCH, (0...4))[3]
    assert_equal [1_772_323_200_000_000, 1_772_323_210_007_919], Payments.rendered(MARCH, (0...2))[5]

    # One day, asked of the export: DuckDB opens the file of the month
    # and reads one row group of the five there are. Asked without the
    # month, it opens all three files and still reads the one row group.
    in_month, any_month, whole_month = export.fetch("duckdb").fetch("prune")
    expected = { "month=2026-03/part0.parquet" => day.to_a }

    assert_equal [1, 3, 1, 3, 5, expected], in_month.values_at("files_read", "files_total", "row_groups_scanned", "row_groups_to_scan",
                                                              "row_groups_total", "row_numbers")
    assert_equal [3, 3, 1, 5, 5, expected], any_month.values_at("files_read", "files_total", "row_groups_scanned", "row_groups_to_scan",
                                                               "row_groups_total", "row_numbers")
    assert_equal [1, 3, 3, MARCH.rows], whole_month.values_at("files_read", "files_total", "row_groups_scanned", "rows_matched")
    assert_operator in_month.fetch("bytes_read"), :<, whole_month.fetch("bytes_read")
    # The same from the export of which nothing is left but that row
    # group and the footers: neither the other months nor the other row
    # groups were read. The month as a whole is not to be had from it.
    assert_equal [expected, expected], damaged.fetch("duckdb").fetch("prune").map { |pruned| pruned.fetch("row_numbers") }
    assert_equal [1, 1], damaged.fetch("duckdb").fetch("prune").map { |pruned| pruned.fetch("row_groups_scanned") }
    refute_empty unreadable.fetch("duckdb").fetch("error")
  end

  # A month is the same file whatever it was written to, a path, a File
  # or anything with a `write`, however its rows were appended, and
  # whatever class its times came as: the file that the job under Rails
  # wrote from ActiveSupport::TimeWithZone is, byte for byte, the file
  # of the same payments as Times.
  def test_a_month_is_the_same_file_from_rails_and_to_a_path_a_file_and_an_io
    month = Payments::MONTHS.fetch("2026-02")
    rails = File.join(@dir, "rails.parquet")
    output, status = run_ruby(RAILS_JOB, PAYMENTS, rails, month.name)

    assert_predicate status, :success?, output
    path = File.join(@dir, "path.parquet")
    file = export(path, month)

    assert_equal File.binread(path), File.binread(rails), "written from ActiveSupport::TimeWithZone"
    io = StringIO.new("".b)

    assert_nil export(io, month, threads: 0).path
    assert_equal File.binread(path), io.string, "written to a StringIO"
    # Anything with a `write`: it is given binary Strings, in order.
    sink = Object.new
    taken = []
    sink.define_singleton_method(:write) do |bytes|
      taken << [bytes.encoding, bytes.bytesize]
      (@held ||= "".b) << bytes
      bytes.bytesize
    end
    export(sink, month)

    assert_equal File.binread(path), sink.instance_variable_get(:@held), "written to an object with a write"
    assert_equal [Encoding::BINARY], taken.map(&:first).uniq
    held = File.join(@dir, "file.parquet")
    File.open(held, "wb") do |target|
      Parket.write(target, schema: Payments::SCHEMA, metadata: file.metadata) do |w|
        # As columns, and with the times as the numbers they are stored as.
        Payments.batches(month, size: 4096) do |rows|
          columns = rows.transpose
          columns[5] = Parket::Buffer.for(:int64, columns[5].map { |time| (time.to_i * 1_000_000) + time.usec }.pack("q<*"))
          w.append_batch(columns)
        end
      end
    end

    assert_equal File.binread(path), File.binread(held), "written to a File, from columns"
    Parket.open(path) do |f|
      assert_equal Payments.batches(month).to_a.flatten(1), f.each_row(as: :array).to_a
      assert_equal Payments::SCHEMA.transform_keys(&:to_s).transform_values(&:to_s), f.schema.to_h
    end
  end

  # "Money; must never round through Float": an amount is a BigDecimal,
  # stored as the digits it has, and a Float is refused by name, the
  # one that prints as the amount it was meant to be as well. The cents
  # that a Float gets wrong on the way to an integer, 1.15 and 0.57 and
  # the like, are among the payments of every test here: all hundred of
  # them, compared digit for digit. What else a decimal column takes and
  # refuses is in test/write_types_test.rb.
  def test_an_amount_is_never_a_float
    path = File.join(@dir, "amounts.parquet")
    texts = %w[1.15 0.57 0.58 4.35 8.20 1.10 9999999999.99 -0.01 -9999999999.99 0.00 1005.00]

    assert_equal (0..99).to_a, (0...5000).filter_map { |index| Payments.cents(index)&.abs&.%(100) }.uniq.sort
    Parket.write(path, schema: Payments::SCHEMA) do |w|
      texts.each_with_index { |text, index| w << [index, 1, "paid", BigDecimal(text), "TWD", Time.at(index, in: "UTC")] }
      [1.15, 0.1, 10.0, Float::NAN].each do |float|
        error = assert_raises(TypeError) { w << [99, 1, "paid", float, "TWD", Time.at(0, in: "UTC")] }

        assert_kind_of Parket::RowError, error
        assert_equal "amount", error.column
        assert_match(/use BigDecimal/, error.message)
      end
    end
    Parket.open(path) do |f|
      assert_equal texts.map { |text| BigDecimal(text) }, f.column("amount").to_a
      assert_equal %i[decimal int64], [f.schema["amount"].type, f.schema["amount"].physical_type]
    end
    read, = interop_read(path)

    assert_equal [texts, texts], [read.fetch("duckdb"), read.fetch("pyarrow")].map { |engine| InteropHelper.values(engine).fetch("amount") }
  end

  # An IO that takes +room+ bytes and has no room for more.
  class Full
    attr_reader :held, :refused

    def initialize(room)
      @room = room
      @held = "".b
      @refused = 0
    end

    def write(bytes)
      fits = [@room - @held.bytesize, bytes.bytesize].min
      if fits.zero?
        @refused += 1
        raise Errno::ENOSPC
      end
      @held << bytes.byteslice(0, fits)
      fits
    end
  end

  # "`close` that raises if the footer could not be written": an IO that
  # has room for every row group of the month and for none of the
  # footer, or for all of the file but its last byte. The writer says so
  # by raising what the IO raised, from `close` or from the block form,
  # and what the IO holds is a file to no reader.
  #
  # Every other way a write can fail, a full disk under a path and under
  # a File, a failure in the middle of the rows, a process that is
  # killed, what the writer says afterwards and what it leaves behind,
  # is in test/write_failure_test.rb.
  def test_close_raises_when_the_footer_cannot_be_written
    month = Payments::MONTHS.fetch("2026-04")
    whole = StringIO.new("".b)
    export(whole, month)
    size = whole.string.bytesize
    footer = size - 8 - whole.string.unpack1("V", offset: size - 8)
    paths = { footer => "no-footer", size - 1 => "no-last-byte" }.map do |room, name|
      io = Full.new(room)
      writer = Parket.write(io, schema: Payments::SCHEMA, metadata: { "export_version" => "3" })
      Payments.batches(month) { |rows| writer.append_rows(rows) }
      writer.metadata["watermark"] = Payments.watermark(month)

      # Every payment was taken: the rows are not what fails.
      assert_equal month.rows, writer.num_rows, name
      assert_raises(Errno::ENOSPC, name) { writer.close }
      assert_predicate writer, :closed?
      assert_equal "writer failed: Errno::ENOSPC: No space left on device", assert_raises(Parket::ClosedError) { writer.close }.message
      assert_equal [whole.string.byteslice(0, room), 1], [io.held, io.refused], name
      assert_raises(Parket::FormatError, name) { Parket.open(StringIO.new(io.held)) { |f| f.num_rows } }
      # The block form raises the same, and returns no WrittenFile.
      assert_raises(Errno::ENOSPC, name) { export(Full.new(room), month) }
      File.join(@dir, "#{name}.parquet").tap { |path| File.binwrite(path, io.held) }
    end
    interop_read(paths).each do |read|
      assert_match(/No magic bytes found at end of file/, read.fetch("duckdb").fetch("error"))
      assert_match(/Parquet magic bytes not found in footer/, read.fetch("pyarrow").fetch("error"))
    end
  end

  # ARGV: test/payments.rb, the file, how many payments, and "path" or
  # "io". The job, on payments without end: it reports the most memory
  # its process ever held before the write and after it. The settings
  # are those of a writer as it ships, whatever mode the tests run in.
  STREAM = <<~RUBY
    require "parket"
    require ARGV[0]

    #{WriteHelper::PEAK_RSS}

    Parket.__send__(:_write_tuning, sink_delay: 0, queue_bytes: 8 << 20, open_groups: 0, open_bytes: 0, inline_close: true)
    month = Payments::MONTHS.fetch("2026-03")
    written = 0
    counter = Object.new
    counter.define_singleton_method(:write) { |bytes| (written += bytes.bytesize) && bytes.bytesize }
    # A batch to start with, so that what Ruby itself needs for one is
    # there before the write is measured.
    Payments.batches(month, (0...10_000)).to_a
    GC.start
    abort "no way to read the peak RSS here" unless (before = peak_rss)

    file = Parket.write(ARGV[3] == "io" ? counter : ARGV[1], schema: Payments::SCHEMA, threads: 4) do |w|
      Payments.batches(month, (0...Integer(ARGV[2]))) { |rows| w.append_rows(rows) }
    end
    puts [before, peak_rss, file.num_rows, file.num_row_groups, file.bytesize, written].join(" ")
  RUBY

  # Runs the job of STREAM for each of +runs+, [payments, "path" or
  # "io"], side by side, and returns the memory each write added.
  def added_by(runs)
    children = runs.map.with_index { |(rows, kind), index| start_ruby(STREAM, PAYMENTS, File.join(@dir, "out#{index}.parquet"), rows, kind) }
    children.zip(runs).map do |child, (rows, kind)|
      output, status = finish_ruby(child)
      skip output.strip if output.include?("no way to read the peak RSS")

      assert_predicate status, :success?, "#{rows} to a #{kind}: #{output}"
      before, after, written, groups, bytes, taken = output.split.map(&:to_i)

      assert_equal [rows, (rows / 131_072.0).ceil], [written, groups], kind
      assert_equal bytes, taken if kind == "io"
      after - before
    end
  end

  # "Memory bounded by the row group being built, not the file": a job
  # that streams half a year of payments, 1.6 million of them, holds
  # what a job that streams a month holds, to a path and to an IO. The
  # values of half a year are some 70 MB as they are appended, and a
  # writer that held on to them would add as much; it adds a few row
  # groups of them, which are 6 MB each.
  #
  # The rule, and row groups as large as they may be, are in
  # test/write_memory_test.rb. As there, a write that adds more than it
  # may is measured again, and the least counts: what the allocator of a
  # process keeps of what was given back differs from run to run.
  def test_a_job_that_streams_payments_holds_a_few_row_groups_and_not_the_file
    limit = 56 * MIB
    half_year = 6 * MARCH.rows
    month, months, month_io, months_io = added_by([[MARCH.rows, "path"], [half_year, "path"], [MARCH.rows, "io"], [half_year, "io"]])
    { "path" => months, "io" => months_io }.each do |kind, added|
      2.times do
        break if added <= limit

        added = [added, added_by([[half_year, kind]])[0]].min
      end

      assert_operator added, :<=, limit,
                      "to a #{kind}: #{added / MIB} MiB for half a year, #{(kind == "path" ? month : month_io) / MIB} for a month"
    end
  end
end
