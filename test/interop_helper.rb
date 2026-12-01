# frozen_string_literal: true

require "bigdecimal"
require "date"
require "json"
require "open3"

# The Ruby side of the interop tests: runs test/interop/read.py under uv,
# with DuckDB and pyarrow pinned, on the files a test names, and hands back
# what each engine read, as the parsed JSON that the script documents.
#
#   require "interop_helper"
#
#   class WriteInteropTest < Minitest::Test
#     include InteropHelper
#
#     def test_payments
#       payments, events = interop_read(payments_path, { path: events_path, limit: 100 })
#       assert_equal({ "id" => "BIGINT", "amount" => "DECIMAL(12,2)" }, InteropHelper.types(payments["duckdb"]))
#     end
#   end
#
# One call is one Python process, whatever the number of files. Starting
# it and loading both engines took 0.14 s where this was measured (an M2
# Max), a file of a thousand rows 0.03 s more, and all forty fixtures in
# one call 0.35 s, against 6 s for a call each. So a test, or a test class,
# collects its files and reads them in one call. A large file stays cheap
# with limit:, which reads only the row groups the rows are in.
#
# Nothing is kept between calls: a file that was rewritten is read again.
# The one thing remembered for the length of the process is that uv could
# not start Python with the engines, so that the tests of a run do not
# each wait for the same failure.
#
# Without uv the tests that call interop_read skip, and say so. With
# PARKET_INTEROP=require in the environment they fail instead: that is
# what `rake test:interop` and the interop job of CI set, so that a
# machine that was meant to run them cannot pass by not running them.
#
# `rake test` does not load this file by itself: its name does not end in
# _test.rb. A test requires it.
module InteropHelper
  ROOT = File.expand_path("..", __dir__)
  SCRIPT = File.join(__dir__, "interop", "read.py")

  # The engines, pinned: another release may print a type another way, or
  # report other profile fields, and the tests assert on both.
  PYTHON_VERSION = "3.12"
  DUCKDB_VERSION = "2.0.1"

  # The pin of the pyarrow fixtures, read from the rake file that holds it,
  # so that the files under test/fixtures/pyarrow and the reader here are
  # one pyarrow. A rake file cannot be required from a test.
  PYARROW_VERSION = begin
    pin = File.join(ROOT, "rakelib", "fixtures.rake")
    File.read(pin)[/^\s*PYARROW_VERSION = "(\d+(?:\.\d+)+)"$/, 1] or raise "no PYARROW_VERSION = \"x.y.z\" in #{pin}"
  end

  # The time zone of the DuckDB session unless a call names another. See
  # DEFAULT_TIME_ZONE in read.py for why it is not UTC.
  TIME_ZONE = "Asia/Taipei"

  # The exit statuses of read.py for a request it refuses and for a
  # failure of its own.
  SCRIPT_STATUSES = [64, 70].freeze

  # The engines cannot be run here: there is no uv, or uv could not start
  # Python with them. A test skips on this.
  class Unavailable < StandardError; end

  # The reader ran and failed, or answered something else than was asked.
  # A test fails on this.
  class Failed < StandardError; end

  UNITS = { "s" => 1_000_000_000, "ms" => 1_000_000, "us" => 1_000, "ns" => 1 }.freeze

  # What read.py prints for any NaN.
  NAN = "7ff8000000000000"

  # Field#type => the kind read.py renders such a column as.
  KINDS = {
    boolean: "boolean",
    int8: "integer", int16: "integer", int32: "integer", int64: "integer",
    uint8: "integer", uint16: "integer", uint32: "integer", uint64: "integer",
    float16: "float", float32: "float", float64: "float",
    string: "string", binary: "binary", fixed_binary: "binary", uuid: "uuid",
    date: "date", time: "time", timestamp: "timestamp", decimal: "decimal", null: "null"
  }.freeze

  # Field#type => what DuckDB and pyarrow call a column of it, for the
  # types that have no parameters. `type_names` has the rest.
  TYPE_NAMES = {
    boolean: %w[BOOLEAN bool],
    int8: %w[TINYINT int8], int16: %w[SMALLINT int16], int32: %w[INTEGER int32], int64: %w[BIGINT int64],
    uint8: %w[UTINYINT uint8], uint16: %w[USMALLINT uint16], uint32: %w[UINTEGER uint32], uint64: %w[UBIGINT uint64],
    float16: %w[FLOAT halffloat], float32: %w[FLOAT float], float64: %w[DOUBLE double],
    string: %w[VARCHAR string], binary: %w[BLOB binary], uuid: ["UUID", "extension<arrow.uuid>"],
    date: ["DATE", "date32[day]"], null: ['"NULL"', "null"]
  }.freeze

  # What Date.jd calls the first day of 1970.
  EPOCH_JD = 2_440_588
  private_constant :EPOCH_JD

  @unavailable = nil

  class << self
    # Whether a machine without the engines fails the tests that need
    # them, instead of skipping them.
    def required?
      ENV["PARKET_INTEROP"] == "require"
    end

    # The path of uv, or nil. Looked up at every call: it costs a few
    # stat calls, and a PATH that a test changed is honoured.
    def uv
      ENV.fetch("PATH", "").split(File::PATH_SEPARATOR).each do |directory|
        next if directory.empty?

        candidate = File.join(directory, "uv")
        return candidate if File.file?(candidate) && File.executable?(candidate)
      end
      nil
    end

    # The command that runs read.py, without its arguments. `python -I`:
    # isolated mode, in which neither the working directory nor PYTHON*
    # variables add to the module path.
    def command(uv = self.uv)
      [uv, "run", "--no-project", "--python", PYTHON_VERSION,
       "--with", "duckdb==#{DUCKDB_VERSION}", "--with", "pyarrow==#{PYARROW_VERSION}",
       "python", "-I", SCRIPT]
    end

    # Reads +files+ with both engines in one process and returns one Hash
    # per file, in the order given: { "path" => ..., "duckdb" => { ... },
    # "pyarrow" => { ... } }. read.py describes what is in them.
    #
    # A file is a path, or a Hash of :path and any of
    #   columns: names of top-level columns, to read only those;
    #   offset:, limit: the rows to return values of (limit: 0 for none),
    #                   as in a scan of parket's own;
    #   where:   DuckDB predicates, each answered under "prune" with the
    #            row groups a scan with it read and the rows it matched.
    #
    # An engine that cannot read a file answers { "error" => "..." } for
    # it, and the others are still read.
    #
    # Raises Unavailable where the engines cannot be run and Failed where
    # the reader itself fails.
    def read(*files, time_zone: TIME_ZONE)
      document(*files, time_zone:).fetch("files")
    end

    # What read.py printed, whole: "versions" and "time_zone" beside
    # "files", and "datasets".
    #
    # +datasets+ are directories of files in the hive layout
    # (`payments/month=2026-03/part0.parquet`), each read as one table
    # whose last columns are the keys of the directory names: a path, or
    # a Hash of :path and any of columns:, limit: and where:, which mean
    # what they mean for a file. They are answered under "datasets", one
    # Hash per directory in the order given; read.py describes them.
    def document(*files, time_zone: TIME_ZONE, datasets: [])
      raise Unavailable, @unavailable if @unavailable

      uv = self.uv or raise Unavailable, "uv is not on the PATH"
      requests = files.flatten(1).map { |file| request(file) }
      directories = datasets.map { |dataset| request(dataset, %i[path columns limit where]) }
      # ASCII only, so that no locale has a say in how Python decodes it.
      input = JSON.generate({ time_zone:, files: requests, datasets: directories }, ascii_only: true)
      output, errors, status = Open3.capture3(*command(uv), "--request", "-", stdin_data: input)
      parsed = parse(output, errors, status)
      check_versions(parsed)
      check_paths(parsed, "files", requests)
      check_paths(parsed, "datasets", directories)
      parsed
    end

    # { column name => the engine's type } of one engine's answer for a
    # file, in file order.
    def types(engine)
      columns(engine).to_h { |column| [column.fetch("name"), column.fetch("type")] }
    end

    # { column name => true or false }.
    def nullability(engine)
      columns(engine).to_h { |column| [column.fetch("name"), column.fetch("nullable")] }
    end

    # { column name => its values }, as read.py renders them. A file with
    # two columns of one name keeps one of them here (pyarrow reports the
    # name twice, DuckDB renames the second): read engine["values"] by
    # position for such a file.
    def values(engine)
      columns(engine).map { |column| column.fetch("name") }.zip(engine.fetch("values")).to_h
    end

    # { column name => its description }: "type", "nullable", "kind" and,
    # for times and timestamps, "unit".
    def described(engine)
      columns(engine).to_h { |column| [column.fetch("name"), column] }
    end

    # What the engines call a column of the Parket::Field +field+, as
    # they print it: [DuckDB's type, pyarrow's]. For the flat types, which
    # are the ones the writer has.
    #
    # DuckDB reads milliseconds as microseconds, so its TIME and TIMESTAMP
    # stand for both units; it has types of their own for nanoseconds.
    def type_names(field)
      case field.type
      when :fixed_binary then ["BLOB", "fixed_size_binary[#{field.length}]"]
      when :decimal
        ["DECIMAL(#{field.precision},#{field.scale})",
         "decimal#{field.precision > 38 ? 256 : 128}(#{field.precision}, #{field.scale})"]
      when :time
        [field.unit == :ns ? "TIME_NS" : "TIME", "time#{field.unit == :ms ? 32 : 64}[#{field.unit}]"]
      when :timestamp
        nanoseconds = field.unit == :ns
        if field.utc
          [nanoseconds ? "TIMESTAMPTZ_NS" : "TIMESTAMP WITH TIME ZONE", "timestamp[#{field.unit}, tz=UTC]"]
        else
          [nanoseconds ? "TIMESTAMP_NS" : "TIMESTAMP", "timestamp[#{field.unit}]"]
        end
      else
        TYPE_NAMES.fetch(field.type) { raise ArgumentError, "the engines have no one name for a column of type #{field}" }
      end
    end

    # What an engine has to report for +values+, the cells of a column
    # whose Parket::Field is +field+, given how the engine describes the
    # column (+column+, one of `described`): the rendering of read.py,
    # computed here from the Ruby objects.
    #
    # The values are what parket's reader returns for such a column, which
    # is also what its writer takes: Integer nanoseconds for a time of
    # day, a Time for a timestamp (for a column without a zone, the
    # wall-clock reading under a UTC label), a Date, a BigDecimal, the 36
    # characters of a UUID.
    #
    # Nothing is rounded to fit. A value that the engine's unit cannot
    # hold, or an engine that renders the column as another kind than
    # parket's type implies, raises ArgumentError: such a difference is
    # for the test to name, not for this method to absorb.
    def expected(values, field, column)
      kind = KINDS.fetch(field.type) { raise ArgumentError, "no rendering for a column of type #{field}" }
      unless column.fetch("kind") == kind
        raise ArgumentError, "column #{field.name.inspect} (#{field}) is a #{kind} to parket and " \
                             "#{column.fetch("kind").inspect} (#{column.fetch("type")}) to the engine"
      end

      values.map { |value| value.nil? ? nil : render(value, kind, field, column) }
    end

    # The 16 hexadecimal digits read.py prints for a Float.
    def float_hex(value)
      raise TypeError, "expected a Float, got #{value.class}" unless value.is_a?(Float)

      value.nan? ? NAN : [value].pack("G").unpack1("H*")
    end

    # The Float that 16 hexadecimal digits stand for.
    def float(hex)
      [hex].pack("H*").unpack1("G")
    end

    # Lowercase hexadecimal of the bytes of a String.
    def hex(bytes)
      bytes.unpack1("H*")
    end

    # Days since 1970-01-01, by the day number alone: no calendar and no
    # time zone come into it.
    def days(date)
      raise TypeError, "expected a Date, got #{date.class}" unless date.is_a?(Date)

      date.jd - EPOCH_JD
    end

    # A Time as a count of +unit+ ("s", "ms", "us", "ns") since the epoch.
    # ArgumentError if the Time has digits below the unit.
    def count(time, unit)
      raise TypeError, "expected a Time, got #{time.class}" unless time.is_a?(Time)

      rescale((time.to_i * 1_000_000_000) + time.nsec, "ns", unit)
    end

    # An Integer count of the unit +from+ as a count of the unit +to+.
    # ArgumentError if that is not a whole number.
    def rescale(count, from, to)
      raise TypeError, "expected an Integer, got #{count.class}" unless count.is_a?(Integer)

      scaled, rest = (count * UNITS.fetch(from)).divmod(UNITS.fetch(to))
      raise ArgumentError, "#{count} #{from} is not a whole number of #{to}" unless rest.zero?

      scaled
    end

    # A BigDecimal or an Integer in plain notation with exactly +scale+
    # digits after the point, as read.py prints a decimal. By integer
    # arithmetic on the digits of the BigDecimal: nothing here can round.
    # ArgumentError if the value has more digits after the point.
    def decimal_text(value, scale)
      unscaled = unscaled(value, scale)
      digits = unscaled.abs.to_s.rjust(scale + 1, "0")
      sign = unscaled.negative? ? "-" : ""
      scale.zero? ? "#{sign}#{digits}" : "#{sign}#{digits[0...-scale]}.#{digits[-scale..]}"
    end

    private

    def request(file, known = %i[path columns offset limit where])
      case file
      when String then { path: file }
      when Hash
        unknown = file.keys - known
        raise ArgumentError, "a file is a path or { #{known.join(":, ")}: }, got #{unknown.inspect} as well" if unknown.any?
        raise ArgumentError, "a file needs a path: #{file.inspect}" unless file[:path]

        file.compact.merge(path: file[:path].to_s)
      else
        raise ArgumentError, "a file is a path or a Hash, got #{file.class}" unless file.respond_to?(:to_path)

        { path: file.to_path }
      end
    end

    def parse(output, errors, status)
      if status.success?
        begin
          return JSON.parse(output)
        rescue JSON::ParserError => e
          raise Failed, "test/interop/read.py printed something else than JSON (#{e.message[0, 200]})"
        end
      end
      if SCRIPT_STATUSES.include?(status.exitstatus) || status.signaled? || !output.empty?
        raise Failed, "test/interop/read.py failed (#{status}):\n#{errors}"
      end

      # Python did not get as far as the script: uv could not find or
      # fetch the interpreter or an engine (no network, no wheel for
      # this platform). Remembered, so that the tests of a run do not
      # each wait for the same failure.
      @unavailable = "uv could not start Python #{PYTHON_VERSION} with duckdb #{DUCKDB_VERSION} and " \
                     "pyarrow #{PYARROW_VERSION} (#{status}):\n#{errors.strip}"
      raise Unavailable, @unavailable
    end

    def check_versions(document)
      versions = document.fetch("versions")
      pinned = { "duckdb" => DUCKDB_VERSION, "pyarrow" => PYARROW_VERSION }
      return if versions.slice(*pinned.keys) == pinned && versions.fetch("python").start_with?("#{PYTHON_VERSION}.")

      raise Failed, "the engines are pinned to #{pinned} on Python #{PYTHON_VERSION}, and read.py ran #{versions}"
    end

    def check_paths(document, kind, requests)
      paths = document.fetch(kind).map { |file| file.fetch("path") }
      return if paths == requests.map { |request| request[:path] }

      raise Failed, "read.py answered for the #{kind} #{paths.inspect}"
    end

    def columns(engine)
      raise Failed, "the engine could not read the file: #{engine["error"]}" if engine["error"]

      engine.fetch("columns")
    end

    def render(value, kind, field, column)
      case kind
      when "boolean", "integer", "string", "uuid" then value
      when "float" then float_hex(value)
      when "binary" then hex(value)
      when "date" then days(value)
      when "time" then rescale(value, "ns", column.fetch("unit"))
      when "timestamp" then count(value, column.fetch("unit"))
      when "decimal" then decimal_text(value, field.scale)
      end
    end

    # The Integer that +value+ is at +scale+: 1.5 at scale 2 is 150.
    def unscaled(value, scale)
      return value * (10**scale) if value.is_a?(Integer)
      raise TypeError, "expected a BigDecimal or an Integer, got #{value.class}" unless value.is_a?(BigDecimal)
      raise ArgumentError, "#{value} has no digits" unless value.finite?

      # BigDecimal#split: the value is 0.<digits> * 10**exponent.
      sign, digits, _base, exponent = value.split
      shift = exponent - digits.size + scale
      magnitude = digits.to_i
      if shift.negative?
        magnitude, rest = magnitude.divmod(10**-shift)
        raise ArgumentError, "#{value.to_s("F")} has more than #{scale} digits after the point" unless rest.zero?
      else
        magnitude *= 10**shift
      end
      sign * magnitude
    end
  end

  # InteropHelper.read for a test: skips the test where the engines cannot
  # be run, or fails it if PARKET_INTEROP=require.
  def interop_read(*files, time_zone: TIME_ZONE)
    interop_document(*files, time_zone:).fetch("files")
  end

  # InteropHelper.document for a test, in the same way: for one that has
  # datasets read, beside its files or instead of them.
  def interop_document(*files, time_zone: TIME_ZONE, datasets: [])
    InteropHelper.document(*files, time_zone:, datasets:)
  rescue Unavailable => e
    message = "#{e.message}: DuckDB and pyarrow run under uv (https://docs.astral.sh/uv/)"
    flunk "#{message}, and PARKET_INTEROP=require says they have to" if InteropHelper.required?

    skip "#{message}; set PARKET_INTEROP=require to fail instead of skipping"
  end
end
