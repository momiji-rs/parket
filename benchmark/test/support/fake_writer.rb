# frozen_string_literal: true

# Loaded into the workers through RUBYOPT by write_run_test.rb: a stand-in
# for `Parket.write` that hands the rows it is given to parquet-ruby. With it
# the parket side of the write harness (the layout pass, the floor that
# copies parket's file, the check, the ratios) runs before the writer
# exists, and keeps being tested apart from the writer once it does: these
# tests are about the harness, so the stand-in replaces a real `Parket.write`
# as well.
#
# FAKE_WRITER_CORRUPT=1 changes one cell of every file it writes, which the
# check pass has to catch.

begin
  require "parket"
rescue LoadError
  # The orchestrator's own process has no lib/ on its load path, and
  # nothing to stand in for.
end

if defined?(Parket)
  module FakeWriter
    CODECS = { snappy: "snappy", zstd: "zstd", uncompressed: "none" }.freeze
    Columns = Struct.new(:columns)

    # Collects the rows of every append shape of the specification.
    class Writer
      attr_reader :rows

      def initialize(names)
        @names = names
        @rows = []
      end

      def <<(row)
        @rows << values(row)
        self
      end

      def append_rows(rows)
        rows.each { |row| @rows << values(row) }
        self
      end

      def append_batch(columns)
        columns = @names.map { |name| columns.fetch(name) { columns.fetch(name.to_sym) } } if columns.is_a?(Hash)
        raise ArgumentError, "#{columns.size} columns for #{@names.size}" unless columns.size == @names.size

        arrays = columns.map { |column| column.is_a?(Array) ? column : Bench.logical(column) }
        @rows.concat(arrays.transpose)
        self
      end

      private

      def values(row)
        return row if row.is_a?(Array)

        @names.map { |name| row.fetch(name) { row[name.to_sym] } }
      end
    end

    # The options a like run pins are parquet-ruby's fixed behaviour, so
    # the stand-in honours them by ignoring them.
    def write(destination, schema:, compression: :zstd, **_options)
      names = schema.keys.map(&:to_s)
      writer = Writer.new(names)
      yield writer
      # A conversion-only run takes the rows and leaves no file.
      return nil if @encode == false

      require "parquet"
      rows = writer.rows
      rows = [[rows[0][0].succ, *rows[0][1..]], *rows[1..]] if ENV["FAKE_WRITER_CORRUPT"] && !rows.empty?
      shape = Columns.new(schema.map { |name, type| [name.to_s, type.to_s] })
      Parquet.write_rows(rows.each, schema: Bench::ParquetRubyWrites.schema(shape), write_to: destination,
                                    compression: CODECS.fetch(compression))
      destination
    end

    def _write_tuning(encode: true)
      @encode = encode
    end
  end

  Parket.singleton_class.prepend(FakeWriter)
end
