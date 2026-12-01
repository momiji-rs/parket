# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "stringio"
require "tmpdir"

# The options of Parket.write, one table of them all: the values each
# takes, with what they do to the file as a reader finds it, and the
# values each refuses, with the class and the words of the refusal,
# before anything is created at a path, written to a File or given to an
# IO. A test holds the table to the keywords the method has, so that an
# option cannot be added without a row here.
#
# What the writer decides where it is told nothing, the encoding of each
# column chunk and where a row group ends, is in write_policy_test.rb, and
# what DuckDB and pyarrow make of the options in write_interop_test.rb.
class WriteOptionsTest < Minitest::Test
  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  SCHEMA = { id: "int64 not null", name: :string }.freeze

  # A thousand rows: ids that rise, and names that repeat every seventh
  # and are null every eleventh.
  ROWS = Array.new(1000) { |index| [index, (index % 11).zero? ? nil : "name-#{index % 7}"] }.freeze

  CODECS = "the codecs are :zstd, :snappy, :gzip, :brotli, :lz4_raw, :uncompressed"
  DICTIONARY = "dictionary must be :auto, true, false or a Hash of column name to one of them, got "
  IN_SCHEMA = 'the schema has "id", "name"'

  # Every option: the values it takes, and the calls it refuses, each as
  # the options of the call, the class of the error and its message.
  OPTIONS = {
    compression: {
      takes: [:zstd, :snappy, :gzip, :brotli, :lz4_raw, :uncompressed, "zstd", "snappy", "gzip", "brotli", "lz4_raw",
              "uncompressed"],
      refuses: [
        [{ compression: :lz4 }, ArgumentError, "compression :lz4 is not written; write :lz4_raw"],
        [{ compression: "lz4" }, ArgumentError, "compression :lz4 is not written; write :lz4_raw"],
        [{ compression: :lzo }, ArgumentError, "unknown compression :lzo; #{CODECS}"],
        [{ compression: :none }, ArgumentError, "unknown compression :none; #{CODECS}"],
        [{ compression: :ZSTD }, ArgumentError, "unknown compression :ZSTD; #{CODECS}"],
        [{ compression: "Snappy" }, ArgumentError, "unknown compression \"Snappy\"; #{CODECS}"],
        [{ compression: "" }, ArgumentError, "unknown compression \"\"; #{CODECS}"],
        [{ compression: nil }, TypeError, "compression must be a Symbol or a String, got NilClass"],
        [{ compression: false }, TypeError, "compression must be a Symbol or a String, got FalseClass"],
        [{ compression: 1 }, TypeError, "compression must be a Symbol or a String, got Integer"],
        [{ compression: [:zstd] }, TypeError, "compression must be a Symbol or a String, got Array"],
        [{ compression: { id: :zstd } }, TypeError, "compression must be a Symbol or a String, got Hash"]
      ]
    },
    compression_level: {
      takes: [nil, 1, 3, 22, -1, -131_072, 0],
      refuses: [
        [{ compression_level: 23 }, ArgumentError, "compression_level must be from -131072 to 22 for zstd, got 23"],
        [{ compression_level: -131_073 }, ArgumentError,
         "compression_level must be from -131072 to 22 for zstd, got -131073"],
        [{ compression_level: 2**31 }, ArgumentError,
         "compression_level must be from -131072 to 22 for zstd, got 2147483648"],
        [{ compression_level: 2**70 }, ArgumentError,
         "compression_level must be from -131072 to 22 for zstd, got #{2**70}"],
        [{ compression_level: -(2**70) }, ArgumentError,
         "compression_level must be from -131072 to 22 for zstd, got -#{2**70}"],
        [{ compression: :gzip, compression_level: 10 }, ArgumentError, "compression_level must be from 0 to 9 for gzip, got 10"],
        [{ compression: :gzip, compression_level: -1 }, ArgumentError, "compression_level must be from 0 to 9 for gzip, got -1"],
        [{ compression: "gzip", compression_level: 2**40 }, ArgumentError,
         "compression_level must be from 0 to 9 for gzip, got #{2**40}"],
        [{ compression: :brotli, compression_level: 12 }, ArgumentError,
         "compression_level must be from 0 to 11 for brotli, got 12"],
        [{ compression: :brotli, compression_level: -1 }, ArgumentError,
         "compression_level must be from 0 to 11 for brotli, got -1"],
        [{ compression: :snappy, compression_level: 1 }, ArgumentError, "compression_level: snappy has no levels, got 1"],
        [{ compression: :lz4_raw, compression_level: 0 }, ArgumentError, "compression_level: lz4_raw has no levels, got 0"],
        [{ compression: "uncompressed", compression_level: 5 }, ArgumentError,
         "compression_level: uncompressed has no levels, got 5"],
        [{ compression_level: "3" }, TypeError, "compression_level must be an Integer, got String"],
        [{ compression_level: 3.0 }, TypeError, "compression_level must be an Integer, got Float"],
        [{ compression_level: :max }, TypeError, "compression_level must be an Integer, got Symbol"],
        [{ compression_level: true }, TypeError, "compression_level must be an Integer, got TrueClass"],
        [{ compression: :snappy, compression_level: "1" }, TypeError, "compression_level must be an Integer, got String"]
      ]
    },
    row_group_rows: {
      takes: [1, 7, 999, 1000, 1001, 131_072, 2**40, 2**70],
      refuses: [
        [{ row_group_rows: 0 }, ArgumentError, "row_group_rows must be at least 1, got 0"],
        [{ row_group_rows: -1 }, ArgumentError, "row_group_rows must be at least 1, got -1"],
        [{ row_group_rows: -(2**70) }, ArgumentError, "row_group_rows must be at least 1, got -#{2**70}"],
        [{ row_group_rows: nil }, TypeError, "row_group_rows must be an Integer, got NilClass"],
        [{ row_group_rows: 1000.0 }, TypeError, "row_group_rows must be an Integer, got Float"],
        [{ row_group_rows: "1000" }, TypeError, "row_group_rows must be an Integer, got String"],
        [{ row_group_rows: Float::INFINITY }, TypeError, "row_group_rows must be an Integer, got Float"],
        [{ row_group_rows: 1000r }, TypeError, "row_group_rows must be an Integer, got Rational"]
      ]
    },
    row_group_bytes: {
      takes: [1, 4096, 64 << 20, 2**40, 2**70],
      refuses: [
        [{ row_group_bytes: 0 }, ArgumentError, "row_group_bytes must be at least 1, got 0"],
        [{ row_group_bytes: -1 }, ArgumentError, "row_group_bytes must be at least 1, got -1"],
        [{ row_group_bytes: nil }, TypeError, "row_group_bytes must be an Integer, got NilClass"],
        [{ row_group_bytes: 1.5 }, TypeError, "row_group_bytes must be an Integer, got Float"],
        [{ row_group_bytes: "64MB" }, TypeError, "row_group_bytes must be an Integer, got String"],
        [{ row_group_bytes: :default }, TypeError, "row_group_bytes must be an Integer, got Symbol"]
      ]
    },
    statistics: {
      takes: [true, false],
      refuses: [
        [{ statistics: nil }, TypeError, "statistics must be true or false, got NilClass"],
        [{ statistics: 1 }, TypeError, "statistics must be true or false, got Integer"],
        [{ statistics: 0 }, TypeError, "statistics must be true or false, got Integer"],
        [{ statistics: :page }, TypeError, "statistics must be true or false, got Symbol"],
        [{ statistics: :chunk }, TypeError, "statistics must be true or false, got Symbol"],
        [{ statistics: "true" }, TypeError, "statistics must be true or false, got String"],
        [{ statistics: { id: false } }, TypeError, "statistics must be true or false, got Hash"]
      ]
    },
    dictionary: {
      takes: [:auto, true, false, {}, { id: true }, { "id" => false, name: true }, { id: :auto, "name" => :auto }],
      refuses: [
        [{ dictionary: nil }, ArgumentError, "#{DICTIONARY}nil"],
        [{ dictionary: "auto" }, ArgumentError, "#{DICTIONARY}\"auto\""],
        [{ dictionary: :always }, ArgumentError, "#{DICTIONARY}:always"],
        [{ dictionary: 1 }, ArgumentError, "#{DICTIONARY}1"],
        [{ dictionary: %w[id] }, ArgumentError, "#{DICTIONARY}[\"id\"]"],
        [{ dictionary: { "idd" => true } }, ArgumentError, "dictionary: unknown column \"idd\"; #{IN_SCHEMA}"],
        [{ dictionary: { Name: true } }, ArgumentError, "dictionary: unknown column \"Name\"; #{IN_SCHEMA}"],
        [{ dictionary: { id: true, nme: false } }, ArgumentError, "dictionary: unknown column \"nme\"; #{IN_SCHEMA}"],
        [{ dictionary: { 0 => true } }, TypeError, "dictionary key 0: expected a String or a Symbol, got Integer"],
        [{ dictionary: { nil => true } }, TypeError, "dictionary key nil: expected a String or a Symbol, got NilClass"],
        [{ dictionary: { id: nil } }, ArgumentError, "dictionary \"id\": must be :auto, true or false, got nil"],
        [{ dictionary: { "name" => "true" } }, ArgumentError, "dictionary \"name\": must be :auto, true or false, got \"true\""],
        [{ dictionary: { id: 1 } }, ArgumentError, "dictionary \"id\": must be :auto, true or false, got 1"],
        [{ dictionary: { id: true, "id" => true } }, ArgumentError, "dictionary \"id\": this column is there twice"]
      ]
    },
    delta: {
      takes: [true, false],
      refuses: [
        [{ delta: nil }, TypeError, "delta must be true or false, got NilClass"],
        [{ delta: :auto }, TypeError, "delta must be true or false, got Symbol"],
        [{ delta: 0 }, TypeError, "delta must be true or false, got Integer"],
        [{ delta: "false" }, TypeError, "delta must be true or false, got String"],
        [{ delta: { id: false } }, TypeError, "delta must be true or false, got Hash"]
      ]
    },
    metadata: {
      takes: [nil, {}, { "k" => "v" }, { k: "v", "other" => "" }, { "" => "empty key" }],
      refuses: [
        [{ metadata: [%w[k v]] }, TypeError, "metadata must be a Hash or nil, got Array"],
        [{ metadata: "k=v" }, TypeError, "metadata must be a Hash or nil, got String"],
        [{ metadata: false }, TypeError, "metadata must be a Hash or nil, got FalseClass"],
        [{ metadata: { "k" => 1 } }, TypeError, 'metadata "k": expected a String value, got Integer'],
        [{ metadata: { k: :v } }, TypeError, 'metadata "k": expected a String value, got Symbol'],
        [{ metadata: { "k" => nil } }, TypeError, 'metadata "k": expected a String value, got NilClass'],
        [{ metadata: { 1 => "v" } }, TypeError, "metadata key 1: expected a String or a Symbol, got Integer"],
        [{ metadata: { nil => "v" } }, TypeError, "metadata key nil: expected a String or a Symbol, got NilClass"],
        [{ metadata: { "ARROW:schema" => "x" } }, ArgumentError, 'metadata "ARROW:schema": this key is the Arrow schema\'s'],
        [{ metadata: { "ARROW:schema": "x" } }, ArgumentError, 'metadata "ARROW:schema": this key is the Arrow schema\'s'],
        [{ metadata: { "k" => "1", :k => "2" } }, ArgumentError, 'metadata "k": this key is there twice'],
        [{ metadata: { "k" => "\xFF" } }, ArgumentError, 'metadata "k": the text is not valid UTF-8'],
        [{ metadata: { "\xFF" => "v" } }, ArgumentError, 'metadata key "\xFF": the text is not valid UTF-8'],
        [{ metadata: { "k" => "v".encode("UTF-16LE") } }, ArgumentError,
         'metadata "k": the text must be UTF-8, and it is UTF-16LE']
      ]
    },
    threads: {
      takes: [nil, 0, 1, 2, 4, 8, 5000],
      refuses: [
        [{ threads: -1 }, ArgumentError, "threads must not be negative, got -1"],
        [{ threads: 2.0 }, TypeError, "threads must be an Integer, got Float"],
        [{ threads: "2" }, TypeError, "threads must be an Integer, got String"],
        [{ threads: :all }, TypeError, "threads must be an Integer, got Symbol"],
        [{ threads: true }, TypeError, "threads must be an Integer, got TrueClass"]
      ]
    },
    fsync: {
      takes: [false, true],
      refuses: [
        [{ fsync: nil }, TypeError, "fsync must be true or false, got NilClass"],
        [{ fsync: 1 }, TypeError, "fsync must be true or false, got Integer"],
        [{ fsync: :always }, TypeError, "fsync must be true or false, got Symbol"],
        [{ fsync: "true" }, TypeError, "fsync must be true or false, got String"]
      ]
    }
  }.freeze

  # What an IO is refused with that is asked to sync.
  FSYNC_OF_AN_IO = "fsync: true is for a path or a File; an IO is written by its write method, and what becomes of " \
                   "the bytes there is the IO's business"

  def read_rows(path = @out)
    Parket.open(path) { |f| f.each_row(as: :array).to_a }
  end

  def write(**options)
    Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(ROWS) }
  end

  # The column chunks of the file, each as what the block makes of it:
  # one Hash of column name to that per row group.
  def chunks(path = @out)
    Parket.open(path) { |f| f.row_groups.map { |group| group.columns.to_h { |chunk| [chunk.path, yield(chunk)] } } }
  end

  # Each kind of destination: what makes one, what says that nothing was
  # written to it, and what gives the file that was.
  def destinations
    {
      "a path" => [-> { @out }, ->(_made) { assert_empty Dir.children(@dir) }, ->(_made) { File.binread(@out) }],
      "a File" => [
        -> { File.open(File.join(@dir, "held.parquet"), "w+b") },
        lambda { |held|
          assert_equal [0, 0], [held.size, held.pos]
          held.close
          FileUtils.rm(held.path)
        },
        lambda { |held|
          held.close
          File.binread(held.path).tap { FileUtils.rm(held.path) }
        }
      ],
      "a StringIO" => [-> { StringIO.new }, ->(io) { assert_equal ["", 0], [io.string, io.pos] }, lambda(&:string)]
    }
  end

  # --- the table ----------------------------------------------------------

  # The options are the keywords of the method behind Parket.write, and
  # the defaults are what the README says they are.
  def test_the_table_has_every_option
    parameters = Parket::Writer.method(:open).parameters

    assert_equal [%i[req destination], %i[keyreq schema]], parameters.first(2)
    assert_equal OPTIONS.keys, parameters.drop(2).map(&:last)
    assert_equal [:key], parameters.drop(2).map(&:first).uniq
  end

  OPTIONS.each do |option, row|
    define_method("test_what_#{option}_takes") do
      row.fetch(:takes).each do |value|
        file = write(option => value)

        assert_equal 1000, file.num_rows, value.inspect
        assert_equal ROWS, read_rows, value.inspect
      end
    end

    # Refused before the block runs, with nothing at the path, nothing in
    # the File and nothing given to the IO, whatever the destination.
    define_method("test_what_#{option}_refuses") do
      destinations.each do |kind, (make, untouched, _bytes)|
        row.fetch(:refuses).each do |options, error_class, message|
          destination = make.call
          error = assert_raises(error_class, "#{options} to #{kind}") do
            Parket.write(destination, schema: SCHEMA, **options) { flunk "the block ran" }
          end

          assert_instance_of error_class, error
          assert_equal message, error.message, kind
          refute_kind_of Parket::RowError, error
          untouched.call(destination)
        end
      end
    end
  end

  # Every option at once, in any order, to every kind of destination: the
  # same file.
  def test_all_options_together_to_every_destination
    options = { compression: "gzip", compression_level: 9, row_group_rows: 300, row_group_bytes: 1 << 20, statistics: true,
                dictionary: { "name" => true, id: false }, delta: false, metadata: { made_by: "the test" }, threads: 2,
                fsync: false }

    assert_equal OPTIONS.keys, options.keys
    files = destinations.map do |kind, (make, _untouched, bytes)|
      destination = make.call
      file = Parket.write(destination, schema: SCHEMA, **options.to_a.reverse.to_h) { |w| w.append_rows(ROWS) }

      assert_equal [1000, 4, { "made_by" => "the test" }], [file.num_rows, file.num_row_groups, file.metadata], kind
      bytes.call(destination)
    end

    assert_equal 1, files.uniq.size
    File.binwrite(@out, files[0])

    assert_equal ROWS, read_rows
    assert_equal [{ "id" => [:gzip, [:plain]], "name" => [:gzip, %i[plain rle rle_dictionary]] }] * 4,
                 chunks { |chunk| [chunk.compression, chunk.encodings] }
    assert_equal [300, 300, 300, 100], Parket.open(@out) { |f| f.row_groups.map(&:num_rows) }
    assert_equal({ "made_by" => "the test" }, Parket.open(@out, &:metadata))
  end

  def test_the_schema_is_no_option
    assert_equal "missing keyword: :schema", assert_raises(ArgumentError) { Parket.write(@out) { flunk "the block ran" } }.message
    assert_equal "unknown keyword: :compresion",
                 assert_raises(ArgumentError) { Parket.write(@out, schema: SCHEMA, compresion: :zstd) { flunk "the block ran" } }.message
    assert_equal "unknown keywords: :page_size, :bloom_filter",
                 assert_raises(ArgumentError) { Parket.write(@out, schema: SCHEMA, page_size: 1, bloom_filter: true) {} }.message
    assert_equal "schema must be a Parket::Schema or a Hash of column name to type, got Array",
                 assert_raises(TypeError) { Parket.write(@out, schema: [%w[id int64]]) { flunk "the block ran" } }.message
    # Options are no positional arguments either.
    assert_raises(ArgumentError) { Parket.write(@out, SCHEMA) { flunk "the block ran" } }
    assert_empty Dir.children(@dir)
  end

  # --- what each option does to the file ----------------------------------

  def test_compression_is_the_codec_of_every_chunk
    assert_equal [{ "id" => :zstd, "name" => :zstd }], (write and chunks(&:compression))
    OPTIONS.dig(:compression, :takes).each do |compression|
      file = write(compression:)

      assert_equal [{ "id" => compression.to_sym, "name" => compression.to_sym }], chunks(&:compression), compression.inspect
      assert_equal [compression.to_sym] * 2, file.row_groups[0].columns.map(&:compression)
    end
    # The same file, whether the codec is named by a Symbol or a String.
    %w[zstd snappy gzip brotli lz4_raw uncompressed].each do |codec|
      write(compression: codec)
      named = File.binread(@out)
      write(compression: codec.to_sym)

      assert_equal named, File.binread(@out), codec
    end
  end

  # A column of text that repeats at a distance: what a codec makes of it
  # at a level shows in the size of its chunk, and no level is the level
  # the codec has by itself: 1 for zstd, 6 for gzip and 1 for brotli.
  def test_compression_level_is_the_level_of_the_codec
    rows = Array.new(20_000) { |index| [index, "text #{index % 977} of #{index % 13}"] }
    sized = lambda do |**options|
      file = Parket.write(@out, schema: SCHEMA, dictionary: false, **options) { |w| w.append_rows(rows) }

      assert_equal rows, read_rows, options
      [file.row_groups[0]["name"].compressed_size, File.binread(@out)]
    end
    { zstd: [1, [-5, 1, 19]], gzip: [6, [1, 6, 9]], brotli: [1, [0, 1, 11]] }.each do |compression, (default, levels)|
      sizes = levels.map { |compression_level| sized.call(compression:, compression_level:).first }

      assert_equal sizes.sort.reverse, sizes, "#{compression}: a higher level is a smaller chunk"
      assert_equal 3, sizes.uniq.size, compression
      assert_equal sized.call(compression:, compression_level: default).last, sized.call(compression:).last, compression
      assert_equal sized.call(compression:, compression_level: nil).last, sized.call(compression:).last, compression
    end
    # The ends of what each codec takes.
    { zstd: [-131_072, 22], gzip: [0, 9], brotli: [0, 11] }.each do |compression, levels|
      levels.each { |compression_level| sized.call(compression:, compression_level:) }
    end
    # What a level of gzip is, by the one that does not compress at all.
    stored = sized.call(compression: :gzip, compression_level: 0).first

    assert_operator stored, :>, rows.sum { |row| row[1].bytesize }
  end

  def test_row_group_rows_is_the_rows_of_every_row_group_but_the_last
    { 1 => [1] * 1000, 7 => ([7] * 142) + [6], 999 => [999, 1], 1000 => [1000], 1001 => [1000], 131_072 => [1000],
      2**70 => [1000] }.each do |row_group_rows, expected|
      file = write(row_group_rows:)

      assert_equal expected, file.row_groups.map(&:num_rows), row_group_rows
      assert_equal expected, Parket.open(@out) { |f| f.row_groups.map(&:num_rows) }, row_group_rows
      assert_equal expected.size, file.num_row_groups
    end
    assert_equal [1000], write.row_groups.map(&:num_rows)
  end

  # The bytes of the values as they were appended, before they are
  # encoded: a string of 1,020 bytes and its offset are 1,024, and a row
  # group ends with the hand-off that brings it to what was asked for.
  def test_row_group_bytes_is_the_raw_bytes_after_which_a_row_group_ends
    rows = Array.new(4096) { |index| [format("%01020d", index)] }
    with_write_tuning(handoff_rows: 64) do
      { 1 => [64] * 64, 65_536 => [64] * 64, 65_537 => [128] * 32, 1 << 20 => [1024] * 4, (1 << 20) + 1 => [1088, 1088, 1088, 832],
        4 << 20 => [4096], 2**70 => [4096] }.each do |row_group_bytes, expected|
        file = Parket.write(@out, schema: { s: "string not null" }, row_group_bytes:) { |w| w.append_rows(rows) }

        assert_equal expected, file.row_groups.map(&:num_rows), row_group_bytes
        assert_equal expected, Parket.open(@out) { |f| f.row_groups.map(&:num_rows) }, row_group_bytes
        # What is in the file is smaller: the limit is on what went in.
        assert(file.row_groups.all? { |group| group.compressed_size < 64 * 1024 })
      end
      # Whichever of the two limits comes first.
      file = Parket.write(@out, schema: { s: "string not null" }, row_group_bytes: 1 << 20, row_group_rows: 1000) do |w|
        w.append_rows(rows)
      end

      assert_equal [1000, 1000, 1000, 1000, 96], file.row_groups.map(&:num_rows)
    end
    # By default 64 MiB, which these four megabytes are far from.
    assert_equal [4096], Parket.write(@out, schema: { s: "string not null" }) { |w| w.append_rows(rows) }.row_groups.map(&:num_rows)
  end

  def test_statistics_are_the_bounds_and_the_null_count_of_every_chunk
    [{}, { statistics: true }].each do |options|
      file = write(row_group_rows: 500, **options)
      expected = [{ "id" => [0, 499, 0], "name" => ["name-0", "name-6", 46] }, { "id" => [500, 999, 0], "name" => ["name-0", "name-6", 45] }]

      assert_equal expected, chunks { |chunk| chunk.statistics.then { |s| [s.min, s.max, s.null_count] } }, options
      assert_equal(expected, file.row_groups.map { |group| group.columns.to_h { |chunk| [chunk.path, chunk.statistics.then { |s| [s.min, s.max, s.null_count] }] } })
    end
    file = write(row_group_rows: 500, statistics: false)

    assert_equal [{ "id" => nil, "name" => nil }] * 2, chunks(&:statistics)
    assert_equal [[nil, nil]] * 2, file.row_groups.map { |group| group.columns.map(&:statistics) }
    # And the file is the smaller for it.
    without = File.size(@out)

    assert_operator without, :<, write(row_group_rows: 500).bytesize
  end

  PLAIN_DICTIONARY = %i[plain rle_dictionary].freeze

  # The ids rise and the names repeat: by itself the writer writes the
  # ids as their differences and gives the names a dictionary.
  def test_dictionary_and_delta_are_the_encodings_of_the_chunks
    names = %i[plain rle rle_dictionary]
    {
      {} => { "id" => [:delta_binary_packed], "name" => names },
      { dictionary: :auto } => { "id" => [:delta_binary_packed], "name" => names },
      { dictionary: true } => { "id" => PLAIN_DICTIONARY, "name" => names },
      { dictionary: false } => { "id" => [:delta_binary_packed], "name" => %i[plain rle] },
      { dictionary: {} } => { "id" => [:delta_binary_packed], "name" => names },
      { dictionary: { id: true } } => { "id" => PLAIN_DICTIONARY, "name" => names },
      { dictionary: { "name" => false } } => { "id" => [:delta_binary_packed], "name" => %i[plain rle] },
      { dictionary: { "id" => true, name: false } } => { "id" => PLAIN_DICTIONARY, "name" => %i[plain rle] },
      { dictionary: { id: :auto, name: :auto } } => { "id" => [:delta_binary_packed], "name" => names },
      { delta: true } => { "id" => [:delta_binary_packed], "name" => names },
      { delta: false } => { "id" => [:plain], "name" => names },
      { delta: false, dictionary: false } => { "id" => [:plain], "name" => %i[plain rle] },
      { delta: false, dictionary: true } => { "id" => PLAIN_DICTIONARY, "name" => names },
      { delta: false, dictionary: { id: false } } => { "id" => [:plain], "name" => names },
      { delta: false, dictionary: { id: true } } => { "id" => PLAIN_DICTIONARY, "name" => names }
    }.each do |options, expected|
      file = write(row_group_rows: 400, **options)

      assert_equal [expected] * 3, chunks(&:encodings), options
      assert_equal [expected] * 3, file.row_groups.map { |group| group.columns.to_h { |chunk| [chunk.path, chunk.encodings] } }
      assert_equal ROWS, read_rows, options
    end
    # The options say nothing of what the columns are: one schema.
    schemas = [{}, { dictionary: { id: true } }, { delta: false }, { statistics: false }].map { |options| write(**options).schema }

    assert_equal 1, schemas.uniq.size
    assert_equal Parket::Schema.new(SCHEMA), schemas[0]
  end

  def test_metadata_is_the_key_values_of_the_footer
    { nil => {}, {} => {}, { "k" => "v" } => { "k" => "v" }, { k: "v", "other" => "" } => { "k" => "v", "other" => "" },
      { "ключ" => "значение", "🦀": "蟹" } => { "ключ" => "значение", "🦀" => "蟹" } }.each do |metadata, expected|
      file = write(metadata:)

      assert_equal expected, file.metadata, metadata.inspect
      assert_equal expected, Parket.open(@out, &:metadata), metadata.inspect
    end
    # What the writer holds is a copy, to which the block may add.
    given = { "a" => "1" }
    file = Parket.write(@out, schema: SCHEMA, metadata: given) do |w|
      given["b"] = "2"
      w.metadata["c"] = "3"
    end

    assert_equal({ "a" => "1", "c" => "3" }, file.metadata)
    assert_equal({ "a" => "1", "c" => "3" }, Parket.open(@out, &:metadata))
    assert_equal({ "a" => "1", "b" => "2" }, given)
  end

  # How many threads encode a file is nothing to the file.
  def test_threads_are_nothing_to_the_file
    files = OPTIONS.dig(:threads, :takes).map do |threads|
      write(threads:, row_group_rows: 100)
      File.binread(@out)
    end

    assert_equal 1, files.uniq.size
  end

  # A path and a File are synced, and are the same file for it; an IO has
  # nothing that could be.
  def test_fsync_is_for_a_path_and_a_file
    plain = write.then { File.binread(@out) }

    assert_equal plain, write(fsync: true).then { File.binread(@out) }
    assert_equal plain, write(fsync: false).then { File.binread(@out) }
    held = File.join(@dir, "held.parquet")
    File.open(held, "wb") { |file| Parket.write(file, schema: SCHEMA, fsync: true) { |w| w.append_rows(ROWS) } }

    assert_equal plain, File.binread(held)
    FileUtils.rm([held, @out])
    io = StringIO.new
    error = assert_raises(ArgumentError) { Parket.write(io, schema: SCHEMA, fsync: true) { flunk "the block ran" } }

    assert_equal FSYNC_OF_AN_IO, error.message
    assert_equal "", io.string
    pipe, writer = IO.pipe
    error = assert_raises(ArgumentError) { Parket.write(writer, schema: SCHEMA, fsync: true) { flunk "the block ran" } }

    assert_equal FSYNC_OF_AN_IO, error.message
    assert_empty Dir.children(@dir)
    # Unsynced, an IO is written like any other destination.
    Parket.write(io, schema: SCHEMA, fsync: false) { |w| w.append_rows(ROWS) }

    assert_equal plain, io.string
  ensure
    [pipe, writer].each { |io| io&.close }
  end
end
