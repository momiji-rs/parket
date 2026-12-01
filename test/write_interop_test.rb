# frozen_string_literal: true

require "test_helper"
require "interop_helper"
require "fileutils"
require "tmpdir"

# What DuckDB and pyarrow make of the files the writer writes, where
# parket's own reader cannot be the judge: it was written to agree with
# the writer. Here: the columns of times of day, of UUIDs and of
# fixed_binary values, with the types each engine gives them, their
# values and their statistics; and the options of Parket.write as the two
# engines find them in the file.
class WriteInteropTest < Minitest::Test
  include InteropHelper

  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  # The two engines of one answer of interop_read, by name.
  def engines(read)
    { "duckdb" => read.fetch("duckdb"), "pyarrow" => read.fetch("pyarrow") }
  end

  # The column chunks an engine reports: one Hash of path to chunk per
  # row group.
  def chunks(engine)
    engine.fetch("row_groups").map { |group| group.fetch("columns").to_h { |chunk| [chunk.fetch("path"), chunk] } }
  end

  # Asserts that both engines read +rows+, the rows of the file at
  # +path+ in the order of the Parket::Schema +schema+, with the types
  # and the nullability the schema says.
  def assert_read_alike(read, schema, rows)
    engines(read).each do |name, engine|
      assert_equal schema.to_h { |field| [field.name, InteropHelper.type_names(field)[name == "duckdb" ? 0 : 1]] },
                   InteropHelper.types(engine), name
      assert_equal schema.to_h { |field| [field.name, field.nullable?] }, InteropHelper.nullability(engine), name
      assert_equal rows.size, engine.fetch("num_rows"), name
      values = InteropHelper.values(engine)
      described = InteropHelper.described(engine)
      schema.each_with_index do |field, position|
        given = rows.map { |row| row[position] }

        assert_equal InteropHelper.expected(given, field, described.fetch(field.name)), values.fetch(field.name),
                     "#{field.name} in #{name}"
      end
    end
  end

  # --- times of day, UUIDs and fixed_binary -------------------------------

  FIXED = {
    "id" => "int64 not null", "at_ms" => "time(ms)", "at_us" => "time(us) not null", "at_ns" => "time(ns)",
    "uuid" => "uuid", "key" => "uuid not null", "code" => "fixed_binary(3) not null", "digest" => "fixed_binary(20)",
    "bound" => "fixed_binary(64)"
  }.freeze

  # Bytes that DuckDB prints as what they are, `\xNN`, each of them:
  # none is a character it would print instead.
  UNPRINTED = [0x00, 0x01, 0x7F, 0x80, 0x90, 0xFE, 0xFF].freeze

  # Rows whose keys rise, for a predicate to prune by, with nulls in the
  # columns that take them, times of day up to the last of each unit, and
  # bytes on both sides of the one that a signed comparison gets wrong.
  def fixed_row(index)
    high = UNPRINTED[index % 7]
    [index, ((index * 7919) % 86_400_000 * 1_000_000 unless (index % 6).zero?),
     index == 5 ? 86_399_999_999_000 : (index * 104_729) % 86_400_000_000 * 1000,
     (index == 9 ? 86_399_999_999_999 : (index * 1_299_709) % 86_400_000_000_000 unless (index % 4).zero?),
     (format("%02x%06x-%04x-4000-8000-%012x", high, index, index % 65_536, index * 11) unless (index % 5).zero?),
     format("%08x-0000-4000-8000-%012x", index * 1000, index), [high, index % 256, 255 - (index % 256)].pack("C*"),
     ([index, index * 3, index * 5, index * 7, index * 11].pack("N*") unless (index % 7).zero?),
     (high.chr * 64 unless (index % 9).zero?)]
  end

  def test_times_uuids_and_fixed_binary_read_in_duckdb_and_pyarrow
    rows = Array.new(3000) { |index| fixed_row(index) }
    file = Parket.write(@out, schema: FIXED, row_group_rows: 1000, metadata: { "made" => "by the test" }) do |w|
      w.append_rows(rows)
    end
    Parket.open(@out) do |f|
      assert_equal rows.map { |row| row[0, 6] + row[6, 3].map { |cell| cell&.b } }, f.each_row(as: :array).to_a
    end
    # The same file from columns, with the times of day as the buffers
    # Parket::Buffer.for makes of their counts.
    packed = File.join(@dir, "packed.parquet")
    Parket.write(packed, schema: FIXED, row_group_rows: 1000, metadata: { "made" => "by the test" }) do |w|
      columns = rows.transpose
      validity = ->(cells) { [cells.map { |cell| cell.nil? ? "0" : "1" }.join].pack("b*") }
      columns[1] = Parket::Buffer.for(:int32, columns[1].map { |nanos| nanos.to_i / 1_000_000 }.pack("l<*"), validity: validity.call(columns[1]))
      columns[2] = Parket::Buffer.for(:int64, columns[2].map { |nanos| nanos / 1000 }.pack("q<*"))
      columns[3] = Parket::Buffer.for(:int64, columns[3].map(&:to_i).pack("q<*"), validity: validity.call(columns[3]))
      w.append_batch(columns)
    end

    assert_equal File.binread(@out), File.binread(packed)

    last_key = "'#{rows[2000][5]}'::UUID"
    read, = interop_read({ path: @out, where: ["key >= #{last_key}", "key < #{last_key}", "at_ns = TIME_NS '23:59:59.999999999'",
                                               "code >= '\\xFF'::BLOB"] })

    assert_read_alike(read, file.schema, rows)
    engines(read).each do |name, engine|
      assert_equal 3, engine.fetch("num_row_groups"), name
      assert_equal({ "made" => "by the test" }, engine.fetch("metadata"), name)
      assert_equal [1000] * 3, engine.fetch("row_groups").map { |group| group.fetch("num_rows") }, name
    end
    # The statistics: the smallest and the largest value of every chunk,
    # in the order of the values, and how many are null.
    described = InteropHelper.described(read.fetch("pyarrow"))
    rows.each_slice(1000).with_index do |slice, group|
      file.schema.each_with_index do |field, position|
        cells = slice.map { |row| row[position] }
        bounds = cells.compact.map { |cell| cell.is_a?(String) ? cell.b : cell }.minmax
        nulls = cells.count(nil)
        pyarrow = chunks(read.fetch("pyarrow"))[group].fetch(field.name)
        duckdb = chunks(read.fetch("duckdb"))[group].fetch(field.name)
        given = slice.map { |row| row[position] }.compact
        smallest, largest = bounds.map { |bound| given.find { |cell| (cell.is_a?(String) ? cell.b : cell) == bound } }

        assert_equal InteropHelper.expected([smallest, largest], field, described.fetch(field.name)) + [nulls],
                     pyarrow.values_at("min", "max", "null_count"), "#{field.name}, row group #{group}, in pyarrow"
        assert_equal [nulls, true, true], duckdb.values_at("null_count", "min_exact", "max_exact"),
                     "#{field.name}, row group #{group}, in DuckDB"
        case field.type
        when :uuid then assert_equal [smallest, largest], duckdb.values_at("min_text", "max_text"), field.name
        when :fixed_binary
          next unless [smallest, largest].all? { |bound| bound.bytes.all? { |byte| UNPRINTED.include?(byte) } }

          assert_equal([smallest, largest].map { |bound| bound.unpack("C*").map { |byte| format("\\x%02X", byte) }.join },
                       duckdb.values_at("min_text", "max_text"), field.name)
        end
      end
    end
    # And DuckDB goes by them: a row group is read where a value can be.
    counts = read.fetch("duckdb").fetch("prune").map { |pruned| pruned.values_at("row_groups_scanned", "rows_matched") }

    assert_equal [[1, 1000], [2, 2000], [1, 1], [3, rows.count { |row| row[6].getbyte(0) == 0xFF }]], counts
  end

  # Bytes compare as numbers without a sign: 0x80 comes after 0x7F, in
  # the values of a UUID and of a fixed_binary column alike, and the
  # bounds of a chunk are the first and the last in that order.
  def test_the_bounds_of_bytes_are_in_the_order_of_bytes_without_a_sign
    firsts = [0x7F, 0x80, 0x00, 0xFF, 0x01, 0xFE]
    rows = firsts.map { |first| [format("%02x000000-0000-4000-8000-000000000000", first), [first, 0].pack("C*"), [first].pack("C") * 64] }
    file = Parket.write(@out, schema: { u: "uuid not null", f: "fixed_binary(2) not null", w: "fixed_binary(64) not null" }) do |w|
      w.append_rows(rows)
    end

    assert_equal [%w[00000000-0000-4000-8000-000000000000 ff000000-0000-4000-8000-000000000000],
                  ["\x00\x00".b, "\xFF\x00".b], [("\x00" * 64).b, ("\xFF" * 64).b]],
                 file.row_groups[0].columns.map { |chunk| [chunk.statistics.min, chunk.statistics.max] }
    read, = interop_read({ path: @out, where: ["u > '7f000000-0000-4000-8000-000000000000'::UUID", "f > '\\x7F\\x00'::BLOB",
                                               "w < '\\x01'::BLOB"] })

    assert_read_alike(read, file.schema, rows)
    assert_equal [%w[00000000-0000-4000-8000-000000000000 ff000000-0000-4000-8000-000000000000], %w[0000 ff00],
                  ["00" * 64, "ff" * 64]],
                 chunks(read.fetch("pyarrow"))[0].values.map { |chunk| chunk.values_at("min", "max") }
    assert_equal [%w[00000000-0000-4000-8000-000000000000 ff000000-0000-4000-8000-000000000000], ['\x00\x00', '\xFF\x00'],
                  ['\x00' * 64, '\xFF' * 64]],
                 chunks(read.fetch("duckdb"))[0].values.map { |chunk| chunk.values_at("min_text", "max_text") }
    assert_equal [3, 3, 1], read.fetch("duckdb").fetch("prune").map { |pruned| pruned.fetch("rows_matched") }
  end

  # A fixed_binary column of more than 64 bytes is written without
  # statistics: arrow-rs would cut its bounds to 64 bytes, and pyarrow 26
  # ends the process over a file with such a bound, before it reads a
  # row. Both engines read the column, and neither finds a bound.
  def test_a_fixed_binary_column_of_more_than_64_bytes_is_read_by_both
    widths = [64, 65, 100, 1000]
    schema = widths.to_h { |width| ["w#{width}", "fixed_binary(#{width})"] }
    rows = Array.new(300) { |index| widths.map { |width| (index % 13).zero? ? nil : UNPRINTED[index % 7].chr * width } }
    file = Parket.write(@out, schema:, row_group_rows: 100) { |w| w.append_rows(rows) }
    read, = interop_read(@out)

    assert_read_alike(read, file.schema, rows)
    engines(read).each do |name, engine|
      bounded = chunks(engine).map { |group| group.transform_values { |chunk| !chunk["null_count"].nil? } }

      assert_equal [{ "w64" => true, "w65" => false, "w100" => false, "w1000" => false }] * 3, bounded, name
    end
    assert_equal [["00" * 64, "ff" * 64]] * 3, chunks(read.fetch("pyarrow")).map { |group| group.fetch("w64").values_at("min", "max") }
    assert_equal [[nil, nil]] * 3, chunks(read.fetch("pyarrow")).map { |group| group.fetch("w100").values_at("min", "max") }
    assert_equal [[nil, nil]] * 3, chunks(read.fetch("duckdb")).map { |group| group.fetch("w100").values_at("min_text", "max_text") }
  end

  # --- the options of Parket.write ----------------------------------------

  SCHEMA = { id: "int64 not null", name: :string }.freeze
  ROWS = Array.new(1000) { |index| [index, (index % 11).zero? ? nil : "name-#{index % 7}"] }.freeze

  # Writes ROWS with each of +variants+, a Hash of a name to the options
  # of a file, reads all the files in one go, and yields the name, the
  # WrittenFile and what the engines read of each.
  def each_variant(variants)
    files = variants.to_h do |name, options|
      path = File.join(@dir, "#{name}.parquet")
      [name, [path, Parket.write(path, schema: SCHEMA, **options) { |w| w.append_rows(ROWS) }]]
    end
    files.zip(interop_read(*files.each_value.map(&:first))) do |(name, (path, file)), read|
      assert_read_alike(read, file.schema, ROWS)
      yield name, file, read, path
    end
  end

  # What each engine calls a codec.
  CODECS = { zstd: %w[ZSTD ZSTD], snappy: %w[SNAPPY SNAPPY], gzip: %w[GZIP GZIP], brotli: %w[BROTLI BROTLI],
             lz4_raw: %w[LZ4_RAW LZ4], uncompressed: %w[UNCOMPRESSED UNCOMPRESSED] }.freeze

  def test_every_codec_and_level_is_read_by_both_engines
    variants = CODECS.keys.to_h { |codec| [codec.to_s, { compression: codec }] }
    variants.update("default" => {}, "zstd-19" => { compression: :zstd, compression_level: 19 },
                    "zstd-fast" => { compression: :zstd, compression_level: -7 },
                    "gzip-9" => { compression: "gzip", compression_level: 9 }, "gzip-0" => { compression: :gzip, compression_level: 0 },
                    "brotli-11" => { compression: :brotli, compression_level: 11 })
    each_variant(variants) do |name, _file, read|
      codec = name == "default" ? :zstd : name[/\A[a-z0-9_]+?(?=-|\z)/].to_sym

      assert_equal [{ "id" => CODECS.fetch(codec)[0], "name" => CODECS.fetch(codec)[0] }],
                   chunks(read.fetch("duckdb")).map { |group| group.transform_values { |chunk| chunk.fetch("compression") } }, name
      assert_equal [{ "id" => CODECS.fetch(codec)[1], "name" => CODECS.fetch(codec)[1] }],
                   chunks(read.fetch("pyarrow")).map { |group| group.transform_values { |chunk| chunk.fetch("compression") } }, name
    end
  end

  # The statistics, the encodings and the row groups the options ask for,
  # as each engine reports them, and as parket's reader does.
  def test_statistics_encodings_and_row_groups_are_what_the_options_say
    plain_dictionary = %w[PLAIN RLE_DICTIONARY]
    names = %w[PLAIN RLE RLE_DICTIONARY]
    variants = {
      "default" => [{}, { "id" => %w[DELTA_BINARY_PACKED], "name" => names }, true],
      "unbounded" => [{ statistics: false }, { "id" => %w[DELTA_BINARY_PACKED], "name" => names }, false],
      "dictionaries" => [{ dictionary: true }, { "id" => plain_dictionary, "name" => names }, true],
      "direct" => [{ dictionary: false }, { "id" => %w[DELTA_BINARY_PACKED], "name" => %w[PLAIN RLE] }, true],
      "named" => [{ dictionary: { id: true, "name" => false } }, { "id" => plain_dictionary, "name" => %w[PLAIN RLE] }, true],
      "plain" => [{ delta: false }, { "id" => %w[PLAIN], "name" => names }, true],
      "plainest" => [{ delta: false, dictionary: { name: false }, statistics: false },
                     { "id" => %w[PLAIN], "name" => %w[PLAIN RLE] }, false]
    }
    each_variant(variants.transform_values { |options, _, _| options.merge(row_group_rows: 400) }) do |name, file, read|
      _options, encodings, bounded = variants.fetch(name)
      engines(read).each do |engine_name, engine|
        found = chunks(engine)

        assert_equal [400, 400, 200], engine.fetch("row_groups").map { |group| group.fetch("num_rows") }, [name, engine_name]
        assert_equal [encodings] * 3, found.map { |group| group.transform_values { |chunk| chunk.fetch("encodings").sort } },
                     [name, engine_name]
        # What parket's own reader says of the same chunks.
        assert_equal(file.row_groups.map { |group| group.columns.to_h { |chunk| [chunk.path, chunk.encodings.map { |e| e.to_s.upcase }.sort] } },
                     found.map { |group| group.transform_values { |chunk| chunk.fetch("encodings").sort } }, [name, engine_name])
        nulls = ROWS.each_slice(400).map { |slice| { "id" => 0, "name" => slice.count { |row| row[1].nil? } } }

        assert_equal bounded ? nulls : [{ "id" => nil, "name" => nil }] * 3,
                     found.map { |group| group.transform_values { |chunk| chunk.fetch("null_count") } }, [name, engine_name]
      end
      ids = ROWS.each_slice(400).map { |slice| slice.map(&:first).minmax }

      assert_equal bounded ? ids : [[nil, nil]] * 3,
                   chunks(read.fetch("pyarrow")).map { |group| group.fetch("id").values_at("min", "max") }, name
      assert_equal bounded ? ids.map { |bounds| bounds.map(&:to_s) } : [[nil, nil]] * 3,
                   chunks(read.fetch("duckdb")).map { |group| group.fetch("id").values_at("min_text", "max_text") }, name
      assert_equal bounded ? [%w[name-0 name-6]] * 3 : [[nil, nil]] * 3,
                   chunks(read.fetch("pyarrow")).map { |group| group.fetch("name").values_at("min", "max") }, name
    end
  end

  # The key-value metadata and the rest of the footer: what was given
  # and nothing else, no Arrow schema among it.
  def test_the_metadata_and_the_footer_are_what_the_options_say
    variants = { "none" => [{}, {}], "empty" => [{ metadata: {} }, {}],
                 "pairs" => [{ metadata: { export_version: "3", "ключ" => "значение", "empty" => "" } },
                             { "export_version" => "3", "ключ" => "значение", "empty" => "" }],
                 "threads" => [{ threads: 0, fsync: true, metadata: { "k" => "v" }, row_group_bytes: 4096 }, { "k" => "v" }] }
    each_variant(variants.transform_values(&:first)) do |name, file, read|
      engines(read).each do |engine_name, engine|
        assert_equal variants.fetch(name).last, engine.fetch("metadata"), [name, engine_name]
        assert_equal file.metadata, engine.fetch("metadata"), [name, engine_name]
        assert_equal "parket version #{Parket::VERSION} (parquet-rs version 60.2.0)", engine.fetch("created_by"), [name, engine_name]
        assert_equal file.num_row_groups, engine.fetch("num_row_groups"), [name, engine_name]
      end
      assert_equal [1, "1.0"], [read.fetch("duckdb").fetch("format_version"), read.fetch("pyarrow").fetch("format_version")], name
    end
  end
end
