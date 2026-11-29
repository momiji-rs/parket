# frozen_string_literal: true

require "test_helper"
require "objspace"
require "handmade"
require "stringio"
require "tmpdir"

class ErrorTest < Minitest::Test
  # data.parquet is 320 bytes: 4 magic bytes, the column data, a 222-byte
  # footer, the footer length, and 4 magic bytes.
  def data_bytes
    File.binread(fixture("parquet-ruby", "data.parquet"))
  end

  def open_bytes(bytes)
    Parket.open(StringIO.new(bytes))
  end

  def with_file(bytes)
    Dir.mktmpdir do |dir|
      path = File.join(dir, "broken.parquet")
      File.binwrite(path, bytes)
      yield path
    end
  end

  # --- FormatError -----------------------------------------------------

  def test_empty_file
    with_file("") do |path|
      error = assert_raises(Parket::FormatError) { Parket.open(path) }
      assert_equal "truncated file: Parquet file too small. Size is 0 but need 8", error.message
    end
  end

  def test_empty_bytes
    error = assert_raises(Parket::FormatError) { open_bytes("") }
    assert_equal "truncated file: Parquet file too small. Size is 0 but need 8", error.message
  end

  def test_file_that_is_not_parquet
    with_file("id,name\n1,Alice\n2,Bob\n") do |path|
      error = assert_raises(Parket::FormatError) { Parket.open(path) }
      assert_equal "Invalid Parquet file. Corrupt footer", error.message
    end
  end

  def test_file_that_is_not_parquet_through_a_file_object
    with_file("id,name\n1,Alice\n2,Bob\n") do |path|
      File.open(path, "rb") do |file|
        error = assert_raises(Parket::FormatError) { Parket.open(file) }
        assert_equal "Invalid Parquet file. Corrupt footer", error.message
      end
    end
  end

  def test_file_cut_short_at_the_end
    bytes = data_bytes

    [bytes.bytesize - 1, bytes.bytesize / 2, 12].each do |length|
      error = assert_raises(Parket::FormatError, "cut to #{length} bytes") { open_bytes(bytes[0, length]) }
      assert_equal "Invalid Parquet file. Corrupt footer", error.message
    end
  end

  def test_file_shorter_than_its_footer_claims
    # The last 220 bytes still end in a valid footer length (222) and
    # magic, but the footer itself no longer fits.
    error = assert_raises(Parket::FormatError) { open_bytes(data_bytes[-220..]) }
    assert_equal "truncated file: Parquet file too small. Size is 220 but need 230", error.message
  end

  def test_footer_length_larger_than_any_file
    bytes = "PAR1#{"\0" * 20}#{[0x7fff_ffff].pack("V")}PAR1"

    error = assert_raises(Parket::FormatError) { open_bytes(bytes) }
    assert_equal "truncated file: Parquet file too small. Size is 32 but need 2147483655", error.message
  end

  def test_corrupt_footer_contents
    bytes = data_bytes
    bytes[-230, 222] = "\xFF".b * 222
    error = assert_raises(Parket::FormatError) { open_bytes(bytes) }
    assert_equal "Unexpected struct field type 15", error.message

    bytes[-230, 222] = "\0".b * 222
    error = assert_raises(Parket::FormatError) { open_bytes(bytes) }
    assert_equal "Required field version is missing", error.message
  end

  # Byte 139 of data.parquet is the file's row count and byte 265 is the
  # row count of its only row group, both the varint 0x06 (3 rows). 0x05
  # decodes to -3, 0x08 to 4 and 0x00 to 0.
  #
  # The file's own count is not what a file is read by: its row groups
  # say how many rows they hold, and a total that disagrees with them is
  # passed over, as other readers do. (This test used to expect such a
  # file to be refused at open. Files like it exist: an early parquet-rs
  # wrote a total of 0 over row groups that are in order.) With a total
  # of 0 arrow-rs's own reader would cut every batch down to no rows.
  def test_a_file_total_that_disagrees_with_the_row_groups_is_not_used
    assert_equal [0x06, 0x06], [data_bytes.getbyte(139), data_bytes.getbyte(265)]

    [0x05, 0x08, 0x00].each do |byte|
      bytes = data_bytes
      bytes.setbyte(139, byte)
      [0, 4].each do |threads|
        Parket.open(StringIO.new(bytes), threads:) do |f|
          assert_equal [3, 3, 2], [f.num_rows, f.each_row.size, f.each_batch(size: 2).size], "total #{byte}"
          assert_equal [{ "id" => 1, "name" => "name_1" }, { "id" => 2, "name" => "name_2" },
                        { "id" => 3, "name" => "name_3" }], f.each_row.to_a, "total #{byte}"
          assert_equal [[[1, 2], %w[name_1 name_2]], [[3], ["name_3"]]], f.each_batch(size: 2, as: :array).to_a
          assert_equal [2, 3], f.column("id", offset: 1).to_a
          assert_equal [1, 2, 3], f.column("id").to_buffer.to_a
        end
      end
    end
  end

  # A row group that miscounts is another matter: nothing else says how
  # many rows it holds until its pages are read.
  def test_row_group_counts_that_cannot_be
    bytes = data_bytes
    bytes.setbyte(265, 0x05)
    error = assert_raises(Parket::FormatError) { open_bytes(bytes) }

    assert_equal "row group 0 declares a negative row count (-3)", error.message

    bytes.setbyte(265, 0x08)
    Parket.open(StringIO.new(bytes)) do |f|
      assert_equal [4, 4], [f.num_rows, f.each_row.size]
      error = assert_raises(Parket::FormatError) { f.each_row.to_a }
      assert_equal "row group 0 holds 3 rows but its metadata declares 4", error.message
    end
  end

  # Both counts set to the same value, so that the footer agrees with
  # itself and only the pages, which hold 3 rows, give it away.
  def miscounted(byte)
    bytes = data_bytes
    bytes.setbyte(139, byte)
    bytes.setbyte(265, byte)
    bytes
  end

  # 0x04 declares 2 rows. Every scan that reads the row group whole gets
  # a third row it was not planned for: more than `limit:` asked for, and
  # more than the Enumerator's size.
  def test_row_group_with_more_rows_than_it_declares
    message = "row group 0 holds more than the 2 rows its metadata declares"

    Parket.open(StringIO.new(miscounted(0x04))) do |f|
      assert_equal [2, 2], [f.num_rows, f.each_row.size]
      {
        "each_row" => -> { f.each_row.to_a },
        "each_row(limit: 2)" => -> { f.each_row(limit: 2).to_a },
        "each_batch" => -> { f.each_batch.to_a },
        "each_batch(size: 1)" => -> { f.each_batch(size: 1).to_a },
        "column" => -> { f.column("id").to_a }
      }.each do |scan, read|
        assert_equal message, assert_raises(Parket::FormatError, scan, &read).message, scan
      end
    end
  end

  def test_no_more_batches_are_yielded_than_the_metadata_declares
    Parket.open(StringIO.new(miscounted(0x04))) do |f|
      seen = []
      assert_raises(Parket::FormatError) { f.each_batch(size: 1, columns: ["id"]) { |columns| seen << columns["id"] } }

      assert_equal [[1], [2]], seen
      assert_equal 2, f.each_batch(size: 1).size
    end
  end

  # A scan that asks for less than the row group declares never reads
  # the page that would give the count away, and gets what it asked for.
  def test_part_of_a_miscounted_row_group_reads_as_planned
    Parket.open(StringIO.new(miscounted(0x04))) do |f|
      assert_equal [{ "id" => 1, "name" => "name_1" }], f.each_row(limit: 1).to_a
    end
    Parket.open(StringIO.new(miscounted(0x08))) do |f|
      assert_equal [1, 2, 3], f.column("id", limit: 3).to_a
    end
  end

  # 0x08 declares 4 rows. The pages end after 3, and the scan with them:
  # that used to be a silent end, one row short of the Enumerator's size.
  def test_row_group_with_fewer_rows_than_it_declares
    message = "row group 0 holds 3 rows but its metadata declares 4"

    Parket.open(StringIO.new(miscounted(0x08))) do |f|
      assert_equal [4, 4], [f.num_rows, f.each_row.size]
      {
        "each_row" => -> { f.each_row.to_a },
        "each_row(limit: 4)" => -> { f.each_row(limit: 4).to_a },
        "each_batch(size: 2)" => -> { f.each_batch(size: 2).to_a },
        "column" => -> { f.column("id").to_a }
      }.each do |scan, read|
        assert_equal message, assert_raises(Parket::FormatError, scan, &read).message, scan
      end
    end
  end

  # misc.parquet keeps the JSON column's values in a dictionary page that
  # is not compressed: byte 107 is the "{" of {"a":1}, the value of row 0.
  def broken_json
    bytes = File.binread(fixture("gen", "misc.parquet"))
    raise "misc.parquet changed" unless bytes[107, 7] == '{"a":1}'

    bytes.setbyte(107, 0xff)
    bytes
  end

  # arrow-rs checks the bytes of a STRING column and not those of a JSON
  # column, which it hands over as a string all the same. The result was
  # a String tagged UTF-8 with a broken encoding, failing somewhere later.
  def test_json_column_that_is_not_utf8
    message = "a JSON column holds bytes that are not valid UTF-8"

    Parket.open(StringIO.new(broken_json)) do |f|
      {
        "each_row" => -> { f.each_row(columns: %w[id json]).to_a },
        "each_row as arrays" => -> { f.each_row(as: :array, columns: %w[json]).to_a },
        "each_batch" => -> { f.each_batch(columns: %w[id json]).to_a },
        "column" => -> { f.column("json").to_a }
      }.each do |scan, read|
        assert_equal message, assert_raises(Parket::FormatError, scan, &read).message, scan
      end
    end
  end

  def test_broken_json_column_fails_only_if_it_is_selected
    Parket.open(StringIO.new(broken_json)) do |f|
      assert_equal [{ "id" => 1, "enum" => "RED".b }, { "id" => 2, "enum" => "GREEN".b }, { "id" => 3, "enum" => nil }],
                   f.each_row(columns: %w[id enum]).to_a
    end
  end

  # The same damage to a STRING column: primitives.parquet holds the
  # value of row 7 of `str`, "日本語", uncompressed at byte 914.
  def test_string_column_that_is_not_utf8
    bytes = File.binread(fixture("gen", "primitives.parquet"))
    assert_equal "日本語".b, bytes[914, 9]
    bytes.setbyte(914, 0xff)

    Parket.open(StringIO.new(bytes)) do |f|
      error = assert_raises(Parket::FormatError) { f.column("str").to_a }
      assert_equal "encountered non UTF-8 data: invalid utf-8 sequence of 1 bytes from index 14", error.message
      assert_raises(Parket::FormatError) { f.each_row(columns: ["str"]).to_a }
      assert_equal 8, f.column("req_i32").to_a.size
    end
  end

  # A STRING column in the DELTA_LENGTH_BYTE_ARRAY encoding, which keeps
  # the bytes of all the values of a page end to end. arrow-rs checks
  # that those bytes are UTF-8 as a whole, and for this encoding not that
  # each value starts on a character, so the two halves of an "é" at the
  # end of one value and the start of the next used to come out as two
  # Strings tagged UTF-8 that are not.
  def delta_length_strings(values, nulls: nil, inside_a_struct: false)
    h = Handmade
    payload = h.delta_length(values)
    payload = h.v1_levels(nulls.map { |null| null ? 0 : 1 }, 1) + payload if nulls
    rows = (nulls || values).size
    pages = h.data_page(rows, payload, encoding: h::DELTA_LENGTH_BYTE_ARRAY)
    leaf = h.element("s", type: h::BYTE_ARRAY, repetition: nulls ? h::OPTIONAL : h::REQUIRED, converted: h::UTF8)
    schema = inside_a_struct ? [h.element("t", children: 1), leaf] : [leaf]
    path = inside_a_struct ? %w[t s] : ["s"]
    h.file(rows, roots: 1, schema:, leaves: [{ type: h::BYTE_ARRAY, path:, pages: }])
  end

  def test_string_values_that_split_a_character_between_them
    message = "a string column holds a value that starts in the middle of a UTF-8 character"
    halves = ["x\xC3".b, "\xA9y".b]
    {
      "side by side" => delta_length_strings(["ok", *halves]),
      "around a null" => delta_length_strings(halves, nulls: [false, true, false]),
      "in a struct" => delta_length_strings(["ok", *halves], inside_a_struct: true)
    }.each do |name, bytes|
      [0, 4].each do |threads|
        Parket.open(StringIO.new(bytes), threads:) do |f|
          {
            "each_row" => -> { f.each_row.to_a },
            "each_row as arrays" => -> { f.each_row(as: :array).to_a },
            "each_batch" => -> { f.each_batch.to_a },
            "column" => -> { f.column(f.column_names.first).to_a }
          }.each do |scan, read|
            assert_equal message, assert_raises(Parket::FormatError, "#{name}, #{scan}", &read).message, "#{name}, #{scan}"
          end
        end
      end
    end
  end

  # The check must not turn away what is in order: values that begin and
  # end with characters of several bytes, in the same encoding.
  def test_string_values_of_whole_characters_in_the_same_encoding
    Parket.open(StringIO.new(delta_length_strings(%w[éa aé €]))) do |f|
      assert_equal "s: string not null", f.schema.to_s
      assert_equal %w[éa aé €], f.column("s").to_a
      assert_equal [[Encoding::UTF_8, true, true]], f.column("s").to_a.map { |s| [s.encoding, s.valid_encoding?, s.frozen?] }.uniq
      assert_equal [{ "s" => %w[éa aé €] }], f.each_batch.to_a
    end
    Parket.open(StringIO.new(delta_length_strings(%w[éa €], nulls: [false, true, false]))) do |f|
      assert_equal ["éa", nil, "€"], f.column("s").to_a
    end
    Parket.open(StringIO.new(delta_length_strings(%w[éa aé €], inside_a_struct: true))) do |f|
      assert_equal [{ "s" => "éa" }, { "s" => "aé" }, { "s" => "€" }], f.column("t").to_a
    end
  end

  # The same values read through a dictionary: a chunk that says all its
  # pages are dictionary-encoded is asked for dictionaries, and if its
  # pages turn out to be DELTA_LENGTH_BYTE_ARRAY after all, arrow-rs
  # builds a dictionary of what it decodes. The values of that are
  # checked like the cells of any string column.
  def delta_length_strings_said_to_be_dictionary_encoded(values)
    h = Handmade
    t = h::Thrift
    pages = h.data_page(values.size, h.delta_length(values), encoding: h::DELTA_LENGTH_BYTE_ARRAY)
    # A dictionary page where the data begins, one data page in
    # RLE_DICTIONARY, and the plain size of the values.
    claims = lambda do |offset|
      [[11, *t.i64(offset)], [13, *t.list(t::STRUCT, [t.struct([[1, *t.i32(0)], [2, *t.i32(8)], [3, *t.i32(1)]])])],
       [16, *t.nested([[1, *t.i64(values.sum(&:bytesize))]])]]
    end
    h.file(values.size, roots: 1, schema: [h.element("s", type: h::BYTE_ARRAY, converted: h::UTF8)],
                        leaves: [{ type: h::BYTE_ARRAY, path: ["s"], pages:, uncompressed: pages.bytesize + 8, meta: claims }])
  end

  def test_string_values_that_split_a_character_in_a_dictionary_arrow_builds
    whole = delta_length_strings_said_to_be_dictionary_encoded(%w[ab cd] * 64)
    split = delta_length_strings_said_to_be_dictionary_encoded(["ok", "x\xC3".b, "\xA9y".b, "ok"] * 32)

    Parket.open(StringIO.new(whole)) do |f|
      values = f.column("s").to_a

      assert_equal %w[ab cd] * 64, values
      # One String per value: the column was read as dictionary keys.
      assert_equal 2, values.uniq(&:object_id).size
    end
    Parket.open(StringIO.new(split)) do |f|
      error = assert_raises(Parket::FormatError) { f.column("s").to_a }

      assert_equal "a string column holds a value that starts in the middle of a UTF-8 character", error.message
      assert_raises(Parket::FormatError) { f.each_batch { nil } }
    end
  end

  # ARGV: a fixture, the position and the value of the byte to change,
  # and a column. Reads from a row other than the first, which is what
  # these scans have in common, and says how each ended.
  SCANS_WITH_AN_OFFSET = <<~'RUBY'
    require "parket"
    require "stringio"

    bytes = File.binread(ARGV[0])
    bytes.setbyte(Integer(ARGV[1]), Integer(ARGV[2]))
    column = ARGV[3]
    clock = -> { Process.clock_gettime(Process::CLOCK_MONOTONIC) }
    Parket.__send__(:_tuning, inline_bytes: 0)
    [0, 4].each do |threads|
      Parket.open(StringIO.new(bytes), threads:) do |f|
        scans = {
          "rows" => -> { f.each_row(columns: [column], offset: 1).to_a },
          "every column" => -> { f.each_row(offset: 3).to_a },
          "batches" => -> { f.each_batch(columns: [column], offset: 2, limit: 1).to_a },
          "column" => -> { f.column(column, offset: 1).to_a }
        }
        scans.each do |name, scan|
          began = clock.call
          ending = begin
            scan.call
            "returned"
          rescue Parket::FormatError => e
            e.message
          end
          puts "threads: #{threads}, #{name}: #{ending}#{' (after more than a second)' if clock.call - began > 1}"
        end
      end
      puts "threads: #{threads}, decode threads left: #{Parket.__send__(:_live_workers)}"
    end
  RUBY

  # A list column whose repetition levels run out before its page is
  # over, read with `offset:`. A read from the first row fails on such a
  # page. arrow-rs's way of skipping rows never ends on it, so a scan
  # that skipped never returned: on the calling thread, where no
  # Timeout and no signal but KILL could end it, and on a decode thread,
  # where the end of the scan then waited for that thread for ever. Each
  # of two files does it with one byte changed, which is why the scans
  # run in a process of their own, with a limit.
  #
  # In legacy_list.parquet byte 254 is the header of the first run of
  # the repetition levels of `tuples`, and in v2_zstd.parquet byte 1653
  # says that `s`, whose pages have no repetition levels, is OPTIONAL.
  def test_an_offset_into_a_list_column_whose_levels_run_out
    { ["legacy_list.parquet", 254, 0x03, 0xd5] => "tuples", ["v2_zstd.parquet", 1653, 0x02, 0x04] => "s" }
      .each do |(name, at, from, to), column|
      path = fixture("gen", name)

      assert_equal from, File.binread(path).getbyte(at), name
      output, status = run_ruby_within(60, SCANS_WITH_AN_OFFSET, path, at, to, column)

      assert_predicate status, :success?, output
      assert_equal <<~TEXT, output, name
        threads: 0, rows: Insufficient repetition levels read from column
        threads: 0, every column: Insufficient repetition levels read from column
        threads: 0, batches: Insufficient repetition levels read from column
        threads: 0, column: Insufficient repetition levels read from column
        threads: 0, decode threads left: 0
        threads: 4, rows: Insufficient repetition levels read from column
        threads: 4, every column: Insufficient repetition levels read from column
        threads: 4, batches: Insufficient repetition levels read from column
        threads: 4, column: Insufficient repetition levels read from column
        threads: 4, decode threads left: 0
      TEXT
    end
  end

  def test_format_error_is_a_parket_error
    error = assert_raises(Parket::Error) { open_bytes("not parquet") }
    assert_instance_of Parket::FormatError, error
  end

  def test_block_is_not_called_when_open_fails
    called = false

    assert_raises(Parket::FormatError) { Parket.open(StringIO.new("not parquet")) { called = true } }
    refute called
  end

  # --- UnsupportedError ------------------------------------------------

  # A footer ending in "PARE" instead of "PAR1" marks an encrypted file,
  # which is valid Parquet that this build does not read.
  def test_encrypted_footer_is_unsupported_not_malformed
    bytes = data_bytes
    bytes[-4, 4] = "PARE"

    error = assert_raises(Parket::UnsupportedError) { open_bytes(bytes) }
    assert_equal "Parquet file has an encrypted footer but the encryption feature is disabled", error.message
    assert_kind_of Parket::Error, error
  end

  # Two INT32 columns of the rows 7, 8, 9. The chunk of `secret` is
  # marked in the footer as encrypted, and its bytes are no page.
  def with_an_encrypted_column(marked: true)
    h = Handmade
    plain = h.data_page(3, [7, 8, 9].pack("l<*"))
    cipher = [28].pack("V") + ("\xA5".b * 40)
    # ColumnChunk.crypto_metadata: "encrypted with the footer key".
    mark = [8, h::Thrift::STRUCT, h::Thrift.struct([[1, h::Thrift::STRUCT, "\0".b]])]
    h.file(3, roots: 2, schema: [h.element("good", type: h::INT32), h.element("secret", type: h::INT32)],
              leaves: [{ type: h::INT32, path: ["good"], pages: plain },
                       { type: h::INT32, path: ["secret"], pages: cipher, chunk: marked ? [mark] : [] }])
  end

  def footer_walks = Parket.__send__(:_footer_walks)

  ENCRYPTED = 'column "secret" is encrypted (row group 0), and this build of parket does not decrypt; ' \
              "use columns: to read the other columns"

  # A file may be encrypted with its footer left readable, and then only
  # some of its columns need be encrypted. Such a file opens, and its
  # other columns read. The encrypted one is valid Parquet that this
  # build cannot read, and says so when it is read; it used to fail
  # at its first page as a corrupt file, with a message about Thrift.
  def test_an_encrypted_column_is_unsupported_and_the_others_read
    [0, 4].each do |threads|
      Parket.open(StringIO.new(with_an_encrypted_column), threads:) do |f|
        {
          "each_row" => -> { f.each_row { nil } },
          "each_row without a block" => -> { f.each_row.to_a },
          "the first row of an Enumerator" => -> { f.each_row.next },
          "each_batch" => -> { f.each_batch(as: :array) { nil } },
          "column" => -> { f.column("secret").to_a },
          "buffer" => -> { f.column("secret").to_buffer },
          "the row group" => -> { f.each_row(columns: ["secret"], row_groups: [0]) { nil } }
        }.each do |scan, read|
          assert_equal ENCRYPTED, assert_raises(Parket::UnsupportedError, scan, &read).message, scan
        end
        assert_equal [%w[good secret], 3], [f.column_names, f.num_rows]
        assert_equal [{ "good" => 7 }, { "good" => 8 }, { "good" => 9 }], f.each_row(columns: ["good"]).to_a
        assert_equal [7, 8, 9], f.column("good").to_buffer.to_a
      end
    end
  end

  # Which chunks are encrypted is in a part of the footer that arrow-rs
  # does not keep, and reading the footer a second time for it cost every
  # reader half as much again as opening the file: 0.35 ms became 0.53 ms
  # for a file of 200 columns. So the footer is read again only when a
  # scan has failed, once per reader, to say what kind of failure it was.
  # A scan that reads no page of an encrypted column therefore says
  # nothing about it: an Enumerator that is only made or asked its size,
  # and a scan of no rows.
  def test_the_footer_is_read_again_only_for_a_scan_that_failed
    before = footer_walks
    Parket.open(fixture("gen", "wide1000.parquet")) do |f|
      assert_equal [1, 2], [f.each_batch.size, f.each_row.count]
      assert_equal 2, f.column("c0").to_buffer.size
    end
    Parket.open(fixture("gen", "rg8.parquet"), threads: 4) { |f| assert_equal 1000, f.each_row(as: :array).count }

    assert_equal 0, footer_walks - before

    Parket.open(StringIO.new(with_an_encrypted_column)) do |f|
      assert_equal [3, 3, 1], [f.each_row(columns: ["secret"]).size, f.each_row.size, f.each_batch.size]
      assert_empty f.each_row(limit: 0).to_a
      assert_empty f.column("secret", limit: 0).to_a
      assert_equal [7, 8, 9], f.column("good").to_a
      assert_equal 0, footer_walks - before

      2.times do
        assert_equal ENCRYPTED, assert_raises(Parket::UnsupportedError) { f.column("secret").to_a }.message
        assert_equal 1, footer_walks - before
      end
    end
    # A failure that is not about the bytes of the file is not looked into.
    Parket.open(StringIO.new(with_an_encrypted_column)) do |f|
      assert_raises(Parket::ClosedError) { f.each_row(columns: ["good"]) { f.close } }
    end

    assert_equal 1, footer_walks - before
  end

  # The mark in the footer is what decides, not what the bytes look
  # like: the same bytes in a chunk that is not marked are a corrupt
  # page.
  def test_a_chunk_that_is_no_page_and_is_not_marked_is_malformed
    Parket.open(StringIO.new(with_an_encrypted_column(marked: false))) do |f|
      error = assert_raises(Parket::FormatError) { f.column("secret").to_a }

      assert_equal "Required field uncompressed_page_size is missing", error.message
      assert_equal [7, 8, 9], f.column("good").to_a
    end
  end

  # A column that reads is never refused, whatever the footer says of
  # it: here the chunk of a column of plain pages is marked as encrypted.
  # It used to be refused before a page of it was read.
  def test_a_marked_chunk_that_reads_is_read
    h = Handmade
    pages = h.data_page(3, [7, 8, 9].pack("l<*"))
    bytes = h.file(3, roots: 1, schema: [h.element("v", type: h::INT32)],
                      leaves: [{ type: h::INT32, path: ["v"], pages:, chunk: [ENCRYPTION_MARK] }])

    Parket.open(StringIO.new(bytes)) { |f| assert_equal [[7, 8, 9], [7, 8, 9]], [f.column("v").to_a, f.column("v").to_buffer.to_a] }
  end

  # ColumnChunk.crypto_metadata: "encrypted with the footer key".
  ENCRYPTION_MARK = [8, Handmade::Thrift::STRUCT, Handmade::Thrift.struct([[1, Handmade::Thrift::STRUCT, "\0".b]])].freeze

  # The file of with_an_encrypted_column, with its footer written by
  # +footer+ (see Handmade.file) and the chunk of `secret` marked by the
  # fields +chunk+.
  def encrypted_with(chunk: [ENCRYPTION_MARK], &footer)
    h = Handmade
    plain = h.data_page(3, [7, 8, 9].pack("l<*"))
    cipher = [28].pack("V") + ("\xA5".b * 40)
    h.file(3, roots: 2, schema: [h.element("good", type: h::INT32), h.element("secret", type: h::INT32)],
              leaves: [{ type: h::INT32, path: ["good"], pages: plain },
                       { type: h::INT32, path: ["secret"], pages: cipher, chunk: }], footer:)
  end

  # What reading `secret` of such a file ends in, after `good` has read.
  def secret_of(bytes)
    Parket.open(StringIO.new(bytes)) do |f|
      assert_equal [7, 8, 9], f.column("good").to_a
      error = assert_raises(Parket::Error) { f.column("secret").to_a }
      "#{error.class}: #{error.message}"
    end
  end

  NO_PAGE = "Parket::FormatError: Required field uncompressed_page_size is missing"

  # arrow-rs reads a footer in ways of its own, and the second look at
  # the footer has to see the chunks that arrow-rs sees. Each of these
  # footers is one that arrow-rs takes; none is what a writer produces.
  def test_the_look_for_encrypted_chunks_reads_a_footer_as_arrow_rs_does
    t = Handmade::Thrift
    plain = [{}, {}]
    marked = [{}, { chunk: [ENCRYPTION_MARK] }]
    list = ->(group) { [4, *t.list(t::STRUCT, [group])] }
    footers = {
      "as a writer has it" => [nil, "Parket::UnsupportedError: #{ENCRYPTED}"],
      # arrow-rs keeps the last list of row groups.
      "row groups twice, the first marked" =>
        [->(fields, group) { fields.insert(3, list[group.call(marked)]).tap { fields[4] = list[group.call(plain)] } }, NO_PAGE],
      "row groups twice, the second marked" =>
        [->(fields, group) { fields.insert(3, list[group.call(plain)]) }, "Parket::UnsupportedError: #{ENCRYPTED}"],
      # A struct ends at any byte whose low half is zero.
      "a footer that ends in 0x10" => [:stop, "Parket::UnsupportedError: #{ENCRYPTED}"],
      # A field arrow-rs knows is read as what it is, whatever type the
      # bytes state for it: here a set.
      "row groups as a set" =>
        [->(fields, _) { fields.map { |id, type, value| [id, id == 4 ? 10 : type, value] } }, "Parket::UnsupportedError: #{ENCRYPTED}"],
      # A varint may be longer than its value needs.
      "a version of eleven bytes" =>
        [->(fields, _) { fields.map { |id, type, value| id == 1 ? [id, type, "\x82#{"\x80" * 9}\x00".b] : [id, type, value] } },
         "Parket::UnsupportedError: #{ENCRYPTED}"]
    }

    footers.each do |name, (footer, expected)|
      bytes = footer == :stop ? encrypted_with : encrypted_with(&footer)
      if footer == :stop
        assert_equal 0, bytes.getbyte(-9)
        bytes.setbyte(-9, 0x10)
      end

      assert_equal expected, secret_of(bytes), name
    end
    # A field number is its low 16 bits: 65544 is field 8.
    assert_equal "Parket::UnsupportedError: #{ENCRYPTED}", secret_of(encrypted_with(chunk: [[65_544, *ENCRYPTION_MARK[1, 2]]]))
    # A chunk that states the field many times is one chunk.
    often = encrypted_with(chunk: [ENCRYPTION_MARK] + ([[8, 1, "".b]] * 5000))
    Parket.open(StringIO.new(often)) do |f|
      secret = f.column("secret")
      assert_equal [7, 8, 9], f.column("good").to_a
      before = ObjectSpace.memsize_of(f)
      assert_equal ENCRYPTED, assert_raises(Parket::UnsupportedError) { secret.to_a }.message
      # What the reader keeps of the look: one chunk, as two numbers.
      assert_equal 16, ObjectSpace.memsize_of(f) - before
    end
  end

  # A second list of column chunks in a row group goes on where the
  # first ended, for arrow-rs and so for the look: a mark in it is on a
  # chunk that no column has.
  def test_a_second_list_of_chunks_marks_none_of_the_columns
    plain = [{}, {}]
    marked = [{}, { chunk: [ENCRYPTION_MARK] }]
    bytes = encrypted_with(chunk: []) do |fields, group|
      fields.map { |id, type, value| id == 4 ? [4, *Handmade::Thrift.list(Handmade::Thrift::STRUCT, [group.call(plain, marked)])] : [id, type, value] }
    end

    assert_equal NO_PAGE, secret_of(bytes)
  end

  # A struct column with one encrypted leaf is named as the column it is.
  def test_an_encrypted_leaf_of_a_struct_names_its_column
    h = Handmade
    plain = h.data_page(3, [7, 8, 9].pack("l<*"))
    cipher = [28].pack("V") + ("\xA5".b * 40)
    bytes = h.file(3, roots: 2,
                      schema: [h.element("good", type: h::INT32), h.element("pair", children: 2),
                               h.element("open", type: h::INT32), h.element("shut", type: h::INT32)],
                      leaves: [{ type: h::INT32, path: ["good"], pages: plain },
                               { type: h::INT32, path: %w[pair open], like: 0 },
                               { type: h::INT32, path: %w[pair shut], pages: cipher, chunk: [ENCRYPTION_MARK] }])

    [0, 4].each do |threads|
      Parket.open(StringIO.new(bytes), threads:) do |f|
        error = assert_raises(Parket::UnsupportedError) { f.each_row { nil } }

        assert_equal 'column "pair" is encrypted (row group 0), and this build of parket does not decrypt; ' \
                     "use columns: to read the other columns", error.message
        assert_equal [7, 8, 9], f.column("good").to_a
      end
    end
  end

  # A column that is annotated as something its physical type cannot be:
  # an INT32 said to be a UUID. arrow-rs refuses the whole footer, so the
  # file does not open, and `columns:` has nothing to select from; the
  # message names the column. Without the annotation the same bytes
  # read.
  def test_a_column_with_an_annotation_its_type_cannot_have
    h = Handmade
    pages = h.data_page(3, [7, 8, 9].pack("l<*"))
    file = lambda do |logical|
      h.file(3, roots: 2, schema: [h.element("good", type: h::INT32), h.element("bad", type: h::INT32, logical:)],
                leaves: [{ type: h::INT32, path: ["good"], pages: }, { type: h::INT32, path: ["bad"], pages: }])
    end
    error = assert_raises(Parket::FormatError) { open_bytes(file.call(14)) }

    assert_equal "Cannot annotate Uuid from INT32 for field 'bad'", error.message
    Parket.open(StringIO.new(file.call(nil))) do |f|
      assert_equal [{ "good" => 7 }, { "good" => 8 }, { "good" => 9 }], f.each_row(columns: ["good"]).to_a
      assert_equal [7, 8, 9], f.column("bad").to_a
    end
  end

  # uuid.parquet with its column `raw16` renamed to +name+ in the schema.
  # The footer is the last 436 bytes before the 8 that close the file. A
  # name is stored behind its length; the schema's copy is at byte 517,
  # and the footer's own length is the four bytes before the magic.
  def with_column_renamed(name)
    bytes = File.binread(fixture("gen", "uuid.parquet"))
    raise "uuid.parquet changed" unless bytes[517, 6] == "\x05raw16".b && bytes[-8, 4].unpack1("V") == 436

    bytes[517, 6] = name.bytesize.chr.b + name.b
    bytes[-8, 4] = [436 + name.bytesize - 5].pack("V")
    bytes
  end

  # Byte 513 of uuid.parquet is the length of the fixed-size column that
  # was renamed, 16 as the zigzag varint 0x20. With its lowest bit set it
  # reads -17. arrow-rs quotes the column's name in its complaint, and a
  # name must not be able to turn a corrupt file into an unsupported one.
  def test_corrupt_file_is_not_unsupported_because_of_a_column_name
    ["encrypted footer", "encryption feature"].each do |name|
      bytes = with_column_renamed(name)
      assert_equal ["id", "maybe", name], Parket.open(StringIO.new(bytes), &:column_names)

      assert_equal 0x20, bytes.getbyte(513)
      bytes.setbyte(513, 0x21)
      error = assert_raises(Parket::FormatError) { open_bytes(bytes) }
      assert_equal "Invalid FIXED_LEN_BYTE_ARRAY length: -17 for field '#{name}'", error.message
    end
  end

  # --- ColumnNotFoundError ---------------------------------------------

  def test_unknown_column_lists_the_available_names
    schema = Parket.open(fixture("parquet-ruby", "data.parquet"), &:schema)

    error = assert_raises(Parket::ColumnNotFoundError) { schema.fetch("nope") }
    assert_equal 'column "nope" not found; available columns: "id", "name"', error.message
    assert_kind_of Parket::Error, error
  end

  def test_unknown_column_given_as_a_symbol
    schema = Parket.open(fixture("parquet-ruby", "data.parquet"), &:schema)

    error = assert_raises(Parket::ColumnNotFoundError) { schema.fetch(:Name) }
    assert_equal 'column "Name" not found; available columns: "id", "name"', error.message
  end

  def test_unknown_column_lists_at_most_twenty_names
    schema = Parket.open(fixture("parquet-ruby", "3-byte-decimal.parquet"), &:schema)

    error = assert_raises(Parket::ColumnNotFoundError) { schema.fetch("nope") }
    assert_equal 'column "nope" not found; available columns: "smallint_type", "int2_type", ' \
                 '"integer_type", "bigint_type", "int_type", "int4_type", "int8_type", ' \
                 '"decimal_precision_type", "numeric_precision_type", "real_type", "float4_type", ' \
                 '"double_precision_type", "float8_type", "float_type", "char_type", ' \
                 '"character_type", "varchar_type", "character_varying_type", "text_type", ' \
                 '"date_type", ... (18 more)', error.message
  end
end
