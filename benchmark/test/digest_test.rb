# frozen_string_literal: true

require_relative "helper"

# The checksum and the shape of a `:value` scan, and the rep calibration the
# worker shares with the floor binary. Nothing here starts a process.
class DigestTest < Minitest::Test
  # The surface the specification gives `Parket::Buffer`: Enumerable, so
  # `Kernel#Array` would turn one buffer into its values.
  class Buffer
    include Enumerable

    Field = Struct.new(:name, :type, :unit)

    attr_reader :type, :null_count, :field

    def initialize(type, values, name = type.to_s)
      @type = type
      @values = values
      @null_count = values.count(nil)
      @field = Field.new(name, type, nil)
    end

    def each(&block) = @values.each(&block)
    def to_a = @values.dup
    def size = @values.size
    def bytesize = @values.size * 8
    def pack_format = @type == :float64 ? "E*" : "q<*"
  end

  def setup
    # The base shape's `score` and `id` columns, rows 0...1000.
    @score = Buffer.new(:float64, Array.new(1000) { |i| i * 0.5 })
    @id = Buffer.new(:int64, Array.new(1000) { |i| i })
  end

  def test_one_buffer_digests_as_the_column_it_holds
    assert_equal 1000, Array(@score).size, "the stub is flattened by Kernel#Array, as a real buffer would be"
    assert_equal "1000:366aab0d", Bench::Digest.value(@score)
    assert_equal "1000:366aab0d", Bench::Digest.value([@score])
  end

  # T1 is `column(score).to_buffer`, which returns one bare buffer: what the
  # oracle expects of it has to be what the harness makes of that buffer.
  def test_the_closed_form_of_a_buffer_case_is_the_checksum_of_its_buffer
    first_thousand = Bench::CASE_BY_ID.fetch("T1").dup
    first_thousand.expect = first_thousand.expect.merge(rows: 0...1000)
    params = { "kind" => "base", "rows" => 1000, "null_pct" => 0 }
    assert_equal "1000:366aab0d", Bench::Oracle.new.checksum(first_thousand, params)
  end

  def test_several_buffers_digest_one_state_per_column
    assert_equal "1000:366aab0d.2b57c210", Bench::Digest.value([@score, @id])
  end

  def test_numbers_digest_as_text
    assert_equal "42", Bench::Digest.value(42)
    assert_equal "1:2", Bench::Digest.value([1, 2])
  end

  def test_the_shape_of_one_buffer_names_the_buffer
    shape = Bench.value_shape(@score)
    assert_equal "DigestTest::Buffer", shape[:container]
    assert_equal [{ type: "float64", size: 1000, null_count: 0, bytes: 8000 }], shape[:buffers]
  end

  def test_the_shape_of_a_list_of_buffers_names_each
    nullable = Buffer.new(:int64, [1, nil, 3])
    shape = Bench.value_shape([nullable, nullable])
    assert_equal "Array", shape[:container]
    assert_equal [{ type: "int64", size: 3, null_count: 1, bytes: 24 }] * 2, shape[:buffers]
  end

  def test_the_shape_of_a_number_has_no_buffers
    assert_equal({ unit: "value", container: "Integer", container_frozen: true }, Bench.value_shape(42))
    refute Bench.value_shape([1, 2]).key?(:buffers)
  end

  def test_listed_wraps_everything_but_an_array
    assert_equal [@score], Bench.listed(@score)
    assert_equal [1, 2], Bench.listed([1, 2])
    assert_equal [nil], Bench.listed(nil)
  end

  # Real buffers, of the columns whose packed numbers are not the objects
  # a row carries. The expected values are the fixture README's.
  def test_a_buffer_digests_as_the_objects_its_column_reads_as
    require "parket"
    Parket.open(File.join(BenchTest::FIXTURES, "temporal.parquet")) do |file|
      logical = ->(name) { Bench.logical(file.column(name).to_buffer) }
      assert_equal [0, 19_782, nil, -1, -25_567, 2_932_896, -719_162], file.column("date").to_buffer.to_a
      assert_equal [Date.new(1970, 1, 1), Date.new(2024, 2, 29), nil, Date.new(1969, 12, 31), Date.new(1900, 1, 1),
                    Date.new(9999, 12, 31), Date.new(1, 1, 1, Date::GREGORIAN)], logical.call("date")
      assert_equal [0, 45_296_789_000_000, nil, 1_000_000, 3_600_000_000_000, 86_399_999_000_000, 1_000_000_000],
                   logical.call("time_ms")
      assert_equal [0, 45_296_789_012_000, nil, 1000, 3_600_000_000_000, 86_399_999_999_000, 1_000_000_000],
                   logical.call("time_us")
      assert_equal [0, 45_296_789_012_345, nil, 1, 3_600_000_000_000, 86_399_999_999_999, 1_000_000_000],
                   logical.call("time_ns")
      assert_equal [Time.utc(1970, 1, 1), Time.utc(2023, 11, 14, 22, 13, 20, 123_000), nil,
                    Time.utc(1969, 12, 31, 23, 59, 59, 999_000), Time.utc(1900, 1, 1),
                    Time.utc(9999, 12, 31, 23, 59, 59, 999_000), Time.utc(1, 1, 1)], logical.call("ts_ms")
      assert_equal [Time.utc(1970, 1, 1), Time.utc(2023, 11, 14, 22, 13, 20, 123_456), nil,
                    Time.utc(1969, 12, 31, 23, 59, 59, 999_999), Time.utc(1900, 1, 1),
                    Time.utc(9999, 12, 31, 23, 59, 59, 999_999), Time.utc(1, 1, 1)], logical.call("ts_us_utc")
      nanos = logical.call("ts_ns")
      assert_equal [Time.utc(1970, 1, 1), Time.utc(2023, 11, 14, 22, 13, 20, 123_456.789r), nil,
                    Time.utc(1969, 12, 31, 23, 59, 59, 999_999.999r), Time.utc(1900, 1, 1),
                    Time.utc(2262, 4, 11, 23, 47, 16, 854_775.807r), Time.utc(1677, 9, 21, 0, 12, 43, 145_224.192r)], nanos
      assert_equal [true, 123_456_789], [nanos[1].utc?, nanos[1].nsec]

      # The digest is that of the objects, so a buffer agrees with the same
      # column read as rows or batches.
      %w[date time_ms time_us time_ns ts_ms ts_us ts_ns ts_ms_utc ts_us_utc ts_ns_utc].each do |name|
        column = file.column(name)
        assert_equal Bench::Digest.text(7, [Bench::Digest.column(column.to_a)]), Bench::Digest.value(column.to_buffer), name
      end
      checked = Bench.value_check([file.column("date").to_buffer, file.column("time_us").to_buffer], { "time_us" => nil })
      assert_equal({ checksum: "7:5315d1f9.628167e5", columns: %w[date time_us], states: %w[5315d1f9 628167e5],
                     canonical: { "time_us" => "628167e5" } }, checked.except(:shape))
      assert_equal [{ type: "int32", size: 7, null_count: 1, bytes: 28 }, { type: "int64", size: 7, null_count: 1, bytes: 56 }],
                   checked[:shape][:buffers]
    end
  end

  def test_a_boolean_buffer_digests_as_true_and_false
    require "parket"
    Parket.open(File.join(BenchTest::FIXTURES, "primitives.parquet")) do |file|
      buffer = file.column("bool").to_buffer
      assert_equal [1, 0, nil, 1, 0, 0, 1, nil], buffer.to_a
      assert_equal [true, false, nil, true, false, false, true, nil], Bench.logical(buffer)
      assert_equal "8:16f3d17a", Bench::Digest.value(buffer)
      assert_equal "8:16f3d17a", Bench::Digest.text(8, [Bench::Digest.column([true, false, nil, true, false, false, true, nil])])
      refute_equal "8:16f3d17a", Bench::Digest.text(8, [Bench::Digest.column(buffer.to_a)])
    end
  end

  # parquet-ruby's time of day is a Time on the day of the run.
  def test_a_time_of_day_is_brought_to_nanoseconds_since_midnight
    convert = Bench::TIME_OF_DAY.canon.fetch("parquet-ruby")
    assert_equal 0, convert.call(Time.utc(2026, 11, 28))
    assert_equal 86_413_000, convert.call(Time.utc(2026, 11, 28, 0, 0, 0, 86_413))
    assert_equal 12_961_950_000_000, convert.call(Time.utc(2026, 11, 28, 3, 36, 1, 950_000))
    assert_equal 86_399_999_999_000, convert.call(Time.utc(1999, 1, 1, 23, 59, 59, 999_999))
    assert_nil convert.call(nil)
    assert_nil Bench::TIME_OF_DAY.canon["parket"], "parket yields the common form"
  end

  TIMES_OF_DAY = [0, 86_413_000, nil, 12_961_950_000_000].freeze
  AS_TIMES = [Time.utc(2026, 11, 28), Time.utc(2026, 11, 28, 0, 0, 0, 86_413), nil,
              Time.utc(2026, 11, 28, 3, 36, 1, 950_000)].freeze

  # The same column as the two gems yield it: the checksums differ, the
  # digests of the common form do not.
  def test_a_mapped_column_is_digested_a_second_time_in_the_common_form
    kase = Bench::Case.new(id: "X", mapped: { "t" => Bench::TIME_OF_DAY })
    assert_equal({ "t" => nil }, kase.canon("parket"))
    assert_equal({}, Bench::Case.new(id: "Y").canon("parket"))

    integers = Bench::Check.new(:row_hash, kase.canon("parket"))
    TIMES_OF_DAY.each_with_index { |value, index| integers.to_proc.call({ "id" => index, "t" => value }) }
    assert_equal({ checksum: "4:24027740.0ae5f7fa", columns: %w[id t], states: %w[24027740 0ae5f7fa],
                   canonical: { "t" => "0ae5f7fa" } }, integers.result.except(:shape))

    times = Bench::Check.new(:row_hash, kase.canon("parquet-ruby"))
    AS_TIMES.each_with_index { |value, index| times.to_proc.call({ "id" => index, "t" => value }) }
    assert_equal({ checksum: "4:24027740.cd7e3cc0", columns: %w[id t], states: %w[24027740 cd7e3cc0],
                   canonical: { "t" => "0ae5f7fa" } }, times.result.except(:shape))

    batches = Bench::Check.new(:batch_hash, kase.canon("parquet-ruby"))
    batches.to_proc.call({ "id" => [0, 1], "t" => AS_TIMES[0, 2] })
    batches.to_proc.call({ "id" => [2, 3], "t" => AS_TIMES[2, 2] })
    assert_equal times.result.except(:shape), batches.result.except(:shape)
  end

  # A value that is not the declared one in the common form either: the
  # second digest tells it from a mapping.
  def test_a_mapped_column_with_another_value_differs_in_the_common_form_too
    off = AS_TIMES.dup
    off[1] = Time.utc(2026, 11, 28, 0, 0, 0, 86_414)
    check = Bench::Check.new(:row_hash, { "t" => Bench::TIME_OF_DAY.canon["parquet-ruby"] })
    off.each_with_index { |value, index| check.to_proc.call({ "id" => index, "t" => value }) }
    refute_equal "0ae5f7fa", check.result[:canonical]["t"]
  end

  def test_array_units_name_their_columns_by_position
    check = Bench::Check.new(:row_array)
    check.to_proc.call([1, "a"])
    assert_equal({ checksum: "1:00000001.e8b7be43", columns: %w[0 1], states: %w[00000001 e8b7be43], canonical: {} },
                 check.result.except(:shape))
  end

  # The fold of an Integer keeps its low 64 bits. Without more, a u64 above
  # 2**63 and the int64 with the same bits would digest alike, and a gem that
  # read an unsigned column as signed would agree with one that read it right.
  def test_an_unsigned_value_digests_unlike_the_signed_value_with_its_bits
    cell = ->(value) { Bench::Digest.hex(Bench::Digest.cell(value)) }
    # Inside the signed range the digest is the fold it always was, so the
    # closed forms and every recorded column digest stand.
    assert_equal %w[00000000 00000001 00000000 40000000 80000000 80000000 401e847f],
                 [0, 1, -1, 2**62, (2**63) - 1, -(2**63), (2**62) + 1_999_999].map(&cell)
    # Outside it the digits decide.
    assert_equal %w[bffe511a d255174f 26f700a0], [(2**64) - 1, 2**63, 2**64].map(&cell)
    [[(2**64) - 1, -1], [2**63, -(2**63)], [2**64, 0], [(2**63) + 5, 5 - (2**63)], [-(2**63) - 1, (2**63) - 1]].each do |a, b|
      refute_equal cell.call(a), cell.call(b), "#{a} and #{b} have the same low 64 bits"
    end
  end

  # The upper half of the u64 range, as the benchmark's numeric shape holds
  # it, read right and read as int64: as batches, as rows and from a buffer.
  def test_a_u64_column_read_as_signed_is_a_checksum_mismatch
    unsigned = Array.new(1000) { |i| (2**63) - 500 + i }
    signed = unsigned.pack("Q<*").unpack("q<*")
    assert_equal [(2**63) - 500, (2**63) - 1, -(2**63), -(2**63) + 499], signed.values_at(0, 499, 500, 999)

    batches = [unsigned, signed].map do |values|
      check = Bench::Check.new(:batch_hash)
      check.to_proc.call({ "u64" => values })
      check.result
    end
    assert_equal %w[1000:d071041e 1000:91ba3620], batches.map { |result| result[:checksum] }
    assert_equal [%w[Integer], %w[Integer]], batches.map { |result| result[:shape][:columns].first[:classes] }

    rows = [unsigned, signed].map do |values|
      check = Bench::Check.new(:row_array)
      values.each { |value| check.to_proc.call([value]) }
      check.checksum
    end
    assert_equal %w[1000:d071041e 1000:91ba3620], rows

    # A buffer whose `to_a` unpacks `q` where the column wants `Q`.
    buffers = [unsigned, signed].map { |values| Bench::Digest.value(Buffer.new(:uint64, values, "u64")) }
    assert_equal %w[1000:d071041e 1000:91ba3620], buffers
  end

  # The base rows as the two kinds of Ruby loop build them: equal rows, and
  # of `cat` a String for every row or the five of `CATS`. The comment on
  # `RubyScans` says which gem each stands for.
  def test_the_ruby_loops_build_the_strings_they_say
    first = lambda do |scan|
      rows = []
      scan.run.call(nil) do |row|
        rows << row
        break if rows.size == 5000
      end
      rows
    end
    cats = ->(rows) { rows.map { |row| row.is_a?(Hash) ? row["cat"] : row[4] } }
    objects = ->(strings) { strings.map(&:object_id).uniq.size }
    scans = Bench::RubyScans
    copied = first.call(scans.arrays)
    shared = first.call(scans.arrays(share_cat: true))
    assert_equal [0, 0, 0.0, "user-0", "alpha"], copied.first
    assert_equal [4999, 99, 2499.5, "user-4999", "epsilon"], copied.last
    assert_equal copied, shared
    assert_equal [5000, 5], [objects.call(cats.call(copied)), objects.call(cats.call(shared))]
    assert_equal [5000, 5000], [copied, shared].map { |rows| objects.call(rows.map { |row| row[3] }) }
    assert(cats.call(shared).all? { |cat| cat.frozen? && Bench::CATS.any? { |known| known.equal?(cat) } })

    copied = first.call(scans.hashes)
    shared = first.call(scans.hashes(share_cat: true))
    assert_equal({ "id" => 4999, "age" => 99, "score" => 2499.5, "name" => "user-4999", "cat" => "epsilon" }, copied.last)
    assert_equal copied, shared
    assert_equal [5000, 5], [objects.call(cats.call(copied)), objects.call(cats.call(shared))]

    # The matrix runs one of each, under ids that say which.
    calls = %w[F1 F1s F2 F2s].map { |id| Bench::CASE_BY_ID.fetch(id).scans.fetch("ruby").call }
    assert_equal ["2000000.times { [..] }", "2000000.times { [..] }, cat shared", "2000000.times { {..} }",
                  "2000000.times { {..} }, cat shared"], calls
  end

  # A cell of a nested column can hold any number of Strings, and the sample
  # keeps every one alive: it stops at SAMPLE_CELLS of them, all told.
  def test_the_sample_of_nested_strings_is_bounded
    check = Bench::Check.new(:row_array)
    check.to_proc.call([Array.new(150_000) { |i| "a#{i}" }, { "k" => Array.new(100_000) { |i| "b#{i}" } }])
    columns = check.shape[:columns]
    assert_equal [150_000, 50_000], columns.map { |column| column[:strings][:cells] }
    assert_equal [150_000, 50_000], columns.map { |column| column[:strings][:objects] }
    assert_equal 200_000, Bench::Check::SAMPLE_CELLS
  end

  # The pass over the units a consuming scan reads is only after the
  # objects: it stops once the sample is full.
  def test_the_shape_of_consumed_units_is_taken_from_the_first_of_them
    yielded = 0
    rows = Bench::Scan.new(:row_hash, "rows", lambda { |_path, &block|
      100_000.times do |i|
        yielded += 1
        block.call({ "id" => i, "cat" => Bench::CATS[i % 5] })
      end
    })
    shape = Bench.consumed_shape(rows, nil)
    assert_equal 10_000, yielded
    assert_equal({ unit: "row_hash", sampled_rows: 10_000, container: "Hash", container_frozen: false,
                   keys: { classes: %w[String], frozen: true, same_objects_every_unit: true },
                   columns: [{ name: "id", classes: %w[Integer] },
                             { name: "cat", classes: %w[String],
                               strings: { cells: 10_000, objects: 5, values: 5, frozen: true, encodings: %w[UTF-8] } }] },
                 shape)

    # Batches: the sample is full inside the second batch of 8192 rows.
    yielded = 0
    batches = Bench::Scan.new(:batch_array, "batches", lambda { |_path, &block|
      10.times do
        yielded += 1
        block.call([Array.new(8192) { |i| "s#{i}" }])
      end
    })
    shape = Bench.consumed_shape(batches, nil)
    assert_equal 2, yielded
    assert_equal [10_000, "batch_array"], shape.values_at(:sampled_rows, :unit)
    refute shape.key?(:units)
    refute shape.key?(:rows)
  end

  def test_a_short_case_is_repeated_until_a_rep_is_long_enough
    assert_equal 1, Bench.inner_for(0.06)
    assert_equal 1, Bench.inner_for(0.05)
    assert_equal 50, Bench.inner_for(0.001)
    assert_equal 3847, Bench.inner_for(0.000_013)
    assert_equal 10_000, Bench.inner_for(1e-9)
    assert_equal 10_000, Bench.inner_for(0.0)
  end
end
