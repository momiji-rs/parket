# frozen_string_literal: true

require "test_helper"
require "stringio"
require "tmpdir"
require_relative "handmade"

# Schemas nested deeper than any writer nests them. arrow-rs recurses once
# per level when it loads a footer and when it builds readers, with
# nothing to stop it, and a stack that runs out is not an error anything
# can rescue: the process dies, at once on a fiber and at the second
# attempt on a thread. A file of a few kilobytes is enough. So everything
# here that could go wrong runs in a child process, on the main thread, a
# thread, a fiber and the fiber behind Enumerator#next.
class DeepSchemaTest < Minitest::Test
  HANDMADE = File.expand_path("handmade.rb", __dir__)

  PRELUDE = <<~'RUBY'
    require "stringio"
    require "parket"
    require ARGV[0]

    STACKS = {
      "main" => ->(&work) { work.call },
      "thread" => ->(&work) { Thread.new(&work).value },
      "fiber" => ->(&work) { Fiber.new(&work).resume },
      "enumerator" => ->(&work) { Enumerator.new { |out| out << work.call }.next }
    }.freeze

    def outcome
      yield
    rescue Exception => e
      "#{e.class}: #{e.message}"
    end

    def kind
      yield
    rescue Exception => e
      e.class.name
    end

    # How many containers the value at the bottom of `cell` sits in, and
    # that value.
    def core(cell, levels = 0)
      case cell
      when Hash then core(cell.values.first, levels + 1)
      when Array then core(cell.first, levels + 1)
      else [levels, cell]
      end
    end

    # The footer of `bytes` with its version written the long way, as a
    # field header without a delta followed by the field id: valid, and
    # not how any writer starts a footer.
    def long_form_version(bytes)
      length = bytes[-8, 4].unpack1("V")
      footer = bytes[-8 - length, length]
      footer[0, 2] = "\x05\x02\x02".b
      bytes[0, bytes.bytesize - 8 - length] + footer + [footer.bytesize].pack("V") + "PAR1".b
    end
  RUBY

  # Opens each file three times in a row on each kind of stack, then runs
  # the GC, which frees whatever the failed opens left.
  TOO_DEEP = <<~'RUBY'
    files = {
      "65 levels of groups" => Handmade.deep(64),
      "65 levels of lists" => Handmade.deep(64, repeated: true),
      "1001 levels" => Handmade.deep_footer(1_000),
      "1001 levels, unusual footer" => long_form_version(Handmade.deep_footer(1_000)),
      "20001 levels" => Handmade.deep_footer(20_000),
      "100001 levels" => Handmade.deep_footer(100_000),
      "300001 levels" => Handmade.deep_footer(300_000)
    }
    files.each do |name, bytes|
      STACKS.each do |stack, run|
        outcomes = run.call do
          Array.new(3) { outcome { Parket.open(StringIO.new(bytes), &:num_rows) } }.tap { GC.start }
        end
        puts "#{name}, #{stack}: #{outcomes.tally.map { |result, count| "#{result} x#{count}" }.join(", ")}"
      end
    end
    path = File.join(ARGV[1], "deep.parquet")
    File.binwrite(path, files.fetch("1001 levels"))
    puts "by path: #{outcome { Parket.open(path, &:num_rows) }}"
    puts "as a File: #{outcome { File.open(path, "rb") { |file| Parket.open(file, &:num_rows) } }}"
  RUBY

  TOO_DEEP_OUTPUT = <<~TEXT
    65 levels of groups, main: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    65 levels of groups, thread: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    65 levels of groups, fiber: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    65 levels of groups, enumerator: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    65 levels of lists, main: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    65 levels of lists, thread: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    65 levels of lists, fiber: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    65 levels of lists, enumerator: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    1001 levels, main: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    1001 levels, thread: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    1001 levels, fiber: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    1001 levels, enumerator: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    1001 levels, unusual footer, main: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    1001 levels, unusual footer, thread: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    1001 levels, unusual footer, fiber: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    1001 levels, unusual footer, enumerator: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    20001 levels, main: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    20001 levels, thread: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    20001 levels, fiber: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    20001 levels, enumerator: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    100001 levels, main: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    100001 levels, thread: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    100001 levels, fiber: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    100001 levels, enumerator: Parket::UnsupportedError: schema nests deeper than 64 levels x3
    300001 levels, main: Parket::UnsupportedError: the footer may describe 300002 schema elements, and parket reads at most 262144 x3
    300001 levels, thread: Parket::UnsupportedError: the footer may describe 300002 schema elements, and parket reads at most 262144 x3
    300001 levels, fiber: Parket::UnsupportedError: the footer may describe 300002 schema elements, and parket reads at most 262144 x3
    300001 levels, enumerator: Parket::UnsupportedError: the footer may describe 300002 schema elements, and parket reads at most 262144 x3
    by path: Parket::UnsupportedError: schema nests deeper than 64 levels
    as a File: Parket::UnsupportedError: schema nests deeper than 64 levels
  TEXT

  # One level past the limit and far past it, the file is refused at open
  # with an error of parket's own, every time: not SystemStackError once
  # and a dead process after that.
  def test_schema_nested_past_the_limit_is_refused_at_open
    Dir.mktmpdir do |dir|
      output, status = run_ruby(PRELUDE + TOO_DEEP, HANDMADE, dir)

      assert_predicate status, :success?, "#{status.inspect} #{output}"
      assert_equal TOO_DEEP_OUTPUT, output
    end
  end

  # What a file at the limit must still do on each kind of stack. arrow-rs
  # walks "deep" to build the reader of any column, selected or not. As 63
  # groups around its leaf, "deep" is a struct in a struct 63 times over
  # and is read. As 63 repeated groups it is 63 lists of a struct each,
  # 126 containers, which is more than a column may nest, so a whole row
  # cannot be read either. "tail" is a UUID.
  AT_THE_LIMIT = <<~'RUBY'
    files = {
      "64 levels of groups" => Handmade.deep(63),
      "64 levels of lists" => Handmade.deep(63, repeated: true),
      "64 levels, unusual footer" => long_form_version(Handmade.deep(63))
    }
    files.each do |name, bytes|
      STACKS.each do |stack, run|
        seen = run.call do
          Parket.open(StringIO.new(bytes)) do |f|
            [f.column_names, f.schema["flat"].type, f.schema["deep"].type, f.schema["tail"].type,
             f.each_row(as: :array, columns: ["flat"]).next,
             f.each_row(as: :array, columns: ["flat"]).to_a,
             f.each_batch(as: :array, columns: ["flat"]).to_a,
             f.column("flat").to_a,
             kind { f.each_row.map { |row| [row["flat"], core(row["deep"]), row["tail"]] } },
             kind { f.column("deep").to_a.map { |cell| core(cell) } },
             kind { f.each_row(columns: ["nope"]).to_a }]
          end
        end
        puts "#{name}, #{stack}: #{seen.inspect}"
      end
    end
  RUBY

  # "tail" is the column after "deep": its type is only right if the
  # walk over the schema kept count of the leaves below "deep", and its
  # cells only read as UUIDs if the scan found the same leaf for it.
  def at_the_limit(name, deep_type, rows, deep_cells)
    seen = [%w[flat deep tail], :int32, deep_type, :uuid, [0], [[0], [1], [2]], [[[0, 1, 2]]], [0, 1, 2],
            rows, deep_cells, "Parket::ColumnNotFoundError"]
    %w[main thread fiber enumerator].map { |stack| "#{name}, #{stack}: #{seen.inspect}\n" }.join
  end

  def test_schema_nested_to_the_limit_is_read_on_every_stack
    output, status = run_ruby(PRELUDE + AT_THE_LIMIT, HANDMADE)

    assert_predicate status, :success?, "#{status.inspect} #{output}"
    structs = [[63, 0], [63, 1], [63, 2]]
    rows = [[0, [63, 0], "00000000-0000-0000-0000-000000000000"],
            [1, [63, 1], "01010101-0101-0101-0101-010101010101"],
            [2, [63, 2], "02020202-0202-0202-0202-020202020202"]]
    assert_equal at_the_limit("64 levels of groups", :struct, rows, structs) +
                 at_the_limit("64 levels of lists", :list, "Parket::UnsupportedError", "Parket::UnsupportedError") +
                 at_the_limit("64 levels, unusual footer", :struct, rows, structs), output
  end

  # Nested scans of a file at the limit, until the stack runs out. The
  # readers of a nested schema take more stack to build than a scan is
  # sure to have, and are built elsewhere when it does not.
  def test_running_out_of_stack_in_scans_of_a_deeply_nested_file_raises_every_time
    Dir.mktmpdir do |dir|
      runs = { "groups" => Handmade.deep(63), "lists" => Handmade.deep(63, repeated: true) }.map do |name, bytes|
        path = File.join(dir, "#{name}.parquet")
        File.binwrite(path, bytes)
        [name, start_ruby(NESTED_SCANS, path, "hash", "flat", rlimit_stack: 2 << 20)]
      end

      runs.each do |name, child|
        output, status = finish_ruby(child)

        assert_predicate status, :success?, "#{name}: #{status.inspect} #{output}"
        assert_equal "main: SystemStackError x48\nthread: SystemStackError x48\n" \
                     "fiber: SystemStackError x48\nthen 2 rows\n", output, name
      end
    end
  end

  # In this process: the limit is a number of levels, 64, of which a
  # top-level column is the first.
  def test_the_limit_is_sixty_four_levels
    assert_equal 0, Parket.open(StringIO.new(Handmade.deep_footer(63)), &:num_rows)
    error = assert_raises(Parket::UnsupportedError) { Parket.open(StringIO.new(Handmade.deep_footer(64))) }
    assert_equal "schema nests deeper than 64 levels", error.message
    assert_kind_of Parket::Error, error
  end

  # A column list used to be checked against a schema that could not be
  # described past 128 levels, so one deep column took every other column
  # down with it. There is one limit now, at open: a file that opens has
  # a schema, and `columns:` reads around the column that cannot be read.
  def test_deep_column_does_not_stand_in_the_way_of_the_others
    Parket.open(StringIO.new(Handmade.deep(63, repeated: true))) do |f|
      assert_equal %w[flat deep tail], f.column_names
      assert_equal [{ "flat" => 0 }, { "flat" => 1 }, { "flat" => 2 }], f.each_row(columns: ["flat"]).to_a
      assert_equal [{ "flat" => [0, 1, 2] }], f.each_batch(columns: [:flat]).to_a
      assert_equal [0, 1, 2], f.column("flat").to_a
      assert_equal 3, f.each_row(columns: ["flat"]).size
      assert_raises(Parket::ColumnNotFoundError) { f.each_row(columns: ["nope"]) }
      assert_raises(Parket::UnsupportedError) { f.each_row }
      assert_raises(Parket::UnsupportedError) { f.each_row(columns: ["deep"]) }
    end
  end
end
