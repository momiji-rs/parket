# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "stringio"
require "timeout"
require "tmpdir"

# What Ruby code that the writer runs may do to it. The writer calls a
# method of a value to read it (`utc` and `utc_offset`, `jd`, `to_s` and
# `exponent`), asks a row that is a Hash how it compares its keys and
# has it compare them, and calls `write` on an IO; and each of these may
# call the writer back, take the rows away, move the heap, raise, be
# interrupted, or return twice through a continuation. Nothing of that
# crashes: it ends in an error, or in a file in which every cell is a
# value that its place held. And a writer is for one caller at a time.
class WriteReentrancyTest < Minitest::Test
  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  def read_rows
    Parket.open(@out) { |f| f.each_row(as: :array).to_a }
  end

  # What every frame that a continuation brings back fails with.
  REENTERED = "RuntimeError: writer re-entered through a continuation after the call into Ruby it was captured in had " \
              "returned"

  # --- every call the writer makes, and everything it may do -----------

  # ARGV: the file, and the method the writer is to call: "utc",
  # "utc_offset", "jd", "to_s", "exponent", "compare_by_identity?",
  # "eql?" or "write". For each thing the method may do, and each way of
  # appending, ten rows are appended to a writer of their own, and the
  # third call of the method in that append does the thing. Prints what
  # the method was told, how the append ended, how many rows the file
  # has, and whether every cell of it is a value that its place held; or
  # that the writer failed, and that what it wrote is no file.
  MEDDLING = <<~'RUBY'
    require "bigdecimal"
    require "date"
    require "stringio"
    require "parket"

    out, callable = ARGV
    $hook = nil
    $calls = 0
    # Runs the hook of the append under way in the third call of the callable.
    FIRE = lambda do
      $calls += 1
      next unless $hook && $calls == 3

      hook = $hook
      $hook = nil
      hook.call
    end

    class Stamp
      def initialize(at, method)
        @at = at
        @method = method
      end

      def utc
        FIRE.call if @method == "utc"
        Time.at(@at).utc
      end

      def utc_offset
        FIRE.call if @method == "utc_offset"
        0
      end
    end

    class Day < Date
      def jd
        FIRE.call
        super
      end
    end

    class Nosy < Hash
      def compare_by_identity?
        FIRE.call
        super
      end
    end

    class Name < String; end

    class Sink
      attr_reader :bytes

      def initialize = @bytes = +"".b

      def write(bytes)
        FIRE.call
        @bytes << bytes
        bytes.bytesize
      end
    end

    # The type of the column, a cell of row `index` that makes the call, and
    # what the cell reads back as.
    type, cell, plain = case callable
                       when "utc" then ["timestamp(us, UTC)", ->(index) { Stamp.new(index, "utc") }, ->(index) { Time.at(index) }]
                       when "utc_offset" then ["timestamp(us)", ->(index) { Stamp.new(index, "utc_offset") }, ->(index) { Time.at(index) }]
                       when "jd" then ["date", ->(index) { Day.new(2026, 1, 1 + index) }, ->(index) { Date.new(2026, 1, 1 + index) }]
                       when "to_s", "exponent"
                         ["decimal(9, 2)", ->(index) { BigDecimal("#{index}.25") }, ->(index) { BigDecimal("#{index}.25") }]
                       else ["int32", ->(index) { index * 3 }, ->(index) { index * 3 }]
                       end
    other, other_read = case type
                        when /timestamp/ then [Time.at(77).utc, Time.at(77)]
                        when "date" then [Date.new(1999, 9, 9), Date.new(1999, 9, 9)]
                        when /decimal/ then [77, BigDecimal("77")]
                        else [77, 77]
                        end

    case callable
    when "to_s", "exponent"
      Parket.__send__(:_write_tuning, decimal_route: callable.to_sym)
      BigDecimal.prepend(Module.new do
        define_method(callable.to_sym) do |*arguments|
          FIRE.call
          super(*arguments)
        end
      end)
    when "eql?"
      # A Hash compares two plain Strings itself, and Ruby 3.4 calls a
      # redefined `eql?` of a String only where its `==` is redefined too.
      class String
        alias_method :plain_eql?, :eql?
        alias_method :plain_equal?, :==

        def ==(other) = plain_equal?(other)

        def eql?(other)
          FIRE.call if $writer && plain_eql?(other)
          plain_eql?(other)
        end
      end
    end

    # And a call of `write` for every row group: one for every byte there is.
    Parket.__send__(:_write_tuning, handoff_rows: 4, grid_rows: 2, drain_bytes: 1)
    schema = { id: "int64 not null", c: type }
    key = ->(name) { callable == "eql?" ? Name.new(name) : name.to_sym }
    hash = lambda do |row|
      pairs = { key.call("id") => row[0], key.call("c") => row[1] }
      callable == "compare_by_identity?" ? Nosy[pairs] : pairs
    end
    keyed = %w[compare_by_identity? eql?].include?(callable)
    shapes = {
      "append_rows" => ->(w) { w.append_rows($rows) },
      "<<" => ->(w) { $rows.each { |row| w << row } },
      "append_batch" => ->(w) { w.append_batch($columns) },
      "append_rows of Hashes" => ->(w) { w.append_rows($rows) },
      "<< of Hashes" => ->(w) { $rows.each { |row| w << row } }
    }
    shapes = shapes.select { |name, _| name.include?("Hashes") } if keyed
    tried = lambda do |&call|
      call.call
      "no error"
    rescue Parket::Error => error
      "#{error.class}: #{error.message}"
    end
    extra = [99, nil]
    actions = {
      "<<" => -> { tried.call { $writer << extra } },
      "append_rows" => -> { tried.call { $writer.append_rows([extra]) } },
      "append_batch" => -> { tried.call { $writer.append_batch([[99], [nil]]) } },
      "close" => -> { tried.call { $writer.close } },
      "abort" => -> { tried.call { $writer.abort } },
      "a cell is replaced" => lambda {
        if $columns then $columns[1][9] = other
        elsif $rows[9].is_a?(Hash) then $rows[9][$rows[9].keys[1]] = other
        else $rows[9][1] = other
        end
        :replaced
      },
      "a row is emptied" => lambda {
        $columns ? $columns[1].clear : $rows[9].clear
        :emptied
      },
      "the rows are emptied" => lambda {
        ($columns || $rows).clear
        :emptied
      },
      "the heap is moved" => lambda {
        GC.compact if GC.respond_to?(:compact)
        GC.start
        :moved
      },
      "it raises" => -> { raise IOError, "no answer" },
      "it throws" => -> { throw :out, :thrown }
    }
    actions.each do |action, act|
      shapes.each do |shape, append|
        rows = Array.new(10) { |index| [index, cell.call(index)] }
        $columns = shape == "append_batch" ? rows.transpose : nil
        $rows = shape.include?("Hashes") ? rows.map { |row| hash.call(row) } : rows
        destination = callable == "write" ? Sink.new : out
        options = callable == "write" ? { threads: 0, row_group_rows: 2 } : {}
        $writer = writer = Parket.write(destination, schema:, **options)
        said = :never
        $calls = 0
        $hook = lambda {
          said = :called
          said = act.call
        }
        outcome = begin
          thrown = catch(:out) do
            append.call(writer)
            nil
          end
          thrown ? "thrown" : "appended"
        rescue ArgumentError, TypeError, IOError => error
          error.class.name
        end
        $hook = nil
        $writer = nil
        # A writer that failed has no file: that is what leaving the
        # `write` of its IO does to it.
        file = begin
          writer.close
        rescue Parket::ClosedError
          nil
        end
        source = callable == "write" ? StringIO.new(destination.bytes) : out
        read = begin
          Parket.open(source) { |f| f.each_row(as: :array).to_a }
        rescue Parket::FormatError, Errno::ENOENT
          nil
        end
        if file
          ids = read.map(&:first)
          # Every cell is a value that its place held, at one time or another.
          held = ids == (0...ids.size).to_a && file.num_rows == ids.size &&
                 read.all? { |id, value| value == plain.call(id) || (id == 9 && value == other_read) }
          puts "#{action} in #{shape}: #{said}, #{outcome}, #{ids.size} rows, #{held ? "held" : "NOT HELD #{read.inspect}"}"
        else
          puts "#{action} in #{shape}: #{said}, #{outcome}, failed, #{read ? "A FILE ALL THE SAME" : "no file"}"
        end
      end
    end
    puts "done"
  RUBY

  IN_USE = "Parket::Error: writer is in use"

  # What the script prints for +method+, checked: the method was called
  # in every append, the writer was in use for whatever it asked of it,
  # and every file is made of values that were there.
  def meddled(method)
    output, status = run_ruby_within(120, MEDDLING, @out, method)
    lines = output.lines(chomp: true)

    assert_predicate status, :success?, "#{method}: #{status.inspect} #{output}"
    assert_equal "done", lines.pop, output
    keyed = %w[compare_by_identity? eql?].include?(method)
    shapes = ["append_rows of Hashes", "<< of Hashes"]
    shapes = ["append_rows", "<<", "append_batch"] + shapes unless keyed
    asked = %w[<< append_rows append_batch close abort]
    done = { "a cell is replaced" => "replaced", "a row is emptied" => "emptied", "the rows are emptied" => "emptied",
             "the heap is moved" => "moved" }
    left = { "it raises" => "IOError", "it throws" => "thrown" }

    assert_equal (asked + done.keys + left.keys).product(shapes).map { |action, shape| "#{action} in #{shape}" },
                 lines.map { |line| line[/\A(.*?): /, 1] }, method
    lines.each do |line|
      action = line[/\A(.*?) in /, 1]
      if asked.include?(action)
        assert line.end_with?(": #{IN_USE}, appended, 10 rows, held"), "#{method}: #{line}"
      elsif left.key?(action)
        # What leaves a method of a value leaves the writer as it was
        # before the chunk; what leaves the `write` of an IO fails it.
        ending = method == "write" ? "failed, no file" : "\\d+ rows, held"
        assert_match(/: called, #{left.fetch(action)}, #{ending}\z/, line, method)
      else
        assert_match(/: #{done.fetch(action)}, (appended|ArgumentError|TypeError), \d+ rows, held\z/, line, method)
      end
      # Moving the heap and putting a value in changes no row count.
      assert_includes line, "appended, 10 rows" if ["a cell is replaced", "the heap is moved"].include?(action)
    end
  end

  %w[utc utc_offset jd to_s exponent compare_by_identity? eql? write].each do |method|
    define_method("test_what_#{method.delete("?")}_may_do_to_the_writer_and_its_rows") { meddled(method) }
  end

  # --- what a method of a value may do: `utc` and `jd` ------------------

  # An object whose `utc` runs the block it was made with.
  class Hooked
    def initialize(&hook)
      @hook = hook
    end

    def utc
      @hook.call
      Time.at(0).utc
    end

    def utc_offset = 0
  end

  SCHEMA = { id: "int64 not null", t: "timestamp(us, UTC)" }.freeze

  # What a method raises goes to the caller as it is, and the rows of the
  # chunk that was being converted are not appended: an exception of the
  # caller's own says nothing of a row.
  def test_an_exception_from_a_method_of_a_value_passes_through
    failing = Hooked.new { raise IOError, "no clock" }
    rows = Array.new(7) { |index| [index, index == 4 ? failing : Time.at(index)] }
    # With a hand-off every three rows on a grid of two, the fifth row is
    # in the third chunk: the two before that are in the file.
    { {} => 0, { handoff_rows: 3, grid_rows: 2 } => 3 }.each do |tuning, appended|
      with_write_tuning(**tuning) do
        Parket.write(@out, schema: SCHEMA) do |w|
          error = assert_raises(IOError) { w.append_rows(rows) }

          assert_equal "no clock", error.message
          refute_kind_of Parket::RowError, error
          assert_equal appended, w.num_rows
          assert_raises(IOError) { w << rows[4] }
          assert_raises(IOError) { w.append_batch(rows.transpose) }
          w << [99, Time.at(99)]
        end

        assert_equal (0...appended).to_a + (0...appended).to_a + [99], read_rows.map(&:first), tuning
      end
    end
  end

  def test_a_throw_from_a_method_of_a_value_leaves_the_writer_usable
    Parket.write(@out, schema: SCHEMA) do |w|
      thrown = catch(:out) { w.append_rows([[1, Time.at(1)], [2, Hooked.new { throw :out, :left }], [3, Time.at(3)]]) }

      assert_equal :left, thrown
      assert_equal 0, w.num_rows
      w << [4, Time.at(4)]
    end

    assert_equal [[4, Time.at(4)]], read_rows
  end

  # A method that the writer calls cannot use the writer: it is in the
  # middle of an append. The accessors answer.
  def test_a_method_of_a_value_that_calls_the_writer
    seen = []
    writer = nil
    meddling = Hooked.new do
      [-> { writer << [7, Time.at(7)] }, -> { writer.append_rows([[7, Time.at(7)]]) }, -> { writer.append_batch([[7], [nil]]) },
       -> { writer.close }, -> { writer.abort }].each do |call|
        call.call
      rescue Parket::Error => error
        seen << [error.class, error.message]
      end
      seen << [writer.num_rows, writer.closed?, writer.schema.names]
    end
    Parket.write(@out, schema: SCHEMA) do |w|
      writer = w
      w << [0, Time.at(0)]
      w.append_rows([[1, Time.at(1)], [2, meddling], [3, Time.at(3)]])
    end

    assert_equal ([[Parket::Error, "writer is in use"]] * 5) + [[1, false, %w[id t]]], seen
    assert_equal [[0, Time.at(0)], [1, Time.at(1)], [2, Time.at(0)], [3, Time.at(3)]], read_rows
  end

  # The rows of an append are read where they are, and looked at anew
  # after every call: a method that takes them away ends the append with
  # an error, and with the rows before the one that went missing.
  #
  # The rows are converted a column at a time. The method is one of the
  # first column here, so the second finds what it left.
  def test_a_method_of_a_value_that_changes_the_rows
    schema = { t: "timestamp(us, UTC)", id: "int64 not null" }
    rows = nil
    changes = {
      "the row is emptied" => [-> { rows[1].clear }, ArgumentError, "row 1: 0 values for 2 columns"],
      "the rows are emptied" => [-> { rows.clear }, ArgumentError,
                                 "row 0: the Array it was read from was changed during the append"],
      "a later row is replaced" => [-> { rows[2] = :gone }, TypeError, "row 2: expected an Array of 2 values or a Hash keyed by column name, got Symbol"],
      "a later row is shortened" => [-> { rows[2].pop }, ArgumentError, "row 2: 1 values for 2 columns"],
      "the row is made longer" => [-> { rows[1] << 5 }, ArgumentError, "row 1: 3 values for 2 columns"]
    }
    changes.each do |what, (change, error_class, message)|
      rows = [[Time.at(0), 0], [Hooked.new(&change), 1], [Time.at(2), 2], [Time.at(3), 3]]
      Parket.write(@out, schema:) do |w|
        error = assert_raises(error_class, what) { w.append_rows(rows) }

        assert_equal message, error.message, what
        assert_nil error.column, what
        assert_equal error.row, w.num_rows, what
      end

      assert_equal [[Time.at(0), 0], [Time.at(0), 1]].first(message[/\d/].to_i), read_rows, what
    end
    # A value put in the place of one that was not read yet is the value
    # that is read.
    rows = [[Hooked.new { rows[1][0] = Time.at(50) }, 0], [Time.at(1), 1]]
    Parket.write(@out, schema:) { |w| w.append_rows(rows) }

    assert_equal [[Time.at(0), 0], [Time.at(50), 1]], read_rows
  end

  def test_a_method_of_a_value_that_changes_the_columns_of_a_batch
    columns = nil
    emptying = Hooked.new { columns[1].clear }
    columns = [[0, 1, 2], [Time.at(0), emptying, Time.at(2)]]
    Parket.write(@out, schema: SCHEMA) do |w|
      error = assert_raises(ArgumentError) { w.append_batch(columns) }

      assert_equal "row 2: the Array it was read from was changed during the append", error.message
      assert_equal 2, w.num_rows
    end

    assert_equal [[0, Time.at(0)], [1, Time.at(0)]], read_rows
  end

  # The heap is compacted from inside a call the writer made, and
  # collected at every allocation around it.
  def test_a_method_of_a_value_that_moves_the_heap
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    rows = Array.new(40) do |index|
      [index, index % 9 == 4 ? Hooked.new { GC.compact } : Time.at(index, index, :usec, in: "+03:00")]
    end
    with_write_tuning(handoff_rows: 7, grid_rows: 3) do
      Parket.write(@out, schema: SCHEMA) do |w|
        GC.stress = true
        w.append_rows(rows.first(20))
        rows.drop(20).each { |row| w << row }
      ensure
        GC.stress = false
      end
    end

    assert_equal(rows.map { |index, time| [index, time.is_a?(Time) ? time : Time.at(0)] }, read_rows)
  end

  # --- the same in rows that are Hashes, and `compare_by_identity?` ------

  # A Date whose `jd` runs the block it was given, as `Hooked#utc` does.
  class HookedDate < Date
    def self.hooked(&hook)
      new(1970, 1, 1).tap { |date| date.instance_variable_set(:@hook, hook) }
    end

    def jd
      @hook&.call
      super
    end
  end

  # The two calls a value of the first column of a row may be asked by:
  # the type of the column, a value that runs a block when it is read, a
  # value of row +index+ that runs nothing, and what the first reads as.
  CALLERS = {
    "utc" => ["timestamp(us, UTC)", ->(&hook) { Hooked.new(&hook) }, ->(index) { Time.at(index) }, Time.at(0)],
    "jd" => ["date", ->(&hook) { HookedDate.hooked(&hook) }, ->(index) { Date.new(2026, 1, 1) + index }, Date.new(1970, 1, 1)]
  }.freeze

  # A row that is a Hash is asked for the value of each column where it
  # is, and anew for every column: a method of a value that changes the
  # Hash meanwhile, or takes it away, ends the append with an error or
  # leaves a row whose every cell is a value that its key held when it
  # was asked for. Nothing of the Hash is held on to across the call.
  #
  # The rows are converted a column at a time, and the method is one of
  # the first column: the others find what it left.
  #
  # That a Hash has no key but its columns is known by counting: as many
  # values found as it has keys. A Hash that has another number of keys
  # at the end than values were found in it is refused, whatever became
  # of them; one that was given a key for each it lost is not found out.
  def test_a_method_of_a_value_that_changes_the_row_hash
    rows = nil
    key_error = ->(what) { [ArgumentError, 1, nil, "row 1: #{what}"] }
    changed = key_error.call("the Hash it was read from was changed during the append")
    # What the method does, and then the error it ends in, with its row
    # and column, or the row that row 1 is written as.
    changes = {
      "the row is emptied" => [-> { rows[1].clear },
                               [TypeError, 1, "id", 'row 1, column "id" (int64 not null): nil in a column that is not nullable']],
      "a later row is emptied" => [-> { rows[3].clear },
                                   [TypeError, 3, "id", 'row 3, column "id" (int64 not null): nil in a column that is not nullable']],
      "a key is taken out" => [-> { rows[1].delete(:n) }, [1, nil]],
      "a key is taken out of a row keyed both ways" => [
        lambda {
          rows[1]["n"] = rows[1].delete(:n)
          rows[1].delete(:c)
        }, changed
      ],
      "a key is put in" => [-> { rows[1][:extra] = 1 }, key_error.call('unknown column "extra"; the schema has "c", "id", "n"')],
      "the key that was read is taken out" => [-> { rows[1].delete(:c) }, changed],
      "the key that was read is taken out and another put in" => [
        lambda {
          rows[1].delete(:c)
          rows[1][:extra] = 1
        }, [1, 1]
      ],
      "forty keys are put in" => [-> { 40.times { |index| rows[1]["k#{index}"] = index } },
                                  key_error.call('unknown column "k0"; the schema has "c", "id", "n"')],
      "a column is put in under its other name" => [-> { rows[1]["id"] = 5 },
                                                    key_error.call('column "id" twice, as a String and as a Symbol')],
      "a value is replaced" => [-> { rows[1][:id] = 50 }, [50, 1]],
      "the keys are made Strings" => [-> { rows[1].transform_keys!(&:to_s) }, [1, 1]],
      "the row is rehashed" => [-> { rows[1].rehash }, [1, 1]],
      "the row is frozen" => [-> { rows[1].freeze }, [1, 1]],
      "the row is made to compare by identity" => [-> { rows[1].compare_by_identity }, key_error.call(
        "a Hash that compares its keys by identity (compare_by_identity) cannot be looked up by the names of the columns"
      )],
      "the row is replaced by a Hash of as many keys" => [-> { rows[1] = { "c" => nil, "id" => 90, "n" => 9 } }, [90, 9]],
      "the row is replaced by a Hash of fewer keys" => [-> { rows[1] = { "id" => 90, "n" => 9 } }, changed],
      "the row is replaced by an Array" => [-> { rows[1] = [nil, 91, 8] }, [91, 8]],
      "a later row is replaced" => [-> { rows[2] = :gone },
                                    [TypeError, 2, nil, "row 2: expected an Array of 3 values or a Hash keyed by column name, got Symbol"]],
      "the rows are emptied" => [-> { rows.clear },
                                 [ArgumentError, 0, nil, "row 0: the Array it was read from was changed during the append"]],
      "the heap is moved" => [-> { GC.compact if GC.respond_to?(:compact) }, [1, 1]]
    }
    CALLERS.each do |method, (type, hooked, plain, read)|
      changes.each do |what, (change, outcome)|
        rows = Array.new(4) { |index| { c: index == 1 ? hooked.call(&change) : plain.call(index), id: index, n: index } }
        expected = Array.new(4) { |index| [index == 1 ? read : plain.call(index), index, index] }
        Parket.write(@out, schema: { c: type, id: "int64 not null", n: :int32 }) do |w|
          if outcome[0].is_a?(Class)
            error_class, row, column, message = outcome
            error = assert_raises(error_class, "#{method}: #{what}") { w.append_rows(rows) }

            assert_kind_of Parket::RowError, error
            assert_equal [message, row, column, row], [error.message, error.row, error.column, w.num_rows], "#{method}: #{what}"
            expected = expected.first(row)
          else
            w.append_rows(rows)
            expected[1] = [read, *outcome]
          end
        end

        assert_equal expected, read_rows, "#{method}: #{what}"
      end
    end
  end

  # The same by `<<`, where the row is all there is: it is appended as a
  # whole, with what it held when each column asked, or not at all.
  def test_a_method_of_a_value_that_changes_the_hash_it_is_pushed_in
    row = nil
    {
      -> { row.clear } => TypeError, -> { row[:extra] = 1 } => ArgumentError, -> { row.compare_by_identity } => ArgumentError,
      -> { row[:id] = 7 } => [Time.at(0), 7], -> { row.delete(:c) } => ArgumentError, -> { row.rehash } => [Time.at(0), 1],
      -> { row.transform_keys!(&:to_s) } => [Time.at(0), 1]
    }.each do |change, outcome|
      row = { c: Hooked.new(&change), id: 1 }
      Parket.write(@out, schema: { c: "timestamp(us, UTC)", id: "int64 not null" }) do |w|
        if outcome.is_a?(Class)
          error = assert_raises(outcome) { w << row }

          assert_kind_of Parket::RowError, error
          assert_equal [0, 0], [error.row, w.num_rows]
        else
          w << row
        end
        w << { c: Time.at(5), id: 5 }
      end

      assert_equal (outcome.is_a?(Class) ? [] : [outcome]) + [[Time.at(5), 5]], read_rows
    end
  end

  # What a method of a value raises or throws, and what it gets from the
  # writer, are the same for a row that is a Hash.
  def test_what_a_method_of_a_value_does_in_a_hash_row
    seen = []
    writer = nil
    meddling = Hooked.new do
      [-> { writer << { id: 7 } }, -> { writer.append_rows([{ "id" => 7 }]) }, -> { writer.close }, -> { writer.abort }].each do |call|
        call.call
      rescue Parket::Error => error
        seen << [error.class, error.message]
      end
      seen << [writer.num_rows, writer.closed?]
    end
    Parket.write(@out, schema: SCHEMA) do |w|
      writer = w
      error = assert_raises(IOError) { w.append_rows([{ id: 1, t: Time.at(1) }, { id: 2, t: Hooked.new { raise IOError, "no clock" } }]) }

      assert_equal ["no clock", 0], [error.message, w.num_rows]
      refute_kind_of Parket::RowError, error
      assert_raises(IOError) { w << { "id" => 2, "t" => Hooked.new { raise IOError, "no clock" } } }
      thrown = catch(:out) { w.append_rows([{ id: 1, t: Time.at(1) }, { id: 2, t: Hooked.new { throw :out, :left } }]) }

      assert_equal [:left, 0], [thrown, w.num_rows]
      w << { id: 0, t: Time.at(0) }
      w.append_rows([{ "id" => 1, "t" => Time.at(1) }, { id: 2, t: meddling }, { id: 3, "t" => Time.at(3) }])
    end

    assert_equal ([[Parket::Error, "writer is in use"]] * 4) + [[1, false]], seen
    assert_equal [[0, Time.at(0)], [1, Time.at(1)], [2, Time.at(0)], [3, Time.at(3)]], read_rows
  end

  # The heap is compacted from inside a call the writer made for a value
  # of a Hash, and collected at every allocation around it.
  def test_a_method_of_a_value_of_a_hash_row_that_moves_the_heap
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    rows = Array.new(40) do |index|
      time = index % 9 == 4 ? Hooked.new { GC.compact } : Time.at(index, index, :usec, in: "+03:00")
      index.even? ? { id: index, t: time } : { "t" => time, "id" => index }
    end
    with_write_tuning(handoff_rows: 7, grid_rows: 3) do
      Parket.write(@out, schema: SCHEMA) do |w|
        GC.stress = true
        w.append_rows(rows.first(20))
        rows.drop(20).each { |row| w << row }
      ensure
        GC.stress = false
      end
    end

    assert_equal(Array.new(40) { |index| [index, index % 9 == 4 ? Time.at(0) : Time.at(index, index, :usec)] }, read_rows)
  end

  # Whether a Hash compares by identity is asked by its own method, the
  # one method of a row that the writer calls, once every column has read
  # the row. A subclass may have made anything of it: it is Ruby code
  # like a method of a value, with the rows of its chunk converted and
  # not yet counted as appended.
  def test_a_hash_row_whose_answer_is_ruby_code
    hook = nil
    nosy = Class.new(Hash) do
      define_method(:compare_by_identity?) do
        hook&.call
        super()
      end
    end
    seen = []
    writer = nil
    rows = nil
    build = -> { Array.new(6) { |index| nosy[{ id: index, t: Time.at(index) }] } }
    with_write_tuning(handoff_rows: 4, grid_rows: 4) do
      Parket.write(@out, schema: SCHEMA) do |w|
        writer = w
        calls = 0
        # The second row of the second chunk: the first chunk is in.
        hook = -> { raise IOError, "no answer" if (calls += 1) == 6 }
        error = assert_raises(IOError) { w.append_rows(build.call) }

        assert_equal ["no answer", 4], [error.message, w.num_rows]
        hook = -> { throw :out, :left }

        assert_equal :left, catch(:out) { w << build.call[0] }
        assert_equal 4, w.num_rows
        hook = lambda do
          writer << [9, nil]
        rescue Parket::Error => error
          seen << error.message
        end
        w << build.call[4]
        # The rows are taken away once they were read: they are appended.
        hook = -> { rows.clear }
        rows = build.call.last(1)
        w.append_rows(rows)
        # A key that is put in, and the Hash made one that compares by
        # identity, are found where they are looked for: after the call.
        rows = build.call
        hook = -> { rows[0][:extra] = 1 }
        error = assert_raises(ArgumentError) { w.append_rows(rows) }

        assert_equal ['row 6: unknown column "extra"; the schema has "id", "t"', 6, nil, 6],
                     [error.message, error.row, error.column, w.num_rows]
        hook = -> { GC.compact if GC.respond_to?(:compact) }
        w.append_rows(build.call.first(1))
        hook = nil
        identical = Class.new(Hash) { def compare_by_identity? = true }
        error = assert_raises(ArgumentError) { w << identical[{ id: 1 }] }

        assert_match(/\Arow 7: a Hash that compares its keys by identity/, error.message)
        assert_equal 7, w.num_rows
      end
    end

    assert_equal ["writer is in use"], seen
    assert_equal [0, 1, 2, 3, 4, 5, 0], read_rows.map(&:first)
  end

  # A Timeout or a Thread#kill that lands in a method of a value leaves
  # as it would leave anything, and the writer is as it was before the
  # chunk.
  def test_an_interrupt_during_a_method_of_a_value
    slow = Hooked.new { sleep 5 }
    Parket.write(@out, schema: SCHEMA) do |w|
      assert_raises(Timeout::Error) { Timeout.timeout(0.05) { w.append_rows([[1, Time.at(1)], [2, slow], [3, Time.at(3)]]) } }
      assert_equal 0, w.num_rows
      killed = Thread.new { w.append_rows([[4, Time.at(4)], [5, slow]]) }
      Thread.pass until killed.status == "sleep"
      killed.kill.join

      assert_equal 0, w.num_rows
      w << [6, Time.at(6)]
    end

    assert_equal [[6, Time.at(6)]], read_rows
  end

  # A method of a value is where another thread gets its turn. The
  # writer is in use for it as well.
  def test_another_thread_during_a_method_of_a_value
    seen = nil
    writer = nil
    yielding = Hooked.new do
      seen = Thread.new do
        writer << [9, Time.at(9)]
      rescue Parket::Error => error
        [error.class, error.message, writer.num_rows]
      end.value
    end
    Parket.write(@out, schema: SCHEMA) do |w|
      writer = w
      w.append_rows([[1, Time.at(1)], [2, yielding]])
    end

    assert_equal [Parket::Error, "writer is in use", 0], seen
    assert_equal [[1, Time.at(1)], [2, Time.at(0)]], read_rows
  end

  # A continuation brings back the frames of a call into the writer long
  # after they have returned. ARGV: the file, the call of `utc` to
  # capture the continuation in, where to call it: "same" for a later
  # value of the same chunk, "chunk" for one of a later chunk of the same
  # append, "append" for one of a later append, "after" for after the
  # file is closed; and "hash" for rows that are Hashes. State lives in
  # globals, which a continuation does not rewind.
  CONTINUATION = <<~'RUBY'
    require "continuation"
    require "parket"

    out, capture_at, where, shape = ARGV
    $calls = 0
    $resumed = false
    $raised = []

    class Stamp
      def initialize(at) = @at = at
      def utc_offset = 0

      def utc
        $calls += 1
        callcc { |continuation| $saved = continuation } if $calls == $capture_at && $saved.nil?
        if $calls == $call_at && !$resumed
          $resumed = true
          $saved.call
        end
        Time.at(@at).utc
      end
    end

    $capture_at = Integer(capture_at)
    $call_at = { "same" => $capture_at + 2, "chunk" => $capture_at + 5, "append" => 14 }[where]
    Parket.__send__(:_write_tuning, handoff_rows: 4, grid_rows: 4)
    row = ->(index) { shape == "hash" ? { "id" => index, :t => Stamp.new(index) } : [index, Stamp.new(index)] }
    rows = Array.new(12) { |index| row.call(index) }
    more = Array.new(4) { |index| row.call(index + 12) }
    writer = Parket.write(out, schema: { id: "int64 not null", t: "timestamp(us, UTC)" })
    begin
      writer.append_rows(rows)
      writer.append_rows(more)
    rescue RuntimeError, Parket::Error => error
      $raised << "#{error.class}: #{error.message} at #{writer.num_rows} rows"
    end
    closed = begin
      file = writer.close
      "closed with #{file.num_rows} rows"
    rescue Parket::Error => error
      "#{error.class}: #{error.message}"
    end
    if where == "after" && !$resumed
      $resumed = true
      $saved.call
    end
    puts $raised, closed
    # What an abort does to a writer that a call was left in, and what is
    # beside the destination then.
    if where == "append"
      puts "aborted #{writer.abort.inspect}, #{writer.inspect[/\((\w+)\)/, 1]}, #{Dir.children(File.dirname(out)).size} files"
    end
    puts "#{$calls} calls of utc"
    puts File.exist?(out) ? "ids #{Parket.open(out) { |f| f.column("id").to_a }.inspect}" : "no file"
    puts Parket.open(out) { |f| f.each_row(as: :array).all? { |id, time| time == Time.at(id) } } if File.exist?(out)
  RUBY


  # What the script prints, which is the same for rows that are Arrays
  # and rows that are Hashes.
  def continued(capture_at, where)
    outputs = %w[array hash].map do |shape|
      output, status = run_ruby(CONTINUATION, File.join(@dir, "#{where}-#{shape}.parquet"), capture_at, where, shape)

      assert_predicate status, :success?, "#{where}, #{shape}: #{status.inspect} #{output}"
      output
    end

    assert_equal outputs[0], outputs[1], "#{where}: rows that are Hashes"
    outputs[0]
  end

  # The frames go on to nothing: the value they were reading is not read
  # again into rows that have moved on. With a hand-off every four rows,
  # the rows of the chunks before are in the file.
  def test_a_continuation_called_in_the_same_chunk_ends_the_append
    assert_equal "#{REENTERED} at 4 rows\nclosed with 4 rows\n8 calls of utc\n" \
                 "ids [0, 1, 2, 3]\ntrue\n", continued(6, "same")
  end

  def test_a_continuation_called_in_a_later_chunk_ends_the_append
    assert_equal "#{REENTERED} at 8 rows\nclosed with 8 rows\n11 calls of utc\n" \
                 "ids [0, 1, 2, 3, 4, 5, 6, 7]\ntrue\n", continued(6, "chunk")
  end

  # The append that the continuation was called from never returns, and
  # holds the writer for good: the frames that come back are those of an
  # append that is over. They give the file up, as far as that can be
  # done without the writer: its stage is gone at once, every later call
  # says that the writer failed, and an abort has nothing left to do.
  def test_a_continuation_called_in_a_later_append_fails_the_writer
    assert_equal "#{REENTERED} at 12 rows\nParket::ClosedError: writer failed: RuntimeError: a continuation left a call " \
                 "of the writer unfinished\naborted nil, failed, 0 files\n14 calls of utc\nno file\n",
                 continued(6, "append")
  end

  def test_a_continuation_called_after_the_file_is_closed_changes_nothing
    assert_equal "#{REENTERED} at 16 rows\nclosed with 16 rows\n16 calls of utc\n" \
                 "ids #{(0...16).to_a.inspect}\ntrue\n", continued(6, "after")
  end

  # --- the comparison of the keys of a Hash ----------------------------

  # A Hash compares the key it is asked for with its own by `eql?`, which
  # is Ruby code once someone has redefined it for Strings: a call like
  # any other the writer makes for a value. ARGV: the file, and what the
  # method does when it is called for the tenth time: "raise", "throw",
  # "writer" to append to the writer, "compact" to move the heap, or
  # "continue" to capture a continuation there and call it from the
  # sixtieth call, in a later chunk.
  #
  # The key the method is called for is a String of a subclass: the Hash
  # compares two plain Strings itself. And Ruby 3.4 calls a redefined
  # `eql?` of a String only where its `==` is redefined as well.
  PATCHED = <<~'RUBY'
    require "continuation"
    require "parket"

    out, what = ARGV
    $calls = 0
    $writer = nil
    $seen = []

    class String
      alias_method :plain_eql?, :eql?
      alias_method :plain_equal?, :==

      def ==(other) = plain_equal?(other)

      # Counted where the two are the same text: a Hash also compares
      # keys that are not, where their hashes happen to look alike, and
      # how often that is differs from one process to the next.
      def eql?(other)
        if $writer && plain_eql?(other)
          $calls += 1
          case [$what, $calls]
          in ["raise", 10] then raise IOError, "no comparison"
          in ["throw", 10] then throw :out, :thrown
          in ["writer", 10]
            begin
              $writer << { id: 0 }
            rescue Parket::Error => error
              $seen << "#{error.class}: #{error.message}"
            end
          in ["compact", Integer] then GC.compact if ($calls % 7).zero?
          in ["continue", 10] then callcc { |continuation| $saved = continuation } if $saved.nil?
          in ["continue", 60]
            unless $resumed
              $resumed = true
              $saved.call
            end
          else nil
          end
        end
        plain_eql?(other)
      end
    end

    $what = what
    Name = Class.new(String)
    Parket.__send__(:_write_tuning, handoff_rows: 8, grid_rows: 8)
    rows = Array.new(40) { |index| { Name.new("id") => index, Name.new("name") => "n#{index}" } }
    writer = Parket.write(out, schema: { id: "int32 not null", name: :string })
    $writer = writer
    begin
      thrown = catch(:out) do
        writer.append_rows(rows)
        nil
      end
      $seen << "thrown #{thrown}" if thrown
    rescue IOError, RuntimeError => error
      $seen << "#{error.class}: #{error.message}"
    end
    $seen << "#{writer.num_rows} rows"
    writer << { Name.new("id") => 99, Name.new("name") => "after" } unless what == "continue"
    $writer = nil
    file = writer.close
    puts $seen, "closed with #{file.num_rows} rows", "#{$calls.positive?} #{$calls >= 80}"
    read = Parket.open(out) { |f| f.each_row(as: :array).to_a }
    puts read.all? { |id, name| id == 99 ? name == "after" : name == "n#{id}" }, read.map(&:first).inspect
  RUBY

  def patched(what)
    output, status = run_ruby(PATCHED, @out, what)

    assert_predicate status, :success?, "#{what}: #{status.inspect} #{output}"
    output
  end

  # What the comparison raises or throws goes to the caller, and the rows
  # of the chunk are not appended; the writer is in use for it, and its
  # heap may move.
  def test_a_comparison_of_keys_that_is_ruby_code
    all = (0...40).to_a + [99]

    assert_equal "IOError: no comparison\n0 rows\nclosed with 1 rows\ntrue false\ntrue\n[99]\n", patched("raise")
    assert_equal "thrown thrown\n0 rows\nclosed with 1 rows\ntrue false\ntrue\n[99]\n", patched("throw")
    assert_equal "Parket::Error: writer is in use\n40 rows\nclosed with 41 rows\ntrue true\ntrue\n#{all.inspect}\n",
                 patched("writer")
    assert_equal "40 rows\nclosed with 41 rows\ntrue true\ntrue\n#{all.inspect}\n", patched("compact")
  end

  # A continuation that returns from a comparison a second time, after
  # the chunk it was made in was handed off, ends the append: the rows of
  # the chunks before the one it was called from are in the file.
  def test_a_continuation_out_of_a_comparison_of_keys
    assert_equal "#{REENTERED}\n24 rows\nclosed with 24 rows\ntrue false\ntrue\n#{(0...24).to_a.inspect}\n",
                 patched("continue")
  end

  # --- what the `write` of an IO may do ---------------------------------

  NAMED = { id: "int64 not null", name: :string }.freeze
  NAMES = Array.new(10) { |index| [index, "name-#{index}"] }.freeze

  # An IO whose `write` runs the block it was made with, and keeps what
  # it is given.
  class Meddler
    attr_reader :bytes, :calls

    def initialize(&hook)
      @hook = hook
      @bytes = +"".b
      @calls = 0
    end

    def write(bytes)
      @calls += 1
      @hook&.call(@calls)
      @bytes << bytes
      bytes.bytesize
    end
  end

  # A writer of row groups of two rows, without threads, that calls
  # `write` for every byte it has, where a writer waits for megabytes:
  # `write` is called at every second row, inside the append that
  # completes it.
  def writer_to(io)
    with_write_tuning(handoff_rows: 2, grid_rows: 2, drain_bytes: 1) do
      Parket.write(io, schema: NAMED, row_group_rows: 2, threads: 0)
    end
  end

  def assert_no_file(bytes, message = nil)
    assert_raises(Parket::FormatError, message) { Parket.open(StringIO.new(bytes)) { nil } }
  end

  # `write` runs in the middle of an append or a close: the writer is in
  # use for it, whatever it asks, and answers what it only looks at.
  def test_a_write_that_calls_the_writer
    seen = []
    writer = nil
    io = Meddler.new do
      seen << [-> { writer << NAMES[0] }, -> { writer.append_rows(NAMES) }, -> { writer.append_batch(NAMES.transpose) },
               -> { writer.close }, -> { writer.abort }].map do |call|
        call.call
        "no error"
      rescue Parket::Error => error
        "#{error.class}: #{error.message}"
      end
      seen << [writer.num_rows, writer.closed?, writer.path, writer.inspect]
    end
    writer = writer_to(io)
    writer.append_rows(NAMES.first(3))
    writer.close

    # Once for the row group, from the append, and twice from the close:
    # for the row that was left, and for the footer.
    assert_equal [[IN_USE] * 5, [2, false, nil, "#<Parket::Writer path=nil rows=2>"], [IN_USE] * 5,
                  [3, false, nil, "#<Parket::Writer path=nil rows=3>"], [IN_USE] * 5,
                  [3, false, nil, "#<Parket::Writer path=nil rows=3>"]], seen
    Parket.open(StringIO.new(io.bytes)) { |f| assert_equal NAMES.first(3), f.each_row(as: :array).to_a }
  end

  # Another thread that gets its turn while `write` runs finds the
  # writer in use as well.
  def test_another_thread_during_a_write
    seen = []
    writer = nil
    io = Meddler.new do
      seen << Thread.new do
        writer << NAMES[0]
      rescue Parket::Error => error
        [error.class, error.message]
      end.value
    end
    writer = writer_to(io)
    writer.append_rows(NAMES.first(2))
    writer.close

    assert_equal [[Parket::Error, "writer is in use"]] * 2, seen
  end

  # The rows of an append are read where they are, and those that a
  # `write` takes away in the middle of it are missed where they are
  # looked for: the rows before them are in the file.
  def test_a_write_that_takes_the_rows_away
    rows = nil
    io = Meddler.new { |call| rows.clear if call == 2 }
    writer = writer_to(io)
    rows = NAMES.map(&:dup)
    error = assert_raises(ArgumentError) { writer.append_rows(rows) }

    assert_equal "row 4: the Array it was read from was changed during the append", error.message
    assert_equal [4, 4], [error.row, writer.num_rows]
    writer.close
    Parket.open(StringIO.new(io.bytes)) { |f| assert_equal NAMES.first(4), f.each_row(as: :array).to_a }
  end

  # The heap is compacted from inside every `write`, and collected at
  # every allocation around it: the IO the writer holds, the names of its
  # columns and the bytes it hands over are where they were.
  def test_a_write_that_moves_the_heap
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    io = Meddler.new { GC.compact }
    writer = writer_to(io)
    begin
      GC.stress = true
      writer.append_rows(NAMES.first(6))
      NAMES.drop(6).each { |row| writer << { id: row[0], "name" => row[1] } }
      writer.close
    ensure
      GC.stress = false
    end

    assert_equal 6, io.calls
    Parket.open(StringIO.new(io.bytes)) { |f| assert_equal NAMES, f.each_row(as: :array).to_a }
  end

  # What leaves `write` other than its return fails the writer: nobody
  # knows how much the IO was given. That goes for an exception and a
  # throw of its own, and for what lands in it from outside: a Timeout,
  # a Thread#kill, an exception raised in the thread.
  def test_a_write_that_is_left_fails_the_writer
    left = "writer failed: a write to its IO was left before it returned"
    {
      "raise" => [->(_writer) { raise IOError, "no room" }, "writer failed: IOError: no room"],
      "throw" => [->(_writer) { throw :out, :thrown }, left],
      # What Timeout raises in the thread is an exception of its own making.
      "a timeout" => [->(_writer) { sleep 5 }, /\Awriter failed: Timeout::\w+: execution expired\z/],
      "a kill" => [->(_writer) { sleep 5 }, left],
      "Thread#raise" => [->(_writer) { sleep 5 }, "writer failed: Interrupt: stop"]
    }.each do |how, (leave, failed)|
      writer = nil
      io = Meddler.new { |call| leave.call(writer) if call == 2 }
      writer = writer_to(io)
      append = -> { writer.append_rows(NAMES) }
      case how
      when "raise" then assert_raises(IOError) { append.call }
      when "throw" then assert_equal :thrown, catch(:out) { append.call }
      when "a timeout" then assert_raises(Timeout::Error) { Timeout.timeout(0.05) { append.call } }
      else
        thread = Thread.new(&append)
        thread.report_on_exception = false
        Thread.pass until thread.status == "sleep"
        how == "a kill" ? thread.kill : thread.raise(Interrupt, "stop")
        how == "a kill" ? thread.join : assert_raises(Interrupt) { thread.join }
      end

      assert_equal "#<Parket::Writer path=nil rows=4 (failed)>", writer.inspect, how
      assert_operator failed, :===, assert_raises(Parket::ClosedError, how) { writer.close }.message, how
      assert_operator failed, :===, assert_raises(Parket::ClosedError) { writer << NAMES[0] }.message, how
      assert_nil writer.abort
      # The call that was left was the last.
      assert_equal 2, io.calls, how
      assert_no_file io.bytes, how
    end
  end

  # The same out of the block of Parket.write: the exit goes on, and the
  # IO is given nothing more.
  def test_a_write_that_is_left_from_inside_the_block
    io = Meddler.new { |call| throw :out, :thrown if call == 2 }
    thrown = catch(:out) do
      with_write_tuning(handoff_rows: 2, grid_rows: 2, drain_bytes: 1) do
        Parket.write(io, schema: NAMED, row_group_rows: 2, threads: 0) { |w| w.append_rows(NAMES) }
      end
    end

    assert_equal [:thrown, 2], [thrown, io.calls]
    assert_no_file io.bytes
  end

  # --- continuations through `write` -----------------------------------

  # ARGV: a file that is not written, and where the continuation is
  # captured and called: "same" for a `write` and a later `write` of the
  # same append, "append" for a `write` of a later append, "after" for
  # after the file is closed, and "value" for a method of a value and a
  # `write` of the same append.
  CONTINUED = <<~'RUBY'
    require "continuation"
    require "stringio"
    require "parket"

    out, where = ARGV
    $writes = 0
    $utcs = 0
    $resumed = false
    $saved = nil
    $raised = []

    class Stamp
      def initialize(at) = @at = at
      def utc_offset = 0

      def utc
        $utcs += 1
        callcc { |continuation| $saved = continuation } if $capture == [:utc, $utcs] && $saved.nil?
        Time.at(@at).utc
      end
    end

    class Sink
      attr_reader :bytes

      def initialize = @bytes = +"".b

      # Takes the bytes first: what follows may run twice.
      def write(bytes)
        $writes += 1
        @bytes << bytes
        callcc { |continuation| $saved = continuation } if $capture == [:write, $writes] && $saved.nil?
        if $call_at == $writes && !$resumed
          $resumed = true
          $saved.call
        end
        bytes.bytesize
      end
    end

    $capture, $call_at = { "same" => [[:write, 2], 4], "append" => [[:write, 2], 7], "after" => [[:write, 2], nil],
                           "value" => [[:utc, 3], 3] }.fetch(where)
    Parket.__send__(:_write_tuning, handoff_rows: 2, grid_rows: 2, drain_bytes: 1)
    rows = Array.new(12) { |index| [index, Stamp.new(index)] }
    more = Array.new(4) { |index| [index + 12, Stamp.new(index + 12)] }
    sink = Sink.new
    writer = Parket.write(sink, schema: { id: "int64 not null", t: "timestamp(us, UTC)" }, row_group_rows: 2, threads: 0)
    [rows, more].each do |batch|
      writer.append_rows(batch)
    rescue RuntimeError, Parket::Error => error
      $raised << "#{error.class}: #{error.message} at #{writer.num_rows} rows"
    end
    closed = begin
      file = writer.close
      "closed with #{file.num_rows} rows"
    rescue Parket::Error => error
      "#{error.class}: #{error.message}"
    end
    if where == "after" && !$resumed
      $resumed = true
      $saved.call
    end
    puts $raised, closed, writer.abort.inspect, "#{$writes} writes"
    begin
      Parket.open(StringIO.new(sink.bytes)) { |f| puts "ids #{f.column("id").to_a.inspect}" }
    rescue Parket::FormatError
      puts "no file in #{sink.bytes.bytesize.positive? ? "some" : "no"} bytes"
    end
  RUBY

  def continued_write(where)
    output, status = run_ruby_within(60, CONTINUED, @out, where)

    assert_predicate status, :success?, "#{where}: #{status.inspect} #{output}"
    output
  end

  # A `write` that returns a second time, into an append that has gone
  # on to later writes, finds one of them left unfinished: the file is
  # lost, for nobody knows what the IO has of it.
  def test_a_continuation_out_of_a_write_into_a_later_write_fails_the_writer
    left = "Parket::ClosedError: writer failed: RuntimeError: a continuation left a write to the IO unfinished"

    assert_equal "#{REENTERED} at 8 rows\n#{left} at 8 rows\n#{left}\nnil\n4 writes\nno file in some bytes\n",
                 continued_write("same")
    # The same when it is a method of a value that returns twice.
    assert_equal "#{REENTERED} at 6 rows\n#{left} at 6 rows\n#{left}\nnil\n3 writes\nno file in some bytes\n",
                 continued_write("value")
  end

  def test_a_continuation_out_of_a_write_into_a_later_append_fails_the_writer
    left = "Parket::ClosedError: writer failed: RuntimeError: a continuation left a call of the writer unfinished"

    assert_equal "#{REENTERED} at 14 rows\n#{left} at 14 rows\n#{left}\nnil\n7 writes\nno file in some bytes\n",
                 continued_write("append")
  end

  # After the file is closed there is nothing left to disturb: the IO
  # has the file, and the frames that come back go on to nothing.
  def test_a_continuation_out_of_a_write_after_the_file_is_closed_changes_nothing
    assert_equal "#{REENTERED} at 16 rows\nParket::ClosedError: writer is closed at 16 rows\nclosed with 16 rows\nnil\n" \
                 "9 writes\nids #{(0...16).to_a.inspect}\n", continued_write("after")
  end

  # ARGV: the file. A handler of a signal captures a continuation while
  # the writer waits for its encoder threads, which is where Ruby runs
  # it; it is called once the file is closed.
  TRAPPED = <<~'RUBY'
    require "continuation"
    require "parket"

    out = ARGV[0]
    $saved = nil
    $inside = false
    $resumed = false
    $raised = []
    Signal.trap("USR1") { callcc { |continuation| $saved = continuation } if $inside && $saved.nil? }
    Parket.__send__(:_write_tuning, handoff_rows: 4, queue_bytes: 1, sink_delay: 2, inline_close: false)
    rows = Array.new(2000) { |index| [index, "name-#{index}"] }
    writer = Parket.write(out, schema: { id: "int64 not null", name: :string }, threads: 1, row_group_rows: 4)
    sender = Thread.new do
      until $saved
        Process.kill("USR1", Process.pid)
        sleep 0.002
      end
    end
    begin
      $inside = true
      writer.append_rows(rows)
      $inside = false
    rescue RuntimeError => error
      $raised << "#{error.class}: #{error.message}"
    end
    sender.join
    file = writer.close
    unless $resumed
      $resumed = true
      $saved.call
    end
    puts $raised, file.num_rows, Parket.open(out) { |f| f.column("id").to_a == (0...2000).to_a }, Dir.children(File.dirname(out)).size
  RUBY

  # The frames of a wait that come back after the writer is closed have
  # nothing to wait for, and nothing of theirs is left: they raise.
  def test_a_continuation_out_of_a_signal_handler_during_a_wait
    skip "no signals to send on this platform" unless Signal.list.key?("USR1")

    output, status = run_ruby_within(120, TRAPPED, @out)

    assert_predicate status, :success?, "#{status.inspect} #{output}"
    assert_equal "#{REENTERED}\n2000\ntrue\n1\n", output
  end

  # --- one writer, two callers -----------------------------------------

  # A second thread that appends while a call is under way is told that
  # the writer is in use, and the call goes on. Between two calls its
  # append goes through like any other.
  def test_a_second_thread_cannot_append_to_a_writer_that_is_in_a_call
    rows = Array.new(20_000) { |index| [index, "name-#{index}"] }
    with_write_tuning(handoff_rows: 64) do
      writer = Parket.write(@out, schema: NAMED)
      done = false
      refused = []
      added = 0
      intruder = Thread.new do
        calls = [-> { writer << [-1, "intruder"] }, -> { writer.append_rows([[-1, "intruder"]]) },
                 -> { writer.append_batch([[-1], ["intruder"]]) }]
        until done
          calls.each do |call|
            call.call
            added += 1
          rescue Parket::Error => error
            refused << error
          end
          Thread.pass
        end
      end
      appended = 0
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
      until refused.size >= 3
        flunk "no thread got a turn during an append" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        writer.append_rows(rows)
        appended += rows.size
      end
      done = true
      intruder.join

      assert_equal ["writer is in use"], refused.map(&:message).uniq
      assert_equal [Parket::Error], refused.map(&:class).uniq
      assert_equal appended + added, writer.close.num_rows
      Parket.open(@out) { |f| assert_equal added, f.column("id").to_a.count(-1) }
    end
  end

  # Ruby code that runs inside an append, here a signal handler, finds
  # the writer in use whatever it asks of it but to look.
  def test_a_call_made_from_inside_an_append_finds_the_writer_in_use
    rows = Array.new(20_000) { |index| [index, "name-#{index}"] }
    with_write_tuning(handoff_rows: 64) do
      writer = Parket.write(@out, schema: NAMED)
      inside = false
      outcomes = nil
      previous = Signal.trap("USR1") do
        next unless inside && outcomes.nil?

        outcomes = [-> { writer << NAMES[0] }, -> { writer.append_rows(NAMES) }, -> { writer.close },
                    -> { writer.abort }, -> { writer.num_rows.positive? }, -> { writer.closed? }].map do |call|
          call.call
        rescue Parket::Error => error
          "#{error.class}: #{error.message}"
        end
      end
      sender = Thread.new do
        while outcomes.nil?
          Process.kill("USR1", Process.pid)
          sleep 0.002
        end
      end
      appended = 0
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
      while outcomes.nil?
        flunk "no signal arrived during an append" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        inside = true
        writer.append_rows(rows)
        inside = false
        appended += rows.size
      end
      sender.join
      Signal.trap("USR1", previous || "DEFAULT")
      in_use = "Parket::Error: writer is in use"

      assert_equal [in_use, in_use, in_use, in_use, true, false], outcomes
      assert_equal appended, writer.close.num_rows
    end
  end
end
