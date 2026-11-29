# frozen_string_literal: true

module Parket
  # One column of a schema, or one member of a nested column.
  #
  # name::          String, frozen.
  # type::          the logical type, one of :boolean, :int8, :int16, :int32,
  #                 :int64, :uint8, :uint16, :uint32, :uint64, :float16,
  #                 :float32, :float64, :string, :binary, :fixed_binary,
  #                 :uuid, :date, :time, :timestamp, :decimal, :interval,
  #                 :list, :map, :struct, :null.
  # nullable::      whether a value may be nil.
  # physical_type:: the Parquet storage type of a leaf (:boolean, :int32,
  #                 :int64, :int96, :float, :double, :byte_array,
  #                 :fixed_len_byte_array); nil for :list, :map and :struct.
  # precision, scale:: Integers for :decimal, otherwise nil.
  # unit::          :ms, :us or :ns for :time and :timestamp, otherwise nil.
  # utc::           for :timestamp, true if values are instants adjusted to
  #                 UTC and false if they are wall-clock readings with no
  #                 zone; nil for every other type.
  # length::        the byte width of :fixed_binary and :uuid, otherwise nil.
  # children::      a frozen Array of Fields: the element of a :list, the key
  #                 and value of a :map, the members of a :struct; empty for
  #                 a leaf.
  Field = Data.define(:name, :type, :nullable, :physical_type, :precision, :scale, :unit, :utc,
                      :length, :children) do
    def nullable?
      nullable
    end

    def utc?
      utc == true
    end

    # The type as text, e.g. "int32", "decimal(12, 2)", "list<int32>".
    def to_s
      case type
      when :decimal then "decimal(#{precision}, #{scale})"
      when :timestamp then utc ? "timestamp(#{unit}, UTC)" : "timestamp(#{unit})"
      when :time then "time(#{unit})"
      when :fixed_binary then "fixed_binary(#{length})"
      when :list then "list<#{children[0]}>"
      when :map then "map<#{children[0]}, #{children[1]}>"
      when :struct then "struct<#{children.map { |child| "#{child.name}: #{child}" }.join(", ")}>"
      else type.to_s
      end
    end
  end

  # The top-level fields of a file, in file order. Frozen.
  class Schema
    include Enumerable

    # How many column names a ColumnNotFoundError message lists.
    NAMES_IN_ERROR = 20
    private_constant :NAMES_IN_ERROR

    class << self
      private

      # Builds a Schema from the nested Arrays of Reader#_schema, in which
      # each field is an Array in Field's member order.
      def from_native(rows)
        new(rows.map { |row| field_from_native(row) })
      end

      # The children are the last member of a row. They are not taken with
      # `*attributes, children = row`: CRuby 3.3 and later, where GCC built
      # it, crashes on that line if the GC runs inside it ("[BUG] try to
      # mark T_NONE object"). The instruction counts the stack slot of
      # `attributes` as in use before it has made the Array that goes
      # there, making that Array can start a collection, and the collector
      # then follows whatever an earlier call left in the slot, which may
      # be an object that is long freed. Nothing in parket has to be wrong
      # for that, and it does not take GC.stress, only a collection at that
      # moment. Reported as https://github.com/ruby/ruby/pull/20286; until
      # every supported Ruby has the fix, test/gc_test.rb keeps the pattern
      # out of lib/.
      def field_from_native(row)
        attributes = row[0...-1]
        Field.new(*attributes, row.last.map { |child| field_from_native(child) }.freeze)
      end
    end

    # A frozen Array of Field.
    attr_reader :fields

    # The field names: a frozen Array of frozen Strings.
    attr_reader :names

    def initialize(fields)
      raise TypeError, "expected an Array of Parket::Field, got #{fields.class}" unless fields.is_a?(Array)

      stray = fields.find { |field| !field.is_a?(Field) }
      raise TypeError, "expected Parket::Field, got #{stray.class}" if stray

      @fields = fields.dup.freeze
      @names = @fields.map(&:name).freeze
      # A file may repeat a name; a lookup by name finds the first.
      @by_name = @fields.each_with_object({}) { |field, index| index[field.name] ||= field }.freeze
      freeze
    end

    def each(&block)
      return enum_for(:each) { size } unless block

      @fields.each(&block)
      self
    end

    # The field with the given name (String or Symbol) or at the given
    # Integer index, or nil if there is none.
    def [](key)
      key.is_a?(Integer) ? @fields[key] : @by_name[name_of(key)]
    end

    # Like #[], but an unknown name raises Parket::ColumnNotFoundError and an
    # index out of range raises IndexError. With a block, yields the key and
    # returns the block's value instead of raising.
    def fetch(key)
      field = self[key]
      return field if field
      return yield(key) if block_given?

      if key.is_a?(Integer)
        raise IndexError, "index #{key} outside of schema bounds: #{-size}...#{size}"
      end

      raise ColumnNotFoundError, not_found_message(name_of(key))
    end

    def key?(name)
      @by_name.key?(name_of(name))
    end

    def size
      @fields.size
    end
    alias length size

    def ==(other)
      other.is_a?(Schema) && fields == other.fields
    end
    alias eql? ==

    def hash
      @fields.hash
    end

    # One "name: type" line per field, with "not null" on required fields.
    def to_s
      @fields.map { |field| "#{field.name}: #{field}#{" not null" unless field.nullable}" }.join("\n")
    end

    def inspect
      "#<#{self.class} #{@fields.map { |field| "#{field.name}: #{field}" }.join(", ")}>"
    end

    private

    def name_of(key)
      case key
      when String then key
      when Symbol then key.name
      else raise TypeError, "expected a String or Symbol column name or an Integer index, got #{key.class}"
      end
    end

    def not_found_message(name)
      listed = @names.first(NAMES_IN_ERROR).map(&:inspect).join(", ")
      more = size - NAMES_IN_ERROR
      listed += ", ... (#{more} more)" if more.positive?
      "column #{name.inspect} not found; available columns: #{listed}"
    end
  end
end
