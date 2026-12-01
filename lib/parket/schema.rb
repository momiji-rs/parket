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

  # The other direction of Field#to_s: a Field from its type as text, for a
  # column to write.
  class Field
    # The types without a parameter: what Field#type is, the Parquet type
    # the writer stores it as, and the byte width of the one that has one.
    PLAIN_TYPES = {
      "boolean" => %i[boolean boolean],
      "int8" => %i[int8 int32],
      "int16" => %i[int16 int32],
      "int32" => %i[int32 int32],
      "int64" => %i[int64 int64],
      "uint8" => %i[uint8 int32],
      "uint16" => %i[uint16 int32],
      "uint32" => %i[uint32 int32],
      "uint64" => %i[uint64 int64],
      "float32" => %i[float32 float],
      "float64" => %i[float64 double],
      "string" => %i[string byte_array],
      "binary" => %i[binary byte_array],
      "date" => %i[date int32],
      "uuid" => [:uuid, :fixed_len_byte_array, 16]
    }.each_value(&:freeze).freeze

    # A number as Field#to_s prints one: "012" is not how 12 is written.
    NUMBER = "(0|[1-9][0-9]*)"
    UNIT = "(ms|us|ns)"
    DECIMAL = /\Adecimal\(#{NUMBER}, *#{NUMBER}\)\z/
    TIMESTAMP = /\Atimestamp\(#{UNIT}(, *UTC)?\)\z/
    TIME = /\Atime\(#{UNIT}\)\z/
    FIXED_BINARY = /\Afixed_binary\(#{NUMBER}\)\z/

    # The types that take parameters, for the message about one that was
    # written without them, or with others than it has.
    PARAMETERS = {
      "decimal" => 'write its precision and scale, as in "decimal(12, 2)"',
      "timestamp" => 'write "timestamp(UNIT, UTC)" or "timestamp(UNIT)", where UNIT is ms, us or ns',
      "time" => 'write "time(UNIT)", where UNIT is ms, us or ns',
      "fixed_binary" => 'write its length in bytes, as in "fixed_binary(16)"'
    }.freeze

    # A timestamp without its parameters gets a message of its own: which of
    # the two kinds a column is has to be chosen, and what to choose by is
    # not in the name of either.
    BARE_TIMESTAMP = 'write "timestamp(us, UTC)" for instants, which is what a Time is, ' \
                     'or "timestamp(us)" for wall-clock readings without a zone'

    UNKNOWN_TYPE = "unknown type; the types are boolean, int8, int16, int32, int64, uint8, uint16, uint32, " \
                   "uint64, float32, float64, string, binary, date, uuid, decimal(P, S), timestamp(ms|us|ns), " \
                   'timestamp(ms|us|ns, UTC), time(ms|us|ns) and fixed_binary(N), and " not null" may follow each'

    # The types a file can have and the writer cannot write. A nested one is
    # known by its brackets alone: what is inside them is the name of a
    # member as often as a type, and the writer has no use for either.
    UNWRITABLE = %w[float16 interval null].freeze
    NESTED = %w[list map struct].freeze

    NOT_NULL = " not null"
    # DECIMAL128 holds 38 digits; the writer has nothing wider.
    MAX_PRECISION = 38
    # The storage of a decimal is the narrowest that holds its precision.
    INT32_DIGITS = 9
    INT64_DIGITS = 18
    # The length of a FIXED_LEN_BYTE_ARRAY is a positive int32.
    MAX_LENGTH = (2**31) - 1
    NO_CHILDREN = [].freeze

    private_constant :PLAIN_TYPES, :NUMBER, :UNIT, :DECIMAL, :TIMESTAMP, :TIME, :FIXED_BINARY, :PARAMETERS,
                     :BARE_TIMESTAMP, :UNKNOWN_TYPE, :UNWRITABLE, :NESTED, :NOT_NULL, :MAX_PRECISION, :INT32_DIGITS,
                     :INT64_DIGITS, :MAX_LENGTH, :NO_CHILDREN

    class << self
      # The Field of a column to write, from its name (String or Symbol) and
      # its type as text (String or Symbol): what Field#to_s prints,
      # followed by " not null" for a column that takes no nil.
      #
      #   Parket::Field.parse(:amount, "decimal(12, 2) not null")
      #   # => #<data Parket::Field name="amount", type=:decimal, nullable=false, physical_type=:int64, ...>
      #
      # The types are boolean, int8, int16, int32, int64, uint8, uint16,
      # uint32, uint64, float32, float64, string, binary, date, uuid,
      # decimal(P, S) with 1 <= P <= 38 and 0 <= S <= P, timestamp(UNIT, UTC)
      # for instants and timestamp(UNIT) for wall-clock readings, time(UNIT),
      # with ms, us or ns as the UNIT, and fixed_binary(N) for N bytes. The
      # space after a comma may be left out; nothing else may differ, and no
      # parameter has a default: "timestamp" and "decimal" alone raise
      # ArgumentError, with what to write in the message. What a value of
      # each type has to be is listed with Parket::Writer.
      #
      # +physical_type+ is what the writer stores the column as, so the Field
      # is == to the one a reader finds in the file written from it.
      #
      # Raises ArgumentError, naming the column, for text that is no type
      # and for a name that is not UTF-8, and Parket::UnsupportedError for a
      # type parket reads and does not write: float16, interval, null, a
      # decimal of more than 38 digits, and list<...>, map<...> and
      # struct<...>. A name of another class raises TypeError. A
      # fixed_binary of more than 1 GiB parses, and is refused by
      # Parket.write with Parket::UnsupportedError.
      def parse(name, text)
        name = column_name(name)
        text = type_text(name, text)
        nullable = !text.end_with?(NOT_NULL)
        type = nullable ? text : text.delete_suffix(NOT_NULL)
        plain = PLAIN_TYPES[type]
        return new(name, plain[0], nullable, plain[1], nil, nil, nil, nil, plain[2], NO_CHILDREN) if plain

        with_parameters(name, text, type, nullable)
      end

      private

      # The name as the reader has it: a frozen String in UTF-8. A Parquet
      # file has no other encoding for a name, and converting one here would
      # write a column under a name its caller never spelled.
      def column_name(name)
        name = case name
               when String then name
               when Symbol then name.name
               else raise TypeError, "expected a String or Symbol column name, got #{name.class}"
               end
        utf8 = name.encoding == Encoding::UTF_8
        unless name.ascii_only? || (utf8 && name.valid_encoding?)
          raise ArgumentError, "column #{name.inspect}: the name is not valid UTF-8" if utf8

          raise ArgumentError, "column #{name.inspect}: the name must be UTF-8, and it is #{name.encoding}"
        end

        # The name of an ASCII Symbol is US-ASCII, and the same bytes in UTF-8.
        utf8 && name.instance_of?(String) ? -name : -String.new(name, encoding: Encoding::UTF_8)
      end

      # A type of any other class is one of the forms other libraries take
      # ({ type: :decimal, precision: 12 }, [:int64, { null: false }]), and
      # those are not read here: one type has one spelling.
      def type_text(name, text)
        text = text.name if text.is_a?(Symbol)
        unless text.is_a?(String)
          raise ArgumentError, "column #{name.inspect}: the type must be a String or Symbol such as " \
                               "\"int64 not null\" or \"decimal(12, 2)\", got #{text.class}"
        end
        # Nothing below can compare or match text that is not valid in an
        # encoding ASCII fits in: it would raise an error without the column.
        # In UTF-16 the text may well print as a type, hence the other words.
        encoding = text.encoding
        bad(name, text, "a type is written in ASCII, and this is #{encoding}") unless encoding.ascii_compatible?
        bad(name, text, UNKNOWN_TYPE) unless text.valid_encoding?

        text
      end

      def with_parameters(name, text, type, nullable)
        if (found = DECIMAL.match(type))
          decimal(name, text, nullable, Integer(found[1], 10), Integer(found[2], 10))
        elsif (found = TIMESTAMP.match(type))
          new(name, :timestamp, nullable, :int64, nil, nil, found[1].to_sym, !found[2].nil?, nil, NO_CHILDREN)
        elsif (found = TIME.match(type))
          unit = found[1].to_sym
          new(name, :time, nullable, unit == :ms ? :int32 : :int64, nil, nil, unit, nil, nil, NO_CHILDREN)
        elsif (found = FIXED_BINARY.match(type))
          length = Integer(found[1], 10)
          bad(name, text, "the length must be from 1 to #{MAX_LENGTH}") unless length.between?(1, MAX_LENGTH)
          new(name, :fixed_binary, nullable, :fixed_len_byte_array, nil, nil, nil, nil, length, NO_CHILDREN)
        else
          refuse(name, text, type)
        end
      end

      def decimal(name, text, nullable, precision, scale)
        bad(name, text, "the precision must be at least 1") if precision.zero?
        bad(name, text, "the scale must not be larger than the precision") if scale > precision
        if precision > MAX_PRECISION
          unwritable(name, text, "parket cannot write decimals of more than #{MAX_PRECISION} digits")
        end

        physical_type = if precision <= INT32_DIGITS then :int32
                        elsif precision <= INT64_DIGITS then :int64
                        else :fixed_len_byte_array
                        end
        new(name, :decimal, nullable, physical_type, precision, scale, nil, nil, nil, NO_CHILDREN)
      end

      # Text that is none of the writer's types: one the reader has, one
      # written with the wrong parameters, or no type at all.
      def refuse(name, text, type)
        unwritable(name, text, "parket cannot write #{type} columns") if UNWRITABLE.include?(type)
        nested = NESTED.find { |kind| type.start_with?("#{kind}<") } if type.end_with?(">")
        unwritable(name, text, "parket cannot write #{nested} columns") if nested

        # The word the text starts with: "time_millis" is not a time.
        word = type[/\A[a-z0-9_]+/]
        bad(name, text, BARE_TIMESTAMP) if type == "timestamp"
        bad(name, text, PARAMETERS.fetch(word, UNKNOWN_TYPE))
      end

      def bad(name, text, what)
        raise ArgumentError, "column #{name.inspect}: #{text.inspect}: #{what}"
      end

      def unwritable(name, text, what)
        raise UnsupportedError, "column #{name.inspect}: #{text.inspect}: #{what}"
      end
    end
  end

  # The top-level fields of a file, in file order. Frozen.
  #
  # A schema to write is made from a Hash of column name to type:
  #
  #   Parket::Schema.new(id: "int64 not null", name: :string, paid_at: "timestamp(us, UTC)")
  #
  # A type is the text Field#to_s prints, so the schema of a file that was
  # read is one to write another with, as it is or by its #to_h with a
  # column changed:
  #
  #   Parket.open("in.parquet") do |f|
  #     Parket.write("out.parquet", schema: f.schema) do |w|
  #       f.each_batch { |columns| w.append_batch(columns) }
  #     end
  #   end
  #
  # What is written for a schema is its types, in the storage the writer
  # has for each: a decimal that the file keeps as bytes is written as an
  # INT32 or an INT64 where its precision fits one, and an INT96 timestamp
  # as INT64 nanoseconds. The schema of the file that was written is then
  # not == to the one it was written from, because Field#physical_type
  # differs; their #to_h are equal.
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

    # The schema to write a file with, from a Hash of column name (String
    # or Symbol) to type (String or Symbol), in the order of the columns:
    #
    #   Parket::Schema.new(id: "int64 not null", amount: "decimal(12, 2)", note: :string)
    #
    # A type is the text Field#to_s prints, and Field.parse lists them. A
    # column takes nil unless " not null" follows its type. #to_h gives the
    # Hash back, so the schema of one file is the argument for another.
    # Parket.write makes the same schema of a Hash it is given, and takes
    # one that was made here: a schema kept in a constant is checked when
    # it is loaded.
    #
    # Raises ArgumentError, naming the column, for text that is no type and
    # for a name that two columns have ("a" and :a are one name), and for a
    # Hash without columns; Parket::UnsupportedError, naming the column, for
    # a type parket reads and does not write; TypeError for a name that is
    # neither a String nor a Symbol.
    #
    # An Array of Parket::Field makes the schema of those fields as they
    # are, which is how a reader builds the schema of its file. An Array of
    # Hashes, one per column, is how other libraries take a schema, and
    # raises ArgumentError.
    def initialize(fields)
      # Only a schema made from text is known to be one the writer can
      # write as it stands.
      @written = fields.is_a?(Hash)
      fields = parsed(fields) if @written
      raise TypeError, "expected an Array of Parket::Field, got #{fields.class}" unless fields.is_a?(Array)

      stray = fields.find { |field| !field.is_a?(Field) }
      raise ArgumentError, one_hash_message(stray) if stray.is_a?(Hash)
      raise TypeError, "expected Parket::Field, got #{stray.class}" if stray

      @fields = fields.dup.freeze
      @names = @fields.map(&:name).freeze
      # A file may repeat a name; a lookup by name finds the first.
      @by_name = @fields.each_with_object({}) { |field, index| index[field.name] ||= field }.freeze
      # A file to write may not: a row given as a Hash has one value per name.
      raise ArgumentError, repeated_name_message if @written && repeated_name?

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

    # The schema as the Hash that Schema.new takes: each name with the text
    # of its type, followed by " not null" on a field that takes no nil.
    #
    #   Parket.open("t.parquet") { |f| f.schema.to_h }
    #   # => {"id" => "int64 not null", "amount" => "decimal(12, 2)", "note" => "string"}
    #
    # Every schema has one, also where Schema.new then raises for a type
    # the writer lacks. Raises ArgumentError for a schema in which two
    # fields have one name, which a Hash cannot say.
    #
    # With a block, this is Enumerable#to_h over the fields.
    def to_h(&block)
      return super if block
      raise ArgumentError, repeated_name_message if repeated_name?

      @fields.to_h { |field| [field.name, field.nullable ? field.to_s : "#{field} not null"] }
    end

    # One "name: type" line per field, with "not null" on required fields.
    def to_s
      @fields.map { |field| "#{field.name}: #{field}#{" not null" unless field.nullable}" }.join("\n")
    end

    def inspect
      "#<#{self.class} #{@fields.map { |field| "#{field.name}: #{field}" }.join(", ")}>"
    end

    private

    # The schema a writer writes for this one: itself if it was made from
    # text, and else the schema of its text, in which every field has the
    # storage the writer gives its type (a decimal of up to 18 digits that
    # a file keeps in bytes is written as an integer, an INT96 timestamp as
    # INT64). Going through the text keeps one set of rules for what can be
    # written, whoever made the fields. Raises what Schema.new and #to_h
    # raise, also for a schema without fields.
    def written
      @written ? self : Schema.new(to_h)
    end

    # What the extension takes to write a file: the fields of #written, each
    # an Array in Field's member order, as Schema.from_native takes them.
    def to_native
      written.fields.map do |field|
        [field.name, field.type, field.nullable, field.physical_type, field.precision, field.scale, field.unit,
         field.utc, field.length, field.children]
      end
    end

    def parsed(columns)
      raise ArgumentError, "a schema needs at least one column" if columns.empty?

      columns.map { |name, text| Field.parse(name, text) }
    end

    def repeated_name?
      @by_name.size < @fields.size
    end

    def repeated_name_message
      repeated = @names.tally.find { |_, count| count > 1 }
      "column #{repeated.first.inspect}: more than one column has this name"
    end

    # For an Array of Hashes, which is how other libraries take a schema:
    # one Hash per column, either { "id" => "int64" } or
    # { name: "id", type: :int64 }. The column the message names is the one
    # the first of them is about, where that can be told.
    def one_hash_message(column)
      name = column.fetch(:name) { column.fetch("name") { column.each_key.first } }
      message = "a schema is one Hash of column name to type, as in " \
                '{ "id" => "int64 not null", "name" => "string" }, not an Array of Hashes'
      name.is_a?(String) || name.is_a?(Symbol) ? "column #{name.to_s.inspect}: #{message}" : message
    end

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
