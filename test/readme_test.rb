# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "tmpdir"

# Runs the examples of README.md, so that what the README shows is what
# the gem does.
#
# Every block fenced as `ruby` is run, each in a directory of its own in
# which `t.parquet` is test/fixtures/gen/readme.parquet. An example that
# writes a file writes it there, under a relative name, and the directory
# goes when the example is over: no example sees what another wrote. A
# line of the form
#
#   expression # => literal
#
# asserts that the expression's `inspect` is the literal. A long literal
# may stand on the next line instead, as a comment that starts with `# =>`,
# and then belongs to the expression on the line before it.
#
# A block that is not meant to run (it needs another gem, or is a shell
# session) is fenced with another tag, such as `rb` or `sh`.
#
# A Hash prints differently from Ruby 3.4 on, so a literal that is Ruby
# also passes if it evaluates to something that prints as the value does:
# the README is written in the newer form and holds on the older Rubies.
class ReadmeTest < Minitest::Test
  README = File.expand_path("../README.md", __dir__)

  # One fenced block: the README line of its first line of code, and the
  # code.
  Block = Struct.new(:line, :code)

  # What an example is run in: its `self`. Keeps what did not print as
  # the README says.
  class Example
    attr_reader :checked, :mismatches

    def initialize
      @checked = 0
      @mismatches = []
    end

    # Called in place of every `expression # => literal`; returns the
    # value, so that the line means what it meant.
    def __check__(line, value, literal)
      @checked += 1
      shown = value.inspect
      @mismatches << "line #{line}: expected #{literal}, got #{shown}" unless shown == literal || prints_as?(literal, shown)
      value
    end

    private

    # Whether +literal+ is Ruby for something that prints as +shown+. An
    # `inspect` of the #<...> kind is a comment to Ruby, and is nil.
    def prints_as?(literal, shown)
      return false if literal.start_with?("#")

      Object.new.instance_eval(literal).inspect == shown
    rescue ScriptError, StandardError
      false
    end
  end

  CHECK = /\A(?<indent>\s*)(?<code>[^#\s].*?)\s+# => (?<literal>.+?)\s*\z/
  CHECK_OF_THE_LINE_BEFORE = /\A\s*# => (?<literal>.+?)\s*\z/

  class << self
    # The `ruby` blocks of +markdown+.
    def blocks(markdown)
      blocks = []
      open = nil
      markdown.each_line.with_index(1) do |line, number|
        if open
          next open.code << line unless line.match?(/\A```\s*\z/)

          blocks << open
          open = nil
        elsif line.match?(/\A```ruby\s*\z/)
          open = Block.new(number + 1, +"")
        end
      end
      raise ArgumentError, "the ruby block at line #{open.line - 1} is never closed" if open

      blocks
    end

    # The code of +block+ with every `# =>` turned into a call of
    # Example#__check__, line for line, so that an error in an example
    # names the README line it is on.
    def checked(block)
      lines = block.code.lines
      lines.each_with_index do |line, index|
        if (found = CHECK.match(line))
          lines[index] = "#{found[:indent]}#{check(block.line + index, found[:code], found[:literal])}\n"
        elsif (found = CHECK_OF_THE_LINE_BEFORE.match(line))
          before = index.positive? && /\A(?<indent>\s*)(?<code>[^#\s].*?)\s*\z/.match(lines[index - 1])
          raise ArgumentError, "line #{block.line + index}: `# =>` follows no expression" unless before

          lines[index - 1] = "#{before[:indent]}#{check(block.line + index, before[:code], found[:literal])}\n"
          lines[index] = "\n"
        end
      end
      lines.join
    end

    private

    def check(line, code, literal)
      "__check__(#{line}, (#{code}), #{literal.dump})"
    end
  end

  # Runs one block as the README's reader would, and returns its Example.
  def run_example(block, path = README)
    example = Example.new
    Dir.mktmpdir("parket-readme") do |directory|
      FileUtils.cp(fixture("gen", "readme.parquet"), File.join(directory, "t.parquet"))
      Dir.chdir(directory) do
        # What an example prints is not part of the test's output.
        capture_io { example.instance_eval(self.class.checked(block), path, block.line) }
      end
    end
    example
  end

  def examples_of(markdown)
    self.class.blocks(markdown).map { |block| run_example(block, "example.md") }
  end

  # Read as UTF-8 whatever the locale is: under LANG=C (a non-interactive
  # SSH shell, many containers) the default would be US-ASCII, and the first
  # regexp match on a line with a non-ASCII character raises, here, while
  # the test files are still being loaded.
  BLOCKS = blocks(File.read(README, encoding: "UTF-8"))

  BLOCKS.each do |block|
    define_method(:"test_the_example_at_line_#{block.line}_of_the_readme") do
      example = run_example(block)

      assert_empty example.mismatches, "README.md does not show what the example gives:\n#{example.mismatches.join("\n")}"
    end
  end

  # A README whose blocks were all fenced with another tag, or whose
  # results were all written in another form, would pass every test above
  # by running nothing.
  def test_the_readme_has_examples_and_they_assert
    assert_operator BLOCKS.size, :>=, 15
    checks = BLOCKS.sum { |block| run_example(block).checked }

    assert_operator checks, :>=, 100
  end

  # The same for the half of the README that writes: its examples are the
  # blocks that call Parket.write, and each of them asserts something.
  def test_the_readme_has_examples_that_write_and_they_assert
    writing = BLOCKS.select { |block| block.code.include?("Parket.write(") }

    assert_operator writing.size, :>=, 10
    writing.each do |block|
      assert_operator run_example(block).checked, :>=, 1, "the example at line #{block.line} of the README checks nothing"
    end
  end

  # An example that writes is run where nothing it leaves can be found by
  # the next: in the directory of the example, and never in the checkout.
  def test_an_example_writes_into_its_own_directory
    first, second = examples_of(<<~MARKDOWN)
      ```ruby
      require "parket"
      Parket.write("out.parquet", schema: { id: :int64 }) { |w| w << [1] }
      File.exist?("out.parquet") # => true
      Dir.pwd == #{Dir.pwd.inspect} # => false
      ```
      ```ruby
      File.exist?("out.parquet") # => false
      File.exist?("t.parquet") # => true
      ```
    MARKDOWN

    assert_empty first.mismatches
    assert_empty second.mismatches
    assert_equal [2, 2], [first.checked, second.checked]
    refute_path_exists File.join(Dir.pwd, "out.parquet")
  end

  def test_a_literal_that_is_right_passes
    example, = examples_of(<<~MARKDOWN)
      ```ruby
      require "parket"
      Parket.open("t.parquet") { |f| f.num_rows } # => 1000
      ```
    MARKDOWN

    assert_equal 1, example.checked
    assert_empty example.mismatches
  end

  def test_a_literal_that_is_wrong_fails
    example, = examples_of(<<~MARKDOWN)
      text
      ```ruby
      require "parket"
      Parket.open("t.parquet") { |f| f.num_rows } # => 1001
      ```
    MARKDOWN

    assert_equal ["line 4: expected 1001, got 1000"], example.mismatches
  end

  def test_a_literal_on_the_next_line_is_checked_too
    example, = examples_of(<<~MARKDOWN)
      ```ruby
      first = [1, 2].first
      # => 1
      [first, 3]
      # => [1, 4]
      ```
    MARKDOWN

    assert_equal 2, example.checked
    assert_equal ["line 5: expected [1, 4], got [1, 3]"], example.mismatches
  end

  def test_an_example_that_raises_is_an_error_at_its_line
    error = assert_raises(Parket::ColumnNotFoundError) do
      examples_of(<<~MARKDOWN)
        ```ruby
        require "parket"
        reader = Parket.open("t.parquet")
        reader.column("nope")
        ```
      MARKDOWN
    end

    assert_includes error.backtrace.join("\n"), "example.md:4"
  end

  def test_only_ruby_blocks_are_run
    examples = examples_of(<<~MARKDOWN)
      ```rb
      raise "not run"
      ```
      ```sh
      exit 1 # => nil
      ```
      ```
      raise "not run"
      ```
      ```ruby
      1 + 1 # => 2
      ```
    MARKDOWN

    assert_equal [1], examples.map(&:checked)
  end

  def test_what_inspect_prints_is_compared_as_text
    example, = examples_of(<<~MARKDOWN)
      ```ruby
      Object # => #<Object>
      nil # => #<Object>
      :a # => "a"
      ```
    MARKDOWN

    assert_equal ["line 2: expected #<Object>, got Object", "line 3: expected #<Object>, got nil",
                  'line 4: expected "a", got :a'], example.mismatches
  end

  # Ruby 3.4 prints {"a" => 1} where 3.3 prints {"a"=>1}.
  def test_a_hash_may_be_written_as_either_ruby_prints_it
    example, = examples_of(<<~MARKDOWN)
      ```ruby
      { "a" => 1 } # => {"a" => 1}
      { "a" => 1 } # => {"a"=>1}
      { "a" => 1 } # => {"a" => 2}
      ```
    MARKDOWN

    assert_equal 3, example.checked
    assert_equal 1, example.mismatches.size
    assert_match(/\Aline 4: expected \{"a" => 2\}, got /, example.mismatches[0])
  end

  def test_a_block_that_is_never_closed_is_refused
    error = assert_raises(ArgumentError) { self.class.blocks("```ruby\n1\n") }

    assert_equal "the ruby block at line 1 is never closed", error.message
  end

  def test_a_result_that_follows_nothing_is_refused
    error = assert_raises(ArgumentError) { self.class.checked(Block.new(7, "# => 1\n")) }

    assert_equal "line 7: `# =>` follows no expression", error.message
  end
end
