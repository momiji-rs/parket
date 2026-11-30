# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "tmpdir"

# Random BigDecimals and Integers into decimal columns of every precision,
# against the same numbers as Rationals. A Rational is made of the text a
# value was made of, or of the Rationals of the two values it is the
# product or the sum of, and never of the BigDecimal: what a column has
# to make of a number is worked out without the class under test, and
# without a Float anywhere.
#
# A column of precision p and scale s holds a number x if x * 10**s is an
# Integer below 10**p in magnitude, and stores that Integer. It refuses
# every other number: one that is 10**(p - s) or more for its size, and
# one of the rest for the digits it has past the scale. Nothing is
# rounded. Both ways the writer has of reading a BigDecimal are held to
# this, whichever of them the bigdecimal that is loaded would choose.
#
# PARKET_SEED= runs other numbers than the ones of every run.
class WriteDecimalPropertyTest < Minitest::Test
  SEED = Integer(ENV.fetch("PARKET_SEED", "20261129"))
  ROUTES = %i[to_s exponent].freeze

  # How many random values each column is given, and how many columns
  # there are of each precision.
  VALUES = 400
  SCALES = 3

  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  # What a column of +precision+ and +scale+ has to make of the number
  # +exact+, a Rational: the Integer it stores, or why it stores none.
  def verdict(exact, precision, scale)
    return :range if exact.abs >= 10**(precision - scale)

    unscaled = exact * (10**scale)
    unscaled.denominator == 1 ? unscaled.numerator : :scale
  end

  # Which of the two refusals a RangeError of the writer is: :range for
  # a number too large for the column, :scale for one with digits past
  # its scale. Any other error is the test's to fail on.
  def refusal(error, precision, scale)
    raise error unless error.is_a?(Parket::RowError) && error.column == "c"

    case error.message
    when /\A[^:]+: \S+( \(\d+ digits\))? has \d+ fractional digits and the column keeps #{scale}\z/ then :scale
    when /\A[^:]+: \S+( \(\d+ digits\))? is out of range for decimal\(#{precision}, #{scale}\)\z/ then :range
    else flunk "an unknown refusal: #{error.message}"
    end
  end

  # What the writer made of each of +values+ in such a column: the
  # Rational that a reader finds, or what `refusal` says of the error.
  #
  # By `append_rows`, the values are appended in bulk, which stops at a
  # value that is refused and has appended the ones before it: the
  # append goes on after that value. By `<<` they go in one at a time.
  def outcomes(precision, scale, values, by: :append_rows)
    rows = values.map { |value| [value] }
    found = Array.new(rows.size)
    Parket.write(@out, schema: { c: "decimal(#{precision}, #{scale})" }) do |w|
      done = 0
      while done < rows.size
        before = w.num_rows
        begin
          if by == :append_rows
            w.append_rows(rows[done..])
            done = rows.size
          else
            w << rows[done]
            done += 1
          end
        rescue RangeError => error
          refused = done + (error.row - before)
          found[refused] = refusal(error, precision, scale)
          done = refused + 1
        end
      end
    end
    written = Parket.open(@out) { |f| f.column("c").to_a }
    found.map { |outcome| outcome || written.shift.to_r }.tap { assert_empty written }
  end

  # Holds +pairs+, each a value and the Rational it is, to `verdict` in
  # a column of +precision+ and +scale+, on both routes. Returns how many
  # of them the column holds.
  def check(precision, scale, pairs, **how)
    expected = pairs.map do |_, exact|
      verdict(exact, precision, scale).then { |made| made.is_a?(Integer) ? Rational(made, 10**scale) : made }
    end
    ROUTES.each do |route|
      found = with_write_tuning(decimal_route: route) { outcomes(precision, scale, pairs.map(&:first), **how) }
      wrong = pairs.each_index.reject { |index| found[index] == expected[index] && found[index].class == expected[index].class }
      report = wrong.first(5).map do |index|
        value = pairs[index][0]
        "#{value.is_a?(BigDecimal) ? "BigDecimal #{value.to_s("F")[0, 90]}" : "Integer #{value}"}: expected " \
          "#{expected[index].inspect}, got #{found[index].inspect}"
      end

      assert_empty report, "decimal(#{precision}, #{scale}) by #{route}, PARKET_SEED=#{SEED}: #{wrong.size} of #{pairs.size} wrong"
    end
    expected.count { |made| made.is_a?(Rational) }
  end

  def digits(random, count)
    Array.new(count) { random.rand(10) }.join
  end

  # A decimal numeral, and the same as a Rational: with or without a
  # sign, a point and an exponent, and with zeros wherever they fall.
  def literal(random, whole, fraction)
    text = +""
    text << "-" if random.rand(4).zero?
    text << (whole.zero? ? "0" : digits(random, whole))
    text << "." << digits(random, fraction) if fraction.positive?
    text << "e" << random.rand(-12..12).to_s if random.rand(6).zero?
    [BigDecimal(text), Rational(text)]
  end

  # A value for a column of +precision+ and +scale+, with the Rational
  # it is: one the column holds, one just past what it holds, or one
  # that has nothing to do with the column.
  def pair(random, precision, scale)
    case random.rand(20)
    when 0..5
      # A number of the column: an unscaled Integer of up to its
      # digits, written with its point, and with zeros after it or an
      # exponent in place of the point as often as not.
      unscaled = random.rand(10**random.rand(1..precision)) * (random.rand(3).zero? ? -1 : 1)
      exact = Rational(unscaled, 10**scale)
      text = case random.rand(3)
             when 0 then "#{unscaled}e-#{scale}"
             when 1 then format("%s%s.%s%s", unscaled.negative? ? "-" : "", unscaled.abs / (10**scale),
                                (unscaled.abs % (10**scale)).to_s.rjust(scale, "0"), "0" * random.rand(4))
             else "#{unscaled * 1000}e-#{scale + 3}"
             end
      [BigDecimal(text), exact]
    when 6, 7
      # The same with one more digit, which is a zero one time in ten.
      unscaled = random.rand(10**random.rand(1..precision))
      text = "#{unscaled}#{random.rand(10)}e-#{scale + 1}"
      [BigDecimal(text), Rational(text)]
    when 8
      # One more digit before the point than the column has.
      text = "#{random.rand(1..9)}#{digits(random, precision - scale)}"
      text << "." << digits(random, scale) if scale.positive?
      [BigDecimal(text), Rational(text)]
    when 9 then random.rand(-(10**random.rand(1..40))..(10**random.rand(1..40))).then { |integer| [integer, Rational(integer)] }
    when 10 then random.rand(-(10**(precision - scale))..(10**(precision - scale))).then { |integer| [integer, Rational(integer)] }
    when 11
      # A product, which a BigDecimal holds exactly.
      (first, first_exact), (second, second_exact) = Array.new(2) { literal(random, random.rand(0..6), random.rand(0..6)) }
      [first * second, first_exact * second_exact]
    when 12
      (first, first_exact), (second, second_exact) = Array.new(2) { literal(random, random.rand(0..20), random.rand(0..20)) }
      [first + second, first_exact + second_exact]
    when 13
      # Money, as a database hands it over.
      text = "#{random.rand(10**10)}.#{format("%02d", random.rand(100))}"
      [BigDecimal(text), Rational(text)]
    else literal(random, random.rand(0..[1, 3, 8, 14, 30, 40].sample(random:)), random.rand(0..[0, 2, 2, 3, 6, 12, 40].sample(random:)))
    end
  end

  # The numbers at the ends of a column, and the ones next to them, each
  # with its Rational: the largest it holds and the first it does not,
  # the smallest step it keeps and the first it cannot, and the largest
  # with one digit more after the point.
  def bounds(precision, scale)
    largest = (10**precision) - 1
    texts = ["#{largest}e-#{scale}", "#{largest + 1}e-#{scale}", "#{largest}9e-#{scale + 1}", "#{largest}1e-#{scale + 1}",
             "#{largest}0e-#{scale + 1}", "1e-#{scale}", "1e-#{scale + 1}", "9e-#{scale + 1}", "#{"9" * 60}e-#{scale + 60 - precision}",
             "1e#{precision - scale}", "1e#{precision - scale - 1}", "0", "0e5", "0.#{"0" * 50}"]
    pairs = texts.flat_map { |text| [[BigDecimal(text), Rational(text)], [BigDecimal("-#{text}"), -Rational(text)]] }
    integers = [10**(precision - scale), (10**(precision - scale)) - 1, 0, 1, 10**38, (10**38) - 1, 2**127, (2**127) - 1, 2**128]
    pairs + integers.flat_map { |integer| [[integer, Rational(integer)], [-integer, Rational(-integer)]] }
  end

  # --- the ends of every column there is --------------------------------

  def test_the_bounds_of_every_precision_and_scale
    held = 0
    (1..38).each do |precision|
      (0..precision).each { |scale| held += check(precision, scale, bounds(precision, scale)) }
    end

    # Of the numbers of `bounds`, a column holds these: the largest and
    # the same with a zero after it, the smallest step, both signs of
    # each, the zeros, and the Integers that fit.
    assert_operator held, :>, 741 * 14
  end

  # --- random numbers ----------------------------------------------------

  (1..38).each do |precision|
    define_method("test_random_numbers_in_columns_of_#{precision}_digits") do
      random = Random.new(SEED + precision)
      scales = ([0, precision] + Array.new(SCALES) { random.rand(0..precision) }).uniq
      held = 0
      scales.each do |scale|
        pairs = Array.new(VALUES) { pair(random, precision, scale) }
        held += check(precision, scale, pairs)
      end

      # The numbers are made so that a good share of them is held: a
      # test of refusals alone would say little about what is written.
      assert_operator held, :>, scales.size * VALUES / 5
    end
  end

  # The same through `<<`, a value at a time, and with the values that a
  # column holds as a column of a batch: they take their values by other
  # loops.
  def test_random_numbers_through_the_other_ways_of_appending
    random = Random.new(SEED)
    [[12, 2], [38, 10], [9, 9], [18, 0], [19, 4], [1, 0]].each do |precision, scale|
      pairs = Array.new(VALUES) { pair(random, precision, scale) }
      check(precision, scale, pairs, by: :<<)
      held = pairs.select { |_, exact| verdict(exact, precision, scale).is_a?(Integer) }
      ROUTES.each do |route|
        with_write_tuning(decimal_route: route, handoff_rows: 50, grid_rows: 8) do
          Parket.write(@out, schema: { c: "decimal(#{precision}, #{scale})" }) do |w|
            w.append_batch({ "c" => held.map(&:first) })
          end
        end

        assert_equal held.map(&:last), Parket.open(@out) { |f| f.column("c").to_a.map(&:to_r) },
                     "decimal(#{precision}, #{scale}) by #{route}, PARKET_SEED=#{SEED}"
      end
    end
  end
end
