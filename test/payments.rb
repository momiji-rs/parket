# frozen_string_literal: true

require "bigdecimal"

# The payments of issue #1: the six columns it names, and a payment for
# every number, with everything about it worked out from the number by
# integer arithmetic alone. So a test has what a payment has to read back
# as without keeping the rows, and without going through the objects that
# were written: an amount is the text of its cents, a moment is its count
# of microseconds.
#
# The acceptance test builds the rows from this, and so do the child
# processes it starts, which is why this is a file of its own.
module Payments
  SCHEMA = { id: "int64 not null", user_id: "int32 not null", state: :string, amount: "decimal(12, 2)", currency: :string,
             paid_at: "timestamp(us, UTC)" }.freeze

  # One payment every ten seconds.
  STEP = 10
  PER_DAY = 86_400 / STEP

  STATES = %w[paid refunded failed pending].freeze
  CURRENCIES = %w[TWD USD JPY].freeze

  # The payments of one partition of the export.
  #
  # name::      as the directory has it, `month=<name>`
  # first::     the second of its first payment, since the epoch
  # rows::      how many payments it has
  # first_id::  the id of its first payment: past what 32 bits hold
  Month = Data.define(:name, :first, :rows, :first_id) do
    # The numbers of the payments of the day that starts +days+ days
    # after the first payment.
    def day(days)
      (days * PER_DAY...(days + 1) * PER_DAY)
    end
  end

  # March 2026 whole, which is the month of the issue, and two days of
  # the months on either side of it, for it to have neighbours.
  MONTHS = [
    Month.new(name: "2026-02", first: Time.utc(2026, 2, 27).to_i, rows: 2 * PER_DAY, first_id: 5_000_000_000),
    Month.new(name: "2026-03", first: Time.utc(2026, 3, 1).to_i, rows: 31 * PER_DAY, first_id: 5_000_100_000),
    Month.new(name: "2026-04", first: Time.utc(2026, 4, 1).to_i, rows: 2 * PER_DAY, first_id: 5_001_000_000)
  ].to_h { |month| [month.name, month] }.freeze

  class << self
    def id(month, index) = month.first_id + index
    def user_id(index) = (index * 7919) % 60_000
    def state(index) = (index % 97).zero? ? nil : STATES[index % 4]
    def currency(index) = CURRENCIES[index % 3]

    # The amount in cents, or nil for the payment that has none: every
    # number of cents there is, under whole parts of up to five digits,
    # refunds below zero, and here and there the largest and the smallest
    # amount that twelve digits hold.
    def cents(index)
      return if (index % 101).zero?
      return 999_999_999_999 if index % 5000 == 1
      return -999_999_999_999 if index % 5000 == 2

      cents = (index * 104_729) % 5_000_000
      index % 4 == 1 ? -cents : cents
    end

    # The amount as DuckDB and pyarrow print it, and as a database hands
    # it to BigDecimal: "-12.05". By integer arithmetic.
    def amount_text(index)
      cents = cents(index) or return
      "#{"-" if cents.negative?}#{cents.abs / 100}.#{format("%02d", cents.abs % 100)}"
    end

    # The amount as `pluck` returns it: a BigDecimal, made of its text.
    # No Float comes into it.
    def amount(index)
      text = amount_text(index)
      text && BigDecimal(text)
    end

    # The moment of the payment as a count of microseconds since the
    # epoch: they rise with the number, a payment every STEP seconds and
    # some part of a second later.
    def micros(month, index)
      ((month.first + (index * STEP)) * 1_000_000) + ((index * 7919) % 1_000_000)
    end

    # The moment as a Time: in UTC or eight hours ahead of it by turns,
    # which is the same moment.
    def paid_at(month, index)
      seconds, micros = micros(month, index).divmod(1_000_000)
      Time.at(seconds, micros, :usec, in: index.even? ? "UTC" : "+08:00")
    end

    # Payment +index+ of +month+ as `pluck(:id, :user_id, :state, :amount,
    # :currency, :paid_at)` returns one. With +time+, the moment is what
    # that makes of its count of microseconds: an object of another
    # class than Time.
    def row(month, index, time = nil)
      [id(month, index), user_id(index), state(index), amount(index), currency(index),
       time ? time.call(micros(month, index)) : paid_at(month, index)]
    end

    # Yields the payments of +month+ whose numbers are in +range+, in
    # order, +size+ at a time, each batch built when it is asked for: what
    # `in_batches(of: 10_000)` gives a job, which never has the month.
    def batches(month, range = (0...month.rows), size: 10_000, time: nil)
      return enum_for(:batches, month, range, size:, time:) unless block_given?

      range.each_slice(size) { |numbers| yield numbers.map { |index| row(month, index, time) } }
    end

    # The last moment of +month+, as the watermark of its export.
    def watermark(month)
      paid_at(month, month.rows - 1).getutc.strftime("%FT%T.%6NZ")
    end

    # What an engine has to report for each column of the payments of
    # +month+ whose numbers are in +range+, as test/interop/read.py
    # renders them: one Array per column.
    def rendered(month, range = (0...month.rows))
      [range.map { |index| id(month, index) }, range.map { |index| user_id(index) }, range.map { |index| state(index) },
       range.map { |index| amount_text(index) }, range.map { |index| currency(index) }, range.map { |index| micros(month, index) }]
    end
  end
end
