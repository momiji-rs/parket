# frozen_string_literal: true

# Loaded into a worker through RUBYOPT by worker_test.rb. Every scan of the
# benchmark opens its file once, so the number of `Parket.open` calls is the
# number of scans the process started; it is printed on stderr at exit.

require "parket"

module CountOpens
  class << self
    attr_accessor :count
  end
  self.count = 0

  def open(...)
    CountOpens.count += 1
    super
  end
end

Parket.singleton_class.prepend(CountOpens)
at_exit { warn "Parket.open calls: #{CountOpens.count}" }
