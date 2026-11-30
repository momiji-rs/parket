# frozen_string_literal: true

# Loaded into the workers through RUBYOPT by the write tests: takes
# `Parket.write` away, so that the harness is seen on a build that has no
# writer, or not yet all of one. That is the build this harness was written
# on, and the path a case takes until its part of the writer lands: its
# parket side is reported as not implemented, and nothing fails.

begin
  require "parket"
rescue LoadError
  # The orchestrator's own process has no lib/ on its load path.
end

Parket.singleton_class.send(:undef_method, :write) if defined?(Parket) && Parket.respond_to?(:write)
