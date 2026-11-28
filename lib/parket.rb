# frozen_string_literal: true

require_relative "parket/version"

begin
  # Precompiled gems ship one extension per Ruby minor version.
  require_relative "parket/#{RUBY_VERSION[/\d+\.\d+/]}/parket"
rescue LoadError
  require_relative "parket/parket"
end
