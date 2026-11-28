# frozen_string_literal: true

require "test_helper"

class SmokeTest < Minitest::Test
  def test_extension_loads
    assert_kind_of Module, Parket
    assert_match(/\A\d+\.\d+\.\d+\z/, Parket::VERSION)
  end
end
