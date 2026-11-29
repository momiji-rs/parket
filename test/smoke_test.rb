# frozen_string_literal: true

require "test_helper"

class SmokeTest < Minitest::Test
  def test_extension_loads
    assert_kind_of Module, Parket
    assert_match(/\A\d+\.\d+\.\d+\z/, Parket::VERSION)
  end

  def test_error_class_hierarchy
    assert_equal StandardError, Parket::Error.superclass
    assert_equal Parket::Error, Parket::FormatError.superclass
    assert_equal Parket::Error, Parket::UnsupportedError.superclass
    assert_equal Parket::Error, Parket::ColumnNotFoundError.superclass
    assert_equal Parket::Error, Parket::ClosedError.superclass
  end

  def test_error_classes_can_be_raised_and_rescued_as_the_base
    error = assert_raises(Parket::Error) { raise Parket::FormatError, "not a Parquet file" }
    assert_instance_of Parket::FormatError, error
    assert_equal "not a Parquet file", error.message
  end
end
