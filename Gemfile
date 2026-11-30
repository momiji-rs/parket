# frozen_string_literal: true

source "https://rubygems.org"

gemspec

gem "rake", "~> 13.0"
gem "rake-compiler", "~> 1.2"

group :test do
  gem "minitest", "~> 5.0"
  # For the tests alone, and never a dependency of the gem: the writer takes
  # an ActiveSupport::TimeWithZone as it takes any object whose `utc` is a
  # Time, and the tests hand it a real one.
  gem "activesupport", "~> 8.1"
end
