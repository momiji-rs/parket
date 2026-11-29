# frozen_string_literal: true

require "test_helper"

class GemspecTest < Minitest::Test
  ROOT = File.expand_path("..", __dir__)

  # What Gem::Package#build runs for `gem build --strict`: every warning
  # about the specification becomes an error and no gem is written.
  STRICT = <<~'RUBY'
    require "rubygems/user_interaction"

    spec = Gem::Specification.load("parket.gemspec")
    Gem::DefaultUserInteraction.use_ui(Gem::SilentUI.new) { spec.validate(true, true) }
    puts "valid"
  RUBY

  # In a child process: validation reads the files of the gem relative to
  # the working directory, and a loaded specification is cached.
  def test_specification_passes_strict_validation
    output, status = run_ruby(STRICT, chdir: ROOT)

    assert_predicate status, :success?, output
    assert_equal "valid\n", output
  end

  # An open-ended requirement is the warning that `--strict` refused.
  # The bound is "< 5" because bigdecimal 4 is current and works.
  def test_runtime_dependencies_are_bounded
    spec = Gem::Specification.load(File.join(ROOT, "parket.gemspec"))
    requirements = spec.runtime_dependencies.to_h { |dependency| [dependency.name, dependency.requirement.to_s] }

    assert_equal({ "bigdecimal" => ">= 3.1, < 5", "rb_sys" => "~> 0.9.130" }, requirements)
  end
end
