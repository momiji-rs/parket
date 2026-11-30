# frozen_string_literal: true

# The tests that read parket's files back with DuckDB and pyarrow, run so
# that a missing uv fails them instead of skipping them: what the interop
# job of CI runs. Neither `rake test` nor `test:all` invokes this task.
namespace :test do
  desc "Read files parket wrote with DuckDB and pyarrow, which needs uv (not implemented yet)"
  task :interop do
    abort "test:interop is not implemented yet"
  end
end
