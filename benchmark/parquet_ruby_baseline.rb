$LOAD_PATH.unshift File.expand_path("lib", ARGV[0])
require "parquet"
require "benchmark"
RubyVM::YJIT.enable
N = 2_000_000
path = File.expand_path("data/t.parquet", __dir__)
unless File.exist?(path)
  schema = Parquet::Schema.define do
    field :id, :int64
    field :age, :int32
    field :score, :float64
    field :name, :string
    field :cat, :string
  end
  cats = %w[alpha beta gamma delta epsilon]
  rows = Enumerator.new { |y| N.times { |i| y << [i, i % 100, i * 0.5, "user-#{i}", cats[i % 5]] } }
  t = Benchmark.realtime { Parquet.write_rows(rows, schema: schema, write_to: path) }
  puts "write_rows 2M x5: #{t.round(2)}s (#{(N / t / 1e6).round(2)} M rows/s), #{File.size(path) / 1e6} MB"
  t = Benchmark.realtime { N.times { |i| [i, i % 100, i * 0.5, "user-#{i}", cats[i % 5]] } }
  puts "  baseline: just generating those rows in Ruby: #{t.round(2)}s"
end
def best(n = 3) = (1..n).map { Benchmark.realtime { yield } }.min
r = {}
r["each_row hash, all 5 cols"]   = best { Parquet.each_row(path) { |x| x } }
r["each_row array, all 5 cols"]  = best { Parquet.each_row(path, result_type: :array) { |x| x } }
r["each_column array, all 5"]    = best { Parquet.each_column(path, result_type: :array, batch_size: 8192) { |x| x } }
r["each_column, 3 numeric cols"] = best { Parquet.each_column(path, columns: %w[id age score], result_type: :array, batch_size: 8192) { |x| x } }
r["each_column, age only"]       = best { Parquet.each_column(path, columns: %w[age], result_type: :array, batch_size: 8192) { |x| x } }
r["each_column, name only"]      = best { Parquet.each_column(path, columns: %w[name], result_type: :array, batch_size: 8192) { |x| x } }
# Ruby-side floor: building the same objects with no parquet at all
cats = %w[alpha beta gamma delta epsilon]
r["FLOOR ruby: build 2M 5-elt arrays"] = best { N.times { |i| [i, i % 100, i * 0.5, "user-#{i}", cats[i % 5].dup] } }
r["FLOOR ruby: build 2M 5-key hashes"] = best { N.times { |i| {"id"=>i, "age"=>i % 100, "score"=>i * 0.5, "name"=>"user-#{i}", "cat"=>cats[i % 5].dup} } }
r.each { |k, v| puts "%-36s %6.3fs  %6.2f M rows/s" % [k, v, N / v / 1e6] }
# GVL check: does a background thread make progress during a read?
ticks = 0; stop = false
th = Thread.new { until stop; ticks += 1; sleep 0.001; end }
t = Benchmark.realtime { Parquet.each_column(path, result_type: :array, batch_size: 1_000_000) { |x| x } }
stop = true; th.join
puts "GVL: bg thread ticked #{ticks} times in #{t.round(2)}s (ideal ~#{(t / 0.0012).round})"
