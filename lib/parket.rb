# frozen_string_literal: true

# The extension builds Date and BigDecimal values through constants it looks
# up by name, so both must be loaded before the first scan.
require "date"
require "bigdecimal"
require "etc"

require_relative "parket/version"

# A precompiled gem has one extension per Ruby minor version, in a directory
# named after it; a gem that was compiled on this machine has one, beside
# this file's directory of Ruby sources.
precompiled = File.join(__dir__, "parket", RUBY_VERSION[/\d+\.\d+/])
if File.directory?(precompiled)
  begin
    require File.join(precompiled, "parket")
  rescue LoadError => error
    # The usual reason is a C library the binary was not built for: a
    # glibc older than the gem needs, or a gem installed for another
    # platform by naming it. The message of the dynamic loader says which,
    # and does not say what to do about it.
    raise LoadError, <<~MESSAGE, cause: nil
      #{error.message}

      parket's precompiled extension for Ruby #{RUBY_VERSION[/\d+\.\d+/]} could not be loaded on #{RUBY_PLATFORM}.
      To compile it on this machine instead (needs Rust): gem install parket --platform ruby
      With Bundler: bundle config set force_ruby_platform true
    MESSAGE
  end
else
  require_relative "parket/parket"
end

require_relative "parket/reader"
require_relative "parket/schema"
require_relative "parket/metadata"
require_relative "parket/column"
require_relative "parket/buffer"
require_relative "parket/writer"

# Parket reads and writes Apache Parquet files.
#
#   Parket.open("t.parquet") do |f|
#     f.num_rows                 # => 2000000
#     f.schema["score"].type     # => :float64
#   end
#
#   Parket.write("out.parquet", schema: { id: "int64 not null", name: :string }) do |w|
#     w << [1, "a"]
#     w.append_rows([[2, "b"], [3, nil]])
#   end
#
# Parket.open returns a Parket::Reader, whose scans (Reader#each_row,
# Reader#each_batch, Reader#column) read the columns, row groups and rows
# they are asked for. Parket.write, in lib/parket/writer.rb, yields a
# Parket::Writer for a schema that is declared (Parket::Schema.new), takes
# rows, column batches and packed Parket::Buffer columns, and returns a
# Parket::WrittenFile.
#
# The errors of both are Parket::Error and its subclasses
# (Parket::FormatError, Parket::UnsupportedError,
# Parket::ColumnNotFoundError, Parket::ClosedError), the operating
# system's own (Errno), and ArgumentError and TypeError for arguments. A
# value that a writer refuses raises a core class extended with
# Parket::RowError.
module Parket
  class << self
    # Opens a Parquet file and returns a Parket::Reader. With a block, yields
    # the reader, closes it when the block exits, and returns the block's
    # value.
    #
    # Closing the reader (Reader#close) ends the scans that are still open
    # on it, such as an Enumerator that was read half-way and dropped:
    # their decode threads are stopped and waited for, for a second at
    # most (and less when Ruby has a signal or another thread pending for
    # the caller: see the README), and the file's descriptor is closed,
    # without waiting for the garbage collector. An Enumerator that is asked again after that
    # yields the rest of the batch it had in hand and then raises
    # Parket::ClosedError. A reader that is never closed keeps its file,
    # and the threads of such scans, until it is garbage collected.
    #
    # +source+ selects how the file is read:
    #
    # String::  always a path; the bytes are used as given, in any encoding.
    # File::    flushed, then read through a duplicate of its descriptor
    #           with pread, so its position is neither used nor moved, and
    #           it may be closed while the reader is still open. A File
    #           behind a delegator, such as a Tempfile, is read the same
    #           way, also after its name was unlinked. A File that is a
    #           pipe or a socket is read like any other IO.
    # other IO::
    #           read to its end, as bytes whatever its encodings are, and
    #           held in memory.
    # an object with +read+ (StringIO)::
    #           +read+ is called once and the bytes are held in memory.
    # an object with +to_path+ (Pathname)::
    #           treated as a path.
    #
    # Anything else raises TypeError. In-memory bytes go through
    # <tt>Parket.open(StringIO.new(bytes))</tt>.
    #
    # A path has to name a regular file: a FIFO, a socket or a device
    # raises Errno::ESPIPE. Open a stream as an IO to have it read whole.
    #
    # A file whose schema nests deeper than 64 levels (a top-level column
    # is one level, and each group around a column adds one) raises
    # Parket::UnsupportedError.
    #
    # The rows of a file are those of its row groups: a footer that
    # states another total, as some old writers' do, is read by its row
    # groups. A file with some columns encrypted and a footer that is not
    # opens, and its other columns read; a scan that reads an encrypted
    # one raises Parket::UnsupportedError when it gets to it.
    #
    # +threads+ is the most decode threads a scan on this reader starts:
    # +nil+ uses Parket.default_threads, and 0 decodes on the calling
    # thread. A count above 1024 is treated as 1024.
    #
    # A scan starts no more threads than it has pieces of work, and none
    # for a scan of less than about 128 KiB of the file, which is read
    # sooner without. A row group is one piece. A long row group whose
    # selected columns hold no list or map, and whose pages are large, is
    # cut into ranges of rows when the reader has two threads or more, so
    # that they share it. The threads only decode: rows and batches are
    # built, and the block is called, on the calling thread, and a scan
    # yields the same values in the same order and batches whatever the
    # count. What the threads have decoded ahead of the calling thread is
    # kept to about 8 MiB for each of them, and 64 MiB in all.
    #
    # A scan that is building rows or batches holds the GVL as any Ruby
    # code does. Other Ruby threads run while it waits for its decode
    # threads, once such a wait has lasted five milliseconds. A
    # Column#to_buffer read builds no object per value, and lets other
    # Ruby threads run for all of it after its first five milliseconds,
    # whatever the thread count.
    #
    # The threads do not exist in a process forked while a scan is under
    # way. Such a scan raises Parket::Error in the child once it has run
    # out of what was decoded before the fork; a scan started in the
    # child, on the same reader, works.
    def open(source, threads: nil)
      threads = threads.nil? ? default_threads : check_threads(threads, "threads")
      reader = Reader.__send__(:open_source, source, threads)
      return reader unless block_given?

      begin
        yield reader
      ensure
        reader.close
      end
    end

    # The thread count used when Parket.open or Parket.write is given no
    # +threads+: the most decode threads of a scan, and the most encoder
    # threads of a writer. Starts as ENV["PARKET_THREADS"], or the number
    # of processors capped at 4. A count above 1024 is stored as 1024.
    attr_reader :default_threads

    def default_threads=(count)
      @default_threads = check_threads(count, "default_threads")
    end

    private

    # More decode threads than any machine has processors for. A scan never
    # uses more threads than it has row groups to decode anyway, so cutting
    # a larger count down changes nothing, except that any Integer is then
    # one the extension can take: a count that passed this check and failed
    # to convert later would make every Parket.open after
    # <tt>default_threads = 2**64</tt> raise RangeError.
    MAX_THREADS = 1024
    private_constant :MAX_THREADS

    def check_threads(count, name)
      raise TypeError, "#{name} must be an Integer, got #{count.class}" unless count.is_a?(Integer)
      raise ArgumentError, "#{name} must not be negative, got #{count}" if count.negative?

      [count, MAX_THREADS].min
    end

    def initial_threads
      setting = ENV.fetch("PARKET_THREADS", "")
      return [Etc.nprocessors, 4].min if setting.empty?

      count = Integer(setting, 10, exception: false)
      return count if count && !count.negative?

      # Failing at load is deliberate: falling back would silently turn a
      # mistyped PARKET_THREADS=0 run into a threaded one.
      raise ArgumentError, "PARKET_THREADS must be a non-negative integer, got #{setting.inspect}"
    end
  end

  self.default_threads = initial_threads
end
