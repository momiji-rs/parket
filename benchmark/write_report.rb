# frozen_string_literal: true

# The part of `Bench::Report` that is about write cases: what a result says
# of the file that was written, the ratios that take a time from another
# case, what makes a write comparison unfair, and the tables. `run.rb` mixes
# it into the report.

require_relative "write_gates"

module Bench
  module WriteReport
    # A parket file may be this much larger than the floor's and still be
    # the same layout: page boundaries move with the lengths of the arrays
    # the encoder is handed.
    BYTES_TOLERANCE = 1.01

    private

    # --- per-case summary ----------------------------------------------

    # What the case is about, for the results file.
    def write_summary(kase)
      write = kase.write
      from = if !@layouts[kase.id] then nil
             elsif kase.scans.key?("parket") then "parket"
             else "parquet-ruby"
             end
      { kind: write.kind, shape: write.shape, data: write.data, run: write.run, codec: write.codec,
        rg_rows: write.rg_rows, flush: write.flush, conversion: write.conversion ? true : false, conv: write.conv,
        estimate: write.estimate ? true : nil, est: write.est, open: write.open,
        enum: write.enum, bundle: kase.bundle, schema: write.shape_of.columns, rows: write.shape_of.rows,
        floor_layout_from: from }.compact
    end

    # What a worker's result says of the file: its size, and from the
    # check pass its schema, row groups and encodings as parket's reader
    # sees them.
    def written(rounds, check)
      { bytes: check["bytes"] || rounds.last["bytes"], first_s: rounds.filter_map { |round| round["first_s"] }.min,
        bigdecimal: rounds.first["bigdecimal"], row_group_rows: check["row_group_rows"], schema: check["schema"],
        compression: check["compression"], dictionary_groups: check["dictionary_groups"],
        encodings: check["encodings"], chunks: check["chunks"], created_by: check["created_by"],
        encoders: rounds.first["encoders"], spin: check["spin"] }.compact
    end

    # +threads+ is the `threads:` of parket the floor stands for: 0 and 1
    # are both one thread to `wfloor`. +workers+ is how many threads it
    # encoded on, 0 being the calling one.
    def write_floor_result(kase, name, threads, entry)
      rounds = entry[:rounds]
      first = rounds.first
      peak = entry[:rss_kb].compact.max
      check = @floor_checks[Bench.floor_key(kase, name, nil, @layouts)]
      expected = @expected[kase.id]
      verdict = (check["checksum"] == expected ? "ok" : "WRONG") if check && expected
      { impl: "floor", status: "ok", call: "wfloor #{name}, threads #{threads}", case: name, threads: threads,
        workers: first["workers"], tasks: first["tasks"], handoffs: first["handoffs"], layout: first["layout"],
        policy: first["policy"], rows: first["rows"], row_group_rows: first["row_groups"], bytes: first["bytes"],
        bytes_seen: rounds.map { |round| round["bytes"] }.uniq, columns: first["columns"],
        first_s: rounds.filter_map { |round| round["first_s"] }.min, inner: rounds.map { |round| round["inner"] },
        rss_peak_mb: peak && (peak / 1024.0).round(1), checksum: check && check["checksum"], check: verdict,
        schema: check && check["schema"], chunks: check && check["chunks"],
        created_by: check && check["created_by"] }.compact.merge(stats(rounds.map { |round| round["times_s"] }))
    end

    # How a write floor encoded, for the detail table.
    def write_floor_plan(floor)
      groups = floor[:row_group_rows].size
      origin = { "like" => "copied from the file", "rg-rows" => "as the case names them", "one" => "the whole file",
                 "rule" => "by the rule of the default run" }.fetch(floor[:layout], floor[:layout])
      "#{groups} #{groups == 1 ? 'row group' : 'row groups'} (#{origin}), #{floor[:handoffs]} hand-offs, " \
        "encodings #{floor[:policy]}, #{floor[:tasks]} tasks #{on_threads(floor[:workers])}"
    end

    def summary_of(id)
      @summary_by_id ||= @summary.to_h { |kase| [kase[:id], kase] }
      @summary_by_id[id]
    end

    def ok_result(kase, impl)
      kase && kase[:results].find { |r| r[:impl] == impl && r[:status] == "ok" }
    end

    # parquet-ruby's result for a case: its own, or that of the case it
    # borrows the time from.
    def parquet_ruby_of(kase)
      ok_result(kase, "parquet-ruby") || ok_result(summary_of(kase[:ratios][:parquet_ruby_from]), "parquet-ruby")
    end

    def over(numerator, denominator)
      numerator && denominator && denominator.positive? ? numerator.fdiv(denominator) : nil
    end

    # The ratios of a write case beyond `pq/parket` and `x floor`:
    #
    # * against the serial floor, which is what `threads: 0` can reach;
    # * of the bytes written, parket's and parquet-ruby's over the floor's
    #   and parket's over parquet-ruby's;
    # * `x (ruby + floor)`: a stream write over the loop that builds its
    #   rows plus the serial floor. No binding is under 1.0 there. parket
    #   stands beside the loop its caller writes, parquet-ruby beside that
    #   loop behind the Enumerator it is handed;
    # * `x (conversion + floor)`: parket over its own conversion-only run
    #   plus the serial floor, which is what is left for it to lose;
    # * `x (conversion est. + floor)`: the same against the estimate of
    #   the conversion that needs no hook of the build (`conversion_estimate`).
    def write_ratios(kase)
      parket = ok_result(kase, "parket")
      pq = parquet_ruby_of(kase)
      floor = kase[:floors].first
      serial = kase[:ratios][:serial_floor_s]
      loop_s = ok_result(kase, "ruby")&.dig(:best_s)
      enum_s = ok_result(summary_of(kase.dig(:write, :enum)), "ruby")&.dig(:best_s)
      conversion = ok_result(summary_of(kase.dig(:write, :conv)), "parket")&.dig(:best_s)
      estimate = conversion_estimate(kase)
      # The conversion-only run the estimate stands for: with the one
      # file such a run opens.
      opened = ok_result(summary_of(kase.dig(:write, :open)), "parket")&.dig(:best_s)
      writers = kase[:write][:est] ? WriteGates.estimate_writers(kase[:write][:shape], kase[:write][:rows]) : nil
      only = WriteGates.conversion_only_estimate(estimate, opened, writers)
      {
        parket_x_serial_floor: over(parket&.dig(:best_s), serial),
        parquet_ruby_x_serial_floor: over(pq&.dig(:best_s), serial),
        parket_bytes_over_floor: over(parket&.dig(:bytes), floor&.dig(:bytes)),
        parquet_ruby_bytes_over_floor: over(pq&.dig(:bytes), floor&.dig(:bytes)),
        parket_bytes_over_parquet_ruby: over(parket&.dig(:bytes), pq&.dig(:bytes)),
        parket_x_ruby_plus_floor: (over(parket[:best_s], loop_s + serial) if parket && loop_s && serial),
        parquet_ruby_x_ruby_plus_floor: (over(pq[:best_s], enum_s + serial) if pq && enum_s && serial),
        parket_x_conversion_plus_floor: (over(parket[:best_s], conversion + serial) if parket && conversion && serial),
        parket_x_estimate_plus_floor: (over(parket[:best_s], only + serial) if parket && only && serial),
        conversion_s: conversion, conversion_est_s: estimate, conversion_only_est_s: only, ruby_loop_s: loop_s,
        enumerator_loop_s: enum_s,
        parket_rss_over_loop_mb: rss_over_loop(kase, parket), parquet_ruby_rss_over_loop_mb: rss_over_loop(kase, pq)
      }
    end

    # The estimate of what parket spends converting the values of a case,
    # without a hook of the build: the time of writers that are given the
    # same input a hand-off's worth each, never hand off and are given up
    # (the `.aconv` case of the call and data), less the time of as many
    # writers that are given nothing (the WO case of the shape). nil where
    # either did not run, or where the difference is no time at all.
    def conversion_estimate(kase)
      filled = ok_result(summary_of(kase.dig(:write, :est)), "parket")&.dig(:best_s)
      empty = ok_result(summary_of(kase.dig(:write, :open)), "parket")&.dig(:best_s)
      filled && empty && filled > empty ? filled - empty : nil
    end

    # What a stream write adds to the peak of the process that only builds
    # the rows: the memory of the write, with the interpreter, the bundle
    # and the garbage of the loop taken off.
    def rss_over_loop(kase, result)
      loop_peak = ok_result(kase, "ruby")&.dig(:rss_peak_mb)
      result && result[:rss_peak_mb] && loop_peak ? (result[:rss_peak_mb] - loop_peak).round(1) : nil
    end

    # --- what makes a write comparison unfair ---------------------------

    # Everything about the written files that makes the numbers of a run
    # untrustworthy: a file with another schema than the case declares, a
    # like run whose files are not alike, a floor that did not write the
    # layout it is compared under, or whose file nobody read back.
    def write_faults
      @summary.select { |kase| kase[:writes] }.flat_map do |kase|
        wrong_schemas(kase) + unlike_layouts(kase) + unlike_properties(kase) + unlike_chunks(kase) +
          floor_faults(kase)
      end.uniq
    end

    def writers(kase)
      kase[:results].select { |r| r[:status] == "ok" && r[:impl] != "ruby" }
    end

    def wrong_schemas(kase)
      declared = kase[:write][:schema]
      (writers(kase) + kase[:floors]).filter_map do |r|
        next unless r[:schema] && r[:schema] != declared

        differing = r[:schema].zip(declared).reject { |found, wanted| found == wanted }
        "#{r[:impl]} #{kase[:id]}: the file reads back with another schema than the case declares: " \
          "#{differing.first(3).map { |found, wanted| "#{found&.join(' ')} for #{wanted&.join(' ')}" }.join(', ')}"
      end
    end

    # A like run compares two bindings on one layout, so both gems and the
    # floor have to write the same row groups. In a default run parket's
    # row groups are its own, and the floor has to have them: it copies
    # them where parket wrote a file, and otherwise cuts them by its own
    # reading of the rule.
    def unlike_layouts(kase)
      floor = kase[:floors].first
      return [] unless floor

      writers(kase).filter_map do |r|
        next unless r[:row_group_rows] && !same_layout?(r[:row_group_rows], floor[:row_group_rows])
        next if kase[:write][:run] == "default" && r[:impl] != "parket"

        hint = "; LIKE_ROW_GROUPS in benchmark/write_cases.rb names the row groups of a like run"
        "#{r[:impl]} #{kase[:id]}: wrote row groups of #{rows_text(r[:row_group_rows])} rows where the floor " \
          "(#{floor[:call]}) wrote #{rows_text(floor[:row_group_rows])}, so the two are not one layout" \
          "#{hint if r[:impl] != 'parket'}"
      end
    end

    # Row groups that are one layout to an encoder: as many, and each of
    # the same rows to within a thousandth. Not to the row: parquet-ruby
    # ends a row group by the bytes it holds, and where that falls moves
    # by a row or two from one process to the next (50,000 fat rows were
    # cut after 46,828, 46,829 and 46,830 of them in three runs).
    LAYOUT_TOLERANCE = 0.001

    def same_layout?(mine, theirs)
      mine.size == theirs.size &&
        mine.zip(theirs).all? { |a, b| (a - b).abs <= [a, b].max * LAYOUT_TOLERANCE }
    end

    def rows_text(rows)
      rows.size > 6 ? "#{rows.first(3).join(', ')}, ... (#{rows.size} groups)" : rows.join(", ")
    end

    # parket's file against the floor's, column chunk by column chunk, or
    # nil where either was not read back or their row groups differ (which
    # `unlike_layouts` reports): how many chunks there are, how many are
    # encoded alike, how many are the same bytes compressed and
    # decompressed, and the first chunk that is not.
    #
    # The same bytes is the evidence that goes furthest. A column writer
    # that is handed the same values in the same pieces under the same
    # properties writes the same pages, so equal bytes in every chunk say
    # that the hand-offs fell at the same rows; the file says nothing else
    # of where they fell.
    def chunk_comparison(kase)
      parket = ok_result(kase, "parket")
      floor = kase[:floors].first
      mine = parket && parket[:chunks]
      theirs = floor && floor[:chunks]
      return nil unless mine && theirs && parket[:row_group_rows] == floor[:row_group_rows]

      pairs = mine.each_with_index.flat_map do |group, index|
        group.each_with_index.map { |chunk, column| [index, column, chunk, theirs[index][column]] }
      end
      unlike = pairs.reject { |_group, _column, a, b| a[0] == b[0] }
      other_bytes = pairs.reject { |_group, _column, a, b| a == b }
      { chunks: pairs.size, encoded_alike: pairs.size - unlike.size, same_bytes: pairs.size - other_bytes.size,
        first_unlike: unlike.first, first_other_bytes: (other_bytes - unlike).first,
        file_bytes: parket[:bytes] - floor[:bytes] }
    end

    def chunk_name(kase, found)
      group, column, mine, theirs = found
      name = kase[:write][:schema][column][0]
      "row group #{group}, column #{name}: #{mine[0].join('+')} in #{mine[1]} bytes (#{mine[2]} decompressed) " \
        "against the floor's #{theirs[0].join('+')} in #{theirs[1]} (#{theirs[2]})"
    end

    # A floor that encodes a column chunk otherwise than parket did is the
    # floor of another file. Where the floor copied parket's file it did
    # not copy it; where it went by its own reading of the rules
    # (`--own-layout`), the two readings differ, which is what that run is
    # there to find.
    def unlike_chunks(kase)
      found = chunk_comparison(kase)
      return [] unless found && found[:first_unlike]

      how = @layouts[kase[:id]] ? "copied from that file" : "chosen by its own reading of the rules"
      ["parket #{kase[:id]}: #{found[:chunks] - found[:encoded_alike]} of its #{found[:chunks]} column chunks are " \
       "not encoded as the floor's, whose encodings were #{how}; the first: #{chunk_name(kase, found[:first_unlike])}"]
    end

    COMPRESSION = { "snappy" => "snappy", "zstd" => "zstd", "none" => "uncompressed" }.freeze

    # What a like run pins beyond the row groups: the codec, and a
    # dictionary in every column chunk.
    def unlike_properties(kase)
      return [] unless kase[:write][:run] == "like"

      codec = COMPRESSION.fetch(kase[:write][:codec])
      writers(kase).flat_map do |r|
        next [] unless r[:compression] && r[:dictionary_groups]

        found = []
        found << "is compressed with #{r[:compression].join(' and ')}, not #{codec}" if r[:compression] != [codec]
        groups = r[:row_group_rows].size
        bare = r[:dictionary_groups].each_index.select do |index|
          r[:dictionary_groups][index] < groups && !kase[:write][:schema][index][1].start_with?("boolean")
        end
        unless bare.empty?
          found << "has no dictionary in #{bare.size} of its #{r[:dictionary_groups].size} columns"
        end
        found.map { |text| "#{r[:impl]} #{kase[:id]}: its file #{text}, so this is not a like run" }
      end
    end

    def floor_faults(kase)
      found = []
      kase[:floors].each do |floor|
        name = "floor #{kase[:write][:shape]}:#{floor[:case]}"
        if floor[:check] == "WRONG"
          found << "#{name}: its file reads back as #{floor[:checksum]}, the closed form gives " \
                   "#{kase[:expected_checksum]}"
        elsif kase[:expected_checksum] && floor[:check].nil?
          found << "#{name}: timed, but its file was never read back and compared with the closed form"
        end
        if floor[:bytes_seen].size > 1
          found << "#{name}: wrote files of #{floor[:bytes_seen].join(' and ')} bytes in different processes"
        end
      end
      sizes = kase[:floors].map { |floor| floor[:bytes] }.uniq
      if sizes.size > 1
        found << "floor #{kase[:write][:shape]}:#{kase[:floors].first[:case]}: wrote #{sizes.join(' and ')} bytes " \
                 "on different thread counts, which must be one file"
      end
      found
    end

    # Worth a line under Problems, but no reason to distrust the run.
    def write_notes
      @summary.select { |kase| kase[:writes] }.filter_map do |kase|
        ratio = kase[:ratios][:parket_bytes_over_floor]
        next unless ratio && ratio > BYTES_TOLERANCE

        "  BYTES OVER FLOOR #{kase[:id]}: parket's file is #{Report.ratio(ratio)}x the floor's " \
          "(#{ok_result(kase, 'parket')[:bytes]} against #{kase[:floors].first[:bytes]} bytes) under the same row " \
          "groups and encodings"
      end
    end

    # --- tables ---------------------------------------------------------

    def write_sections
      cases = @summary.select { |kase| kase[:writes] }
      return [] if cases.empty?

      [write_times(cases), write_files(cases), write_chunks(cases), write_costs(cases), write_streams(cases),
       write_conversions(cases), write_estimates(cases), write_threads, write_contention(cases), write_gates(cases),
       write_legend(cases)]
    end

    def bytes_text(bytes)
      bytes ? bytes.to_s.reverse.scan(/\d{1,3}/).join(",").reverse : "-"
    end

    def time_text(result)
      result ? Report.ms(result[:best_s]) : nil
    end

    # parquet-ruby's column of a write table: its time, the case the time
    # is borrowed from in brackets, or why there is none.
    def parquet_ruby_text(kase)
      own = ok_result(kase, "parquet-ruby")
      return Report.ms(own[:best_s]) if own

      from = kase[:ratios][:parquet_ruby_from]
      from && from != kase[:id] ? "(#{from})" : skip_word(kase, "parquet-ruby")
    end

    def write_times(cases)
      rows = [["case", "what", "parket ms", "parquet-ruby ms", "floor ms", "serial floor ms", "pq/parket", "shape",
               "parket x floor", "parket x serial", "pq x floor", "pq x serial"]]
      cases.each do |kase|
        next if kase[:floors].empty? && !ok_result(kase, "parket") && !ok_result(kase, "parquet-ruby")

        ratios = kase[:ratios]
        floor = kase[:floors].first
        # Not like for like: parket encoded on the calling thread, the
        # floor of this column on threads.
        unlike = ratios[:parket_x_floor] && inline?(kase) && floor[:workers].to_i.positive? ? "*" : ""
        rows << [kase[:id], kase[:title], time_text(ok_result(kase, "parket")) || skip_word(kase, "parket"),
                 parquet_ruby_text(kase), floor ? Report.ms(floor[:best_s]) : "-",
                 ratios[:serial_floor_s] ? Report.ms(ratios[:serial_floor_s]) : "-",
                 Report.ratio(ratios[:parquet_ruby_over_parket]), shape_word(kase),
                 "#{Report.ratio(ratios[:parket_x_floor])}#{unlike}", Report.ratio(ratios[:parket_x_serial_floor]),
                 Report.ratio(ratios[:parquet_ruby_x_floor]), Report.ratio(ratios[:parquet_ruby_x_serial_floor])]
      end
      return [] if rows.size == 1

      ["== Writing: parket against parquet-ruby and the arrow-rs floor (ms per file, best) ==",
       *table(rows, right: [2, 3, 4, 5, 6, 8, 9, 10, 11]),
       "The floor is `wfloor`: arrow-rs encoding arrays that were built before the clock, with the codec, the row " \
       "groups and the",
       "encoding of every column chunk of the case, handed over in the same pieces. `floor` runs on the threads the " \
       "case gives parket",
       "(#{Bench.default_threads} where it names none), `serial floor` on one. A time in brackets is borrowed from " \
       "the case named: parquet-ruby has",
       "one way to write rows, no thread option, and told nothing it writes what the snappy case tells it to.",
       *inline_note(cases)]
    end

    # Whether parket's side of the case ran in a build that encodes on the
    # calling thread whatever `threads:` says.
    def inline?(kase)
      ok_result(kase, "parket")&.dig(:encoders) == "inline"
    end

    # Said under the times, because it changes what two of their columns
    # mean: a build without encoder threads runs a case at the default
    # threads and its `.t0` twin through the same code, and its time
    # beside a floor on threads is no like-for-like ratio.
    def inline_note(cases)
      return [] unless cases.any? { |kase| inline?(kase) }

      ["* THIS BUILD ENCODES ON THE CALLING THREAD: it checks `threads:` and ignores it (it has no encoder threads " \
       "yet), so a case at the default",
       "  threads and its `.t0` twin ran the same code, and are two measurements of one thing. `parket x floor` with " \
       "a * sets that against a floor",
       "  on #{Bench.default_threads} threads, which is not like for like: `parket x serial` is the ratio to read, " \
       "and the one the gates of this build are judged by."]
    end

    def write_files(cases)
      rows = [["case", "run", "parket bytes", "parquet-ruby bytes", "floor bytes", "parket/floor", "pq/floor",
               "parket/pq", "row groups: parket", "parquet-ruby", "floor", "floor layout"]]
      cases.each do |kase|
        parket = ok_result(kase, "parket")
        pq = parquet_ruby_of(kase)
        floor = kase[:floors].first
        next unless floor || parket&.dig(:bytes) || ok_result(kase, "parquet-ruby")

        ratios = kase[:ratios]
        groups = ->(result) { result && result[:row_group_rows] ? result[:row_group_rows].size.to_s : "-" }
        rows << [kase[:id], [kase[:write][:run], kase[:write][:codec]].compact.join(" "),
                 bytes_text(parket&.dig(:bytes)), bytes_text(pq&.dig(:bytes)), bytes_text(floor&.dig(:bytes)),
                 Report.ratio(ratios[:parket_bytes_over_floor]), Report.ratio(ratios[:parquet_ruby_bytes_over_floor]),
                 Report.ratio(ratios[:parket_bytes_over_parquet_ruby]), groups.call(parket), groups.call(pq),
                 groups.call(floor), floor ? "#{floor[:layout]}, #{floor[:policy]}" : "-"]
      end
      return [] if rows.size == 1

      ["== Writing: the files ==",
       *table(rows, right: [2, 3, 4, 5, 6, 7, 8, 9, 10]),
       "Every file was read back through parket's reader and compared, cell by cell, with the closed form of the " \
       "rows; `check` above says so.",
       "In a default run parquet-ruby's column is its file of the snappy case: what it writes when it is told nothing."]
    end

    def write_costs(cases)
      rows = [["case", "impl", "write ms", "first call ms", "peak RSS MB", "over the input MB", "allocs per call",
               "longest stall ms", "ticks", "ticks lost"]]
      listed = []
      cases.each do |kase|
        lines = kase[:results].select { |r| r[:status] == "ok" }.map do |r|
          probe = r[:gvl]
          lost = probe && [(probe["elapsed_s"] * 1000).floor - probe["ticks"], 0].max
          [r[:impl], Report.ms(r[:best_s]), r[:first_s] ? Report.ms(r[:first_s]) : "", r[:rss_peak_mb].to_s,
           r[:rss_scan_mb].to_s, allocations(r[:allocs]), probe ? probe["max_stall_ms"].to_s : "",
           probe ? probe["ticks"].to_s : "", lost.to_s]
        end
        # A floor that several cases share is listed under the first.
        lines += kase[:floors].reject { |floor| listed.include?(floor[:times_s]) }.map do |floor|
          listed << floor[:times_s]
          ["floor t#{floor[:threads]}", Report.ms(floor[:best_s]), floor[:first_s] ? Report.ms(floor[:first_s]) : "",
           floor[:rss_peak_mb].to_s, "", "", "", "", ""]
        end
        lines.each_with_index { |line, index| rows << [index.zero? ? kase[:id] : "", *line] }
      end
      return [] if rows.size == 1

      ["== Writing: memory, allocations and the GVL ==",
       *table(rows, right: [2, 3, 4, 5, 6, 7, 8, 9]),
       "Peak RSS is of a process that built its input and wrote one file beside a thread that wants to run every " \
       "1 ms; `over the input` takes off",
       "what the process held when the write began. The floor's peak includes its arrays. A write that never " \
       "releases the GVL stalls the ticker",
       "for a whole 100 ms time slice, or for as long as it takes if that is less. `first call` is the first file " \
       "of a process."]
    end

    # The stream cases beside the loops that only build their rows.
    def write_streams(cases)
      rows = [["case", "impl", "write ms", "Ruby loop ms", "serial floor ms", "x (ruby + floor)", "peak RSS MB",
               "RSS over the loop MB"]]
      cases.each do |kase|
        ratios = kase[:ratios]
        serial = ratios[:serial_floor_s]
        [["parket", ratios[:ruby_loop_s], ratios[:parket_x_ruby_plus_floor], ratios[:parket_rss_over_loop_mb]],
         ["parquet-ruby", ratios[:enumerator_loop_s], ratios[:parquet_ruby_x_ruby_plus_floor],
          ratios[:parquet_ruby_rss_over_loop_mb]]].each do |impl, loop_s, x, rss|
          result = ok_result(kase, impl)
          next unless result && loop_s

          rows << [kase[:id], impl, Report.ms(result[:best_s]), Report.ms(loop_s), serial ? Report.ms(serial) : "-",
                   Report.ratio(x), result[:rss_peak_mb].to_s, rss.to_s]
        end
      end
      return [] if rows.size == 1

      ["== Writing: stream cases, whose rows are built inside the clock ==",
       *table(rows, right: [2, 3, 4, 5, 6, 7]),
       "The Ruby loop builds the same rows and writes nothing: for parket the loop its caller writes, for " \
       "parquet-ruby that loop behind the",
       "Enumerator it is handed. Nothing that is given rows one at a time is faster than the loop plus the serial " \
       "encode, so `x (ruby + floor)`",
       "is how far a gem is from the best any binding can do here."]
    end

    def write_conversions(cases)
      rows = [["case", "parket ms", "conversion only ms", "serial floor ms", "x (conversion + floor)"]]
      cases.each do |kase|
        ratios = kase[:ratios]
        next unless ratios[:parket_x_conversion_plus_floor]

        rows << [kase[:id], Report.ms(ok_result(kase, "parket")[:best_s]), Report.ms(ratios[:conversion_s]),
                 Report.ms(ratios[:serial_floor_s]), Report.ratio(ratios[:parket_x_conversion_plus_floor])]
      end
      return [] if rows.size == 1

      ["== Writing: parket against its own conversion plus the serial floor ==",
       *table(rows, right: [1, 2, 3, 4]),
       "Conversion only is the same call with the encoders switched off (`Parket._write_tuning(encode: false)`)."]
    end

    # parket's files held to the floor's, column chunk by column chunk:
    # how many are the floor's bytes in every chunk, and each that is not.
    def write_chunks(cases)
      compared = cases.filter_map { |kase| (found = chunk_comparison(kase)) && [kase, found] }
      return [] if compared.empty?

      same = compared.select { |_kase, found| found[:same_bytes] == found[:chunks] }
      rows = [["case", "column chunks", "encoded alike", "same bytes", "file bytes over the floor's",
               "first chunk that differs"]]
      (compared - same).each do |kase, found|
        first = found[:first_unlike] || found[:first_other_bytes]
        rows << [kase[:id], found[:chunks].to_s, found[:encoded_alike].to_s, found[:same_bytes].to_s,
                 found[:file_bytes].to_s, chunk_name(kase, first)]
      end
      sizes = compared.map { |_kase, found| found[:file_bytes] }.tally.sort_by { |_bytes, count| -count }
      how = if @options.own_layout
              "the floor's own reading of the writer's rules (--own-layout): row groups, hand-offs and encodings " \
                "from the specification, nothing from parket's file"
            else
              "floors that copied the row groups and each chunk's encodings from parket's file, and cut the " \
                "hand-offs by their own reading of the rule"
            end
      ["== Writing: parket's files against the floor's, chunk by chunk ==",
       "Against #{how}.",
       "#{same.size} of #{compared.size} files have every column chunk in the same encodings and the same bytes, " \
       "compressed and decompressed, as the floor's:",
       "a column writer writes the same pages only for the same values in the same pieces, so their hand-offs " \
       "fell at the same rows.",
       "Whole files, parket's bytes less the floor's: " \
       "#{sizes.map { |bytes, count| "#{bytes} in #{count} #{count == 1 ? 'file' : 'files'}" }.join(', ')}.",
       *(rows.size > 1 ? table(rows, right: [1, 2, 3, 4]) : [])]
    end

    # parket against the conversion estimate plus the serial floor: what a
    # build without the conversion-only hook can be held to.
    def write_estimates(cases)
      rows = [["case", "parket ms", "conversion est. ms", "ns per row", "ns per cell", "one empty writer ms",
               "serial floor ms", "x (est. + floor)", "left over ms"]]
      cases.each do |kase|
        ratios = kase[:ratios]
        parket = ok_result(kase, "parket")
        estimate = ratios[:conversion_est_s]
        only = ratios[:conversion_only_est_s]
        serial = ratios[:serial_floor_s]
        next unless parket && estimate && only && serial

        per_row = estimate / kase[:write][:rows] * 1e9
        rows << [kase[:id], Report.ms(parket[:best_s]), Report.ms(estimate), format("%.1f", per_row),
                 format("%.1f", per_row / kase[:write][:schema].size), Report.ms(only - estimate), Report.ms(serial),
                 Report.ratio(ratios[:parket_x_estimate_plus_floor]),
                 Report.ms(parket[:best_s] - only - serial)]
      end
      return [] if rows.size == 1

      ["== Writing: parket against an estimate of its conversion plus the serial floor ==",
       *table(rows, right: [1, 2, 3, 4, 5, 6, 7, 8]),
       "The estimate needs no hook of the build: the input of the case is appended a hand-off's worth at a time, " \
       "each to a writer of its own",
       "that never hands off (`_write_tuning`) and is given up at the end of its block, so nothing is encoded " \
       "(the `.aconv` case); less the time",
       "of as many writers that are opened and given up with no row (the WO case of the shape). It is a little " \
       "high: the builders of a new",
       "writer grow as they fill, where those of a writer that has handed off start at their last size. `x (est. + " \
       "floor)` sets",
       "parket against the conversion-only run the gates name, which opens a file and ends it as every write " \
       "does: the estimate plus one",
       "of the empty writers, plus the serial floor. `left over` is parket's time less those three."]
    end

    # The gates of the specification that this run can be judged by.
    def write_gates(cases)
      verdicts = WriteGates.judge(cases)
      return [] if verdicts.empty?

      ["== Writing: the gates (specification section 5), from the ratios of this run ==",
       *WriteGates.lines(verdicts),
       "A gate is judged where both sides of its ratio ran. `pin` is the threshold proposed for later runs: " \
       "#{WriteGates::PIN} of the measured ratio,",
       "and never looser than the table's. G1 to G6 are judged with #{(WriteGates::TOLERANCE * 100).round}% of " \
       "room. `ruby benchmark/write_gates.rb --pin FILE RESULT.json` writes them out."]
    end

    # What `threads:` buys a write, per call and run.
    def write_threads
      rows = [["case", "threads:", "parket ms", "x faster than threads: 0", "floor", "floor ms", "x floor"]]
      thread_groups(writes: true).each_value do |cases|
        serial = ok_result(cases.find { |kase| kase[:threads].zero? }, "parket")
        cases.each do |kase|
          parket = ok_result(kase, "parket")
          next unless parket

          floor = kase[:floors].first
          rows << [kase[:id], kase[:threads].to_s, Report.ms(parket[:best_s]),
                   (Report.ratio(serial[:best_s] / parket[:best_s]) if serial).to_s, floor ? floor[:call] : "-",
                   floor ? Report.ms(floor[:best_s]) : "", Report.ratio(parket[:x_floor])]
        end
      end
      return [] if rows.size == 1

      ["== Writing: parket with threads: 0, 1, 4 and 8 ==", *table(rows, right: [1, 2, 3, 5, 6]),
       "The floor of a count is `wfloor` on as many threads, and on one thread for 0 and for 1."]
    end

    # What the write costs a Ruby thread that only counts.
    def write_contention(cases)
      rows = [["case", "impl", "write ms beside it (median)", "alone ms (median)", "the other thread lost s",
               "of the write"]]
      cases.select { |kase| kase[:contended] }.each do |kase|
        alone = summary_of(kase[:id].sub(/\AWB\./, ""))
        kase[:results].select { |r| r[:status] == "ok" }.each do |r|
          spin = r[:spin]
          apart = ok_result(alone, r[:impl])
          rows << [kase[:id], r[:impl], Report.ms(r[:median_s]), apart ? Report.ms(apart[:median_s]) : "",
                   spin ? format("%.3f", spin["lost_s"]) : "",
                   spin ? "#{(100 * spin['lost_s'] / spin['elapsed_s']).round}%" : ""]
        end
      end
      return [] if rows.size == 1

      ["== Writing beside a busy thread (WB) ==",
       *table(rows, right: [2, 3, 4, 5]),
       "The other thread only counts. What it lost is the write's time less the time its count would have taken " \
       "alone, measured in one write."]
    end

    # The cases in which parquet-ruby cannot be handed what parket is
    # handed, by what it is handed instead. From the matrix, and not from
    # the results: it is true of a case whether or not both sides ran.
    def unlike_inputs(cases)
      ids = cases.map { |kase| kase[:id] }
      by_input = Hash.new { |hash, key| hash[key] = [] }
      @cases.each do |kase|
        parket, other = kase.scans.values_at("parket", "parquet-ruby")
        next unless ids.include?(kase.id) && parket && other && parket.given != other.given

        by_input["#{other.given} where parket is given #{parket.given}"] << kase.id
      end
      return [] if by_input.empty?

      ["  parquet-ruby cannot be handed what parket is handed in these cases; their ratio compares what a user of " \
       "each gem has to write:",
       *by_input.map { |text, found| "    #{text}: #{found.join(', ')}" }]
    end

    # The shapes whose rows are built while their closed form leaves
    # garbage behind (`Oracle.h` makes a Bignum or two per call): the nulls
    # of basenull20, the values of strmid, the offsets of the long texts.
    SCATTERED = %w[basenull20 strmid fatrow str1k blob].freeze

    # What the input of some cases does to their numbers, beyond what the
    # two gems are handed: said where such a case was measured.
    def input_notes(cases)
      measured = cases.select { |kase| ok_result(kase, "parket") && !kase[:write][:conversion] }
      lines = []
      sliced = measured.select { |kase| kase[:id].include?(".s10k.") }
      unless sliced.empty?
        lines << "  The `.s10k` cases time `rows.each_slice(10_000)` on parket's side, which Ruby does a row at a " \
                 "time (20 to 40 ms for two million rows here);"
        lines << "    parquet-ruby's time beside them is that of its one `write_rows` call, which slices nothing: " \
                 "#{sliced.size} #{sliced.size == 1 ? 'case' : 'cases'}."
      end
      scattered = measured.select { |kase| %w[WR WA].include?(kase[:write][:kind]) && SCATTERED.include?(kase[:write][:shape]) }
      unless scattered.empty?
        lines << "  The rows of #{scattered.map { |kase| kase[:write][:shape] }.uniq.join(', ')} are built while their " \
                 "closed form leaves garbage, so they lie scattered in the heap. Both gems are"
        lines << "    handed the same rows, but reading them costs more than reading rows allocated in order (an " \
                 "int64 cell 18 ns against 3 ns), which"
        lines << "    the floor's arrays do not pay: `x floor` and the conversion estimate of these shapes are not " \
                 "to be read against those of base."
      end
      lines
    end

    # What a reader has to know to read the tables: what each run pins,
    # where the gems cannot be configured alike, and what was not equal.
    def write_legend(cases)
      lines = ["== Writing: how the two gems are compared =="]
      lines << "  like     parket is told `compression:` as the case names it, `dictionary: true, delta: false`, and " \
               "parquet-ruby's row groups"
      lines << "           (`row_group_rows:`, with `row_group_bytes:` out of the way): parquet-ruby 0.9.0 has no " \
               "option for any of these but the codec."
      lines << "  default  each gem told nothing: parket writes zstd, row groups of 131,072 rows, and picks each " \
               "column chunk's encoding;"
      lines << "           parquet-ruby writes snappy, a dictionary in every column, and one row group per 100 MiB " \
               "it has buffered."
      lines << "  Nobody syncs. Every call writes a path of its own, removed outside the clock. zstd is level 1, " \
               "the only one parquet-ruby has."
      lines << "  What is written exists before the clock starts (rows, Hashes, columns, buffers), except in the WS " \
               "cases, whose rows are built inside it."
      lines.concat(unlike_inputs(cases))
      lines.concat(input_notes(cases))
      created = cases.flat_map { |kase| kase[:results] }.filter_map { |r| r[:created_by] if r[:impl] == "parquet-ruby" }
      unless created.empty?
        lines << "  parquet-ruby's files say `#{created.tally.max_by(&:last).first}`; parket and the floor link " \
                 "parquet #{@stamp[:crates]['parquet']}."
      end
      versions = cases.flat_map { |kase| kase[:results] }.filter_map { |r| r[:bigdecimal] }.tally
      unless versions.empty?
        lines << "  The workers ran on bigdecimal #{versions.keys.sort.join(' and ')}; a `.bd3` case runs under " \
                 "bigdecimal 3."
      end
      copied = cases.select { |kase| kase[:write][:floor_layout_from] }
      rule = cases.select { |kase| kase[:floors].any? && !kase[:write][:floor_layout_from] }
      unless copied.empty?
        writers = copied.map { |kase| kase[:write][:floor_layout_from] }.uniq.join(" or ")
        lines << "  #{copied.size} #{copied.size == 1 ? 'floor copies' : 'floors copy'} the row groups and encodings " \
                 "of the file #{writers} wrote for the case."
      end
      unless rule.empty?
        why = @options.own_layout ? "as --own-layout asks" : "no file of parket to copy them from"
        lines << "  #{rule.size} #{rule.size == 1 ? 'floor runs' : 'floors run'} under the row groups the case names " \
                 "(like) or `wfloor`'s own reading of parket's rules (default): #{why}."
      end
      lines
    end
  end
end
