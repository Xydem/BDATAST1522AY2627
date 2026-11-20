"""M1 - Busiest directed bus corridors.

Ranks origin-destination stop PAIRS by SUM(total_trips) over all hours, per month and
day type. Direction is preserved (A->B and B->A are separate). These are aggregate
stop-pair volumes, NOT individual bus-service routes.

Output lines (CSV, no header):
  RANK,year_month,day_type,rank,origin_id,origin_desc,destination_id,destination_desc,total_trips
  DISCLOSURE,year_month,day_type,pairs,pairs_with_unmatched_stop,total_trips,trips_on_unmatched_pairs
"""
import csv
import heapq
import io

from mrjob.job import MRJob
from mrjob.protocol import RawValueProtocol
from mrjob.step import MRStep

UNMATCHED = "(unmatched stop)"


def csv_line(*fields):
    buf = io.StringIO()
    csv.writer(buf, lineterminator="").writerow(fields)
    return buf.getvalue()


def rank_key(item):
    # item = [trips, origin, destination, unmatched_flag]
    # most trips first; ties broken by origin ID, then destination ID
    return (-item[0], item[1], item[2])


class MRBusiestCorridors(MRJob):
    OUTPUT_PROTOCOL = RawValueProtocol      # final lines are written as plain CSV text

    def configure_args(self):
        super().configure_args()
        self.add_file_arg("--stops", help="Canonical bus_stops.csv")
        self.add_passthru_arg("--top-n", type=int, default=10, help="Pairs kept per month/day type")

    def steps(self):
        return [
            MRStep(mapper=self.mapper_pairs,
                   combiner=self.combiner_sum,
                   reducer_init=self.load_stops,
                   reducer=self.reducer_pair_totals),
            MRStep(mapper=self.mapper_identity,
                   combiner=self.combiner_top,
                   reducer_init=self.load_stops,
                   reducer=self.reducer_top)
        ]

    def load_stops(self):
        self.stops = {}
        with open(self.options.stops, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                self.stops[row["bus_stop_id"]] = row["description"]

    # ---- step 1: total trips per (month, day type, origin, destination) ----
    def mapper_pairs(self, _, line):
        if line.startswith("year_month"):            # header line
            return
        parts = line.strip().split(",")
        if len(parts) != 6:
            self.increment_counter("m1", "malformed_rows", 1)
            return
        year_month, day_type, hour, origin, dest, trips = parts
        yield (year_month, day_type, origin, dest), int(trips)

    def combiner_sum(self, key, values):
        yield key, sum(values)

    def reducer_pair_totals(self, key, values):
        year_month, day_type, origin, dest = key
        trips = sum(values)
        unmatched = int(origin not in self.stops or dest not in self.stops)
        # summary = [top list, pairs, unmatched pairs, trips, trips on unmatched pairs]
        yield (year_month, day_type), [[[trips, origin, dest, unmatched]], 1, unmatched, trips, trips * unmatched]

    # ---- step 2: keep the top N pairs per (month, day type) ----
    def mapper_identity(self, key, value):
        yield key, value

    def merge(self, summaries):
        n = self.options.top_n
        top, pairs, unm_pairs, trips, unm_trips = [], 0, 0, 0, 0
        for s_top, s_pairs, s_unm_pairs, s_trips, s_unm_trips in summaries:
            top.extend(s_top)
            if len(top) > 50 * n:                    # trim now and then to bound memory
                top = heapq.nsmallest(n, top, key=rank_key)
            pairs += s_pairs
            unm_pairs += s_unm_pairs
            trips += s_trips
            unm_trips += s_unm_trips
        return [heapq.nsmallest(n, top, key=rank_key), pairs, unm_pairs, trips, unm_trips]

    def combiner_top(self, key, summaries):
        yield key, self.merge(summaries)             # same shape in and out

    def reducer_top(self, key, summaries):
        year_month, day_type = key
        top, pairs, unm_pairs, trips, unm_trips = self.merge(summaries)
        for rank, (t, origin, dest, _flag) in enumerate(top, start=1):
            yield None, csv_line("RANK", year_month, day_type, rank,
                                 origin, self.stops.get(origin, UNMATCHED),
                                 dest, self.stops.get(dest, UNMATCHED), t)
        yield None, csv_line("DISCLOSURE", year_month, day_type, pairs, unm_pairs, trips, unm_trips)


if __name__ == "__main__":
    MRBusiestCorridors.run()