"""M2 - Rainfall by station and Singapore calendar date.

Per station-day: total observed rainfall, unique five-minute slots observed, coverage
(slots / 288). Days with >= 90% coverage are eligible for ranking; the rest are reported
separately. Rainfall is never summed across stations.

Output lines (CSV, no header):
  TOP,rank,station_id,station_name,date,total_rainfall_mm,unique_slots,coverage
  PARTIAL,station_id,station_name,date,total_rainfall_mm,unique_slots,coverage
  STATION_DAYS,ELIGIBLE|PARTIAL,count
"""
import csv
import heapq
import io
import math

from mrjob.job import MRJob
from mrjob.protocol import RawValueProtocol
from mrjob.step import MRStep

SLOTS_PER_DAY = 288
ROUND = 2
UNKNOWN = "(unknown station)"


def csv_line(*fields):
    buf = io.StringIO()
    csv.writer(buf, lineterminator="").writerow(fields)
    return buf.getvalue()


def rank_key(item):
    # item = [total, station, date, unique_slots]; most rain first, ties by station then date
    return (-item[0], item[1], item[2])


class MRRainfallStationDay(MRJob):
    OUTPUT_PROTOCOL = RawValueProtocol

    def configure_args(self):
        super().configure_args()
        self.add_file_arg("--stations", help="Canonical weather_stations.csv")
        self.add_passthru_arg("--top-n", type=int, default=10, help="Eligible station-days ranked")

    def steps(self):
        return [
            MRStep(mapper=self.mapper_slots, reducer=self.reducer_station_day),
            MRStep(mapper=self.mapper_identity, combiner=self.combiner_rank,
                   reducer_init=self.load_stations, reducer=self.reducer_rank),
        ]

    def load_stations(self):
        self.names = {}
        with open(self.options.stations, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                self.names[row["station_id"]] = row["station_name"]

    # ---- step 1: one record per (station, date) ----
    def mapper_slots(self, _, line):
        if line.startswith("station_id"):                    # header
            return
        parts = line.strip().split(",")
        if len(parts) != 3:
            self.increment_counter("m2", "malformed_rows", 1)
            return
        station, observed_at, mm = parts
        # e.g. 2026-09-01T23:55:00+08:00: already Singapore time, so the first 10 chars are the date
        if (len(observed_at) != 25 or observed_at[-6:] != "+08:00"
                or observed_at[17:19] != "00" or int(observed_at[14:16]) % 5 != 0):
            self.increment_counter("m2", "rows_off_grid_or_offset", 1)
            return
        slot = int(observed_at[11:13]) * 12 + int(observed_at[14:16]) // 5     # 0..287
        yield (station, observed_at[:10]), [slot, float(mm)]

    def reducer_station_day(self, key, values):
        station, date = key
        slots = {}
        for slot, mm in values:
            if slot in slots:
                self.increment_counter("m2", "repeated_slot_rows", 1)   # same slot again: count once, never sum
            else:
                slots[slot] = mm
        unique = len(slots)
        total = round(math.fsum(slots.values()), ROUND)
        group = "ELIGIBLE" if unique * 10 >= 9 * SLOTS_PER_DAY else "PARTIAL"
        yield group, [[[total, station, date, unique]], 1]     # [rows, station-day count]

    # ---- step 2: rank eligible days, pass partial days through ----
    def mapper_identity(self, key, value):
        yield key, value

    def merge(self, group, values):
        n = self.options.top_n
        rows, count = [], 0
        for r, c in values:
            rows.extend(r)
            count += c
            if group == "ELIGIBLE" and len(rows) > 50 * n:     # bound memory; PARTIAL rows are never trimmed
                rows = heapq.nsmallest(n, rows, key=rank_key)
        if group == "ELIGIBLE":
            rows = heapq.nsmallest(n, rows, key=rank_key)
        return [rows, count]

    def combiner_rank(self, group, values):
        yield group, self.merge(group, values)

    def reducer_rank(self, group, values):
        rows, count = self.merge(group, values)
        if group == "ELIGIBLE":
            for rank, (total, station, date, unique) in enumerate(rows, start=1):
                yield None, csv_line("TOP", rank, station, self.names.get(station, UNKNOWN), date,
                                     total, unique, round(unique / SLOTS_PER_DAY, 4))
        else:
            for total, station, date, unique in sorted(rows, key=lambda r: (r[1], r[2])):
                yield None, csv_line("PARTIAL", station, self.names.get(station, UNKNOWN), date,
                                     total, unique, round(unique / SLOTS_PER_DAY, 4))
        yield None, csv_line("STATION_DAYS", group, count)


if __name__ == "__main__":
    MRRainfallStationDay.run()