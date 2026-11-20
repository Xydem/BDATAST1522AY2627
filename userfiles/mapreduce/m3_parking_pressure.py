"""M3 - Parking pressure by carpark and day (car lots, lot type C).

Per (carpark, source-timestamp date): number of unique valid observations, mean and maximum
occupancy ratio, and the share of observations with occupancy >= 90%.
Occupancy = (total_lots - lots_available) / total_lots, each observation using its own capacity.
These are SAMPLE-WEIGHTED measures: they describe the observations, not time spent parked,
vehicle arrivals or parking duration.

Output lines (CSV, no header):
  carpark_id,date,observations,mean_occupancy,max_occupancy,share_ge_90pct,max_gap_min
"""
import csv
import io
import math

from mrjob.job import MRJob
from mrjob.protocol import RawValueProtocol

ROUND = 4


def csv_line(*fields):
    buf = io.StringIO()
    csv.writer(buf, lineterminator="").writerow(fields)
    return buf.getvalue()


def seconds_of_day(observed_at):
    # 2026-09-01T13:45:07+08:00 -> seconds since local midnight (observations in a group share a date)
    return int(observed_at[11:13]) * 3600 + int(observed_at[14:16]) * 60 + int(observed_at[17:19])


class MRParkingPressure(MRJob):
    OUTPUT_PROTOCOL = RawValueProtocol

    def mapper(self, _, line):
        if line.startswith("carpark_id"):                    # header
            return
        parts = line.strip().split(",")
        if len(parts) != 6:
            self.increment_counter("m3", "malformed_rows", 1)
            return
        carpark, lot_type, observed_at, total, avail, _response_at = parts
        if lot_type != "C":                                  # different lot types are never mixed
            self.increment_counter("m3", "other_lot_types_skipped", 1)
            return
        try:
            total, avail = int(total), int(avail)
        except ValueError:
            self.increment_counter("m3", "non_numeric_capacity_rows", 1)
            return
        yield (carpark, observed_at[:10]), [observed_at, total, avail]

    def reducer(self, key, values):
        carpark, date = key
        seen = {}
        for observed_at, total, avail in values:
            if observed_at in seen:                          # same source timestamp again: count once
                self.increment_counter("m3", "repeated_observations", 1)
                continue
            seen[observed_at] = (total, avail)

        occupancy, at_least_90, times = [], 0, []
        for observed_at, (total, avail) in seen.items():
            if total <= 0 or avail < 0 or avail > total:
                self.increment_counter("m3", "invalid_capacity_rows", 1)
                continue
            occupancy.append((total - avail) / total)
            if (total - avail) * 10 >= 9 * total:
                at_least_90 += 1
            times.append(seconds_of_day(observed_at))

        n = len(occupancy)
        if n == 0:
            self.increment_counter("m3", "carpark_days_without_valid_observation", 1)
            return
        times.sort()
        max_gap_min = max((b - a for a, b in zip(times, times[1:])), default=0) / 60
        yield None, csv_line(carpark, date, n,
                             round(math.fsum(occupancy) / n, ROUND),
                             round(max(occupancy), ROUND),
                             round(at_least_90 / n, ROUND),
                             round(max_gap_min, 1))


if __name__ == "__main__":
    MRParkingPressure.run()