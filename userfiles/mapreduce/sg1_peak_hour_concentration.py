"""SG1 - Peak-hour concentration of bus stops.

For each (month, day type, origin stop): total trips, number of hours with any trips,
the peak hour (earliest hour wins ties), trips in that hour and its share of the stop's trips.
Origin-stop trips are aggregate monthly volumes by day type, not individual journeys or
boardings of a particular bus service.

Output lines (CSV, no header):
  origin_stop_id,description,year_month,day_type,total_trips,active_hours,peak_hour,peak_trips,peak_share
"""
import csv
import io

from mrjob.job import MRJob
from mrjob.protocol import RawValueProtocol

ROUND = 4
UNMATCHED = "(unmatched stop)"


def csv_line(*fields):
    buf = io.StringIO()
    csv.writer(buf, lineterminator="").writerow(fields)
    return buf.getvalue()


class MRPeakHour(MRJob):
    OUTPUT_PROTOCOL = RawValueProtocol

    def configure_args(self):
        super().configure_args()
        self.add_file_arg("--stops", help="Canonical bus_stops.csv")

    def reducer_init(self):
        self.stops = {}
        with open(self.options.stops, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                self.stops[row["bus_stop_id"]] = row["description"]

    def mapper(self, _, line):
        if line.startswith("year_month"):                    # header
            return
        parts = line.strip().split(",")
        if len(parts) != 6:
            self.increment_counter("sg1", "malformed_rows", 1)
            return
        year_month, day_type, hour, origin, _destination, trips = parts
        hour, trips = int(hour), int(trips)
        if not 0 <= hour <= 23:
            self.increment_counter("sg1", "invalid_hour_rows", 1)
            return
        yield (year_month, day_type, origin), [hour, trips]

    def combiner(self, key, values):
        by_hour = {}
        for hour, trips in values:
            by_hour[hour] = by_hour.get(hour, 0) + trips
        for hour, trips in by_hour.items():                  # same [hour, trips] shape as the mapper output
            yield key, [hour, trips]

    def reducer(self, key, values):
        year_month, day_type, origin = key
        profile = [0] * 24
        for hour, trips in values:
            profile[hour] += trips
        total = sum(profile)
        if total == 0:
            return
        peak_trips = max(profile)
        peak_hour = profile.index(peak_trips)                # index() returns the earliest hour on ties
        active_hours = sum(1 for t in profile if t > 0)
        yield None, csv_line(origin, self.stops.get(origin, UNMATCHED), year_month, day_type,
                             total, active_hours, peak_hour, peak_trips, round(peak_trips / total, ROUND))


if __name__ == "__main__":
    MRPeakHour.run()