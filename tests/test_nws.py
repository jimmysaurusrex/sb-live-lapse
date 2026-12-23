import json
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import replot_recent60_sba as chart


class StationBackupTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 13, 3, 35, tzinfo=timezone.utc)
        self.station = "MPWC1"
        self.data = {
            "station": "https://api.weather.gov/stations/MPWC1",
            "stationId": "MPWC1",
            "timestamp": "2026-12-13T03:06:00+00:00",
            "temperature": {"unitCode": "wmoUnit:degC", "value": 12.78, "qualityControl": "V"},
            "dewpoint": {"unitCode": "wmoUnit:degC", "value": -6.76, "qualityControl": "V"},
            "windSpeed": {"unitCode": "wmoUnit:km_h-1", "value": 27.36, "qualityControl": "V"},
            "windGust": {"unitCode": "wmoUnit:km_h-1", "value": None, "qualityControl": "Z"},
            "windDirection": {"unitCode": "wmoUnit:degree_(angle)", "value": 40, "qualityControl": "V"},
        }

    def backup(self):
        with patch.object(chart, "fetch_station_mesowest", return_value=chart.blank_station_row(self.station)), \
             patch.object(chart, "fetch_station_iem", return_value=chart.blank_station_row(self.station)), \
             patch.object(chart, "fetch_feed_text", return_value=json.dumps({"properties": self.data})) as fetch:
            row = chart.fetch_station_backup(self.station, self.now)
            self.assertEqual(fetch.call_args.args[0], "https://api.weather.gov/stations/MPWC1/observations/latest")
            return row

    def test_verified_nws_fallback(self):
        row = self.backup()
        self.assertEqual(row["temp_source"]["service"], "NWS")
        self.assertEqual(row["temp_ob_time"], "2026-12-13T03:06")
        self.assertEqual(row["temp_c"], 12.78)
        self.assertEqual(row["dew_c"], -6.76)
        self.assertAlmostEqual(row["wind_spd_mps"], 7.6)
        self.assertEqual(row["wind_dir"], 40)
        self.assertIsNone(row["wind_gust_mps"])

    def test_older_nws_report_does_not_replace_a_newer_observation(self):
        row = self.backup()
        cached = dict(row, temp_c=14, dew_c=4, temp_ob_time="2026-12-13T03:30",
                      temp_source={"service": "MADIS"})
        result = chart.apply_last_good_fallback(row, cached, self.now)
        self.assertTrue(result["temp_cached"])
        self.assertEqual(result["temp_source"]["service"], "MADIS")
        self.assertEqual((result["temp_c"], result["dew_c"]), (14, 4))

    def test_rejects_other_station_wrong_time_and_invalid_temperature(self):
        for key, value in (
            ("stationId", "KSBA"), ("station", chart.NWS_BASE + "KSBA"),
            ("timestamp", "2026-12-13T03:36:00Z"), ("timestamp", "2026-12-13T02:34:59Z"),
            ("temperature", dict(self.data["temperature"], unitCode="wmoUnit:degF")),
            ("temperature", dict(self.data["temperature"], qualityControl="Z")),
            ("temperature", dict(self.data["temperature"], value=999999)),
        ):
            with self.subTest(key=key, value=value), patch.dict(self.data, {key: value}), self.assertLogs(level="WARNING"):
                self.assertIsNone(self.backup()["temp_c"])
