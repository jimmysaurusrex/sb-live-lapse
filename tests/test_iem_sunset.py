import io
import json
import os
import tempfile
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
import xml.etree.ElementTree as ET

import replot_recent60_sba as chart


NOW = datetime(2027, 1, 1, 0, 30, tzinfo=timezone.utc)
# Fields and units from IEM's real station response on 2026-12-23; timestamps
# replaced in this test to exercise the post-sunset path deterministically.
def iem_payload(station="MPWC1", stamp="2027-01-01T00:06:00Z"):
    sid, network = chart.IEM_STATIONS[station]
    return {"id": sid, "network": network, "last_ob": {
        "utc_valid": stamp, "airtemp[F]": 60.0, "dewpointtemp[F]": 37.436275,
        "windspeed[kt]": 4.344881, "winddirection[deg]": 221.0}}


def nws_payload(station, stamp="2027-01-01T00:00:00+00:00"):
    return {"properties": {"stationId": station, "station": chart.NWS_BASE + station,
                           "timestamp": stamp, "temperature": {
                             "value": 14.0, "unitCode": "wmoUnit:degC", "qualityControl": "V"}}}


class IemTests(TestCase):
    def parse(self, payload, station="MPWC1"):
        return chart.parse_station_iem(station, json.dumps(payload), NOW)

    def test_valid_exact_raws_station_and_units(self):
        row = self.parse(iem_payload())
        self.assertAlmostEqual(row["temp_c"], 15.555555555555555)
        self.assertAlmostEqual(row["dew_c"], 3.0201527778)
        self.assertAlmostEqual(row["wind_spd_mps"], 2.235, places=2)
        self.assertEqual(row["wind_dir"], 221)
        self.assertEqual(row["temp_ob_time"], "2027-01-01T00:06")
        self.assertEqual(row["wind_ob_time"], row["temp_ob_time"])
        self.assertIsNone(row["wind_gust_mps"])
        self.assertEqual(row["temp_source"]["service"], "IEM")
        self.assertEqual(row["temp_source"]["network"], "CA_DCP")

    def test_airport_mapping(self):
        row = self.parse(iem_payload("KSBA"), "KSBA")
        self.assertEqual(row["id"], "KSBA")
        self.assertEqual(row["temp_source"]["station_id"], "SBA")
        self.assertEqual(row["temp_source"]["network"], "CA_ASOS")

    def test_rejects_wrong_station_or_network(self):
        for key, value in (("id", "MTIC1"), ("network", "CA_ASOS")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.parse(dict(iem_payload(), **{key: value}))

    def test_rejects_bad_timestamps_units_and_temperatures(self):
        invalid = [
            ("utc_valid", "2027-01-01T00:31:00Z"),
            ("utc_valid", "2026-12-31T23:29:00Z"),
            ("utc_valid", "2027-01-01T00:06:00"),
            ("utc_valid", None),
            ("airtemp[F]", None),
            ("airtemp[F]", True),
            ("airtemp[F]", "60"),
            ("airtemp[F]", float("nan")),
            ("airtemp[F]", 9999),
        ]
        for key, value in invalid:
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                payload = iem_payload()
                payload["last_ob"][key] = value
                self.parse(payload)
        payload = iem_payload()
        payload["last_ob"]["airtemp[C]"] = payload["last_ob"].pop("airtemp[F]")
        with self.assertRaises(ValueError):
            self.parse(payload)

    def test_invalid_optional_measurements_are_not_plotted(self):
        payload = iem_payload()
        payload["last_ob"].update({"dewpointtemp[F]": 70, "windspeed[kt]": -1,
                                   "winddirection[deg]": 450, "windgust[kt]": 999})
        row = self.parse(payload)
        for key in ("dew_c", "wind_dir", "wind_spd_mps", "wind_gust_mps", "wind_ob_time"):
            self.assertIsNone(row[key])

    def test_unmapped_edison_station_does_not_query_iem(self):
        with patch.object(chart, "fetch_feed_text") as fetch:
            self.assertIsNone(chart.fetch_station_iem("783SE", NOW)["temp_c"])
        fetch.assert_not_called()

    def test_before_sunset_keeps_working_mesowest(self):
        row = dict(chart.blank_station_row("MPWC1"), temp_c=10)
        with patch.object(chart, "fetch_station_mesowest", return_value=row) as mw, \
             patch.object(chart, "fetch_station_nws") as nws, patch.object(chart, "fetch_station_iem") as iem:
            self.assertEqual(chart.fetch_station_backup("MPWC1", chart.MESOWEST_SUNSET - timedelta(seconds=1)), row)
        mw.assert_called_once()
        nws.assert_not_called()
        iem.assert_not_called()

    def test_after_sunset_never_requests_mesowest_and_prefers_newer_report(self):
        iem = self.parse(iem_payload())
        nws = dict(chart.blank_station_row("MPWC1"), temp_c=14, temp_ob_time="2027-01-01T00:00")
        with patch.object(chart, "fetch_station_mesowest") as mw, \
             patch.object(chart, "fetch_station_iem", return_value=iem), \
             patch.object(chart, "fetch_station_nws", return_value=nws):
            self.assertEqual(chart.fetch_station_backup("MPWC1", NOW), iem)
            nws["temp_ob_time"] = "2027-01-01T00:06"
            self.assertEqual(chart.fetch_station_backup("MPWC1", NOW), nws)
            nws["temp_ob_time"] = "2027-01-01T00:10"
            self.assertEqual(chart.fetch_station_backup("MPWC1", NOW), nws)
        mw.assert_not_called()

    def test_after_sunset_edison_uses_nws_only_and_fails_closed(self):
        blank = chart.blank_station_row("783SE")
        with patch.object(chart, "fetch_station_mesowest") as mw, \
             patch.object(chart, "fetch_station_iem") as iem, \
             patch.object(chart, "fetch_station_nws", return_value=blank):
            self.assertIsNone(chart.fetch_station_backup("783SE", NOW)["temp_c"])
        mw.assert_not_called()
        iem.assert_not_called()

    def test_complete_refresh_without_madis_or_mesowest(self):
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return NOW

        calls = []
        def feed(url, timeout):
            calls.append(url)
            if url.startswith(chart.MADIS_BASE):
                return "<mesonet/>"
            if url.startswith(chart.NWS_BASE):
                sid = urlsplit(url).path.split("/")[2]
                return json.dumps(nws_payload(sid))
            if url.startswith(chart.IEM_BASE):
                query = parse_qs(urlsplit(url).query)
                sid = next(s for s, pair in chart.IEM_STATIONS.items() if pair == (query["station"][0], query["network"][0]))
                return json.dumps(iem_payload(sid))
            raise AssertionError(f"unexpected URL: {url}")

        previous = Path.cwd()
        with tempfile.TemporaryDirectory() as temp:
            try:
                os.chdir(temp)
                with patch.object(chart, "datetime", Clock), \
                     patch.object(chart, "fetch_feed_text", side_effect=feed), \
                     patch.object(chart, "load_rass_with_fallback", return_value=("test.01t", "2027-01-01T00:00", [(100, 20), (1500, 10)], "live")), \
                     patch.object(chart, "load_last_good_state", return_value={}), \
                     patch.object(chart, "load_station_history", return_value=([], "none")), \
                     patch.object(chart, "history_continuity_required", return_value=False), \
                     redirect_stdout(io.StringIO()), self.assertLogs(level="WARNING"):
                    chart.main()
                state = json.loads(chart.STATE_PATH.read_text())
                for sid in chart.STATIONS:
                    expected = "IEM" if sid in chart.IEM_STATIONS else "NWS"
                    self.assertEqual(state["stations"][sid]["temp_source"]["service"], expected)
                    self.assertEqual(state["feeds"]["stations"][sid]["status"], "fallback")
                self.assertEqual(state["feeds"]["problems"], [])
                self.assertFalse(any(url.startswith(chart.MESOWEST_BASE) for url in calls))
                for path in (chart.CHART_METRIC_PATH, chart.CHART_IMPERIAL_PATH):
                    root = ET.fromstring(path.read_text())
                    self.assertEqual(len(root.findall('.//{http://www.w3.org/2000/svg}rect[@class="station"]')), 7)
            finally:
                os.chdir(previous)
