import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import replot_recent60_sba as chart


NOW = datetime(2026, 12, 13, 3, 35, tzinfo=timezone.utc)
TODAY = chart.RASS_VIEWER + "2026-12-13"
YESTERDAY = chart.RASS_VIEWER + "2026-12-12"
MIRROR = TODAY.replace("://psl.", "://www.psl.")
DIRECTORY = chart.RASS_BASE + "2026/347/"
FILE = "sba26347.02t"
CATALOG = """<markers><marker siteID="sba"><datatypes>
<type typeID="123" typename="Radar 449MHz Weber Wuertz Temp"/>
</datatypes></marker></markers>"""


def profile(time="13 02 55 12"):
    return f""" SBA
 RASS    rev 5.1
  34.43 -119.85      4
  26 12 {time}   0
    HT        T       Tc        W
 0.199     16.1   999999      0.2
 0.304     15.7     16.9     -0.2
 0.409   999999   999999      0.0
$
"""


def page(*profiles):
    return "<html><pre>\r\n" + "".join(profiles) + "</pre></html>"


class RassFeedTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.cache = Path(folder.name) / "sba_latest.01t"
        missing = HTTPError(chart.RASS_BASE, 404, "missing", {}, None)
        self.addCleanup(missing.close)
        self.responses = {TODAY: page(profile())}
        self.requests = []

        def fetch(url, timeout):
            self.requests.append(url)
            result = self.responses.get(url, missing)
            if isinstance(result, Exception):
                raise result
            return result

        for name, value in [
            ("RASS_TEXT_PATH", self.cache),
            ("load_station_history", Mock(return_value=([], "none"))),
            ("fetch_feed_text", fetch),
        ]:
            patcher = patch.object(chart, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_missing_directory_uses_newest_complete_matching_profile(self):
        self.responses[TODAY] = page(
            profile(), profile("13 00 55 15"), profile("13 03 55 12"),
            profile("13 03 10 00").replace("SBA", "OTHER"),
            profile("13 03 11 00").replace("RASS", "WIND"),
            profile("13 03 12 00").replace("15.7", "nan"),
            profile("13 03 13 00").replace("$", ""),
        )
        _, stamp, points, source = chart.load_rass_with_fallback(NOW)
        self.assertEqual((stamp, source), ("2026-12-13T02:55:12", "noaa-viewer"))
        self.assertEqual([alt for alt, _ in points], [200, 300])
        self.assertEqual(self.requests[-1], TODAY)
        self.assertNotIn(chart.RASS_CATALOG, self.requests)
        self.assertEqual(chart.parse_rass(self.cache.read_text()), (stamp, points))
        self.assertEqual(self.cache.read_text().count("SBA"), 1)

    def test_midnight_uses_yesterday_if_today_has_no_usable_data(self):
        self.responses[TODAY] = page(profile("12 23 55 00"))
        self.responses[YESTERDAY] = page(profile("12 22 55 00"))
        self.assertEqual(chart.load_rass_with_fallback(NOW)[1], "2026-12-12T22:55:00")
        self.assertIn(YESTERDAY, self.requests)

    def test_stale_or_broken_viewer_preserves_cache_and_age_limit(self):
        self.cache.write_text(profile("04 20 55 08"))
        self.responses[TODAY] = TimeoutError()
        self.responses[YESTERDAY] = page(profile("12 21 34 59"))
        with self.assertLogs(level="WARNING"):
            _, stamp, _, source = chart.load_rass_with_fallback(NOW)
        self.assertEqual(source, "cached")
        self.assertFalse(chart.rass_is_available(stamp, NOW))
        self.assertEqual(self.cache.read_text(), profile("04 20 55 08"))

    def test_viewer_cannot_overwrite_newer_cached_profile(self):
        self.cache.write_text(profile("13 03 01 00"))
        self.assertEqual(chart.load_rass_with_fallback(NOW)[3], "cached")
        self.assertEqual(self.cache.read_text(), profile("13 03 01 00"))

    def test_primary_recovery_and_stale_primary(self):
        self.responses[DIRECTORY] = f'<a href="{FILE}">'
        self.responses[DIRECTORY + FILE] = profile()
        self.assertEqual(chart.load_rass_with_fallback(NOW)[3], "live")
        self.assertNotIn(TODAY, self.requests)
        self.responses[DIRECTORY + FILE] = profile("04 20 55 08")
        self.assertEqual(chart.load_rass_with_fallback(NOW)[3], "noaa-viewer")

    def test_frozen_but_plottable_primary_probes_viewer_early(self):
        self.responses[DIRECTORY] = f'<a href="{FILE}">'
        self.responses[DIRECTORY + FILE] = profile("13 01 55 00")
        checks = {}
        self.assertEqual(chart.load_rass_with_fallback(NOW, checks)[3], "noaa-viewer")
        self.assertEqual(checks, {"live/2026-12-13": "delayed", "noaa-viewer/2026-12-13": "current"})

    def test_discover_changed_product_id_after_viewer_stalls(self):
        self.responses[TODAY] = page(profile("13 01 55 00"))
        self.responses[chart.RASS_CATALOG] = CATALOG
        self.responses[TODAY.replace("ID=58", "ID=123")] = page(profile())
        checks = {}
        result = chart.load_rass_with_fallback(NOW, checks)
        self.assertEqual(checks["live/2026-12-13"], "http-404")
        self.assertEqual(checks["catalog"], "product-123")
        self.assertEqual(result[3], "noaa-viewer-123")
        self.assertNotIn(MIRROR, self.requests)

    def test_only_exact_numeric_sba_product_accepted_and_mirror_still_works(self):
        self.responses[TODAY] = TimeoutError()
        self.responses[MIRROR] = page(profile())
        for catalog in (CATALOG.replace("sba", "xyz"), CATALOG.replace("Temp", "Wind"),
                        CATALOG.replace("123", "//other.host"), "<broken>", TimeoutError()):
            self.responses[chart.RASS_CATALOG] = catalog
            checks = {}
            self.assertEqual(chart.load_rass_with_fallback(NOW, checks)[3], "noaa-viewer-www")
            self.assertEqual(checks["noaa-viewer/2026-12-13"], "timeout")
            self.assertFalse(any("ID=123" in url or "other.host" in url for url in self.requests))

    def test_newest_delayed_profile_wins_if_nothing_current(self):
        self.responses[TODAY] = page(profile("13 00 55 00"))
        self.responses[MIRROR] = page(profile("13 01 55 00"))
        with self.assertLogs(level="WARNING"):
            _, stamp, _, source = chart.load_rass_with_fallback(NOW)
        self.assertEqual(stamp, "2026-12-13T01:55:00")
        self.assertEqual(chart.feed_health([], NOW, stamp, source, {})["rass"]["status"], "delayed")

    def test_no_history_timestamp_substitution_and_no_rass_cold_start(self):
        self.responses.clear()
        row = dict(chart.blank_station_row("KSBA"), temp_c=16, elev_m=4, temp_ob_time="2026-12-13T03:30")
        snapshot = {"run_at": NOW.isoformat(), "stations": {"KSBA": row},
                    "rass": {"points_100m_c": [[200, 12], [300, 11]]}}
        chart.load_station_history.return_value = [snapshot], "local"
        with self.assertLogs(level="WARNING"):
            self.assertEqual(chart.load_rass_with_fallback(NOW), ("", None, [], "unavailable"))
        snapshot["rass"]["points_100m_c"] = []
        for svg in chart.build_snapshot_svgs(snapshot):
            self.assertIn("RASS @ UNAVAILABLE", svg)
            self.assertIn('class="station"', svg)
            self.assertNotIn('class="rass-point"', svg)

    def test_health_distinguishes_live_fallback_cache_and_failure(self):
        row = dict(chart.blank_station_row("KSBA"), temp_c=16, elev_m=4, recent=True,
                   temp_ob_time="2026-12-13T03:30", temp_source={"service": "MesoWest"})
        stamp = "2026-12-13T02:55:00"
        health = chart.feed_health([row], NOW, stamp, "noaa-viewer", {})
        self.assertEqual(health["problems"], [])
        self.assertEqual(health["stations"]["KSBA"]["status"], "fallback")
        self.assertEqual(health["rass"]["age_minutes"], 40)
        row["temp_cached"] = True
        health = chart.feed_health([row], NOW, stamp, "cached", {})
        self.assertEqual(health["problems"], ["rass", "KSBA"])
        self.assertEqual(health["stations"]["KSBA"]["status"], "cached")
        self.assertEqual(chart.feed_health([], NOW, None, "unavailable", {})["problems"], ["rass"])

    def test_history_when_both_feeds_fail_and_no_file(self):
        self.responses[TODAY] = "maintenance"
        with patch.object(chart, "load_rass_from_history_fallback") as history, self.assertLogs(level="WARNING"):
            history.return_value = ("file", "2026-12-13T02:55:12", [(200, 16), (300, 15)], "local-history")
            self.assertEqual(chart.load_rass_with_fallback(NOW), history.return_value)
