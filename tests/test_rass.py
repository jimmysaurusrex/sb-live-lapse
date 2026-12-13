import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, call, patch
from urllib.error import HTTPError

import replot_recent60_sba as chart


NOW = datetime(2026, 12, 13, 3, 35, tzinfo=timezone.utc)
TODAY = chart.RASS_VIEWER + "2026-12-13"
YESTERDAY = chart.RASS_VIEWER + "2026-12-12"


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
        for name, value in [
            ("RASS_TEXT_PATH", self.cache),
            ("fetch_text", Mock(side_effect=missing)),
            ("fetch_feed_text", Mock(return_value=page(profile()))),
        ]:
            patcher = patch.object(chart, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_missing_directory_uses_newest_complete_matching_profile(self):
        chart.fetch_feed_text.return_value = page(
            profile(), profile("13 00 55 15"), profile("13 03 55 12"),
            profile("13 03 10 00").replace("SBA", "OTHER"),
            profile("13 03 11 00").replace("RASS", "WIND"),
            profile("13 03 12 00").replace("15.7", "nan"),
            profile("13 03 13 00").replace("$", ""),
        )
        _, stamp, points, source = chart.load_rass_with_fallback(NOW)
        self.assertEqual((stamp, source), ("2026-12-13T02:55:12", "noaa-viewer"))
        self.assertEqual([alt for alt, _ in points], [200, 300])
        chart.fetch_text.assert_called_once()
        chart.fetch_feed_text.assert_called_once_with(TODAY)
        self.assertEqual(chart.parse_rass(self.cache.read_text()), (stamp, points))
        self.assertEqual(self.cache.read_text().count("SBA"), 1)

    def test_midnight_uses_yesterday_if_today_has_no_usable_data(self):
        chart.fetch_feed_text.side_effect = [page(profile("12 23 55 00")), page(profile("12 22 55 00"))]
        self.assertEqual(chart.load_rass_with_fallback(NOW)[1], "2026-12-12T22:55:00")
        self.assertEqual(chart.fetch_feed_text.call_args_list, [call(TODAY), call(YESTERDAY)])

    def test_stale_or_broken_viewer_preserves_cache_and_age_limit(self):
        self.cache.write_text(profile("04 20 55 08"))
        chart.fetch_feed_text.side_effect = [TimeoutError(), page(profile("12 21 34 59"))]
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
        with patch.object(chart, "latest_rass_candidates", return_value=("2026", "347", ["sba26347.02t"])):
            chart.fetch_text.side_effect = [profile(), profile("04 20 55 08")]
            self.assertEqual(chart.load_rass_with_fallback(NOW)[3], "live")
            chart.fetch_feed_text.assert_not_called()
            self.assertEqual(chart.load_rass_with_fallback(NOW)[3], "noaa-viewer")

    def test_history_when_both_feeds_fail_and_no_file(self):
        chart.fetch_feed_text.return_value = "maintenance"
        with patch.object(chart, "load_rass_from_history_fallback") as history, self.assertLogs(level="WARNING"):
            history.return_value = ("file", "2026-12-13T02:55:12", [(200, 16), (300, 15)], "local-history")
            self.assertEqual(chart.load_rass_with_fallback(NOW), history.return_value)
