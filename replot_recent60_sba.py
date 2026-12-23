#!/usr/bin/env python3
import json
import logging
import math
import os
import re
import time
import urllib.parse
import urllib.request
from http.client import HTTPException
from urllib.error import HTTPError
import xml.etree.ElementTree as ET
from html import escape as html_escape
from html.parser import HTMLParser
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo


STATIONS = ["783SE", "SE068", "SE234", "MTIC1", "MPWC1", "421SE", "KSBA"]
STATION_NAMES = {
    "783SE": "La Cumbre",
    # Keep the retired station identity for historical chart rendering.
    "KC6OYN": "La Cumbre",
    "SE068": "VOR",
    "SE234": "AntFarm",
    "MTIC1": "Montecito",
    "MPWC1": "SM Pass",
    "421SE": "Parma",
    "KSBA": "Airport",
}
STATION_DISPLAY_IDS = {
    "KC6OYN": "KC60YN",
}

RASS_BASE = "https://downloads.psl.noaa.gov/psd2/data/realtime/Radar449/WwTemp/sba/"
RASS_VIEWER = "https://psl.noaa.gov/data/obs/datadisplay/GetData.php?SiteID=sba&DataTypeID=58&Date="
MADIS_BASE = "https://madis-data.ncep.noaa.gov/madisPublic/cgi-bin/madisXmlPublicDir"
CWOP_XML_BASE = "https://www.findu.com/cgi-bin/wxxml.cgi"
MESOWEST_BASE = "https://mesowest.utah.edu/cgi-bin/droman/meso_table_mesodyn.cgi"
NWS_BASE = "https://api.weather.gov/stations/"
IEM_BASE = "https://mesonet.agron.iastate.edu/json/current.py"
# The legacy tables will stop serving current data before midnight UTC.
MESOWEST_SUNSET = datetime(2027, 1, 1, tzinfo=timezone.utc)
# Exact station identities, not nearby substitutes. CA_DCP is the GOES/RAWS
# network; CA_ASOS uses the three-letter domestic code for the SBA airport.
IEM_STATIONS = {"MTIC1": ("MTIC1", "CA_DCP"),
                "MPWC1": ("MPWC1", "CA_DCP"),
                "KSBA": ("SBA", "CA_ASOS")}
# Station elevations retained when MADIS is empty. MesoWest observation
# tables omit elevation; 783SE is listed at 3811 ft (see README).
MESOWEST_ELEV_M = {
    "783SE": 1161.5928,
    "SE068": 1069.2, "SE234": 717.8, "MTIC1": 493.5,
    "MPWC1": 454.5, "421SE": 237.7, "KSBA": 3.0,
}
# Legacy CWOP support; none of the current STATIONS use findU.
CWOP_STATIONS = {"KC6OYN"}
# MADIS indexes this CWOP call sign by its assigned ID. See README for evidence.
MADIS_STATION_IDS = {"KC6OYN": "AV377"}
FEED_MAX_BYTES = 256 * 1024
STATION_MAX_AGE = timedelta(minutes=60)

# Repo-relative outputs so GitHub Actions can run this anywhere.
CHART_PATH = Path("sba_wwtemp_chart.svg")
CHART_METRIC_PATH = Path("sba_wwtemp_chart_metric.svg")
CHART_IMPERIAL_PATH = Path("sba_wwtemp_chart_imperial.svg")
CSV_PATH = Path("madis_recent60_stations.csv")
RASS_TEXT_PATH = Path("sba_latest.01t")
STATE_PATH = Path("station_state.json")
HISTORY_PATH = Path("station_history.json")
SNAPSHOT_DIR = Path("snapshots")
SNAPSHOT_CHART_RE = re.compile(r"^snapshots/\d{8}T\d{4}Z_(metric|imperial)\.svg$")
CHART_RENDER_VERSION = 2

MS_TO_MPH = 2.23694
FT_PER_M = 3.28084
KTS_PER_MPS = 1.94384
PACIFIC = ZoneInfo("America/Los_Angeles")
HTTP_USER_AGENT = "Mozilla/5.0 (compatible; sb-live-lapse/1.0)"
STATION_ELEV_M = {
    "783SE": 1161.5928,
    "KC6OYN": 1201.0,
}
LAST_GOOD_GRACE_MIN = 90.0
DEFAULT_DEPLOYED_STATE_URL = "https://jimmysaurusrex.github.io/sb-live-lapse/station_state.json"
DEFAULT_DEPLOYED_HISTORY_URL = "https://jimmysaurusrex.github.io/sb-live-lapse/station_history.json"
HISTORY_RETENTION_HOURS = 48
RASS_CANDIDATE_COUNT = 5
RASS_PROBE_AGE = timedelta(minutes=90)
RASS_TIMEOUT = 8
RASS_CATALOG = ("https://www.psl.noaa.gov/data/obs/datadisplay/RealtimeNetwork.php?"
                "CategoryID=%25&DataSourceID=%25&DataTypeID=%25&SiteID=sba&DataStateID=%25&Status=%25")
DEPLOYED_FETCH_TIMEOUT_SEC = 18
DEPLOYED_FETCH_RETRIES = 4
DEPLOYED_FETCH_DELAY_SEC = 2.0
RASS_LOWEST_GATE_IMPLAUSIBLE_DELTA_C = 6.0
RASS_MAX_AGE = timedelta(hours=6)


def svg_text(value: object) -> str:
    return html_escape(str(value), quote=True)


def is_snapshot_chart_path(path: object) -> bool:
    return isinstance(path, str) and SNAPSHOT_CHART_RE.fullmatch(path) is not None


def fetch_text(url: str, timeout: int = 25) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": HTTP_USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return response.read().decode("utf-8", errors="ignore")


class FeedRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        # Feed URLs are fixed: fail closed rather than following a downgrade or
        # silently attributing an observation to a different endpoint.
        raise ValueError("weather feed redirect refused")


def fetch_feed_text(url: str, timeout: int = 25) -> str:
    if urllib.parse.urlsplit(url).scheme != "https":
        raise ValueError("weather feeds require HTTPS")
    headers = {"User-Agent": HTTP_USER_AGENT}
    if url.startswith(NWS_BASE):
        headers["Accept"] = "application/geo+json"
    elif url.startswith(IEM_BASE + "?"):
        headers["Accept"] = "application/json"
    req = urllib.request.Request(url, headers=headers)
    # The default HTTPS handler verifies both the certificate and hostname.
    opener = urllib.request.build_opener(FeedRedirectHandler())
    with opener.open(req, timeout=timeout) as response:
        raw = response.read(FEED_MAX_BYTES + 1)
    if len(raw) > FEED_MAX_BYTES:
        raise ValueError("weather feed response too large")
    return raw.decode("utf-8")


def parse_feed_xml(raw: str) -> ET.Element:
    if len(raw.encode("utf-8")) > FEED_MAX_BYTES:
        raise ValueError("weather feed response too large")
    if re.search(r"<!\s*(?:DOCTYPE|ENTITY)\b", raw, re.IGNORECASE):
        raise ValueError("weather feed DTD/entities refused")
    return ET.fromstring(raw)


def fetch_text_with_retry(url: str, timeout: int, retries: int, delay_sec: float) -> str:
    last_exc: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        try:
            return fetch_text(url, timeout=timeout)
        except Exception as exc:
            last_exc = exc
            if attempt < retries:
                time.sleep(delay_sec * attempt)
    if last_exc is None:
        raise RuntimeError("Fetch failed without exception: %s" % url)
    raise last_exc


def filter_implausible_lowest_rass_gate(
    points: List[Tuple[int, float]], source_label: Optional[str] = None
) -> List[Tuple[int, float]]:
    if len(points) < 2:
        return points

    lowest_alt, lowest_temp = points[0]
    next_alt, next_temp = points[1]
    delta_c = abs(next_temp - lowest_temp)
    if delta_c <= RASS_LOWEST_GATE_IMPLAUSIBLE_DELTA_C:
        return points

    label = source_label or "rass"
    print(
        "warning=dropping implausible lowest RASS gate source=%s lowest_alt_m=%d lowest_temp_c=%.3f "
        "next_alt_m=%d next_temp_c=%.3f delta_c=%.3f threshold_c=%.1f"
        % (
            label,
            lowest_alt,
            lowest_temp,
            next_alt,
            next_temp,
            delta_c,
            RASS_LOWEST_GATE_IMPLAUSIBLE_DELTA_C,
        )
    )
    return points[1:]


def parse_rass(raw: str) -> Tuple[Optional[str], List[Tuple[int, float]]]:
    if (not re.match(r"^\s*SBA\s+RASS\s+rev\b", raw) or not raw.rstrip().endswith("$")
            or raw.count("$") != 1 or len(re.findall(r"(?m)^\s*RASS\s+rev\b", raw)) != 1):
        raise ValueError("expected one complete SBA RASS report")
    lines = raw.splitlines()

    obs_time_utc = None
    for line in lines[:12]:
        parts = line.split()
        if len(parts) >= 6 and all(re.fullmatch(r"[0-9]{1,2}", p) for p in parts[:6]):
            yy, mm, dd, hh, mi, ss = parts[:6]
            obs_time_utc = f"20{yy.zfill(2)}-{mm.zfill(2)}-{dd.zfill(2)}T{hh.zfill(2)}:{mi.zfill(2)}:{ss.zfill(2)}"
            break

    start_idx = None
    for i, line in enumerate(lines):
        if line.split()[:2] == ["HT", "T"]:
            start_idx = i + 1
            break
    if start_idx is None:
        raise RuntimeError("RASS table header not found")

    points: List[Tuple[float, float]] = []
    for line in lines[start_idx:]:
        if not line.strip() or line.strip().startswith("$"):
            break
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            alt_m = float(parts[0]) * 1000.0
            temp_c = float(parts[1])
        except ValueError:
            continue
        if not (0 <= alt_m <= 20000 and -100 <= temp_c <= 70):
            continue
        points.append((alt_m, temp_c))

    if len(points) < 2:
        raise RuntimeError("Not enough valid RASS points")

    points.sort(key=lambda x: x[0])
    min_alt = int(math.ceil(points[0][0] / 100.0) * 100)
    max_alt = int(math.floor(points[-1][0] / 100.0) * 100)

    alt_grid = list(range(min_alt, max_alt + 1, 100))
    out: List[Tuple[int, float]] = []

    j = 0
    for alt in alt_grid:
        while j < len(points) - 2 and points[j + 1][0] < alt:
            j += 1
        a0, t0 = points[j]
        a1, t1 = points[j + 1]
        if a1 == a0:
            t = t0
        else:
            t = t0 + (t1 - t0) * (alt - a0) / (a1 - a0)
        out.append((alt, t))

    out = filter_implausible_lowest_rass_gate(out, source_label="live-parse")
    if len(out) < 2:
        raise RuntimeError("Not enough valid RASS points after lowest-gate filter")

    return obs_time_utc, out


def viewer_rass_profile(page: str, day: str, now_utc: datetime) -> Tuple[str, str, List[Tuple[int, float]]]:
    # NOAA serves a UTC day's hourly .01t records in one preformatted block.
    block = re.search(r"<pre\b[^>]*>(.*?)</pre>", page, re.I | re.S)
    if not block:
        raise ValueError("missing RASS viewer data block")
    best = None
    for record in block.group(1).split("$")[:-1]:
        raw = record.strip() + "\n$\n"
        try:
            stamp, points = parse_rass(raw)
        except (RuntimeError, ValueError):
            continue
        if not stamp or stamp[:10] != day or not rass_is_available(stamp, now_utc):
            continue
        if best is None or stamp > best[1]:
            best = raw, stamp, points
    if best is None:
        raise ValueError("no complete recent SBA RASS profile")
    return best


def rass_failure(exc: Exception) -> str:
    if isinstance(exc, HTTPError):
        return f"http-{exc.code}"
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, (OSError, HTTPException)):
        return "connection-error"
    return "no-valid-profile"


def directory_profile(day, now_utc: datetime):
    # Only the one or two UTC days in the freshness window can be useful.
    base = f"{RASS_BASE}{day:%Y/%j}/"
    listing = fetch_feed_text(base, timeout=RASS_TIMEOUT)
    files = set(re.findall(r'href="(sba\d{5}\.\d{2}t)"', listing))
    for filename in sorted(files, reverse=True)[:RASS_CANDIDATE_COUNT]:
        try:
            raw = fetch_feed_text(base + filename, timeout=RASS_TIMEOUT)
            stamp, points = parse_rass(raw)
        except (ValueError, RuntimeError, HTTPError):
            continue
        if stamp and stamp[:10] == day.isoformat() and rass_is_available(stamp, now_utc):
            return filename, raw, stamp, points
    raise ValueError("no recent SBA download")


def rass_sources(checks: Dict):
    yield "live", None
    yield "noaa-viewer", RASS_VIEWER
    # Queried lazily only if both standard routes are missing or lagging.
    # Never use a URL supplied by the catalog. Accept only an exact product
    # match and a numeric identifier, on the two known NOAA viewer hosts.
    mirror = RASS_VIEWER.replace("://psl.", "://www.psl.")
    try:
        catalog = parse_feed_xml(fetch_feed_text(RASS_CATALOG, timeout=RASS_TIMEOUT))
        product = next((item.get("typeID") for item in catalog.findall(
            "./marker[@siteID='sba']/datatypes/type")
            if item.get("typename") == "Radar 449MHz Weber Wuertz Temp"
            and re.fullmatch(r"[0-9]{1,5}", item.get("typeID", ""))), None)
        checks["catalog"] = f"product-{product}" if product else "no-match"
        if product and product != "58":
            for name, base in (("noaa-viewer", RASS_VIEWER), ("noaa-viewer-www", mirror)):
                yield f"{name}-{product}", base.replace("DataTypeID=58", f"DataTypeID={product}")
    except (ValueError, ET.ParseError, OSError, HTTPException) as exc:
        checks["catalog"] = rass_failure(exc)
    yield "noaa-viewer-www", mirror


def load_rass_with_fallback(now_utc: Optional[datetime] = None, checks: Optional[Dict] = None
                            ) -> Tuple[str, Optional[str], List[Tuple[int, float]], str]:
    now_utc = now_utc or datetime.now(timezone.utc)
    checks = checks if checks is not None else {}
    days = [now_utc.date()]
    oldest_day = (now_utc - RASS_MAX_AGE).date()
    if oldest_day != days[0]:
        days.append(oldest_day)

    best = None
    best_time = None
    if RASS_TEXT_PATH.exists():
        try:
            stamp, points = parse_rass(RASS_TEXT_PATH.read_text())
            observed = parse_iso_utc(stamp)
            if observed and observed <= now_utc:
                best = RASS_TEXT_PATH.name, stamp, points, "cached", None
                best_time = observed
        except (ValueError, RuntimeError, OSError) as exc:
            checks["cache"] = rass_failure(exc)

    for source, viewer in rass_sources(checks):
        for day in days:
            key = f"{source}/{day}"
            try:
                if viewer:
                    page = fetch_feed_text(viewer + day.isoformat(), timeout=RASS_TIMEOUT)
                    raw, stamp, points = viewer_rass_profile(page, day.isoformat(), now_utc)
                    filename = f"sba-{stamp}.01t"
                else:
                    filename, raw, stamp, points = directory_profile(day, now_utc)
            except (ValueError, RuntimeError, OSError, HTTPException) as exc:
                checks[key] = rass_failure(exc)
                continue

            observed = parse_iso_utc(stamp)
            if best_time is not None and observed < best_time:
                checks[key] = "behind"
                break
            if best is None or best_time != observed or best[3] == "cached":
                best = filename, stamp, points, source, raw
                best_time = observed
            if now_utc - observed <= RASS_PROBE_AGE:
                checks[key] = "current"
                RASS_TEXT_PATH.write_text(raw)
                return filename, stamp, points, source
            checks[key] = "delayed"
            break  # Yesterday cannot beat a valid reading from today.

    logging.warning("RASS delayed or unavailable: %s", checks)
    if best_time is None or now_utc - best_time > RASS_PROBE_AGE:
        try:
            previous = load_rass_from_history_fallback(now_utc)
            observed = parse_iso_utc(previous[1])
            if observed and (best_time is None or observed > best_time):
                return previous
        except (ValueError, RuntimeError, OSError) as exc:
            checks["history"] = rass_failure(exc)
    if best:
        if best[4] is not None:
            RASS_TEXT_PATH.write_text(best[4])
        return best[:4]
    # An empty RASS cache on a cold start must not stop the surface stations.
    return "", None, [], "unavailable"


def madis_station_url(station_id: str) -> str:
    params = {
        "time": "0",
        "minbck": "-59",
        "minfwd": "0",
        "recwin": "3",
        "timefilter": "0",
        "dfltrsel": "3",
        "stasel": "1",
        "stanam": MADIS_STATION_IDS.get(station_id, station_id),
        "pvdrsel": "0",
        "varsel": "2",
        "qctype": "0",
        "qcsel": "1",
        "xml": "1",
        "csvmiss": "0",
    }
    return MADIS_BASE + "?" + urllib.parse.urlencode(params)


def fetch_station(station_id: str, now_utc: Optional[datetime] = None) -> Dict:
    try:
        raw = fetch_feed_text(madis_station_url(station_id), timeout=22)
        row = parse_station_madis(station_id, raw, now_utc)
        if row.get("temp_c") is None:
            logging.warning("MADIS %s: no usable recent temperature", station_id)
        return row
    except Exception as exc:
        logging.warning("MADIS %s feed failed: %s", station_id, exc)
        return blank_station_row(station_id)


def parse_station_madis(station_id: str, raw: str, now_utc: Optional[datetime] = None) -> Dict:
    now_utc = now_utc or datetime.now(timezone.utc)
    source_id = MADIS_STATION_IDS.get(station_id, station_id)
    out = blank_station_row(station_id)
    root = parse_feed_xml(raw)
    if root.tag != "mesonet":
        raise ValueError("expected MADIS mesonet response")

    latest: Dict[str, Tuple[datetime, float, str]] = {}
    any_elev = None
    # Generous physical bounds; reject missing-value sentinels and non-finite
    # values before they can reach the chart or last-good cache.
    bounds = {
        "V-T": (173.15, 333.15), "V-TD": (173.15, 333.15),
        "V-DD": (0.0, 360.0), "V-FF": (0.0, 125.0), "V-FFGUST": (0.0, 125.0),
    }

    for rec in root.findall("record"):
        if rec.get("shef_id") != source_id:
            continue
        var = rec.attrib.get("var")
        if var not in bounds:
            continue

        ob_time = parse_iso_utc(rec.attrib.get("ObTime"))
        val = bounded_float(rec.attrib.get("data_value"), *bounds[var])
        provider = rec.attrib.get("provider", "")
        if not fresh_station_time(ob_time, now_utc) or val is None:
            continue
        if any_elev is None:
            any_elev = bounded_float(rec.attrib.get("elev"), -500.0, 9000.0)
        prev = latest.get(var)
        if prev is None or ob_time > prev[0]:
            latest[var] = (ob_time, val, provider)

    out["elev_m"] = STATION_ELEV_M.get(station_id, any_elev)

    if "V-T" in latest:
        t_ob, t_k, provider = latest["V-T"]
        out["temp_c"] = t_k - 273.15
        out["temp_ob_time"] = t_ob.strftime("%Y-%m-%dT%H:%M")
        out["provider"] = f"MADIS-{provider or 'unknown'} ({source_id}; HTTPS)"
        out["temp_source"] = {
            "service": "MADIS", "station_id": source_id,
            "url": madis_station_url(station_id), "transport": "https",
            "reported_elev_m": any_elev,
        }
    if "V-TD" in latest:
        _, td_k, _ = latest["V-TD"]
        out["dew_c"] = td_k - 273.15
    if "V-DD" in latest:
        d_ob, d_val, _ = latest["V-DD"]
        out["wind_dir"] = d_val
        out["wind_ob_time"] = d_ob.strftime("%Y-%m-%dT%H:%M")
    if "V-FF" in latest:
        f_ob, f_val, _ = latest["V-FF"]
        out["wind_spd_mps"] = f_val
        if out["wind_ob_time"] is None or f_ob > parse_iso_utc(out["wind_ob_time"]):
            out["wind_ob_time"] = f_ob.strftime("%Y-%m-%dT%H:%M")
    if "V-FFGUST" in latest:
        g_ob, g_val, _ = latest["V-FFGUST"]
        out["wind_gust_mps"] = g_val
        if out["wind_ob_time"] is None or g_ob > parse_iso_utc(out["wind_ob_time"]):
            out["wind_ob_time"] = g_ob.strftime("%Y-%m-%dT%H:%M")

    if out["temp_c"] is not None and out["dew_c"] is not None and out["dew_c"] > out["temp_c"]:
        out["dew_c"] = None

    return out


def parse_float(raw: Optional[str]) -> Optional[float]:
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return None
    try:
        value = float(text)
        return value if math.isfinite(value) else None
    except ValueError:
        return None


def bounded_float(raw: Optional[str], lower: float, upper: float) -> Optional[float]:
    value = parse_float(raw)
    return value if value is not None and lower <= value <= upper else None


def fresh_station_time(obs_time: Optional[datetime], now_utc: datetime) -> bool:
    return obs_time is not None and timedelta(0) <= now_utc - obs_time <= STATION_MAX_AGE


def parse_iso_utc(iso_time: Optional[str]) -> Optional[datetime]:
    if not iso_time:
        return None
    normalized = iso_time.strip()
    if not normalized:
        return None
    try:
        dt = datetime.fromisoformat(normalized.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def rass_is_available(rass_time_utc: Optional[str], now_utc: datetime) -> bool:
    obs_dt = parse_iso_utc(rass_time_utc)
    if obs_dt is None:
        return False
    age = now_utc - obs_dt
    return timedelta(0) <= age <= RASS_MAX_AGE


def dewpoint_c_from_temp_rh(temp_c: float, rh_pct: float) -> Optional[float]:
    if rh_pct <= 0.0 or rh_pct > 100.0:
        return None
    a = 17.625
    b = 243.04
    gamma = math.log(rh_pct / 100.0) + (a * temp_c) / (b + temp_c)
    return (b * gamma) / (a - gamma)


def blank_station_row(station_id: str) -> Dict:
    return {
        "id": station_id,
        "name": STATION_NAMES.get(station_id, station_id),
        "elev_m": STATION_ELEV_M.get(station_id),
        "temp_c": None,
        "dew_c": None,
        "temp_ob_time": None,
        "provider": None,
        "temp_source": None,
        "wind_dir": None,
        "wind_spd_mps": None,
        "wind_gust_mps": None,
        "wind_ob_time": None,
    }


def station_display_id(station_id: str) -> str:
    return STATION_DISPLAY_IDS.get(station_id, station_id)


class MesoWestTableParser(HTMLParser):
    """Read table cells, including the site's implicitly closed HTML rows."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.tables = []
        self.table = None
        self.row = None
        self.cell = None
        self.text = []
        self.title = []
        self.in_title = False

    def finish_cell(self):
        if self.cell is not None and self.row is not None:
            self.row.append(" ".join("".join(self.cell).split()))
        self.cell = None

    def finish_row(self):
        self.finish_cell()
        if self.row and self.table is not None:
            self.table.append(self.row)
        self.row = None

    def handle_starttag(self, tag, attrs):
        if tag == "title":
            self.in_title = True
        elif tag == "table":
            self.finish_row()
            self.table = []
        elif tag == "tr" and self.table is not None:
            self.finish_row()
            self.row = []
        elif tag in ("td", "th") and self.row is not None:
            self.finish_cell()
            self.cell = []
        elif tag == "br" and self.cell is not None:
            self.cell.append(" ")

    def handle_endtag(self, tag):
        if tag == "title":
            self.in_title = False
        elif tag in ("td", "th"):
            self.finish_cell()
        elif tag == "tr":
            self.finish_row()
        elif tag == "table":
            self.finish_row()
            if self.table is not None:
                self.tables.append(self.table)
            self.table = None

    def handle_data(self, data):
        self.text.append(data)
        if self.in_title:
            self.title.append(data)
        if self.cell is not None:
            self.cell.append(data)


def mesowest_station_url(station_id: str) -> str:
    return MESOWEST_BASE + "?" + urllib.parse.urlencode({
        "stn": station_id, "unit": "1", "time": "GMT", "past": "0", "order": "1",
    })


def parse_station_mesowest(station_id: str, raw: str, now_utc: Optional[datetime] = None) -> Dict:
    now_utc = now_utc or datetime.now(timezone.utc)
    if station_id not in MESOWEST_ELEV_M:
        raise ValueError("station has no configured MesoWest fallback")
    if len(raw.encode("utf-8")) > FEED_MAX_BYTES:
        raise ValueError("weather feed response too large")
    parser = MesoWestTableParser()
    parser.feed(raw)
    parser.close()
    if " ".join("".join(parser.title).split()) != f"{station_id} Weather Conditions":
        raise ValueError("MesoWest response does not match requested station")

    # Use the dated observation listing, not 'Current Time' or the summary,
    # whose individual values can silently come from older observations.
    text = " ".join(" ".join(parser.text).split())
    listing = re.search(
        r"Tabular Listing of \d+ Observations from (\d{2}/\d{2}/\d{4} \d{1,2}:\d{2}) GMT "
        r"to (\d{2}/\d{2}/\d{4} \d{1,2}:\d{2}) GMT \(ordered last to first\)", text)
    if listing is None:
        raise ValueError("MesoWest dated UTC observation listing missing")
    start, end = [datetime.strptime(s, "%m/%d/%Y %H:%M").replace(tzinfo=timezone.utc)
                  for s in listing.groups()]
    if start > end:
        raise ValueError("MesoWest observation date range reversed")

    table = next((t for t in parser.tables if t and t[0] and t[0][0] == "Time (GMT)"), None)
    if table is None:
        raise ValueError("MesoWest UTC observation table missing")
    # RAWS labels include sensor heights (e.g. '2.0m Temperature'). Never
    # confuse Fuel Temperature with air temperature or assume column order.
    headers = [re.sub(r"^\d+(?:\.\d+)?m\s+", "", h) for h in table[0]]
    if headers.count("Temperature ° C") != 1:
        raise ValueError("MesoWest Celsius air temperature column missing or ambiguous")

    out = blank_station_row(station_id)
    out["elev_m"] = MESOWEST_ELEV_M[station_id]
    previous = end
    directions = "N NNE NE ENE E ESE SE SSE S SSW SW WSW W WNW NW NNW".split()
    for cells in table[1:]:
        if not cells or not re.fullmatch(r"\d{1,2}:\d{2}", cells[0]):
            continue
        try:
            hour, minute = map(int, cells[0].split(":"))
            observed = previous.replace(hour=hour, minute=minute)
        except ValueError:
            continue
        if observed > previous:
            observed -= timedelta(days=1)
        previous = observed
        if not start <= observed <= end or not fresh_station_time(observed, now_utc):
            continue
        values = dict(zip(headers, cells))
        temp = bounded_float(values.get("Temperature ° C"), -100.0, 60.0)
        if temp is None:
            continue
        out["temp_c"] = temp
        out["temp_ob_time"] = observed.strftime("%Y-%m-%dT%H:%M")
        dew = bounded_float(values.get("Dew Point ° C"), -100.0, 60.0)
        out["dew_c"] = dew if dew is not None and dew <= temp else None
        direction = values.get("Wind Direction", "")
        out["wind_dir"] = directions.index(direction) * 22.5 if direction in directions else None
        out["wind_spd_mps"] = bounded_float(values.get("Wind Speed m/s"), 0.0, 125.0)
        out["wind_gust_mps"] = bounded_float(values.get("Wind Gust m/s"), 0.0, 125.0)
        if any(out[k] is not None for k in ("wind_dir", "wind_spd_mps", "wind_gust_mps")):
            out["wind_ob_time"] = out["temp_ob_time"]
        out["provider"] = f"MesoWest ({station_id}; HTTPS)"
        out["temp_source"] = {
            "service": "MesoWest", "station_id": station_id,
            "url": mesowest_station_url(station_id), "transport": "https",
        }
        return out
    return out


def fetch_station_mesowest(station_id: str, now_utc: Optional[datetime] = None) -> Dict:
    try:
        raw = fetch_feed_text(mesowest_station_url(station_id), timeout=22)
        row = parse_station_mesowest(station_id, raw, now_utc)
        if row.get("temp_c") is None:
            raise ValueError("no usable recent temperature report")
        return row
    except Exception as exc:
        logging.warning("MesoWest %s HTTPS feed failed: %s", station_id, exc)
        return blank_station_row(station_id)


def fetch_station_nws(station_id: str, now_utc: Optional[datetime] = None) -> Dict:
    url = f"{NWS_BASE}{station_id}/observations/latest"
    try:
        data = json.loads(fetch_feed_text(url, timeout=8))["properties"]
        if data.get("stationId") != station_id or data.get("station") != NWS_BASE + station_id:
            raise ValueError("unexpected NWS station")
        stamp = data["timestamp"]
        observed = parse_iso_utc(stamp)
        if not stamp.endswith(("Z", "+00:00")) or not fresh_station_time(observed, now_utc or datetime.now(timezone.utc)):
            raise ValueError("no recent UTC observation")

        def measurement(key, unit, low, high):
            item = data.get(key)
            if not isinstance(item, dict) or item.get("qualityControl") != "V" or item.get("unitCode") != unit:
                return None
            return bounded_float(str(item.get("value")), low, high)

        temp = measurement("temperature", "wmoUnit:degC", -100, 60)
        if temp is None:
            raise ValueError("no valid NWS temperature")
        dew = measurement("dewpoint", "wmoUnit:degC", -100, temp)
        row = blank_station_row(station_id)
        row.update(elev_m=MESOWEST_ELEV_M[station_id], temp_c=temp, dew_c=dew,
                   temp_ob_time=observed.strftime("%Y-%m-%dT%H:%M"), provider=f"NWS ({station_id}; HTTPS)",
                   temp_source={"service": "NWS", "station_id": station_id, "url": url, "transport": "https"})
        row["wind_dir"] = measurement("windDirection", "wmoUnit:degree_(angle)", 0, 360)
        for key, field in (("windSpeed", "wind_spd_mps"), ("windGust", "wind_gust_mps")):
            value = measurement(key, "wmoUnit:km_h-1", 0, 450)
            if value is not None:
                row[field] = value / 3.6
        if any(row[k] is not None for k in ("wind_dir", "wind_spd_mps", "wind_gust_mps")):
            row["wind_ob_time"] = row["temp_ob_time"]
        return row
    except Exception as exc:
        logging.warning("NWS %s feed failed: %s", station_id, exc)
        return blank_station_row(station_id)


def iem_station_url(station_id: str) -> str:
    source_id, network = IEM_STATIONS[station_id]
    return IEM_BASE + "?" + urllib.parse.urlencode({"station": source_id, "network": network})


def parse_station_iem(station_id: str, raw: str, now_utc: Optional[datetime] = None) -> Dict:
    now_utc = now_utc or datetime.now(timezone.utc)
    source_id, network = IEM_STATIONS[station_id]
    data = json.loads(raw)
    if not isinstance(data, dict) or data.get("id") != source_id or data.get("network") != network:
        raise ValueError("unexpected IEM station or network")
    obs = data.get("last_ob")
    if not isinstance(obs, dict):
        raise ValueError("missing IEM observation")
    stamp = obs.get("utc_valid")
    observed = parse_iso_utc(stamp) if isinstance(stamp, str) else None
    if not isinstance(stamp, str) or not stamp.endswith(("Z", "+00:00")) or not fresh_station_time(observed, now_utc):
        raise ValueError("no recent UTC IEM observation")
    # IEM names include units explicitly. Reject strings, booleans, missing
    # values and nonfinite or physically implausible readings.
    def value(key, low, high):
        v = obs.get(key)
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return None
        return bounded_float(str(v), low, high)

    temp_f = value("airtemp[F]", -148, 140)
    if temp_f is None:
        raise ValueError("no usable IEM air temperature")
    dew_f = value("dewpointtemp[F]", -148, temp_f)
    row = blank_station_row(station_id)
    row.update(elev_m=MESOWEST_ELEV_M[station_id],
               temp_c=(temp_f - 32) * 5 / 9,
               dew_c=(dew_f - 32) * 5 / 9 if dew_f is not None else None,
               temp_ob_time=observed.strftime("%Y-%m-%dT%H:%M"),
               provider=f"IEM-{network} ({source_id}; HTTPS)",
               temp_source={"service": "IEM", "station_id": source_id,
                            "network": network, "url": iem_station_url(station_id),
                            "transport": "https"})
    row["wind_dir"] = value("winddirection[deg]", 0, 360)
    for key, field in (("windspeed[kt]", "wind_spd_mps"), ("windgust[kt]", "wind_gust_mps")):
        speed = value(key, 0, 125 * KTS_PER_MPS)
        if speed is not None:
            row[field] = speed / KTS_PER_MPS
    if any(row[k] is not None for k in ("wind_dir", "wind_spd_mps", "wind_gust_mps")):
        row["wind_ob_time"] = row["temp_ob_time"]
    return row


def fetch_station_iem(station_id: str, now_utc: Optional[datetime] = None) -> Dict:
    if station_id not in IEM_STATIONS:
        return blank_station_row(station_id)
    try:
        return parse_station_iem(station_id, fetch_feed_text(iem_station_url(station_id), timeout=8), now_utc)
    except Exception as exc:
        logging.warning("IEM %s feed failed: %s", station_id, exc)
        return blank_station_row(station_id)


def fetch_station_backup(station_id: str, now_utc: Optional[datetime] = None) -> Dict:
    # Preserve the working fallback before sunset. After it, do not make
    # repeated requests to a retired web service (or trust its frozen tables).
    before_sunset = (now_utc or datetime.now(timezone.utc)) < MESOWEST_SUNSET
    if before_sunset:
        row = fetch_station_mesowest(station_id, now_utc)
        if row.get("temp_c") is not None:
            return row

    nws = fetch_station_nws(station_id, now_utc)
    if station_id not in IEM_STATIONS:
        return nws
    # RAWS and airport have a second, free feed. Choose the newest actual
    # observation, retaining the NWS quality-controlled report on equal times.
    iem = fetch_station_iem(station_id, now_utc)
    iem_time = parse_iso_utc(iem.get("temp_ob_time"))
    nws_time = parse_iso_utc(nws.get("temp_ob_time"))
    if iem.get("temp_c") is not None and iem_time and (
        nws.get("temp_c") is None or not nws_time or iem_time > nws_time
    ):
        return iem
    return nws


def fetch_station_cwop(station_id: str, now_utc: Optional[datetime] = None) -> Dict:
    query = urllib.parse.urlencode({"call": station_id, "last": "2"})
    url = CWOP_XML_BASE + "?" + query
    try:
        out = parse_station_cwop(station_id, fetch_feed_text(url, timeout=18), now_utc)
        if out.get("temp_c") is None:
            raise ValueError("no usable recent temperature report")
        out["provider"] = f"CWOP-findU ({station_id}; HTTPS)"
        out["temp_source"] = {
            "service": "findU", "station_id": station_id, "url": url, "transport": "https",
        }
        return out
    except Exception as exc:
        logging.warning("CWOP %s HTTPS feed failed: %s", station_id, exc)
        return blank_station_row(station_id)


def parse_station_cwop(station_id: str, raw: str, now_utc: Optional[datetime] = None) -> Dict:
    now_utc = now_utc or datetime.now(timezone.utc)
    out = blank_station_row(station_id)

    root = parse_feed_xml(raw)
    if root.tag != "station" or (root.findtext("call") or "").strip().upper() != station_id.upper():
        raise ValueError("response does not match requested station")

    latest_dt: Optional[datetime] = None
    latest_rep: Optional[ET.Element] = None
    for rep in root.findall("weatherReport"):
        ts = (rep.findtext("timeReceived") or "").strip()
        if not ts:
            continue
        try:
            dt_utc = datetime.strptime(ts, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
        except ValueError:
            continue
        if not fresh_station_time(dt_utc, now_utc):
            continue
        if bounded_float(rep.findtext("temperature"), -148.0, 140.0) is None:
            continue
        if latest_dt is None or dt_utc > latest_dt:
            latest_dt = dt_utc
            latest_rep = rep

    if latest_dt is None or latest_rep is None:
        return out

    temp_f = bounded_float(latest_rep.findtext("temperature"), -148.0, 140.0)
    rh_pct = bounded_float(latest_rep.findtext("humidity"), 0.0, 100.0)
    wind_dir = bounded_float(latest_rep.findtext("windDirection"), 0.0, 360.0)
    wind_spd_mph = bounded_float(latest_rep.findtext("windSpeed"), 0.0, 125.0 * MS_TO_MPH)
    wind_gust_mph = bounded_float(latest_rep.findtext("windGust"), 0.0, 125.0 * MS_TO_MPH)

    obs_iso = latest_dt.strftime("%Y-%m-%dT%H:%M")
    if temp_f is not None:
        out["temp_c"] = (temp_f - 32.0) * (5.0 / 9.0)
        out["temp_ob_time"] = obs_iso
    if out["temp_c"] is not None and rh_pct is not None:
        out["dew_c"] = dewpoint_c_from_temp_rh(out["temp_c"], rh_pct)

    if wind_dir is not None:
        out["wind_dir"] = wind_dir
    if wind_spd_mph is not None:
        out["wind_spd_mps"] = wind_spd_mph / MS_TO_MPH
        out["wind_ob_time"] = obs_iso
    if wind_gust_mph is not None:
        out["wind_gust_mps"] = wind_gust_mph / MS_TO_MPH
        out["wind_ob_time"] = obs_iso
    if out["temp_ob_time"] is not None:
        out["provider"] = "CWOP-findU"

    return out


def update_age_and_recency(row: Dict, now_utc: datetime) -> None:
    row["recent"] = False
    row["age_min"] = None
    dt_utc = parse_iso_utc(row.get("temp_ob_time"))
    if dt_utc is not None:
        row["age_min"] = (now_utc - dt_utc).total_seconds() / 60.0
        row["recent"] = 0.0 <= row["age_min"] <= 60.0


def should_try_cwop(row: Dict) -> bool:
    return row.get("id") in CWOP_STATIONS and (row.get("temp_c") is None or not row.get("recent"))


def merge_station_if_needed(madis_row: Dict, fallback_row: Dict) -> Dict:
    if fallback_row.get("temp_c") is None:
        return madis_row

    if madis_row.get("temp_c") is not None and madis_row.get("recent"):
        return madis_row

    merged = dict(madis_row)
    for key in ("temp_c", "dew_c", "temp_ob_time", "temp_source", "wind_dir", "wind_spd_mps", "wind_gust_mps", "wind_ob_time"):
        merged[key] = fallback_row.get(key)
    if merged.get("elev_m") is None and fallback_row.get("elev_m") is not None:
        merged["elev_m"] = fallback_row["elev_m"]
    if fallback_row.get("temp_ob_time") is not None:
        merged["provider"] = fallback_row.get("provider")
    return merged


def state_url_from_env() -> Optional[str]:
    direct = os.getenv("SB_DEPLOYED_STATE_URL")
    if direct:
        return direct
    repo = os.getenv("GITHUB_REPOSITORY", "")
    if "/" in repo:
        owner, name = repo.split("/", 1)
        return f"https://{owner}.github.io/{name}/station_state.json"
    return DEFAULT_DEPLOYED_STATE_URL


def history_url_from_env() -> Optional[str]:
    direct = os.getenv("SB_DEPLOYED_HISTORY_URL")
    if direct:
        return direct
    repo = os.getenv("GITHUB_REPOSITORY", "")
    if "/" in repo:
        owner, name = repo.split("/", 1)
        return f"https://{owner}.github.io/{name}/station_history.json"
    return DEFAULT_DEPLOYED_HISTORY_URL


def normalize_state_row(station_id: str, raw: Dict) -> Dict:
    row = blank_station_row(station_id)
    row["name"] = str(raw.get("name") or row["name"])
    row["provider"] = str(raw["provider"]) if raw.get("provider") else None
    if isinstance(raw.get("temp_source"), dict):
        row["temp_source"] = dict(raw["temp_source"])

    for key in ("elev_m", "temp_c", "dew_c", "wind_dir", "wind_spd_mps", "wind_gust_mps"):
        row[key] = parse_float(str(raw[key])) if raw.get(key) is not None else None

    for key in ("temp_ob_time", "wind_ob_time"):
        value = raw.get(key)
        if value:
            value = str(value).strip()
            row[key] = value if parse_iso_utc(value) is not None else None

    return row


def parse_state_payload(text: str) -> Dict[str, Dict]:
    out: Dict[str, Dict] = {}
    try:
        payload = json.loads(text)
    except Exception:
        return out

    stations_payload = payload.get("stations")
    if isinstance(stations_payload, dict):
        iterable = stations_payload.items()
    elif isinstance(stations_payload, list):
        iterable = ((item.get("id"), item) for item in stations_payload if isinstance(item, dict))
    else:
        return out

    for station_id, raw in iterable:
        if station_id not in STATIONS or not isinstance(raw, dict):
            continue
        out[station_id] = normalize_state_row(station_id, raw)
    return out


def parse_history_payload(text: str) -> List[Dict]:
    try:
        payload = json.loads(text)
    except Exception:
        return []

    snapshots = payload if isinstance(payload, list) else payload.get("snapshots")
    if not isinstance(snapshots, list):
        return []

    out: List[Dict] = []
    for snapshot in snapshots:
        if not isinstance(snapshot, dict):
            continue
        run_at_raw = snapshot.get("run_at") or snapshot.get("generated_at")
        if not isinstance(run_at_raw, str):
            continue
        run_dt = parse_iso_utc(run_at_raw)
        if run_dt is None:
            continue
        normalized = dict(snapshot)
        normalized["run_at"] = run_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        out.append(normalized)
    return out


def parse_history_payload_with_presence(text: str) -> Tuple[List[Dict], bool]:
    parsed = parse_history_payload(text)
    if parsed:
        return parsed, True

    # An explicitly empty snapshots list is still a valid history payload.
    try:
        payload = json.loads(text)
    except Exception:
        return [], False

    snapshots = payload if isinstance(payload, list) else payload.get("snapshots")
    if isinstance(snapshots, list):
        return [], True
    return [], False


def history_continuity_required() -> bool:
    bootstrap = os.getenv("SB_HISTORY_ALLOW_BOOTSTRAP", "").strip().lower()
    if bootstrap in ("1", "true", "yes"):
        return False

    override = os.getenv("SB_HISTORY_REQUIRE_CONTINUITY", "").strip().lower()
    if override in ("1", "true", "yes"):
        return True
    if override in ("0", "false", "no"):
        return False

    # Scheduled runs should prefer availability over hard-failing continuity checks.
    if os.getenv("GITHUB_EVENT_NAME", "").strip().lower() == "schedule":
        return False

    return os.getenv("GITHUB_ACTIONS", "").strip().lower() == "true"


def load_last_good_state() -> Dict[str, Dict]:
    url = state_url_from_env()
    if not url:
        url = DEFAULT_DEPLOYED_STATE_URL
    try:
        parsed = parse_state_payload(
            fetch_text_with_retry(
                url,
                timeout=DEPLOYED_FETCH_TIMEOUT_SEC,
                retries=DEPLOYED_FETCH_RETRIES,
                delay_sec=DEPLOYED_FETCH_DELAY_SEC,
            )
        )
        if parsed:
            return parsed
    except Exception:
        pass

    if STATE_PATH.exists():
        parsed = parse_state_payload(STATE_PATH.read_text())
        if parsed:
            return parsed
    return {}


def load_station_history() -> Tuple[List[Dict], str]:
    url = history_url_from_env()
    if not url:
        url = DEFAULT_DEPLOYED_HISTORY_URL
    try:
        parsed, valid = parse_history_payload_with_presence(
            fetch_text_with_retry(
                url,
                timeout=DEPLOYED_FETCH_TIMEOUT_SEC,
                retries=DEPLOYED_FETCH_RETRIES,
                delay_sec=DEPLOYED_FETCH_DELAY_SEC,
            )
        )
        if valid:
            return parsed, "remote"
    except Exception:
        pass

    if HISTORY_PATH.exists():
        parsed, valid = parse_history_payload_with_presence(HISTORY_PATH.read_text())
        if valid:
            return parsed, "local"
    return [], "none"


def prune_history_snapshots(snapshots: List[Dict], now_utc: datetime) -> List[Dict]:
    cutoff = now_utc - timedelta(hours=HISTORY_RETENTION_HOURS)
    deduped: Dict[str, Dict] = {}

    for snapshot in snapshots:
        run_at_raw = snapshot.get("run_at")
        if not isinstance(run_at_raw, str):
            continue
        run_dt = parse_iso_utc(run_at_raw)
        if run_dt is None or run_dt < cutoff:
            continue
        run_at = run_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        normalized = dict(snapshot)
        normalized["run_at"] = run_at
        deduped[run_at] = normalized

    return [deduped[key] for key in sorted(deduped.keys())]


def history_chart_paths(snapshots: List[Dict]) -> List[str]:
    paths: List[str] = []
    for snapshot in snapshots:
        charts = snapshot.get("charts")
        if not isinstance(charts, dict):
            continue
        for key in ("metric_svg", "imperial_svg"):
            path = charts.get(key)
            if is_snapshot_chart_path(path):
                paths.append(path)
    return paths


def cleanup_snapshot_files(keep_rel_paths: List[str]) -> None:
    if not SNAPSHOT_DIR.exists():
        return
    keep = set(keep_rel_paths)
    for file_path in SNAPSHOT_DIR.glob("*.svg"):
        rel = file_path.as_posix()
        if rel not in keep:
            try:
                file_path.unlink()
            except OSError:
                pass


def snapshot_to_station_rows(snapshot: Dict) -> List[Dict]:
    stations_map = snapshot.get("stations")
    if not isinstance(stations_map, dict):
        return []

    # Rebuild older snapshots with the station that actually supplied them.
    station_ids = ["KC6OYN" if sid == "783SE" and "783SE" not in stations_map
                   and "KC6OYN" in stations_map else sid for sid in STATIONS]
    out: List[Dict] = []
    for station_id in station_ids:
        raw = stations_map.get(station_id)
        if isinstance(raw, dict):
            out.append(normalize_state_row(station_id, raw))
        else:
            out.append(blank_station_row(station_id))
    return out


def snapshot_to_rass_points(snapshot: Dict) -> List[Tuple[int, float]]:
    rass = snapshot.get("rass")
    if not isinstance(rass, dict):
        return []
    raw_points = rass.get("points_100m_c")
    if not isinstance(raw_points, list):
        return []

    points: List[Tuple[int, float]] = []
    for item in raw_points:
        if not isinstance(item, list) or len(item) < 2:
            continue
        alt_raw, temp_raw = item[0], item[1]
        try:
            alt = int(round(float(alt_raw)))
            temp = float(temp_raw)
        except (TypeError, ValueError, OverflowError):
            continue
        if 0 <= alt <= 20000 and -100 <= temp <= 70:
            points.append((alt, temp))
    points.sort(key=lambda x: x[0])
    source_label = None
    if isinstance(rass, dict):
        file_name = rass.get("file")
        if isinstance(file_name, str) and file_name:
            source_label = f"history:{file_name}"
    return filter_implausible_lowest_rass_gate(points, source_label=source_label)


def load_rass_from_history_fallback(now_utc: datetime):
    history, source = load_station_history()
    best_time = None
    best = None
    for snapshot in reversed(history):
        rass = snapshot.get("rass")
        if not isinstance(rass, dict):
            continue
        # A recently published snapshot can contain a much older observation.
        stamp = rass.get("ob_time_utc")
        if not isinstance(stamp, str) or not rass_is_available(stamp, now_utc):
            continue
        observed = parse_iso_utc(stamp)
        if best_time is not None and observed <= best_time:
            continue
        points = snapshot_to_rass_points(snapshot)
        if len(points) >= 2:
            best_time = observed
            best = str(rass.get("file") or "history_rass"), stamp, points, f"{source}-history"
    if best is None:
        raise RuntimeError("no recent RASS observations in history")
    return best


def build_snapshot_svgs(snapshot: Dict) -> Optional[Tuple[str, str]]:
    run_at = parse_iso_utc(snapshot.get("run_at"))
    if run_at is None:
        return None

    rass_points = snapshot_to_rass_points(snapshot)
    stations = snapshot_to_station_rows(snapshot)
    if not stations:
        return None

    for row in stations:
        update_age_and_recency(row, run_at)

    vor = next((r for r in stations if r["id"] == "SE068"), None)
    title_metric = build_lcl_title(vor, altitude_unit="m")
    title_imperial = build_lcl_title(vor, altitude_unit="ft")

    rass_obj = snapshot.get("rass") if isinstance(snapshot.get("rass"), dict) else {}
    rass_time_utc = rass_obj.get("ob_time_utc") if isinstance(rass_obj.get("ob_time_utc"), str) else None
    rass_available = len(rass_points) >= 2 and rass_is_available(rass_time_utc, run_at)
    rass_label = utc_iso_to_local_hhmm(rass_time_utc) or "missing"
    if not rass_available:
        rass_label = "UNAVAILABLE"

    metric_rass = convert_rass_points_units(rass_points, unit_system="metric")
    metric_all = convert_station_rows_units(stations, unit_system="metric")
    metric_recent = [r for r in metric_all if r.get("recent") and r.get("temp_c") is not None and r.get("elev_m") is not None]

    imperial_rass = convert_rass_points_units(rass_points, unit_system="imperial")
    imperial_all = convert_station_rows_units(stations, unit_system="imperial")
    imperial_recent = [r for r in imperial_all if r.get("recent") and r.get("temp_c") is not None and r.get("elev_m") is not None]

    metric_svg = draw_svg(
        metric_rass,
        metric_recent,
        metric_all,
        title_metric,
        rass_label,
        rass_available,
        temp_unit="C",
        altitude_unit="m",
        temp_suffix="C",
        dalr_label="DALR (9.8 C/km)",
        dalr_rate_per_1000=9.8,
        y_tick_step=200,
    )
    imperial_svg = draw_svg(
        imperial_rass,
        imperial_recent,
        imperial_all,
        title_imperial,
        rass_label,
        rass_available,
        temp_unit="F",
        altitude_unit="ft",
        temp_suffix="F",
        dalr_label="DALR (5.4 F/1000 ft)",
        dalr_rate_per_1000=5.4,
        y_tick_step=500,
    )
    return metric_svg, imperial_svg


def age_minutes(iso_time: Optional[str], now_utc: datetime) -> Optional[float]:
    dt = parse_iso_utc(iso_time)
    if dt is None:
        return None
    return (now_utc - dt).total_seconds() / 60.0


def within_grace(iso_time: Optional[str], now_utc: datetime) -> bool:
    age = age_minutes(iso_time, now_utc)
    return age is not None and 0.0 <= age <= LAST_GOOD_GRACE_MIN


def apply_last_good_fallback(current_row: Dict, cached_row: Dict, now_utc: datetime) -> Dict:
    merged = dict(current_row)
    used_cache = False
    had_current_wind = any(
        current_row.get(key) is not None for key in ("wind_spd_mps", "wind_dir", "wind_ob_time", "wind_gust_mps")
    )
    used_cached_wind = False

    if merged.get("elev_m") is None and cached_row.get("elev_m") is not None:
        merged["elev_m"] = cached_row["elev_m"]

    temp_cache_ok = within_grace(cached_row.get("temp_ob_time"), now_utc)
    wind_cache_ok = within_grace(cached_row.get("wind_ob_time"), now_utc)

    cached_time = parse_iso_utc(cached_row.get("temp_ob_time"))
    current_time = parse_iso_utc(merged.get("temp_ob_time"))
    if (cached_row.get("temp_c") is not None and temp_cache_ok
            and (merged.get("temp_c") is None or (current_time and cached_time > current_time))):
        merged["temp_cached"] = True
        merged["temp_c"] = cached_row["temp_c"]
        merged["dew_c"] = cached_row.get("dew_c")
        merged["temp_ob_time"] = cached_row.get("temp_ob_time")
        merged["provider"] = cached_row.get("provider")
        merged["temp_source"] = cached_row.get("temp_source")
        used_cache = True
    if merged.get("dew_c") is None and temp_cache_ok and cached_row.get("dew_c") is not None:
        merged["dew_c"] = cached_row["dew_c"]
        used_cache = True
    if merged.get("wind_spd_mps") is None and wind_cache_ok and cached_row.get("wind_spd_mps") is not None:
        merged["wind_spd_mps"] = cached_row["wind_spd_mps"]
        merged["wind_ob_time"] = cached_row.get("wind_ob_time")
        used_cache = True
        used_cached_wind = True
    if merged.get("wind_dir") is None and wind_cache_ok and cached_row.get("wind_dir") is not None:
        merged["wind_dir"] = cached_row["wind_dir"]
        if merged.get("wind_ob_time") is None:
            merged["wind_ob_time"] = cached_row.get("wind_ob_time")
        used_cache = True
        used_cached_wind = True
    # Only fall back gust when current data has no wind observation at all.
    if (
        merged.get("wind_gust_mps") is None
        and wind_cache_ok
        and cached_row.get("wind_gust_mps") is not None
        and (used_cached_wind or not had_current_wind)
    ):
        merged["wind_gust_mps"] = cached_row["wind_gust_mps"]
        if merged.get("wind_ob_time") is None:
            merged["wind_ob_time"] = cached_row.get("wind_ob_time")
        used_cache = True

    if used_cache:
        base_provider = merged.get("provider") or cached_row.get("provider") or "cache"
        if "(last-good)" not in str(base_provider):
            merged["provider"] = f"{base_provider} (last-good)"
    return merged


def station_payload(row: Dict) -> Dict:
    return {
        "id": row["id"],
        "name": row.get("name"),
        "elev_m": row.get("elev_m"),
        "temp_c": row.get("temp_c"),
        "dew_c": row.get("dew_c"),
        "temp_ob_time": row.get("temp_ob_time"),
        "provider": row.get("provider"),
        "temp_source": row.get("temp_source"),
        "wind_dir": row.get("wind_dir"),
        "wind_spd_mps": row.get("wind_spd_mps"),
        "wind_gust_mps": row.get("wind_gust_mps"),
        "wind_ob_time": row.get("wind_ob_time"),
    }


def feed_health(stations, now_utc, rass_time, rass_source, checks):
    observed = parse_iso_utc(rass_time)
    age = (now_utc - observed) if observed else None
    if not rass_is_available(rass_time, now_utc):
        status = "unavailable"
    elif age > RASS_PROBE_AGE:
        status = "delayed"
    elif rass_source == "live":
        status = "primary"
    elif rass_source.startswith("noaa-viewer"):
        status = "fallback"
    else:
        status = "cached"
    rass = {"status": status, "source": rass_source, "ob_time_utc": rass_time,
            "age_minutes": round(age.total_seconds() / 60, 1) if age is not None else None,
            "checks": checks}
    surface = {}
    for row in stations:
        service = (row.get("temp_source") or {}).get("service")
        if not row.get("recent") or row.get("temp_c") is None or row.get("elev_m") is None:
            condition = "unavailable"
        elif row.get("temp_cached"):
            condition = "cached"
        else:
            condition = "primary" if service == "MADIS" else "fallback"
        surface[row["id"]] = {"status": condition, "source": service, "ob_time_utc": row.get("temp_ob_time")}
    problems = [key for key, feed in {"rass": rass, **surface}.items()
                if feed["status"] not in ("primary", "fallback")]
    return {"rass": rass, "stations": surface, "problems": problems}


def write_station_state(stations: List[Dict], now_utc: datetime, health: Dict) -> None:
    state = {
        "feeds": health,
        "generated_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "stations": {},
    }
    for row in stations:
        state["stations"][row["id"]] = station_payload(row)
    STATE_PATH.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n")


def write_station_history(
    stations: List[Dict],
    now_utc: datetime,
    rass_filename: str,
    rass_time_utc: Optional[str],
    rass_source: str,
    rass_points: List[Tuple[int, float]],
    metric_svg: str,
    imperial_svg: str,
) -> None:
    def write_snapshot_chart_files(run_at_iso: str, metric_text: str, imperial_text: str) -> Tuple[str, str]:
        run_dt = parse_iso_utc(run_at_iso)
        if run_dt is None:
            raise ValueError("invalid run_at timestamp")
        snapshot_stamp = run_dt.strftime("%Y%m%dT%H%MZ")
        SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
        metric_rel = f"snapshots/{snapshot_stamp}_metric.svg"
        imperial_rel = f"snapshots/{snapshot_stamp}_imperial.svg"
        Path(metric_rel).write_text(metric_text)
        Path(imperial_rel).write_text(imperial_text)
        return metric_rel, imperial_rel

    run_at_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    history, history_source = load_station_history()
    continuity_required = history_continuity_required()
    if continuity_required and history_source == "none":
        raise RuntimeError(
            "History continuity guard: existing station history unavailable from deployed URL and local fallback. "
            "Set SB_HISTORY_ALLOW_BOOTSTRAP=1 to allow bootstrap."
        )
    if not continuity_required and history_source == "none":
        print(
            "warning=history continuity unavailable; bootstrapping history for this run "
            "(set SB_HISTORY_REQUIRE_CONTINUITY=1 to hard-fail instead)"
        )

    metric_rel, imperial_rel = write_snapshot_chart_files(run_at_iso, metric_svg, imperial_svg)
    history.append(
        {
            "run_at": run_at_iso,
            "charts": {
                "metric_svg": metric_rel,
                "imperial_svg": imperial_rel,
                "render_version": CHART_RENDER_VERSION,
            },
            "rass": {
                "file": rass_filename,
                "ob_time_utc": rass_time_utc,
                "points_100m_c": [[int(alt_m), round(temp_c, 3)] for alt_m, temp_c in rass_points],
                "source": rass_source,
            },
            "stations": {row["id"]: station_payload(row) for row in stations},
        }
    )
    history = prune_history_snapshots(history, now_utc)

    valid_history: List[Dict] = []
    for snapshot in history:
        charts = snapshot.get("charts") if isinstance(snapshot.get("charts"), dict) else {}
        metric_existing = charts.get("metric_svg") if isinstance(charts, dict) else None
        imperial_existing = charts.get("imperial_svg") if isinstance(charts, dict) else None
        metric_ok = is_snapshot_chart_path(metric_existing) and Path(metric_existing).exists()
        imperial_ok = is_snapshot_chart_path(imperial_existing) and Path(imperial_existing).exists()
        if metric_ok and imperial_ok and charts.get("render_version") == CHART_RENDER_VERSION:
            valid_history.append(snapshot)
            continue
        rebuilt = build_snapshot_svgs(snapshot)
        if rebuilt is None:
            continue
        metric_rel_built, imperial_rel_built = write_snapshot_chart_files(snapshot["run_at"], rebuilt[0], rebuilt[1])
        snapshot["charts"] = {
            "metric_svg": metric_rel_built,
            "imperial_svg": imperial_rel_built,
            "render_version": CHART_RENDER_VERSION,
        }
        valid_history.append(snapshot)
    history = valid_history

    payload = {
        "generated_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "retention_hours": HISTORY_RETENTION_HOURS,
        "snapshot_count": len(history),
        "snapshots": history,
    }
    HISTORY_PATH.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    cleanup_snapshot_files(history_chart_paths(history))


def c_to_f(temp_c: float) -> float:
    return temp_c * 9.0 / 5.0 + 32.0


def m_to_ft(alt_m: float) -> float:
    return alt_m * FT_PER_M


def convert_rass_points_units(points_m_c: List[Tuple[int, float]], unit_system: str) -> List[Tuple[float, float]]:
    if unit_system == "imperial":
        return [(m_to_ft(float(alt_m)), c_to_f(temp_c)) for alt_m, temp_c in points_m_c]
    return [(float(alt_m), temp_c) for alt_m, temp_c in points_m_c]


def convert_station_rows_units(rows: List[Dict], unit_system: str) -> List[Dict]:
    out: List[Dict] = []
    for row in rows:
        converted = dict(row)
        converted["temperature_text"] = station_temperature_text(row, "F" if unit_system == "imperial" else "C")
        if unit_system == "imperial":
            if converted.get("elev_m") is not None:
                converted["elev_m"] = m_to_ft(converted["elev_m"])
            if converted.get("temp_c") is not None:
                converted["temp_c"] = c_to_f(converted["temp_c"])
            if converted.get("dew_c") is not None:
                converted["dew_c"] = c_to_f(converted["dew_c"])
        out.append(converted)
    return out


def station_temperature_text(row: Dict, temp_suffix: str) -> str:
    """Format a Celsius source row in the requested display unit."""
    def valid(value: object) -> bool:
        return (isinstance(value, (int, float)) and not isinstance(value, bool)
                and math.isfinite(value) and -100 <= value <= 60)

    temperature, dew = row.get("temp_c"), row.get("dew_c")
    if not valid(temperature):
        return "—/—"
    displayed_temperature = c_to_f(temperature) if temp_suffix == "F" else temperature
    spread_text = "—"
    if valid(dew) and dew <= temperature:
        # Convert the difference without a Fahrenheit offset, as in beta.
        # Saturation uses the chart's one-decimal precision.
        spread = (temperature - dew) * (9 / 5 if temp_suffix == "F" else 1)
        rounded = f"{spread:.1f}"
        spread_text = "saturated" if rounded == "0.0" else f"+{rounded}{temp_suffix}"
    return f"{displayed_temperature:.1f}{temp_suffix}/{spread_text}"


def utc_iso_to_local_hhmm(iso_time: Optional[str]) -> Optional[str]:
    dt_utc = parse_iso_utc(iso_time)
    if dt_utc is None:
        return None
    return dt_utc.astimezone(PACIFIC).strftime("%H:%M")


def utc_iso_to_local_hhmm_tz(iso_time: Optional[str]) -> Optional[str]:
    dt_utc = parse_iso_utc(iso_time)
    if dt_utc is None:
        return None
    return dt_utc.astimezone(PACIFIC).strftime("%H:%M %Z")


def wind_text_for_row(row: Dict) -> str:
    if row.get("wind_spd_mps") is None:
        return "winds missing"

    direction = "---"
    if row.get("wind_dir") is not None:
        direction = f"{int(round(row['wind_dir'])):03d}"

    speed_mph = int(round(row["wind_spd_mps"] * MS_TO_MPH))
    if row.get("wind_gust_mps") is None:
        return f"winds {direction}, {speed_mph}mph"

    gust_mph = int(round(row["wind_gust_mps"] * MS_TO_MPH))
    return f"winds {direction}, {speed_mph}g{gust_mph}mph"


def wind_barb_svg(x_px: float, y_px: float, wind_dir_deg: Optional[float], wind_spd_mps: Optional[float]) -> List[str]:
    if wind_dir_deg is None or wind_spd_mps is None:
        return []

    # Meteorological barbs use knots and standard 50/10/5 knot increments.
    speed_kt = max(0.0, wind_spd_mps * KTS_PER_MPS)
    barb_speed = int(5 * round(speed_kt / 5.0))

    if barb_speed <= 0:
        return ['<circle class="barb-shaft" cx="%.2f" cy="%.2f" r="2.5" fill="none" />' % (x_px, y_px)]

    rad = math.radians(wind_dir_deg % 360.0)
    ux = math.sin(rad)
    uy = -math.cos(rad)
    nx = -uy
    ny = ux

    shaft_len = 18.0
    tip_x = x_px + shaft_len * ux
    tip_y = y_px + shaft_len * uy

    out = ['<line class="barb-shaft" x1="%.2f" y1="%.2f" x2="%.2f" y2="%.2f" />' % (x_px, y_px, tip_x, tip_y)]

    remaining = barb_speed
    offset = 0.0

    while remaining >= 50:
        p0x = tip_x - ux * offset
        p0y = tip_y - uy * offset
        p1x = tip_x - ux * (offset + 4.0)
        p1y = tip_y - uy * (offset + 4.0)
        p2x = p1x + nx * 7.0 - ux * 2.0
        p2y = p1y + ny * 7.0 - uy * 2.0
        out.append(
            '<polygon class="barb-flag" points="%.2f,%.2f %.2f,%.2f %.2f,%.2f" />'
            % (p0x, p0y, p1x, p1y, p2x, p2y)
        )
        offset += 7.0
        remaining -= 50

    while remaining >= 10:
        bx = tip_x - ux * offset
        by = tip_y - uy * offset
        fx = bx + nx * 7.0 - ux * 2.0
        fy = by + ny * 7.0 - uy * 2.0
        out.append('<line class="barb-feather" x1="%.2f" y1="%.2f" x2="%.2f" y2="%.2f" />' % (bx, by, fx, fy))
        offset += 4.0
        remaining -= 10

    if remaining >= 5:
        bx = tip_x - ux * offset
        by = tip_y - uy * offset
        fx = bx + nx * 4.0 - ux * 1.2
        fy = by + ny * 4.0 - uy * 1.2
        out.append('<line class="barb-feather" x1="%.2f" y1="%.2f" x2="%.2f" y2="%.2f" />' % (bx, by, fx, fy))

    return out


def build_lcl_title(vor_row_metric: Optional[Dict], altitude_unit: str) -> str:
    vor_wind = "winds missing"
    if vor_row_metric is not None:
        vor_wind = wind_text_for_row(vor_row_metric)

    if (
        vor_row_metric is None
        or vor_row_metric.get("elev_m") is None
        or vor_row_metric.get("temp_c") is None
        or vor_row_metric.get("dew_c") is None
    ):
        return f"Estimated LCL @ VOR: missing - {vor_wind}"

    cloud_base_m = vor_row_metric["elev_m"] + 125.0 * (vor_row_metric["temp_c"] - vor_row_metric["dew_c"])
    if altitude_unit == "ft":
        cloud_base_value = int(round(m_to_ft(cloud_base_m)))
        cloud_base_label = "ft"
    else:
        cloud_base_value = int(round(cloud_base_m))
        cloud_base_label = "m"

    time_hhmm = utc_iso_to_local_hhmm_tz(vor_row_metric.get("temp_ob_time"))
    if time_hhmm:
        return f"Estimated LCL @ VOR: {cloud_base_value} {cloud_base_label} - {vor_wind} ({time_hhmm})"
    return f"Estimated LCL @ VOR: {cloud_base_value} {cloud_base_label} - {vor_wind}"


def station_lapse_rate_data(stations_all: List[Dict], temp_suffix: str, altitude_unit: str) -> Dict[str, Dict]:
    out: Dict[str, Dict] = {}
    usable = [row for row in stations_all if row.get("elev_m") is not None and row.get("temp_c") is not None]

    for row in stations_all:
        row_id = row.get("id")
        if not row_id:
            continue
        if row.get("elev_m") is None or row.get("temp_c") is None:
            out[row_id] = {"kind": "missing", "items": []}
            continue

        lowers: List[Dict] = []
        for candidate in usable:
            if candidate is row:
                continue
            if candidate["elev_m"] < row["elev_m"]:
                lowers.append(candidate)

        if not lowers:
            out[row_id] = {"kind": "na", "items": []}
            continue

        lowers.sort(key=lambda item: item["elev_m"], reverse=True)
        parts: List[Dict] = []
        for lower in lowers:
            dz = row["elev_m"] - lower["elev_m"]
            if dz <= 0:
                continue
            lapse_rate = (row["temp_c"] - lower["temp_c"]) / (dz / 1000.0)
            lower_name = lower.get("name") or lower.get("id") or "lower"
            parts.append({"name": lower_name, "lapse_rate": lapse_rate})

        out[row_id] = {"kind": "values", "items": parts, "unit": f"{temp_suffix}/1000{altitude_unit}"}

    return out


def next_lower_station_lapse_rate(stations: List[Dict]) -> Dict[str, Optional[float]]:
    out: Dict[str, Optional[float]] = {}
    usable = [row for row in stations if row.get("elev_m") is not None and row.get("temp_c") is not None]

    for row in stations:
        row_id = row.get("id")
        if not row_id or row.get("elev_m") is None or row.get("temp_c") is None:
            if row_id:
                out[row_id] = None
            continue

        lower: Optional[Dict] = None
        for candidate in usable:
            if candidate is row:
                continue
            if candidate["elev_m"] >= row["elev_m"]:
                continue
            if lower is None or candidate["elev_m"] > lower["elev_m"]:
                lower = candidate

        if lower is None:
            out[row_id] = None
            continue

        dz = row["elev_m"] - lower["elev_m"]
        if dz <= 0:
            out[row_id] = None
            continue
        out[row_id] = (row["temp_c"] - lower["temp_c"]) / (dz / 1000.0)

    return out


def rass_gate_lapse_rates(rass_points: List[Tuple[float, float]]) -> List[Optional[float]]:
    if not rass_points:
        return []
    out: List[Optional[float]] = [None]
    for i in range(1, len(rass_points)):
        lower_alt, lower_temp = rass_points[i - 1]
        alt, temp = rass_points[i]
        dz = alt - lower_alt
        if dz <= 0:
            out.append(None)
        else:
            out.append((temp - lower_temp) / (dz / 1000.0))
    return out


def station_lapse_thresholds(temp_suffix: str, altitude_unit: str) -> Tuple[float, float]:
    # Station-area lapse text coloring thresholds:
    # red if lapse > -2.5 F/1000ft,
    # blue if -3.5 < lapse <= -2.5 F/1000ft,
    # bold blue if lapse <= -3.5 F/1000ft.
    if temp_suffix == "F" and altitude_unit == "ft":
        return -2.5, -3.5
    if temp_suffix == "C" and altitude_unit == "m":
        factor = (5.0 / 9.0) / 0.3048
        return -2.5 * factor, -3.5 * factor
    return -2.5, -3.5


def draw_svg(
    rass_points: List[Tuple[float, float]],
    stations_recent: List[Dict],
    stations_all: List[Dict],
    title_text: str,
    rass_label: str,
    rass_available: bool,
    temp_unit: str,
    altitude_unit: str,
    temp_suffix: str,
    dalr_label: str,
    dalr_rate_per_1000: float,
    y_tick_step: int,
) -> str:
    width, height = 1180, 760
    margin_left, margin_right, margin_top, margin_bottom = 90, 70, 50, 250
    plot_w = width - margin_left - margin_right
    plot_h = height - margin_top - margin_bottom

    plotted_rass = rass_points if rass_available else []
    anchor_alt = anchor_temp = None
    if plotted_rass:
        anchor_alt, anchor_temp = plotted_rass[0]

    def dalr_temp(alt_value: float) -> float:
        if anchor_alt is None or anchor_temp is None:
            raise RuntimeError("DALR requested without an available RASS anchor")
        return anchor_temp - dalr_rate_per_1000 * (alt_value - anchor_alt) / 1000.0

    station_alts = [s["elev_m"] for s in stations_recent if s["elev_m"] is not None]
    y_values = [0.0] + station_alts
    if plotted_rass:
        y_values.extend([plotted_rass[0][0], plotted_rass[-1][0]])
    y_min = int(math.floor(min(y_values) / 100.0) * 100)
    y_max = int(math.ceil(max(y_values) / 100.0) * 100)
    if y_max <= y_min:
        y_max = y_min + 100

    x_vals = [s["temp_c"] for s in stations_recent if s["temp_c"] is not None]
    dalr_bottom = dalr_top = None
    if plotted_rass:
        dalr_bottom = dalr_temp(y_min)
        dalr_top = dalr_temp(y_max)
        x_vals += [t for _, t in plotted_rass] + [dalr_bottom, dalr_top]
    if not x_vals:
        x_vals = [0.0, 1.0]
    x_min, x_max = min(x_vals) - 0.5, max(x_vals) + 0.5
    if x_max - x_min < 1.0:
        x_min -= 0.5
        x_max += 0.5

    def x_to_px(temp_c: float) -> float:
        return margin_left + (temp_c - x_min) / (x_max - x_min) * plot_w

    def y_to_px(alt_m: float) -> float:
        return margin_top + (y_max - alt_m) / (y_max - y_min) * plot_h

    obs_path = None
    dalr_path = None
    if plotted_rass and dalr_bottom is not None and dalr_top is not None:
        obs_path = " ".join(
            (("M" if i == 0 else "L") + "%.2f,%.2f" % (x_to_px(temp), y_to_px(alt)))
            for i, (alt, temp) in enumerate(plotted_rass)
        )
        dalr_path = "M%.2f,%.2f L%.2f,%.2f" % (
            x_to_px(dalr_bottom),
            y_to_px(y_min),
            x_to_px(dalr_top),
            y_to_px(y_max),
        )

    x_span = x_max - x_min
    x_step = 1 if x_span <= 5 else (2 if x_span <= 10 else 5)
    x_ticks = []
    x_cursor = math.ceil(x_min / x_step) * x_step
    while x_cursor <= x_max:
        x_ticks.append(x_cursor)
        x_cursor += x_step

    y_ticks = []
    y_cursor = int(math.ceil(y_min / float(y_tick_step)) * y_tick_step)
    while y_cursor <= y_max:
        y_ticks.append(y_cursor)
        y_cursor += y_tick_step

    lines = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d">' % (width, height, width, height),
        "<style>",
        "  .axis { stroke: #202020; stroke-width: 1; }",
        "  .grid { stroke: #dddddd; stroke-width: 1; }",
        "  .title { font-family: Helvetica, Arial, sans-serif; font-size: 16px; font-weight: 600; fill: #111111; }",
        "  .label { font-family: Helvetica, Arial, sans-serif; font-size: 12px; fill: #222222; }",
        "  .legend-h { font-family: Helvetica, Arial, sans-serif; font-size: 12px; font-weight: 600; fill: #222222; }",
        "  .legend-row { font-family: Helvetica, Arial, sans-serif; font-size: 11px; fill: #333333; }",
        "  .rass { fill: none; stroke: #000000; stroke-width: 2; }",
        "  .dalr { fill: none; stroke: #000000; stroke-width: 1.5; stroke-dasharray: 6 4; stroke-opacity: 0.45; }",
        "  .rass-point { fill: #0077b6; }",
        "  .station-link { fill: none; stroke: #777777; stroke-width: 1.2; stroke-dasharray: 3 4; stroke-linecap: round; stroke-opacity: 0.95; }",
        "  .station { fill: #f4a261; stroke: #8b4c12; stroke-width: 1; }",
        "  .barb-shaft { stroke: #1f2937; stroke-width: 1.3; }",
        "  .barb-feather { stroke: #1f2937; stroke-width: 1.2; }",
        "  .barb-flag { fill: #1f2937; stroke: #1f2937; stroke-width: 1; }",
        "  .station-label { font-family: Helvetica, Arial, sans-serif; font-size: 11px; fill: #444444; }",
        "  .station-dev-pos { font-family: Helvetica, Arial, sans-serif; font-size: 10px; fill: #c62828; }",
        "  .station-dev-neg { font-family: Helvetica, Arial, sans-serif; font-size: 10px; fill: #1565c0; }",
        "  .station-dev-neg-strong { font-family: Helvetica, Arial, sans-serif; font-size: 10px; fill: #1565c0; font-weight: 700; }",
        "  .station-dev-na { font-family: Helvetica, Arial, sans-serif; font-size: 10px; fill: #666666; }",
        "  .rass-dev-pos { font-family: Helvetica, Arial, sans-serif; font-size: 9px; fill: #c62828; }",
        "  .rass-dev-neg { font-family: Helvetica, Arial, sans-serif; font-size: 9px; fill: #1565c0; }",
        "  .rass-dev-neg-strong { font-family: Helvetica, Arial, sans-serif; font-size: 9px; fill: #1565c0; font-weight: 700; }",
        "  .rass-dev-na { font-family: Helvetica, Arial, sans-serif; font-size: 9px; fill: #666666; }",
        "</style>",
        '<rect x="0" y="0" width="%d" height="%d" fill="#ffffff" />' % (width, height),
        '<text class="title" x="%d" y="%d">%s</text>' % (margin_left, margin_top - 22, svg_text(title_text)),
    ]

    for y in y_ticks:
        y_px = y_to_px(y)
        lines.append('<line class="grid" x1="%d" y1="%.2f" x2="%d" y2="%.2f" />' % (margin_left, y_px, width - margin_right, y_px))
        lines.append('<text class="label" x="%d" y="%.2f" text-anchor="end">%d</text>' % (margin_left - 8, y_px + 4, y))

    for x in x_ticks:
        x_px = x_to_px(x)
        lines.append('<line class="grid" x1="%.2f" y1="%d" x2="%.2f" y2="%d" />' % (x_px, margin_top, x_px, height - margin_bottom))
        lines.append(
            '<text class="label" x="%.2f" y="%d" text-anchor="middle">%.1f%s</text>'
            % (x_px, height - margin_bottom + 18, x, temp_suffix)
        )

    lines.append('<line class="axis" x1="%d" y1="%d" x2="%d" y2="%d" />' % (margin_left, margin_top, margin_left, height - margin_bottom))
    lines.append('<line class="axis" x1="%d" y1="%d" x2="%d" y2="%d" />' % (margin_left, height - margin_bottom, width - margin_right, height - margin_bottom))
    lines.append(
        '<text class="label" x="%.2f" y="%d" text-anchor="middle">Temperature (%s)</text>'
        % (margin_left + plot_w / 2.0, height - margin_bottom + 36, svg_text(temp_unit))
    )
    lines.append(
        '<text class="label" x="26" y="%.2f" text-anchor="middle" transform="rotate(-90 26 %.2f)">Altitude (%s)</text>'
        % (margin_top + plot_h / 2.0, margin_top + plot_h / 2.0, svg_text(altitude_unit))
    )

    if obs_path is not None:
        lines.append('<path class="rass" d="%s" />' % obs_path)
    if dalr_path is not None:
        lines.append('<path class="dalr" d="%s" />' % dalr_path)
    station_line_rows = sorted(
        [row for row in stations_recent if row.get("temp_c") is not None and row.get("elev_m") is not None],
        key=lambda row: row["elev_m"],
    )
    if len(station_line_rows) >= 2:
        station_path = " ".join(
            (("M" if i == 0 else "L") + "%.2f,%.2f" % (x_to_px(row["temp_c"]), y_to_px(row["elev_m"])))
            for i, row in enumerate(station_line_rows)
        )
        lines.append('<path class="station-link" d="%s" />' % station_path)

    station_red_threshold, station_bold_blue_threshold = station_lapse_thresholds(temp_suffix, altitude_unit)
    rass_dev = rass_gate_lapse_rates(plotted_rass)
    for i, (alt, temp) in enumerate(plotted_rass):
        x_px = x_to_px(temp)
        y_px = y_to_px(alt)
        lines.append('<circle class="rass-point" cx="%.2f" cy="%.2f" r="2" />' % (x_px, y_px))

        dev_val = rass_dev[i] if i < len(rass_dev) else None
        if dev_val is None:
            dev_text = "(n/a)"
            dev_class = "rass-dev-na"
        else:
            dev_value = round(float(dev_val), 1)
            dev_text = "(%+.1f)" % dev_value
            if dev_value > station_red_threshold:
                dev_class = "rass-dev-pos"
            elif dev_value <= station_bold_blue_threshold:
                dev_class = "rass-dev-neg-strong"
            else:
                dev_class = "rass-dev-neg"

        dev_anchor = "start" if (i % 2 == 0) else "end"
        dev_x = x_px + 6 if dev_anchor == "start" else x_px - 6
        dev_x = max(margin_left + 4, min(width - margin_right - 4, dev_x))
        dev_y = max(margin_top + 8, min(height - margin_bottom - 4, y_px - 3))
        lines.append(
            '<text class="%s" x="%.2f" y="%.2f" text-anchor="%s">%s</text>'
            % (dev_class, dev_x, dev_y, dev_anchor, svg_text(dev_text))
        )

    station_dev = next_lower_station_lapse_rate(stations_recent)
    placed_ys: List[float] = []
    for row in stations_recent:
        x_px = x_to_px(row["temp_c"])
        y_px = y_to_px(row["elev_m"])
        lines.append('<rect class="station" x="%.2f" y="%.2f" width="6" height="6" />' % (x_px - 3, y_px - 3))
        for barb_line in wind_barb_svg(x_px, y_px, row.get("wind_dir"), row.get("wind_spd_mps")):
            lines.append(barb_line)

        label_y = y_px
        for _ in range(30):
            if all(abs(label_y - prev) >= 18 for prev in placed_ys):
                break
            label_y += 12
        label_y = max(margin_top + 10, min(height - margin_bottom - 16, label_y))
        placed_ys.append(label_y)

        temp_text = row["temperature_text"]
        station_name_text = str(row["name"])
        label = "%s %s" % (station_name_text, temp_text)
        est_w = 6 * len(label)
        original_label = "%s %.1f%s" % (station_name_text, row["temp_c"], temp_suffix)
        # Keep existing left-facing labels; let extended labels use the right
        # margin before flipping, matching the compact beta charts.
        if x_px + 6 * len(original_label) + 8 > width - margin_right or x_px + est_w + 8 > width - 12:
            lines.append(
                '<text class="station-label" x="%.2f" y="%.2f" text-anchor="end"><tspan>%s</tspan><tspan fill="#111111"> %s</tspan></text>'
                % (x_px - 6, label_y + 4, svg_text(station_name_text), svg_text(temp_text))
            )
            dev_anchor = "end"
            dev_x = x_px - 6
        else:
            lines.append(
                '<text class="station-label" x="%.2f" y="%.2f" text-anchor="start"><tspan>%s</tspan><tspan fill="#111111"> %s</tspan></text>'
                % (x_px + 6, label_y + 4, svg_text(station_name_text), svg_text(temp_text))
            )
            dev_anchor = "start"
            dev_x = x_px + 6

        dev_val = station_dev.get(row["id"])
        if dev_val is None:
            dev_text = "(n/a)"
            dev_class = "station-dev-na"
        else:
            dev_value = round(float(dev_val), 1)
            dev_text = "(%+.1f)" % dev_value
            if dev_value > station_red_threshold:
                dev_class = "station-dev-pos"
            elif dev_value <= station_bold_blue_threshold:
                dev_class = "station-dev-neg-strong"
            else:
                dev_class = "station-dev-neg"

        dev_y = min(height - margin_bottom - 2, label_y + 14)
        lines.append(
            '<text class="%s" x="%.2f" y="%.2f" text-anchor="%s">%s</text>'
            % (dev_class, dev_x, dev_y, dev_anchor, svg_text(dev_text))
        )

    legend_x = margin_left
    legend_y = height - margin_bottom + 52
    dalr_x = legend_x + 220
    station_line_x = dalr_x + 260
    if plotted_rass:
        lines.append('<line class="rass" x1="%d" y1="%d" x2="%d" y2="%d" />' % (legend_x, legend_y, legend_x + 24, legend_y))
        lines.append('<text class="label" x="%d" y="%d">RASS @ %s</text>' % (legend_x + 30, legend_y + 4, svg_text(rass_label)))
        lines.append('<line class="dalr" x1="%d" y1="%d" x2="%d" y2="%d" />' % (dalr_x, legend_y, dalr_x + 24, legend_y))
        lines.append('<text class="label" x="%d" y="%d">%s</text>' % (dalr_x + 30, legend_y + 4, svg_text(dalr_label)))
    else:
        lines.append('<text class="label" x="%d" y="%d">RASS @ %s</text>' % (legend_x, legend_y + 4, svg_text(rass_label)))
        station_line_x = legend_x + 220
    lines.append('<line class="station-link" x1="%d" y1="%d" x2="%d" y2="%d" />' % (station_line_x, legend_y, station_line_x + 24, legend_y))
    lines.append('<text class="label" x="%d" y="%d">Station Lapse Line</text>' % (station_line_x + 30, legend_y + 4))

    list_y0 = legend_y + 34
    lines.append('<text class="legend-h" x="%d" y="%d">Stations (temperature/dew-point spread)</text>' % (legend_x, list_y0))
    lapse_info_by_station = station_lapse_rate_data(stations_all, temp_suffix, altitude_unit)

    row_y = list_y0 + 16
    for row in stations_all:
        temp_text = row["temperature_text"]
        elev_text = "elev-missing"
        if row.get("elev_m") is not None:
            elev_text = "%d%s" % (int(round(row["elev_m"])), altitude_unit)
        station_with_elev = "%s (%s) %s" % (row["name"], station_display_id(row["id"]), elev_text)

        obs_time = row.get("wind_ob_time") or row.get("temp_ob_time")
        time_text = utc_iso_to_local_hhmm(obs_time)
        lapse_label = "lapse/1000%s" % altitude_unit
        if time_text:
            prefix = "%s @ %s - %s, %s, %s " % (station_with_elev, time_text, temp_text, wind_text_for_row(row), lapse_label)
        else:
            prefix = "%s @ missing - %s, winds missing, %s " % (station_with_elev, temp_text, lapse_label)

        lapse_info = lapse_info_by_station.get(row["id"], {"kind": "missing", "items": []})
        kind = lapse_info.get("kind")
        items = lapse_info.get("items") if isinstance(lapse_info.get("items"), list) else []
        if kind != "values" or not items:
            suffix = "n/a" if kind == "na" else "missing"
            lines.append('<text class="legend-row" x="%d" y="%d">%s%s</text>' % (legend_x, row_y, svg_text(prefix), svg_text(suffix)))
        else:
            pieces = ['<text class="legend-row" x="%d" y="%d">' % (legend_x, row_y), "<tspan>%s</tspan>" % svg_text(prefix)]
            for i, item in enumerate(items):
                if not isinstance(item, dict):
                    continue
                if i > 0:
                    pieces.append("<tspan>; </tspan>")
                lapse_rate = item.get("lapse_rate")
                if not isinstance(lapse_rate, (int, float)):
                    token_text = "%s:missing" % (item.get("name") or "lower")
                    pieces.append('<tspan fill="#333333">%s</tspan>' % svg_text(token_text))
                else:
                    station_name = item.get("name") or "lower"
                    lapse_value = round(float(lapse_rate), 1)
                    lapse_text = "%+.1f" % lapse_value
                    if lapse_value > station_red_threshold:
                        pieces.append("<tspan>%s:</tspan>" % svg_text(station_name))
                        pieces.append('<tspan fill="#c62828">%s</tspan>' % svg_text(lapse_text))
                    elif lapse_value <= station_bold_blue_threshold:
                        pieces.append("<tspan>%s:</tspan>" % svg_text(station_name))
                        pieces.append('<tspan fill="#1565c0" font-weight="700">%s</tspan>' % svg_text(lapse_text))
                    else:
                        pieces.append("<tspan>%s:</tspan>" % svg_text(station_name))
                        pieces.append('<tspan fill="#1565c0">%s</tspan>' % svg_text(lapse_text))
            pieces.append("</text>")
            lines.append("".join(pieces))
        row_y += 14

    lines.append("</svg>")
    return "\n".join(lines)


def main() -> None:
    checks = {}
    filename, rass_time_utc, rass_points, rass_source = load_rass_with_fallback(checks=checks)

    stations: List[Dict] = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(fetch_station, station_id): station_id for station_id in STATIONS}
        for fut in as_completed(futures):
            stations.append(fut.result())

    order = {station: i for i, station in enumerate(STATIONS)}
    stations.sort(key=lambda r: order[r["id"]])

    # Validate against receipt time, not the run's start: slow upstream requests
    # can span a new observation without making that observation "future" data.
    now_utc = datetime.now(timezone.utc)
    for row in stations:
        update_age_and_recency(row, now_utc)

    backup_targets = [row["id"] for row in stations if row["id"] in MESOWEST_ELEV_M
                      and (row.get("temp_c") is None or not row.get("recent"))]
    if backup_targets:
        with ThreadPoolExecutor(max_workers=4) as pool:
            fallback_rows = {row["id"]: row for row in pool.map(fetch_station_backup, backup_targets)}
        stations = [merge_station_if_needed(row, fallback_rows[row["id"]])
                    if row["id"] in fallback_rows else row for row in stations]

    cwop_targets = [row["id"] for row in stations if should_try_cwop(row)]
    if cwop_targets:
        cwop_rows: Dict[str, Dict] = {}
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = {pool.submit(fetch_station_cwop, station_id): station_id for station_id in cwop_targets}
            for fut in as_completed(futures):
                cwop = fut.result()
                cwop_rows[cwop["id"]] = cwop

        for i, row in enumerate(stations):
            cwop_row = cwop_rows.get(row["id"])
            if cwop_row is not None:
                stations[i] = merge_station_if_needed(row, cwop_row)

    last_good = load_last_good_state()
    now_utc = datetime.now(timezone.utc)
    for i, row in enumerate(stations):
        cached = last_good.get(row["id"])
        if cached is not None:
            stations[i] = apply_last_good_fallback(row, cached, now_utc)

    for row in stations:
        update_age_and_recency(row, now_utc)

    stations_recent = [r for r in stations if r.get("recent") and r.get("temp_c") is not None and r.get("elev_m") is not None]

    rass_label = utc_iso_to_local_hhmm(rass_time_utc) or "missing"
    rass_available = bool(rass_points) and rass_is_available(rass_time_utc, now_utc)
    if rass_source != "live" and not rass_source.startswith("noaa-viewer") and rass_label != "missing":
        rass_label = f"{rass_label} fallback"
    if not rass_available:
        rass_label = "UNAVAILABLE"
    vor = next((r for r in stations if r["id"] == "SE068"), None)
    title_metric = build_lcl_title(vor, altitude_unit="m")
    title_imperial = build_lcl_title(vor, altitude_unit="ft")

    metric_rass = convert_rass_points_units(rass_points, unit_system="metric")
    metric_all = convert_station_rows_units(stations, unit_system="metric")
    metric_recent = [r for r in metric_all if r.get("recent") and r.get("temp_c") is not None and r.get("elev_m") is not None]

    imperial_rass = convert_rass_points_units(rass_points, unit_system="imperial")
    imperial_all = convert_station_rows_units(stations, unit_system="imperial")
    imperial_recent = [r for r in imperial_all if r.get("recent") and r.get("temp_c") is not None and r.get("elev_m") is not None]

    svg_metric = draw_svg(
        metric_rass,
        metric_recent,
        metric_all,
        title_metric,
        rass_label,
        rass_available,
        temp_unit="C",
        altitude_unit="m",
        temp_suffix="C",
        dalr_label="DALR (9.8 C/km)",
        dalr_rate_per_1000=9.8,
        y_tick_step=200,
    )
    svg_imperial = draw_svg(
        imperial_rass,
        imperial_recent,
        imperial_all,
        title_imperial,
        rass_label,
        rass_available,
        temp_unit="F",
        altitude_unit="ft",
        temp_suffix="F",
        dalr_label="DALR (5.4 F/1000 ft)",
        dalr_rate_per_1000=5.4,
        y_tick_step=500,
    )
    CHART_METRIC_PATH.write_text(svg_metric)
    CHART_IMPERIAL_PATH.write_text(svg_imperial)
    CHART_PATH.write_text(svg_metric)

    csv_lines = ["station,name,elev_m,temp_c,ob_time,age_min,provider,recent"]
    for row in stations:
        elev = "" if row.get("elev_m") is None else "%.2f" % row["elev_m"]
        temp = "" if row.get("temp_c") is None else "%.2f" % row["temp_c"]
        ob_time = row.get("temp_ob_time") or ""
        age = "" if row.get("age_min") is None else "%.1f" % row["age_min"]
        provider = row.get("provider") or ("no_temp" if not row.get("temp_ob_time") else "")
        recent = "TRUE" if row.get("recent") else "FALSE"
        csv_lines.append(
            "%s,%s,%s,%s,%s,%s,%s,%s"
            % (row["id"], row["name"], elev, temp, ob_time, age, provider, recent)
        )

    CSV_PATH.write_text("\n".join(csv_lines) + "\n")
    health = feed_health(stations, now_utc, rass_time_utc, rass_source, checks)
    print("feed_health=" + json.dumps(health, sort_keys=True))
    write_station_state(stations, now_utc, health)
    write_station_history(
        stations,
        now_utc,
        rass_filename=filename,
        rass_time_utc=rass_time_utc,
        rass_source=rass_source,
        rass_points=rass_points,
        metric_svg=svg_metric,
        imperial_svg=svg_imperial,
    )

    print("rass_file=%s" % filename)
    print("rass_source=%s" % rass_source)
    print("rass_time_utc=%s" % (rass_time_utc or "missing"))
    print("rass_available=%s" % ("true" if rass_available else "false"))
    print("title_metric=%s" % title_metric)
    print("title_imperial=%s" % title_imperial)
    print("recent_station_count=%d" % len(stations_recent))
    for row in stations:
        print(
            "%s name=%s provider=%s temp=%s dew=%s wind_time=%s recent=%s"
            % (
                row["id"],
                row["name"],
                row.get("provider") or "none",
                "" if row.get("temp_c") is None else "%.2f" % row["temp_c"],
                "" if row.get("dew_c") is None else "%.2f" % row["dew_c"],
                row.get("wind_ob_time") or "missing",
                "TRUE" if row.get("recent") else "FALSE",
            )
        )


if __name__ == "__main__":
    main()
