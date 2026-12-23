# SB Live Lapse

This repo currently publishes the chart through GitHub Pages via [`.github/workflows/refresh.yml`](.github/workflows/refresh.yml). That path stays in place until the DigitalOcean droplet is live and you are happy with the cutover.

The DigitalOcean deployment assets live under [`deploy/digitalocean/`](deploy/digitalocean). They add a separate, timer-driven hosting path:

- the existing GitHub Pages workflow keeps publishing as best it can
- a droplet can refresh locally every 5 minutes with `systemd`
- a separate GitHub Actions workflow can manually deploy to the droplet before auto-deploy is enabled

The new droplet workflow is intentionally conservative by default. Manual droplet deploys work once you add the droplet secrets, and automatic deploys on push only start after you set the repository variable `DO_DEPLOY_ENABLED=true`.

## Feed health

Each five-minute refresh reports the selected source, status and observation
time in `station_state.json` under `feeds`. The droplet also publishes this
summary at [healthz.json](https://sb-live-lapse.com/healthz.json). Check
`published_at` first because the file only changes on a successful publish.
The `healthy` flag is true when all eight temperature feeds are current, including
successful live fallbacks. `feeds.problems` lists delayed, cached or unavailable
feeds. `feeds.rass.checks` records the NOAA routes tried and their outcomes.

## Santa Barbara RASS

If NOAA's [hourly download directory](https://downloads.psl.noaa.gov/psd2/data/realtime/Radar449/WwTemp/sba/)
fails, contains invalid reports, or falls more than 90 minutes behind, the refresh
reads the [NOAA viewer](https://psl.noaa.gov/data/obs/datadisplay/ViewDataType.php?DataTypeID=58&SiteID=sba&DataSourceID=%25)
for the same SBA 449 MHz temperature data. The viewer groups profiles by UTC
day. The refresh also checks yesterday when the six-hour window spans midnight
and today has no usable profile. It caches only the selected observation.

If both routes fail or lag, the refresh checks NOAA's SBA product catalog
for a changed numeric ID for the 449 MHz Weber Wuertz temperature product
and tries the alternate NOAA viewer hostname. Both viewers can share outages.
Only completed SBA RASS reports with valid temperature levels qualify.
The refresh keeps the newest usable reading, including local cache and
timestamped history. The chart hides profiles older than six hours and
continues publishing surface stations even if there is no RASS history.

## Station feeds

MADIS remains primary for all seven stations. Until the [MesoWest sunset](https://mesowest.utah.edu/notice.html)
(December 31, 2026, before midnight UTC), the refresh still tries the existing
MesoWest observation tables on a MADIS miss. Starting January 1 UTC, it skips
those tables entirely, including if they remain accessible but frozen.

After a miss, the refresh tries the [NWS latest observation](https://api.weather.gov/stations/KSBA/observations/latest)
for that exact station. It requires matching station identifiers, UTC time
within the last hour, Celsius temperature and a `V` quality flag. Wind speeds
in km/h are converted to m/s.

For Montecito (`MTIC1`) and San Marcos Pass (`MPWC1`), the free [Iowa
Environmental Mesonet](https://mesonet.agron.iastate.edu/api/) current-observation
service also provides the exact stations in `CA_DCP`. For the airport (`KSBA`),
IEM provides `SBA` in `CA_ASOS`. Both NWS and IEM are tried on these three
stations when the earlier sources miss; the newest valid actual observation
wins (NWS wins a timestamp tie). IEM readings require exact source station and
network, a UTC timestamp within 60 minutes, and finite, bounded measurements
with explicit Fahrenheit and knot field names; no inferred or forecast
observations are substituted. IEM does not expose NWS's per-value quality flag
on this endpoint; gust, dew point or wind values may be missing, and the
existing last-good cache policy remains in effect.

The four Edison stations (783SE, SE068, SE234, 421SE) are covered by MADIS and
NWS but not these IEM networks. **Those two NOAA services can share an upstream
distribution outage**, so this migration does not establish a fully independent
Edison fallback. Do not silently substitute a nearby station or charge for
access. If adding Synoptic's authenticated API, confirm station coverage, cost,
terms for the public chart and downloadable JSON, and keep the token out of
public provenance, logs and state/history. The free interactive Viewer is not
an unattended API license; see [Synoptic's transition notice](https://synopticdata.com/mesowest-users/).

On September 19, 2026, MADIS returned empty mesonets for the five RAWS/SCE
stations above. The NWS observation API was also stuck at 12:06–12:50 UTC,
while direct MesoWest tables contained observations at 14:47–15:06 UTC. This was
an upstream distribution outage, not five failed station instruments. A wider
MADIS time window and disabling its QC filter did not recover the observations.

The MesoWest parser checks station identity, UTC dates, explicit Celsius and m/s
column headings, finite physical bounds, and the same 0–60 minute freshness
limit as MADIS. It reads dated observation rows rather than the summary table
(which can contain older values), handles UTC midnight, and keeps wind/dewpoint
with the selected temperature report. RAWS sensor-height prefixes and missing
optional fields are supported. Compass winds are converted to degrees at the
table's 22.5-degree resolution. Existing MADIS station elevations are retained
because the observation tables omit elevation. Sources and original timestamps
are recorded in state/history and survive the last-good cache.

Malformed, stale, empty, or unavailable sources are logged and isolated to that
station. Regression fixtures in `tests/fixtures/` contain the header and first
three observations captured from each fallback station on September 19.
The MesoWest parser and its regression fixtures are retained for the
pre-sunset period and historical compatibility; the network request stops
at the UTC cutoff.

### La Cumbre

La Cumbre uses **`783SE`**, SCE La Cumbre Peak, in MADIS and MesoWest.
The [MesoWest station listing](https://mesowest.utah.edu/cgi-bin/droman/nearby_stns.cgi?stn=467SE)
reports an elevation of **3811 ft (1161.5928 m)**, used for chart placement and
lapse-rate calculations. The previous station was `KC6OYN` (displayed as
`KC60YN`, MADIS ID `AV377`).

On October 2, 2026, the MADIS query for `783SE` returned an empty mesonet while
the [MesoWest observation table](https://mesowest.utah.edu/cgi-bin/droman/meso_table_mesodyn.cgi?stn=783SE&unit=1&time=GMT&past=0&order=1)
contained observations. The fallback uses the same freshness, identity, units,
and physical-bounds checks as the other SCE stations. Its regression fixture
contains the header and first three observations captured that day.

New state and history use `783SE`. Cached readings from `KC6OYN` are excluded
from the current station cache, and older history keeps its original station
identity and elevation when charts are rebuilt. The legacy CWOP parser and
metadata remain available for historical compatibility and regression checks.

If all three feeds fail, last-good readings for the same station can be retained for
up to 90 minutes; only observations aged 0–60 minutes are plotted as recent.
`provider` and `temp_source` retain the original service, station ID, HTTPS URL,
and observation time through the cache.

On December 23, 2026, the published droplet history contained 575 five-minute
snapshots spanning roughly 48 hours. Of 4,025 station-snapshot entries, 574
used live MesoWest and another 154 had cached MesoWest provenance (18.1%
combined; these are repeated snapshots, not distinct observations). The
replacement was checked against live NWS and IEM data: NWS supplied valid
current temperatures for the four Edison stations and IEM supplied the two
RAWS stations and the airport. These are point-in-time results, not proof of
future uptime.

Run the feed regression checks with `python3 -m unittest discover -s tests -v`.
The post-sunset end-to-end test forces MADIS to return no observations,
verifies MesoWest is never called, checks all seven source identities in the
published JSON, and verifies seven stations appear in both chart layouts.
