#!/usr/bin/env python3
"""arrfix — Bulk stale TMDB/TVDB ID resolver for Radarr & Sonarr.

Detects entries with dead/stale external IDs, resolves correct new IDs via
TMDB API, and fixes them by deleting and re-adding (the only way to change
tmdbId/tvdbId in the *arr ecosystem).
"""

import argparse
import asyncio
import json
import logging
import os
import re
import sys
import time
from dataclasses import dataclass, field, asdict
from datetime import datetime
from pathlib import Path
from typing import Optional

import requests
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class Config:
    radarr_url: str = ""
    radarr_api_key: str = ""
    sonarr_url: str = ""
    sonarr_api_key: str = ""
    tmdb_api_key: str = ""
    dry_run: bool = True
    tmdb_rate_limit: float = 0.15
    tmdb_concurrency: int = 8


@dataclass
class StaleEntry:
    entry_type: str  # "movie" or "show"
    internal_id: int
    title: str
    year: int
    path: str
    old_external_id: int  # old tmdbId or tvdbId
    new_external_id: Optional[int] = None
    original_record: dict = field(default_factory=dict)
    lookup_result: dict = field(default_factory=dict)
    status: str = "detected"  # detected | resolved | skipped | fixed | failed | rolled_back
    error: Optional[str] = None


@dataclass
class FixResult:
    title: str
    entry_type: str
    old_id: int
    new_id: Optional[int]
    action: str  # dry_run | deleted_and_readded | rollback | rollback_failed | skipped
    success: bool
    detail: str = ""

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

class PrefixFormatter(logging.Formatter):
    def format(self, record):
        prefix = getattr(record, "prefix", "")
        if prefix:
            record.msg = f"{prefix} {record.msg}"
        return super().format(record)


def setup_logging(verbose: bool = False) -> logging.Logger:
    logger = logging.getLogger("arrfix")
    logger.setLevel(logging.DEBUG if verbose else logging.INFO)
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(PrefixFormatter("%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S"))
    logger.addHandler(handler)
    return logger


def _prefix(entry_type: str, dry_run: bool = False) -> dict:
    tag = "[MOVIE]" if entry_type == "movie" else "[SHOW]"
    if dry_run:
        tag += " [DRY RUN]"
    return {"prefix": tag}

# ---------------------------------------------------------------------------
# ArrClient — synchronous Radarr / Sonarr API
# ---------------------------------------------------------------------------

class ArrClient:
    def __init__(self, base_url: str, api_key: str, app_name: str, logger: logging.Logger):
        self.session = requests.Session()
        self.session.headers["X-Api-Key"] = api_key
        self.base = f"{base_url.rstrip('/')}/api/v3"
        self.app = app_name  # "radarr" or "sonarr"
        self.log = logger

    @property
    def _ep(self) -> str:
        return "movie" if self.app == "radarr" else "series"

    def _get(self, path: str, params: dict | None = None) -> requests.Response:
        url = f"{self.base}/{path.lstrip('/')}"
        resp = self.session.get(url, params=params, timeout=30)
        resp.raise_for_status()
        return resp

    def _post(self, path: str, payload: dict) -> requests.Response:
        url = f"{self.base}/{path.lstrip('/')}"
        resp = self.session.post(url, json=payload, timeout=30)
        resp.raise_for_status()
        return resp

    def _delete(self, path: str, params: dict | None = None) -> requests.Response:
        url = f"{self.base}/{path.lstrip('/')}"
        resp = self.session.delete(url, params=params, timeout=30)
        resp.raise_for_status()
        return resp

    def get_health(self) -> list[dict]:
        return self._get("health").json()

    def get_all_entries(self) -> list[dict]:
        return self._get(self._ep).json()

    def lookup(self, external_id: int) -> Optional[dict]:
        prefix = "tmdb" if self.app == "radarr" else "tvdb"
        results = self._get(f"{self._ep}/lookup", params={"term": f"{prefix}:{external_id}"}).json()
        if isinstance(results, list) and results:
            return results[0]
        if isinstance(results, dict) and results.get("title"):
            return results
        return None

    def delete_entry(self, entry_id: int) -> bool:
        try:
            self._delete(f"{self._ep}/{entry_id}", params={
                "deleteFiles": "false",
                "addImportListExclusion": "false",
            })
            return True
        except requests.HTTPError as e:
            self.log.error("DELETE %s/%s failed: %s", self._ep, entry_id, e)
            return False

    def add_entry(self, payload: dict) -> Optional[dict]:
        try:
            resp = self._post(self._ep, payload)
            return resp.json()
        except requests.HTTPError as e:
            self.log.error("POST %s failed: %s — %s", self._ep, e, e.response.text if e.response else "")
            return None

    def refresh(self, entry_id: int) -> None:
        cmd_name = "RefreshMovie" if self.app == "radarr" else "RefreshSeries"
        id_key = "movieIds" if self.app == "radarr" else "seriesIds"
        try:
            self._post("command", {"name": cmd_name, id_key: [entry_id]})
        except requests.HTTPError as e:
            self.log.warning("Refresh command failed for %s %s: %s", self._ep, entry_id, e)

# ---------------------------------------------------------------------------
# TMDBClient — sync for resolve, async for thorough validation
# ---------------------------------------------------------------------------

class TMDBClient:
    def __init__(self, api_key: str, rate_limit: float = 0.15, logger: logging.Logger | None = None):
        self.api_key = api_key
        self.base = "https://api.themoviedb.org/3"
        self.rate_limit = rate_limit
        self._last_req = 0.0
        self.log = logger or logging.getLogger("arrfix")

    def _rate_wait(self):
        elapsed = time.monotonic() - self._last_req
        if elapsed < self.rate_limit:
            time.sleep(self.rate_limit - elapsed)
        self._last_req = time.monotonic()

    def _get(self, path: str, params: dict | None = None) -> requests.Response:
        self._rate_wait()
        p = {"api_key": self.api_key}
        if params:
            p.update(params)
        resp = requests.get(f"{self.base}/{path.lstrip('/')}", params=p, timeout=15)
        return resp

    # --- sync search / lookup ---

    def search_movie(self, title: str, year: Optional[int] = None) -> list[dict]:
        params = {"query": title}
        if year:
            params["year"] = str(year)
        resp = self._get("search/movie", params)
        if resp.status_code != 200:
            return []
        return resp.json().get("results", [])

    def search_tv(self, title: str, year: Optional[int] = None) -> list[dict]:
        params = {"query": title}
        if year:
            params["first_air_date_year"] = str(year)
        resp = self._get("search/tv", params)
        if resp.status_code != 200:
            return []
        return resp.json().get("results", [])

    def get_tv_external_ids(self, tmdb_id: int) -> dict:
        resp = self._get(f"tv/{tmdb_id}/external_ids")
        if resp.status_code != 200:
            return {}
        return resp.json()

    def check_movie_exists(self, tmdb_id: int) -> bool:
        resp = self._get(f"movie/{tmdb_id}")
        return resp.status_code == 200

    def check_tv_by_tvdb(self, tvdb_id: int) -> bool:
        resp = self._get(f"find/{tvdb_id}", params={"external_source": "tvdb_id"})
        if resp.status_code != 200:
            return False
        data = resp.json()
        return bool(data.get("tv_results"))

    # --- async validation for --thorough ---

    async def async_validate_entries(
        self,
        entries: list[dict],
        entry_type: str,
        concurrency: int = 8,
    ) -> list[StaleEntry]:
        import aiohttp

        semaphore = asyncio.Semaphore(concurrency)
        rate_lock = asyncio.Lock()
        last_req = [0.0]
        stale: list[StaleEntry] = []

        async def rate_wait():
            async with rate_lock:
                elapsed = asyncio.get_event_loop().time() - last_req[0]
                if elapsed < self.rate_limit:
                    await asyncio.sleep(self.rate_limit - elapsed)
                last_req[0] = asyncio.get_event_loop().time()

        async def validate_one(session: aiohttp.ClientSession, entry: dict) -> Optional[StaleEntry]:
            async with semaphore:
                await rate_wait()
                try:
                    if entry_type == "movie":
                        tmdb_id = entry.get("tmdbId", 0)
                        if not tmdb_id:
                            return None
                        url = f"{self.base}/movie/{tmdb_id}?api_key={self.api_key}"
                        async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                            if resp.status == 429:
                                retry_after = float(resp.headers.get("Retry-After", "2"))
                                await asyncio.sleep(retry_after)
                                async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp2:
                                    if resp2.status == 404:
                                        return _entry_from_record(entry, entry_type, tmdb_id)
                            elif resp.status == 404:
                                return _entry_from_record(entry, entry_type, tmdb_id)
                    else:
                        tvdb_id = entry.get("tvdbId", 0)
                        if not tvdb_id:
                            return None
                        url = f"{self.base}/find/{tvdb_id}?api_key={self.api_key}&external_source=tvdb_id"
                        async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                            if resp.status == 429:
                                retry_after = float(resp.headers.get("Retry-After", "2"))
                                await asyncio.sleep(retry_after)
                                async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp2:
                                    if resp2.status == 200:
                                        data = await resp2.json()
                                        if not data.get("tv_results"):
                                            return _entry_from_record(entry, entry_type, tvdb_id)
                            elif resp.status == 200:
                                data = await resp.json()
                                if not data.get("tv_results"):
                                    return _entry_from_record(entry, entry_type, tvdb_id)
                except Exception as e:
                    self.log.debug("Async validation error for %s: %s", entry.get("title", "?"), e)
                return None

        async with aiohttp.ClientSession() as session:
            tasks = [validate_one(session, e) for e in entries]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for r in results:
                if isinstance(r, StaleEntry):
                    stale.append(r)

        return stale


def _entry_from_record(record: dict, entry_type: str, old_ext_id: int) -> StaleEntry:
    return StaleEntry(
        entry_type=entry_type,
        internal_id=record.get("id", 0),
        title=record.get("title", ""),
        year=record.get("year", 0),
        path=record.get("path", ""),
        old_external_id=old_ext_id,
        original_record=record,
    )

# ---------------------------------------------------------------------------
# Detection
# ---------------------------------------------------------------------------

_HEALTH_MOVIE_RE = re.compile(
    r"(?:Movie\s+)?(.+?)(?:\s+\(tmdbId:\s*(\d+)\))?\s+(?:was not found on|has been removed from)\s+TMDb",
    re.IGNORECASE,
)
_HEALTH_SERIES_RE = re.compile(
    r"(?:Series\s+)?(.+?)(?:\s+\(tvdbId:\s*(\d+)\))?\s+(?:was not found on|has been removed from)\s+(?:TVDB|TheTVDB|TVDb)",
    re.IGNORECASE,
)


def detect_stale_from_health(
    radarr: Optional[ArrClient],
    sonarr: Optional[ArrClient],
    logger: logging.Logger,
) -> list[StaleEntry]:
    stale: list[StaleEntry] = []

    if radarr:
        try:
            health = radarr.get_health()
            all_movies = None
            for item in health:
                msg = item.get("message", "")
                source = item.get("source", "")
                m = _HEALTH_MOVIE_RE.search(msg)
                if m or "RemovedMovieCheck" in source or "removed from TMDb" in msg.lower():
                    if all_movies is None:
                        all_movies = radarr.get_all_entries()
                    matched = _match_health_to_entries(msg, m, all_movies, "movie")
                    stale.extend(matched)
            if stale:
                logger.info("Found %d stale movie(s) from Radarr health checks", len([s for s in stale if s.entry_type == "movie"]))
        except Exception as e:
            logger.error("Failed to query Radarr health: %s", e)

    if sonarr:
        show_count_before = len(stale)
        try:
            health = sonarr.get_health()
            all_series = None
            for item in health:
                msg = item.get("message", "")
                source = item.get("source", "")
                m = _HEALTH_SERIES_RE.search(msg)
                if m or "RemovedSeriesCheck" in source or "removed from tvdb" in msg.lower():
                    if all_series is None:
                        all_series = sonarr.get_all_entries()
                    matched = _match_health_to_entries(msg, m, all_series, "show")
                    stale.extend(matched)
            new_shows = len(stale) - show_count_before
            if new_shows:
                logger.info("Found %d stale show(s) from Sonarr health checks", new_shows)
        except Exception as e:
            logger.error("Failed to query Sonarr health: %s", e)

    return stale


def _match_health_to_entries(
    msg: str,
    regex_match: Optional[re.Match],
    all_entries: list[dict],
    entry_type: str,
) -> list[StaleEntry]:
    results: list[StaleEntry] = []
    id_key = "tmdbId" if entry_type == "movie" else "tvdbId"

    # Try to match by extracted ID first
    if regex_match and regex_match.group(2):
        ext_id = int(regex_match.group(2))
        for e in all_entries:
            if e.get(id_key) == ext_id:
                results.append(_entry_from_record(e, entry_type, ext_id))
                return results

    # Try to match by title extracted from regex
    if regex_match and regex_match.group(1):
        title_fragment = regex_match.group(1).strip()
        for e in all_entries:
            if e.get("title", "").lower() == title_fragment.lower():
                results.append(_entry_from_record(e, entry_type, e.get(id_key, 0)))
                return results

    # Fallback: check if health message contains any entry title
    msg_lower = msg.lower()
    for e in all_entries:
        title = e.get("title", "")
        if title and title.lower() in msg_lower:
            results.append(_entry_from_record(e, entry_type, e.get(id_key, 0)))

    return results


def detect_stale_thorough(
    radarr: Optional[ArrClient],
    sonarr: Optional[ArrClient],
    tmdb: TMDBClient,
    concurrency: int,
    logger: logging.Logger,
) -> list[StaleEntry]:
    stale: list[StaleEntry] = []

    if radarr:
        logger.info("Fetching all movies from Radarr for thorough validation...")
        movies = radarr.get_all_entries()
        logger.info("Validating %d movies against TMDB (async, concurrency=%d)...", len(movies), concurrency)
        stale_movies = asyncio.run(tmdb.async_validate_entries(movies, "movie", concurrency))
        logger.info("Found %d stale movie(s)", len(stale_movies))
        stale.extend(stale_movies)

    if sonarr:
        logger.info("Fetching all series from Sonarr for thorough validation...")
        series = sonarr.get_all_entries()
        logger.info("Validating %d series against TMDB (async, concurrency=%d)...", len(series), concurrency)
        stale_series = asyncio.run(tmdb.async_validate_entries(series, "show", concurrency))
        logger.info("Found %d stale show(s)", len(stale_series))
        stale.extend(stale_series)

    return stale


def detect_stale_from_file(
    input_file: str,
    radarr: Optional[ArrClient],
    sonarr: Optional[ArrClient],
    logger: logging.Logger,
) -> list[StaleEntry]:
    stale: list[StaleEntry] = []
    paths = [line.strip() for line in Path(input_file).read_text().splitlines() if line.strip()]
    logger.info("Read %d folder path(s) from %s", len(paths), input_file)

    all_movies = radarr.get_all_entries() if radarr else []
    all_series = sonarr.get_all_entries() if sonarr else []

    movie_by_path = {m["path"].rstrip("/"): m for m in all_movies if m.get("path")}
    series_by_path = {s["path"].rstrip("/"): s for s in all_series if s.get("path")}

    for p in paths:
        p_clean = p.rstrip("/")
        if p_clean in movie_by_path:
            rec = movie_by_path[p_clean]
            stale.append(_entry_from_record(rec, "movie", rec.get("tmdbId", 0)))
        elif p_clean in series_by_path:
            rec = series_by_path[p_clean]
            stale.append(_entry_from_record(rec, "show", rec.get("tvdbId", 0)))
        else:
            logger.warning("[SKIP] Path not found in Radarr/Sonarr: %s", p)

    return stale

# ---------------------------------------------------------------------------
# Folder name parsing (fallback for TMDB search)
# ---------------------------------------------------------------------------

_FOLDER_YEAR_RE = re.compile(r"^(.+?)\s*[\(\[]?(\d{4})[\)\]]?\s*$")
_TMDB_TAG_RE = re.compile(r"\{(?:tmdb|tvdb|imdb)-\d+\}", re.IGNORECASE)


def parse_title_year_from_path(folder_path: str) -> tuple[str, Optional[int]]:
    name = Path(folder_path).name
    name = _TMDB_TAG_RE.sub("", name).strip()
    name = name.replace(".", " ").strip()
    m = _FOLDER_YEAR_RE.match(name)
    if m:
        return m.group(1).strip(), int(m.group(2))
    return name, None

# ---------------------------------------------------------------------------
# Resolution — find new correct IDs via TMDB
# ---------------------------------------------------------------------------

def resolve_new_id(entry: StaleEntry, tmdb: TMDBClient, logger: logging.Logger) -> StaleEntry:
    pf = _prefix(entry.entry_type)

    if entry.entry_type == "movie":
        new_id = _resolve_movie(entry, tmdb, logger)
    else:
        new_id = _resolve_show(entry, tmdb, logger)

    if new_id:
        entry.new_external_id = new_id
        entry.status = "resolved"
        id_label = "tmdbId" if entry.entry_type == "movie" else "tvdbId"
        logger.info("%s %s (%d) — %s %d → %d",
                     pf["prefix"], entry.title, entry.year, id_label, entry.old_external_id, new_id)
    else:
        entry.status = "skipped"
        entry.error = "No TMDB match found"
        logger.warning("%s %s (%d) — no TMDB match found, skipping",
                        pf["prefix"], entry.title, entry.year)

    return entry


def _resolve_movie(entry: StaleEntry, tmdb: TMDBClient, logger: logging.Logger) -> Optional[int]:
    title = entry.title
    year = entry.year if entry.year else None

    results = tmdb.search_movie(title, year)
    if not results and year:
        results = tmdb.search_movie(title)
    if not results and entry.path:
        parsed_title, parsed_year = parse_title_year_from_path(entry.path)
        if parsed_title != title:
            results = tmdb.search_movie(parsed_title, parsed_year)
            if not results and parsed_year:
                results = tmdb.search_movie(parsed_title)
    if results:
        return results[0].get("id")
    return None


def _resolve_show(entry: StaleEntry, tmdb: TMDBClient, logger: logging.Logger) -> Optional[int]:
    title = entry.title
    year = entry.year if entry.year else None

    results = tmdb.search_tv(title, year)
    if not results and year:
        results = tmdb.search_tv(title)
    if not results and entry.path:
        parsed_title, parsed_year = parse_title_year_from_path(entry.path)
        if parsed_title != title:
            results = tmdb.search_tv(parsed_title, parsed_year)
            if not results and parsed_year:
                results = tmdb.search_tv(parsed_title)

    if not results:
        return None

    tmdb_id = results[0].get("id")
    ext_ids = tmdb.get_tv_external_ids(tmdb_id)
    tvdb_id = ext_ids.get("tvdb_id")
    if tvdb_id:
        return tvdb_id

    logger.warning("[SHOW] %s — found TMDB match (id=%d) but no TVDB ID in external_ids", entry.title, tmdb_id)
    return None

# ---------------------------------------------------------------------------
# Build add payload
# ---------------------------------------------------------------------------

_MOVIE_PRESERVE_KEYS = [
    "path", "qualityProfileId", "monitored", "minimumAvailability",
    "tags", "rootFolderPath",
]
_SERIES_PRESERVE_KEYS = [
    "path", "qualityProfileId", "monitored", "tags", "rootFolderPath",
    "seasonFolder", "seasons", "seriesType", "monitorNewItems",
]


def build_add_payload(entry: StaleEntry, arr_client: ArrClient, logger: logging.Logger) -> Optional[dict]:
    lookup = arr_client.lookup(entry.new_external_id)
    if not lookup:
        logger.error("Lookup failed for new ID %d (%s)", entry.new_external_id, entry.title)
        return None

    entry.lookup_result = lookup
    payload = dict(lookup)

    preserve_keys = _MOVIE_PRESERVE_KEYS if entry.entry_type == "movie" else _SERIES_PRESERVE_KEYS
    for key in preserve_keys:
        if key in entry.original_record:
            payload[key] = entry.original_record[key]

    payload.pop("id", None)

    if entry.entry_type == "movie":
        payload["addOptions"] = {"searchForMovie": False}
    else:
        payload["addOptions"] = {"searchForMissingEpisodes": False, "searchForCutoffUnmetEpisodes": False}

    return payload

# ---------------------------------------------------------------------------
# Fix — delete + re-add
# ---------------------------------------------------------------------------

def fix_entry(
    entry: StaleEntry,
    arr_client: ArrClient,
    config: Config,
    logger: logging.Logger,
) -> FixResult:
    pf = _prefix(entry.entry_type, config.dry_run)
    id_label = "tmdbId" if entry.entry_type == "movie" else "tvdbId"

    if entry.new_external_id == entry.old_external_id:
        logger.info("%s %s — new ID matches old ID (%d), skipping", pf["prefix"], entry.title, entry.old_external_id)
        return FixResult(entry.title, entry.entry_type, entry.old_external_id, entry.new_external_id, "skipped", True, "IDs match")

    if config.dry_run:
        logger.info("%s %s — would change %s %d → %d",
                     pf["prefix"], entry.title, id_label, entry.old_external_id, entry.new_external_id)
        return FixResult(entry.title, entry.entry_type, entry.old_external_id, entry.new_external_id, "dry_run", True)

    # Build payload before deleting
    payload = build_add_payload(entry, arr_client, logger)
    if not payload:
        return FixResult(entry.title, entry.entry_type, entry.old_external_id, entry.new_external_id, "failed", False, "Lookup failed")

    # DELETE
    logger.info("[%s] Deleting %s (internal id=%d)...",
                "MOVIE" if entry.entry_type == "movie" else "SHOW", entry.title, entry.internal_id)
    if not arr_client.delete_entry(entry.internal_id):
        return FixResult(entry.title, entry.entry_type, entry.old_external_id, entry.new_external_id, "failed", False, "Delete failed")

    # POST (re-add)
    logger.info("[%s] Re-adding %s with %s=%d...",
                "MOVIE" if entry.entry_type == "movie" else "SHOW", entry.title, id_label, entry.new_external_id)
    new_record = arr_client.add_entry(payload)
    if not new_record:
        # ROLLBACK: try to re-add with original data
        logger.error("[ERROR] Re-add FAILED for %s! Attempting rollback...", entry.title)
        rollback_payload = dict(entry.original_record)
        rollback_payload.pop("id", None)
        if entry.entry_type == "movie":
            rollback_payload["addOptions"] = {"searchForMovie": False}
        else:
            rollback_payload["addOptions"] = {"searchForMissingEpisodes": False, "searchForCutoffUnmetEpisodes": False}

        rollback_result = arr_client.add_entry(rollback_payload)
        if rollback_result:
            logger.warning("[ROLLBACK] Successfully restored %s with original %s=%d",
                           entry.title, id_label, entry.old_external_id)
            return FixResult(entry.title, entry.entry_type, entry.old_external_id, entry.new_external_id,
                             "rollback", False, "Re-add failed, rolled back to original")
        else:
            logger.critical("[ROLLBACK FAILED] Could not restore %s! Manual intervention required. Path: %s",
                            entry.title, entry.path)
            return FixResult(entry.title, entry.entry_type, entry.old_external_id, entry.new_external_id,
                             "rollback_failed", False, f"CRITICAL: entry deleted but re-add and rollback both failed. Path: {entry.path}")

    # Refresh metadata
    new_id = new_record.get("id", 0)
    arr_client.refresh(new_id)
    logger.info("[UPDATED] %s — %s %d → %d (new internal id=%d)",
                entry.title, id_label, entry.old_external_id, entry.new_external_id, new_id)

    return FixResult(entry.title, entry.entry_type, entry.old_external_id, entry.new_external_id,
                     "deleted_and_readded", True)


def fix_all(
    entries: list[StaleEntry],
    radarr: Optional[ArrClient],
    sonarr: Optional[ArrClient],
    config: Config,
    logger: logging.Logger,
    interactive: bool = False,
) -> list[FixResult]:
    results: list[FixResult] = []
    resolved = [e for e in entries if e.status == "resolved"]

    if not resolved:
        logger.info("No resolved entries to fix.")
        return results

    if interactive and not config.dry_run:
        print(f"\n{'='*70}")
        print(f"  Ready to fix {len(resolved)} entries")
        print(f"{'='*70}")
        id_label_m = "tmdbId"
        id_label_s = "tvdbId"
        for i, e in enumerate(resolved, 1):
            id_label = id_label_m if e.entry_type == "movie" else id_label_s
            print(f"  {i}. [{e.entry_type.upper()}] {e.title} ({e.year}) — {id_label} {e.old_external_id} → {e.new_external_id}")
        print(f"{'='*70}\n")

    for entry in resolved:
        client = radarr if entry.entry_type == "movie" else sonarr
        if not client:
            logger.error("No client for %s entry %s", entry.entry_type, entry.title)
            continue

        if interactive and not config.dry_run:
            id_label = "tmdbId" if entry.entry_type == "movie" else "tvdbId"
            answer = input(f"  Fix {entry.title} ({id_label} {entry.old_external_id} → {entry.new_external_id})? [Y/n/s(kip all)] ").strip().lower()
            if answer == "s":
                logger.info("Skipping all remaining entries.")
                break
            if answer == "n":
                results.append(FixResult(entry.title, entry.entry_type, entry.old_external_id, entry.new_external_id, "skipped", True, "User skipped"))
                continue

        result = fix_entry(entry, client, config, logger)
        results.append(result)

    return results

# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------

def write_results(results: list[FixResult], dry_run: bool, output_dir: str = ".") -> str:
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    path = Path(output_dir) / f"arrfix_results_{ts}.json"

    summary = {"total": len(results), "fixed": 0, "failed": 0, "skipped": 0, "rolled_back": 0, "dry_run": 0}
    for r in results:
        if r.action == "deleted_and_readded":
            summary["fixed"] += 1
        elif r.action == "dry_run":
            summary["dry_run"] += 1
        elif r.action in ("rollback", "rollback_failed"):
            summary["rolled_back"] += 1
        elif r.action == "skipped":
            summary["skipped"] += 1
        else:
            summary["failed"] += 1

    report = {
        "run_timestamp": datetime.now().isoformat(),
        "dry_run": dry_run,
        "summary": summary,
        "entries": [asdict(r) for r in results],
    }

    path.write_text(json.dumps(report, indent=2))
    return str(path)

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="arrfix",
        description="Resolve stale TMDB/TVDB IDs in Radarr & Sonarr",
    )
    p.add_argument("--thorough", action="store_true",
                   help="Validate ALL entries against TMDB (async, slower but catches everything)")
    p.add_argument("--radarr-only", action="store_true", help="Process only Radarr (movies)")
    p.add_argument("--sonarr-only", action="store_true", help="Process only Sonarr (shows)")
    p.add_argument("--input-file", type=str, default=None,
                   help="Text file with folder paths to check (one per line)")
    p.add_argument("--interactive", action="store_true",
                   help="Prompt for confirmation before each fix")
    p.add_argument("--no-dry-run", action="store_true",
                   help="Actually execute changes (default is dry run)")
    p.add_argument("--verbose", action="store_true", help="Debug-level logging")
    p.add_argument("--output-dir", type=str, default=".",
                   help="Directory for results JSON (default: current dir)")
    return p.parse_args()


def load_config(args: argparse.Namespace) -> Config:
    env_path = Path(__file__).parent / ".env"
    if env_path.exists():
        load_dotenv(env_path)

    return Config(
        radarr_url=os.getenv("RADARR_URL", "http://localhost:7878"),
        radarr_api_key=os.getenv("RADARR_API_KEY", ""),
        sonarr_url=os.getenv("SONARR_URL", "http://localhost:8989"),
        sonarr_api_key=os.getenv("SONARR_API_KEY", ""),
        tmdb_api_key=os.getenv("TMDB_API_KEY", ""),
        dry_run=not args.no_dry_run,
        tmdb_rate_limit=float(os.getenv("TMDB_RATE_LIMIT", "0.15")),
        tmdb_concurrency=int(os.getenv("TMDB_CONCURRENCY", "8")),
    )


def main() -> None:
    args = parse_args()
    config = load_config(args)
    logger = setup_logging(args.verbose)

    if not config.tmdb_api_key:
        logger.error("TMDB_API_KEY is required. Set it in .env or environment.")
        sys.exit(1)

    # Initialize clients
    radarr = None
    sonarr = None

    if not args.sonarr_only and config.radarr_api_key:
        radarr = ArrClient(config.radarr_url, config.radarr_api_key, "radarr", logger)
        logger.info("Radarr client initialized: %s", config.radarr_url)
    elif not args.sonarr_only:
        logger.warning("RADARR_API_KEY not set, skipping Radarr")

    if not args.radarr_only and config.sonarr_api_key:
        sonarr = ArrClient(config.sonarr_url, config.sonarr_api_key, "sonarr", logger)
        logger.info("Sonarr client initialized: %s", config.sonarr_url)
    elif not args.radarr_only:
        logger.warning("SONARR_API_KEY not set, skipping Sonarr")

    if not radarr and not sonarr:
        logger.error("No Radarr or Sonarr clients available. Check API keys and flags.")
        sys.exit(1)

    tmdb = TMDBClient(config.tmdb_api_key, config.tmdb_rate_limit, logger)

    if config.dry_run:
        logger.info("=== DRY RUN MODE (use --no-dry-run to execute changes) ===")

    # Step 1: Detection
    logger.info("--- Step 1: Detecting stale entries ---")
    if args.input_file:
        stale = detect_stale_from_file(args.input_file, radarr, sonarr, logger)
    elif args.thorough:
        stale = detect_stale_thorough(radarr, sonarr, tmdb, config.tmdb_concurrency, logger)
    else:
        stale = detect_stale_from_health(radarr, sonarr, logger)

    if not stale:
        logger.info("No stale entries detected. Everything looks good!")
        sys.exit(0)

    logger.info("Detected %d stale entry/entries total", len(stale))

    # Step 2: Resolution
    logger.info("--- Step 2: Resolving new IDs via TMDB ---")
    for entry in stale:
        resolve_new_id(entry, tmdb, logger)

    resolved_count = sum(1 for e in stale if e.status == "resolved")
    skipped_count = sum(1 for e in stale if e.status == "skipped")
    logger.info("Resolved: %d, Unresolved (skipped): %d", resolved_count, skipped_count)

    if not resolved_count:
        logger.info("No entries could be resolved. Nothing to fix.")
        sys.exit(0)

    # Step 3: Fix
    logger.info("--- Step 3: Fixing entries ---")
    results = fix_all(stale, radarr, sonarr, config, logger, args.interactive)

    # Step 4: Report
    if results:
        report_path = write_results(results, config.dry_run, args.output_dir)
        logger.info("Results written to %s", report_path)

    # Summary
    fixed = sum(1 for r in results if r.action == "deleted_and_readded")
    failed = sum(1 for r in results if not r.success)
    dry = sum(1 for r in results if r.action == "dry_run")
    skipped_fix = sum(1 for r in results if r.action == "skipped")

    print(f"\n{'='*50}")
    print(f"  arrfix complete")
    print(f"  Detected: {len(stale)} | Resolved: {resolved_count} | Fixed: {fixed} | Dry run: {dry} | Skipped: {skipped_fix} | Failed: {failed}")
    if failed:
        print(f"  ⚠ {failed} failure(s) — check logs and results file")
    print(f"{'='*50}")


if __name__ == "__main__":
    main()
