# arrfix

Bulk stale TMDB/TVDB ID resolver for Radarr & Sonarr.

TMDB and TVDB occasionally change, merge, or delete IDs. When this happens, Radarr/Sonarr entries go stale — they stop receiving metadata updates and show health warnings. Since external IDs can't be edited via the API, the only fix is to delete the entry (keeping files on disk) and re-add it with the correct ID. arrfix automates this.

## Requirements

- Python 3.10+
- Radarr and/or Sonarr (v3 API)
- TMDB API key ([get one here](https://www.themoviedb.org/settings/api))

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env
```

Edit `.env` with your API keys:

```
RADARR_URL=http://localhost:7878
RADARR_API_KEY=your_radarr_api_key
SONARR_URL=http://localhost:8989
SONARR_API_KEY=your_sonarr_api_key
TMDB_API_KEY=your_tmdb_v3_api_key
```

## Usage

### Dry run (default — no changes made)

```bash
python arrfix.py
```

Queries the Radarr/Sonarr health API for entries flagged as "removed from TMDb/TVDB", resolves new IDs via TMDB search, and shows what would change.

### Actually fix entries

```bash
python arrfix.py --no-dry-run
```

### Interactive mode (confirm each fix)

```bash
python arrfix.py --no-dry-run --interactive
```

Prompts `Y/n/s` before each entry (s = skip all remaining).

### Thorough mode (validate entire library)

```bash
python arrfix.py --thorough
```

Instead of relying on health warnings, checks every entry in your library against TMDB using async requests. Slower but catches everything, including IDs that were merged or changed without being fully deleted. Concurrency is controlled by `TMDB_CONCURRENCY` in `.env` (default: 8).

### Scope to Radarr or Sonarr only

```bash
python arrfix.py --radarr-only
python arrfix.py --sonarr-only
```

### Input from file

```bash
python arrfix.py --input-file paths.txt
```

Where `paths.txt` contains one folder path per line. Each path is matched against existing Radarr/Sonarr entries.

### Other flags

| Flag | Description |
|---|---|
| `--verbose` | Debug-level logging |
| `--output-dir DIR` | Where to write the results JSON (default: current directory) |

## How it works

1. **Detect** — finds stale entries via health API (default), async TMDB validation (`--thorough`), or file input (`--input-file`)
2. **Resolve** — searches TMDB by title + year to find the correct current ID. For shows, fetches the TVDB ID from TMDB's external IDs endpoint. Retries without year if no match; falls back to parsing title/year from the folder path.
3. **Fix** — for each resolved entry:
   - Saves the original config (path, quality profile, tags, monitored status, etc.)
   - Deletes the old entry (`deleteFiles=false` — media stays on disk)
   - Looks up the new ID via the arr's lookup endpoint
   - Re-adds with the new ID, preserving all original settings
   - Triggers a metadata refresh
   - If re-add fails, attempts rollback by re-adding with the original ID

## Output

Results are written to `arrfix_results_YYYYMMDD_HHMMSS.json` with a summary and per-entry details:

```json
{
  "summary": {
    "total": 5,
    "fixed": 3,
    "failed": 0,
    "skipped": 1,
    "rolled_back": 0,
    "dry_run": 1
  }
}
```

## Configuration reference

All settings go in `.env` in the arrfix directory:

| Variable | Default | Description |
|---|---|---|
| `RADARR_URL` | `http://localhost:7878` | Radarr base URL |
| `RADARR_API_KEY` | — | Radarr API key (Settings > General) |
| `SONARR_URL` | `http://localhost:8989` | Sonarr base URL |
| `SONARR_API_KEY` | — | Sonarr API key (Settings > General) |
| `TMDB_API_KEY` | — | TMDB v3 API key |
| `DRY_RUN` | `true` | Override default dry run (CLI flag takes precedence) |
| `TMDB_RATE_LIMIT` | `0.15` | Seconds between TMDB requests |
| `TMDB_CONCURRENCY` | `8` | Max concurrent requests in `--thorough` mode |
