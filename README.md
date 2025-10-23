# Immich Exporter

Download original assets from an Immich instance while keeping the on-device file names and grouping the output by capture year and month.

## Requirements

- Node.js 18+ (tested with Node 21)
- An Immich API key with the `asset.read` and `asset.download` permissions enabled. See the [Immich API documentation](https://api.immich.app/endpoints) and the [OpenAPI specification](https://raw.githubusercontent.com/immich-app/immich/main/open-api/immich-openapi-specs.json) for details about the `POST /api/search/metadata` and `GET /api/assets/{id}/original` endpoints that this tool uses.

## Usage

```bash
node immich-exporter.js --base-url https://immich.example.com --api-key <YOUR_API_KEY>
```

### Required options

- `--base-url` – Immich server root URL (no trailing `/api`).
- `--api-key` – API key with `asset.read` and `asset.download` permissions.

Both options can be provided via environment variables instead:

```bash
export IMMICH_BASE_URL=https://immich.example.com
export IMMICH_API_KEY=...
node immich-exporter.js
```

### Optional flags

- `--start-date` – Inclusive date (UTC) for the first asset to fetch, e.g. `2024-01-01` or `2024-01-01T00:00:00Z`. Sends `takenAfter` to Immich.
- `--end-date` – Inclusive date (UTC) for the last asset to fetch; sends `takenBefore`.
- `--output` – Destination directory (default: `./downloads`). Files are stored as `YYYY/MM/<originalFileName>`.
- `--page-size` – Number of assets per metadata query (default: `100`, maximum `1000`).
- `--concurrency` – Parallel downloads (default: `4`). Each worker streams one asset at a time.
- `--dry-run` – List matching assets without downloading anything.
- `--help` – Show the built-in help text.

### Behaviour

- Assets are retrieved sequentially using `POST /api/search/metadata` and filtered by the optional `takenAfter` / `takenBefore` fields.
- Original files are downloaded one-by-one with `GET /api/assets/{id}/original` to keep the process single-threaded for now.
- Existing files are not overwritten; they are skipped so reruns can resume without re-downloading.
- Each asset keeps its `originalFileName` and is placed in `output/<year>/<month>/`.

### Example

```bash
node immich-exporter.js \
  --base-url https://immich.example.com \
  --api-key $IMMICH_API_KEY \
  --start-date 2023-01-01 \
  --end-date 2023-12-31 \
  --output ./immich-archive
```

Run the command with `--dry-run` first if you want to review which assets match the filters:

```bash
node immich-exporter.js --dry-run --base-url ... --api-key ...
```

## Notes

- Downloads are executed in parallel using a configurable worker pool (`--concurrency`). Increase the value carefully if your server or network can handle more simultaneous transfers.
- Console output labels each completed download (or skipped file) with the worker ID that handled it, making it easier to trace parallel activity.
- Metadata requests are pipelined so the next page is fetched while the current batch of downloads is queued, and a keep-alive HTTP agent reuses connections for faster transfers.
- If you plan on downloading large collections, consider increasing `--page-size` to reduce the number of metadata queries.
