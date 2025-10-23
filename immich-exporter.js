#!/usr/bin/env node
'use strict';

const fs = require('fs');
const path = require('path');
const { pipeline } = require('stream/promises');
const { Readable } = require('stream');

function printUsage() {
  console.log(`Immich Exporter

Usage:
  node immich-exporter.js --base-url <url> --api-key <key> [options]

Required:
  --base-url        Immich server base URL (e.g. https://immich.local:2283)
  --api-key         Immich API key with asset.read and asset.download permissions

Options:
  --start-date      Inclusive UTC date or date-time filter (e.g. 2024-01-01 or 2024-01-01T00:00:00Z)
  --end-date        Inclusive UTC date or date-time filter
  --output          Destination folder (default: ./downloads)
  --page-size       Number of assets per request (default: 100, max: 1000)
  --dry-run         Only list matching assets without downloading
  --help            Show this message

Environment variables:
  IMMICH_BASE_URL   Fallback value for --base-url
  IMMICH_API_KEY    Fallback value for --api-key
`);
}

function parseArgs(rawArgs) {
  const args = {};
  for (let i = 0; i < rawArgs.length; i++) {
    const token = rawArgs[i];
    if (!token.startsWith('--')) {
      continue;
    }
    const key = token.slice(2);
    if (key === 'help') {
      args.help = true;
      continue;
    }
    if (key === 'dry-run') {
      args.dryRun = true;
      continue;
    }
    const value = rawArgs[i + 1];
    if (value === undefined || value.startsWith('--')) {
      throw new Error(`Missing value for --${key}`);
    }
    args[key] = value;
    i += 1;
  }
  return args;
}

function toUtcISOString(value, { endOfDay = false } = {}) {
  if (!value) {
    return undefined;
  }

  if (!value.includes('T')) {
    const suffix = endOfDay ? 'T23:59:59.999Z' : 'T00:00:00.000Z';
    value = `${value}${suffix}`;
  }

  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    throw new Error(`Invalid date value: ${value}`);
  }
  return date.toISOString();
}

async function ensureDirectory(dirPath) {
  await fs.promises.mkdir(dirPath, { recursive: true });
}

function resolveBaseUrl(rawUrl) {
  if (!rawUrl) {
    return undefined;
  }
  return rawUrl.replace(/\/+$/, '');
}

async function fetchJson(url, options) {
  const response = await fetch(url, options);
  if (!response.ok) {
    const detail = await response.text().catch(() => '');
    throw new Error(`Request failed ${response.status} ${response.statusText} (${url}): ${detail}`);
  }
  return response.json();
}

async function downloadToFile(response, destinationPath) {
  const body = response.body;
  if (!body) {
    throw new Error('Empty response body');
  }

  const tempPath = `${destinationPath}.partial-${Date.now()}`;
  try {
    await pipeline(Readable.fromWeb(body), fs.createWriteStream(tempPath));
    await fs.promises.rename(tempPath, destinationPath);
  } catch (error) {
    await fs.promises
      .unlink(tempPath)
      .catch(() => {
        /* ignore */
      });
    throw error;
  }
}

function buildSearchPayload({ page, pageSize, startDate, endDate }) {
  const payload = {
    page,
    size: pageSize,
    order: 'asc',
    withDeleted: false,
  };

  if (startDate) {
    payload.takenAfter = startDate;
  }
  if (endDate) {
    payload.takenBefore = endDate;
  }

  return payload;
}

const startTime = process.hrtime.bigint();

async function main() {
  const args = parseArgs(process.argv.slice(2));
  if (args.help) {
    printUsage();
    process.exit(0);
  }

  const baseUrl = resolveBaseUrl(args['base-url'] || process.env.IMMICH_BASE_URL);
  const apiKey = args['api-key'] || process.env.IMMICH_API_KEY;
  const outputDir = path.resolve(args.output || 'downloads');
  const dryRun = Boolean(args.dryRun);

  if (!baseUrl) {
    console.error('Error: --base-url or IMMICH_BASE_URL is required');
    printUsage();
    process.exit(1);
  }
  if (!apiKey) {
    console.error('Error: --api-key or IMMICH_API_KEY is required');
    printUsage();
    process.exit(1);
  }

  const pageSize = args['page-size'] ? Number.parseInt(args['page-size'], 10) : 100;
  if (Number.isNaN(pageSize) || pageSize < 1 || pageSize > 1000) {
    console.error('Error: --page-size must be a number between 1 and 1000');
    process.exit(1);
  }

  let startDate;
  let endDate;
  try {
    startDate = toUtcISOString(args['start-date'], { endOfDay: false });
    endDate = toUtcISOString(args['end-date'], { endOfDay: true });
  } catch (error) {
    console.error(`Error: ${error.message}`);
    process.exit(1);
  }

  if (startDate && endDate && new Date(startDate) > new Date(endDate)) {
    console.error('Error: --start-date must be before or equal to --end-date');
    process.exit(1);
  }

  console.log(`Immich Exporter starting
  Base URL: ${baseUrl}
  Output directory: ${outputDir}
  Date filter: ${startDate || 'none'} -> ${endDate || 'none'}
  Page size: ${pageSize}
  Mode: ${dryRun ? 'dry run (no downloads)' : 'download'}
`);

  if (!dryRun) {
    await ensureDirectory(outputDir);
  }

  const headers = {
    'Content-Type': 'application/json',
    Accept: 'application/json',
    'x-api-key': apiKey,
  };

  const downloadHeaders = {
    Accept: 'application/octet-stream',
    'x-api-key': apiKey,
  };

  let page = 1;
  let totalAssets = 0;
  let downloaded = 0;
  let skipped = 0;

  while (true) {
    const payload = buildSearchPayload({ page, pageSize, startDate, endDate });
    const searchUrl = `${baseUrl}/api/search/metadata`;

    let searchResult;
    try {
      searchResult = await fetchJson(searchUrl, {
        method: 'POST',
        headers,
        body: JSON.stringify(payload),
      });
    } catch (error) {
      console.error(`Failed to search assets on page ${page}: ${error.message}`);
      process.exit(1);
    }

    const assets = (searchResult.assets && Array.isArray(searchResult.assets.items)) ? searchResult.assets.items : [];
    if (assets.length === 0) {
      if (page === 1) {
        console.log('No assets matched the provided filters.');
      }
      break;
    }

    console.log(`Processing page ${page} (${assets.length} assets)...`);

    for (const asset of assets) {
      totalAssets += 1;
      const timestamp =
        asset.localDateTime ||
        asset.fileCreatedAt ||
        asset.createdAt;
      const assetDate = timestamp ? new Date(timestamp) : null;
      const year = assetDate ? assetDate.getUTCFullYear() : 'unknown';
      const month = assetDate ? String(assetDate.getUTCMonth() + 1).padStart(2, '0') : '00';
      const targetDir = path.join(outputDir, String(year), String(month));
      const originalFileName = asset.originalFileName || `${asset.id}`;
      const destinationPath = path.join(targetDir, originalFileName);

      if (dryRun) {
        console.log(`[dry-run] ${asset.id} -> ${path.join(String(year), String(month), originalFileName)}`);
        continue;
      }

      try {
        await ensureDirectory(targetDir);
      } catch (error) {
        console.error(`Failed to create directory ${targetDir}: ${error.message}`);
        process.exit(1);
      }

      const exists = await fs.promises
        .access(destinationPath, fs.constants.F_OK)
        .then(() => true)
        .catch(() => false);

      if (exists) {
        console.log(`Skipping existing file: ${destinationPath}`);
        skipped += 1;
        continue;
      }

      const downloadUrl = `${baseUrl}/api/assets/${asset.id}/original`;
      let response;
      try {
        response = await fetch(downloadUrl, {
          method: 'GET',
          headers: downloadHeaders,
        });
      } catch (error) {
        console.error(`Failed to download ${asset.id}: ${error.message}`);
        continue;
      }

      if (!response.ok) {
        console.error(`Failed to download ${asset.id}: ${response.status} ${response.statusText}`);
        continue;
      }

      try {
        await downloadToFile(response, destinationPath);
        downloaded += 1;
        console.log(`Saved ${destinationPath}`);
      } catch (error) {
        console.error(`Error writing ${destinationPath}: ${error.message}`);
      }
    }

    const nextPage = searchResult.assets ? searchResult.assets.nextPage : null;
    if (!nextPage) {
      if (assets.length < pageSize) {
        break;
      }
      page += 1;
      continue;
    }

    const numericNextPage = Number(nextPage);
    if (!Number.isNaN(numericNextPage)) {
      page = numericNextPage;
    } else {
      console.warn(`Non-numeric nextPage value "${nextPage}". Falling back to sequential pagination.`);
      page += 1;
    }
  }

  const elapsedMs = Number(process.hrtime.bigint() - startTime) / 1_000_000;
  const totalSeconds = elapsedMs / 1000;
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds - minutes * 60;
  const formattedDuration = `${minutes}m ${seconds.toFixed(1)}s`;
  console.log(`
Download complete.
  Matched assets: ${totalAssets}
  Downloaded: ${downloaded}
  Skipped (existing): ${skipped}
  Duration: ${formattedDuration}
`);
}

main().catch((error) => {
  const elapsedMs = Number(process.hrtime.bigint() - startTime) / 1_000_000;
  const totalSeconds = elapsedMs / 1000;
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds - minutes * 60;
  const formattedDuration = `${minutes}m ${seconds.toFixed(1)}s`;
  console.error(`Unexpected error: ${error.message}`);
  console.error(`Elapsed time: ${formattedDuration}`);
  process.exit(1);
});
