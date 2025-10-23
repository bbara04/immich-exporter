#!/usr/bin/env node
'use strict';

const fs = require('fs');
const path = require('path');
const { pipeline } = require('stream/promises');
const { Readable } = require('stream');
let Agent;
try {
  ({ Agent } = require('undici'));
} catch (error) {
  Agent = null;
}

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
  --concurrency     Parallel downloads (default: 4)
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

function createLimiter(limit) {
  let active = 0;
  const queue = [];
  const availableIds = Array.from({ length: limit }, (_, index) => index + 1);

  const run = (fn, resolve, reject) => {
    const workerId = availableIds.shift();
    if (workerId === undefined) {
      queue.unshift({ fn, resolve, reject });
      return;
    }
    active += 1;
    Promise.resolve()
      .then(() => fn(workerId))
      .then((result) => {
        active -= 1;
        availableIds.push(workerId);
        resolve(result);
        next();
      })
      .catch((error) => {
        active -= 1;
        availableIds.push(workerId);
        reject(error);
        next();
      });
  };

  const next = () => {
    if (queue.length === 0 || active >= limit || availableIds.length === 0) {
      return;
    }
    const { fn, resolve, reject } = queue.shift();
    run(fn, resolve, reject);
  };

  return (fn) =>
    new Promise((resolve, reject) => {
      if (active < limit && availableIds.length > 0) {
        run(fn, resolve, reject);
      } else {
        queue.push({ fn, resolve, reject });
      }
    });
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
const httpAgent = Agent
  ? new Agent({
      connections: 128,
      keepAliveTimeout: 10_000,
      keepAliveMaxTimeout: 60_000,
    })
  : null;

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

  const concurrency = args.concurrency ? Number.parseInt(args.concurrency, 10) : 4;
  if (Number.isNaN(concurrency) || concurrency < 1) {
    console.error('Error: --concurrency must be a positive integer');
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
  Concurrency: ${dryRun ? 'n/a (dry-run)' : concurrency}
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

  let totalAssets = 0;
  let downloaded = 0;
  let skipped = 0;
  const downloadTasks = [];
  const downloadLimiter = dryRun ? null : createLimiter(concurrency);

  const searchUrl = `${baseUrl}/api/search/metadata`;
  const getPage = async (pageNumber) => {
    const payload = buildSearchPayload({ page: pageNumber, pageSize, startDate, endDate });
    const options = {
      method: 'POST',
      headers,
      body: JSON.stringify(payload),
    };
    if (httpAgent) {
      options.dispatcher = httpAgent;
    }
    return fetchJson(searchUrl, options);
  };

  let currentPageNumber = 1;
  let currentPagePromise = getPage(currentPageNumber).catch((error) => {
    console.error(`Failed to search assets on page ${currentPageNumber}: ${error.message}`);
    process.exit(1);
  });

  while (currentPagePromise) {
    const searchResult = await currentPagePromise;
    const assets = searchResult.assets && Array.isArray(searchResult.assets.items) ? searchResult.assets.items : [];

    let nextPagePromise = null;
    const rawNextPage = searchResult.assets ? searchResult.assets.nextPage : null;
    let nextPageNumber = null;
    if (rawNextPage) {
      const numericNextPage = Number(rawNextPage);
      if (!Number.isNaN(numericNextPage)) {
        nextPageNumber = numericNextPage;
      } else if (assets.length === pageSize) {
        console.warn(`Non-numeric nextPage value "${rawNextPage}". Falling back to sequential pagination.`);
        nextPageNumber = currentPageNumber + 1;
      }
    }
    if (!nextPageNumber && assets.length === pageSize) {
      nextPageNumber = currentPageNumber + 1;
    }
    if (nextPageNumber) {
      const candidatePage = nextPageNumber;
      nextPagePromise = getPage(candidatePage).catch((error) => {
        console.error(`Failed to search assets on page ${candidatePage}: ${error.message}`);
        process.exit(1);
      });
    } else {
      nextPagePromise = null;
    }

    if (assets.length === 0) {
      if (currentPageNumber === 1) {
        console.log('No assets matched the provided filters.');
      }
      break;
    }

    console.log(`Processing page ${currentPageNumber} (${assets.length} assets)...`);

    for (const asset of assets) {
      totalAssets += 1;
      const timestamp =
        asset.localDateTime ||
        asset.fileCreatedAt ||
        asset.createdAt;
      const assetDate = timestamp ? new Date(timestamp) : null;
      const year = assetDate ? assetDate.getUTCFullYear() : 'unknown';
      const month = assetDate ? String(assetDate.getUTCMonth() + 1).padStart(2, '0') : '00';
      const originalFileName = asset.originalFileName || `${asset.id}`;
      const relativePath = path.join(String(year), String(month), originalFileName);

      if (dryRun) {
        console.log(`[dry-run] ${asset.id} -> ${relativePath}`);
        continue;
      }

      const task = downloadLimiter(async (workerId) => {
          const targetDir = path.join(outputDir, String(year), String(month));
          const destinationPath = path.join(targetDir, originalFileName);

          try {
            await ensureDirectory(targetDir);
          } catch (error) {
            console.error(`[worker ${workerId}] Failed to create directory ${targetDir}: ${error.message}`);
            return;
          }

          const exists = await fs.promises
            .access(destinationPath, fs.constants.F_OK)
            .then(() => true)
            .catch(() => false);

          if (exists) {
            console.log(`[worker ${workerId}] Skipping existing file: ${destinationPath}`);
            skipped += 1;
            return;
          }

          const downloadUrl = `${baseUrl}/api/assets/${asset.id}/original`;
          let response;
          try {
            const requestOptions = {
              method: 'GET',
              headers: downloadHeaders,
            };
            if (httpAgent) {
              requestOptions.dispatcher = httpAgent;
            }
            response = await fetch(downloadUrl, requestOptions);
          } catch (error) {
            console.error(`[worker ${workerId}] Failed to download ${asset.id}: ${error.message}`);
            return;
          }

          if (!response.ok) {
            console.error(
              `[worker ${workerId}] Failed to download ${asset.id}: ${response.status} ${response.statusText}`
            );
            return;
          }

          try {
            await downloadToFile(response, destinationPath);
            downloaded += 1;
            console.log(`[worker ${workerId}] Saved ${destinationPath}`);
          } catch (error) {
            console.error(`[worker ${workerId}] Error writing ${destinationPath}: ${error.message}`);
          }
        });

      downloadTasks.push(
        task.catch((error) => {
          console.error(`Unexpected error during download of ${asset.id}: ${error.message}`);
        })
      );
    }

    if (!nextPagePromise) {
      break;
    }

    currentPageNumber = nextPageNumber;
    currentPagePromise = nextPagePromise;
  }

  if (!dryRun) {
    await Promise.allSettled(downloadTasks);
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

main()
  .catch((error) => {
    const elapsedMs = Number(process.hrtime.bigint() - startTime) / 1_000_000;
    const totalSeconds = elapsedMs / 1000;
    const minutes = Math.floor(totalSeconds / 60);
    const seconds = totalSeconds - minutes * 60;
    const formattedDuration = `${minutes}m ${seconds.toFixed(1)}s`;
    console.error(`Unexpected error: ${error.message}`);
    console.error(`Elapsed time: ${formattedDuration}`);
    process.exit(1);
  })
  .finally(async () => {
    if (httpAgent) {
      await httpAgent.close().catch(() => {});
    }
  });
