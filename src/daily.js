/**
 * Daily-granularity usage for Developer Platform products.
 *
 * Each product is described by a spec: one GraphQL query (with $s/$e Date
 * variables) grouped by `date`, plus a reducer that turns the raw groups into
 * { 'YYYY-MM-DD': { field: value } }.
 *
 * Field kinds:
 *  - counter: additive per day (requests, ops, rows...). Monthly total = sum.
 *  - gauge:   point-in-time level (storage). Monthly value = latest day.
 *
 * Daily series are persisted to KV (`daily-v1:<product>:<account>:<YYYY-MM>`) on
 * every refresh. That lets the previous month stay complete for datasets whose
 * analytics retention is shorter than a full month (Workers AI, Images), and
 * avoids re-querying a closed month once it has been finalized.
 */

const GRAPHQL_URL = 'https://api.cloudflare.com/client/v4/graphql';
export const DAILY_CACHE_PREFIX = 'daily-v1';
const DAILY_TTL_SECONDS = 100 * 24 * 60 * 60;
const MONTHLY_TTL_SECONDS = 31536000;

const R2_CLASS_A = new Set(['ListBuckets', 'PutBucket', 'ListObjects', 'PutObject', 'CopyObject', 'CompleteMultipartUpload', 'CreateMultipartUpload', 'UploadPart', 'UploadPartCopy', 'PutBucketEncryption', 'PutBucketCors', 'PutBucketLifecycleConfiguration']);
const R2_CLASS_B = new Set(['HeadBucket', 'HeadObject', 'GetObject', 'ReportUsageSummary', 'GetBucketEncryption', 'GetBucketLocation', 'GetBucketCors', 'GetBucketLifecycleConfiguration']);
const KV_ACTION_FIELD = { read: 'reads', write: 'writes', delete: 'deletes', list: 'lists' };

const F = () => 'filter: {date_geq: $s, date_leq: $e}';

function add(map, date, field, value) {
  if (!date) return;
  const day = map[date] || (map[date] = {});
  day[field] = (day[field] || 0) + (value || 0);
}

export const DAILY_SPECS = {
  workersPages: {
    monthlyPrefix: 'monthly-workers-pages',
    fields: { requests: 'counter', cpuTimeMs: 'counter' },
    query: `
      w: workersInvocationsAdaptive(limit: 10000, ${F()}) { sum { requests } dimensions { date } }
      p: pagesFunctionsInvocationsAdaptiveGroups(limit: 10000, ${F()}) { sum { requests } dimensions { date } }
      c: workersOverviewRequestsAdaptiveGroups(limit: 10000, ${F()}) { sum { cpuTimeUs } dimensions { date } }`,
    reduce(a) {
      const m = {};
      (a.w || []).forEach(r => add(m, r.dimensions.date, 'requests', r.sum.requests));
      (a.p || []).forEach(r => add(m, r.dimensions.date, 'requests', r.sum.requests));
      (a.c || []).forEach(r => add(m, r.dimensions.date, 'cpuTimeMs', (r.sum.cpuTimeUs || 0) / 1000));
      return m;
    },
  },

  kv: {
    monthlyPrefix: 'monthly-kv',
    fields: { reads: 'counter', writes: 'counter', deletes: 'counter', lists: 'counter', storageMB: 'gauge' },
    query: `
      o: kvOperationsAdaptiveGroups(limit: 10000, ${F()}) { sum { requests } dimensions { date actionType } }
      st: kvStorageAdaptiveGroups(limit: 10000, ${F()}) { max { byteCount } dimensions { date namespaceId } }`,
    reduce(a) {
      const m = {};
      (a.o || []).forEach(r => {
        const f = KV_ACTION_FIELD[r.dimensions.actionType];
        if (f) add(m, r.dimensions.date, f, r.sum.requests);
      });
      (a.st || []).forEach(r => add(m, r.dimensions.date, 'storageMB', (r.max.byteCount || 0) / 1e6));
      return m;
    },
  },

  r2Storage: {
    monthlyPrefix: 'monthly-r2-storage',
    fields: { classAOps: 'counter', classBOps: 'counter', storageGB: 'gauge' },
    query: `
      o: r2OperationsAdaptiveGroups(limit: 10000, ${F()}) { sum { requests } dimensions { date actionType } }
      st: r2StorageAdaptiveGroups(limit: 10000, ${F()}) { max { payloadSize metadataSize } dimensions { date bucketName } }`,
    reduce(a) {
      const m = {};
      (a.o || []).forEach(r => {
        const t = r.dimensions.actionType;
        if (R2_CLASS_A.has(t)) add(m, r.dimensions.date, 'classAOps', r.sum.requests);
        else if (R2_CLASS_B.has(t)) add(m, r.dimensions.date, 'classBOps', r.sum.requests);
      });
      // Group per bucket and sum; without bucketName the API returns the max across buckets.
      (a.st || []).forEach(r => add(m, r.dimensions.date, 'storageGB', ((r.max.payloadSize || 0) + (r.max.metadataSize || 0)) / (1024 ** 3)));
      return m;
    },
  },

  d1: {
    monthlyPrefix: 'monthly-d1',
    fields: { rowsRead: 'counter', rowsWritten: 'counter', storageMB: 'gauge' },
    query: `
      q: d1AnalyticsAdaptiveGroups(limit: 10000, ${F()}) { sum { rowsRead rowsWritten } dimensions { date } }
      st: d1StorageAdaptiveGroups(limit: 10000, ${F()}) { max { databaseSizeBytes } dimensions { date databaseId } }`,
    reduce(a) {
      const m = {};
      (a.q || []).forEach(r => {
        add(m, r.dimensions.date, 'rowsRead', r.sum.rowsRead);
        add(m, r.dimensions.date, 'rowsWritten', r.sum.rowsWritten);
      });
      (a.st || []).forEach(r => add(m, r.dimensions.date, 'storageMB', (r.max.databaseSizeBytes || 0) / 1e6));
      return m;
    },
  },

  durableObjects: {
    monthlyPrefix: 'monthly-do',
    fields: {
      requests: 'counter', durationGBs: 'counter', sqliteRowsRead: 'counter', sqliteRowsWritten: 'counter',
      kvReadUnits: 'counter', kvWriteUnits: 'counter', kvDeletes: 'counter', storageMB: 'gauge',
    },
    query: `
      i: durableObjectsInvocationsAdaptiveGroups(limit: 10000, ${F()}) { sum { requests } dimensions { date } }
      p: durableObjectsPeriodicGroups(limit: 10000, ${F()}) { sum { activeTime rowsRead rowsWritten storageReadUnits storageWriteUnits storageDeletes } dimensions { date } }
      st: durableObjectsStorageGroups(limit: 10000, ${F()}) { max { storedBytes } dimensions { date } }`,
    reduce(a) {
      const m = {};
      (a.i || []).forEach(r => add(m, r.dimensions.date, 'requests', r.sum.requests));
      (a.p || []).forEach(r => {
        const d = r.dimensions.date, s = r.sum;
        add(m, d, 'durationGBs', (s.activeTime || 0) / 7812500);
        add(m, d, 'sqliteRowsRead', s.rowsRead);
        add(m, d, 'sqliteRowsWritten', s.rowsWritten);
        add(m, d, 'kvReadUnits', s.storageReadUnits);
        add(m, d, 'kvWriteUnits', s.storageWriteUnits);
        add(m, d, 'kvDeletes', s.storageDeletes);
      });
      (a.st || []).forEach(r => add(m, r.dimensions.date, 'storageMB', (r.max.storedBytes || 0) / 1e6));
      return m;
    },
  },

  queues: {
    monthlyPrefix: 'monthly-queues',
    fields: { operations: 'counter' },
    query: `q: queueMessageOperationsAdaptiveGroups(limit: 10000, ${F()}) { sum { billableOperations } dimensions { date } }`,
    reduce(a) {
      const m = {};
      (a.q || []).forEach(r => add(m, r.dimensions.date, 'operations', r.sum.billableOperations));
      return m;
    },
  },

  workersAI: {
    monthlyPrefix: 'monthly-workersai',
    retentionDays: 30,
    fields: { neurons: 'counter' },
    query: `ai: aiInferenceAdaptiveGroups(limit: 10000, ${F()}) { sum { totalNeurons } dimensions { date } }`,
    reduce(a) {
      const m = {};
      (a.ai || []).forEach(r => add(m, r.dimensions.date, 'neurons', r.sum.totalNeurons));
      return m;
    },
  },

  stream: {
    monthlyPrefix: 'monthly-stream',
    // minutesStored comes from REST (point-in-time only), so it has no daily series.
    fields: { minutesDelivered: 'counter' },
    query: `s: streamMinutesViewedAdaptiveGroups(limit: 10000, ${F()}) { sum { minutesViewed } dimensions { date } }`,
    reduce(a) {
      const m = {};
      (a.s || []).forEach(r => add(m, r.dimensions.date, 'minutesDelivered', r.sum.minutesViewed));
      return m;
    },
  },

  images: {
    monthlyPrefix: 'monthly-images',
    retentionDays: 30,
    // imagesStored comes from REST (point-in-time only), so it has no daily series.
    fields: { imagesDelivered: 'counter' },
    query: `im: imagesRequestsAdaptiveGroups(limit: 10000, ${F()}) { sum { requests } dimensions { date } }`,
    reduce(a) {
      const m = {};
      (a.im || []).forEach(r => add(m, r.dimensions.date, 'imagesDelivered', r.sum.requests));
      return m;
    },
  },

  aiGateway: {
    monthlyPrefix: 'monthly-ai-gateway',
    fields: {
      requests: 'counter', cost: 'counter', tokensIn: 'counter', tokensOut: 'counter',
      cachedRequests: 'counter', erroredRequests: 'counter',
    },
    query: `g: aiGatewayRequestsAdaptiveGroups(limit: 10000, ${F()}) { count sum { cost tokensIn tokensOut cachedRequests erroredRequests } dimensions { date } }`,
    reduce(a) {
      const m = {};
      (a.g || []).forEach(r => {
        const d = r.dimensions.date, s = r.sum || {};
        add(m, d, 'requests', r.count);
        add(m, d, 'cost', s.cost);
        add(m, d, 'tokensIn', s.tokensIn);
        add(m, d, 'tokensOut', s.tokensOut);
        add(m, d, 'cachedRequests', s.cachedRequests);
        add(m, d, 'erroredRequests', s.erroredRequests);
      });
      return m;
    },
  },
};

// ---------- date helpers (UTC, matching analytics `date`) ----------

const ymd = (d) => d.toISOString().slice(0, 10);
const monthKey = (d) => ymd(d).slice(0, 7);
const utcDate = (y, m, d) => new Date(Date.UTC(y, m, d));

function daysBetween(startYmd, endYmd) {
  const out = [];
  for (let d = new Date(`${startYmd}T00:00:00Z`); ymd(d) <= endYmd; d.setUTCDate(d.getUTCDate() + 1)) out.push(ymd(d));
  return out;
}

export function monthWindows(now = new Date()) {
  const y = now.getUTCFullYear(), m = now.getUTCMonth();
  const curStart = utcDate(y, m, 1);
  const prevStart = utcDate(y, m - 1, 1);
  const prevEnd = utcDate(y, m, 0);
  return {
    current: { key: monthKey(curStart), start: ymd(curStart), end: ymd(now) },
    previous: { key: monthKey(prevStart), start: ymd(prevStart), end: ymd(prevEnd) },
  };
}

// ---------- series helpers ----------

function toSeries(spec, byDate, startYmd, endYmd) {
  return daysBetween(startYmd, endYmd).map(date => {
    const src = byDate[date] || {};
    const row = { date };
    for (const [f, kind] of Object.entries(spec.fields)) {
      row[f] = f in src ? src[f] : (kind === 'counter' ? 0 : null);
    }
    return row;
  });
}

/** Monthly figures derived from a daily series: counters summed, gauges = latest known value. */
export function totalsFromSeries(spec, series) {
  const out = {};
  for (const [f, kind] of Object.entries(spec.fields)) {
    if (kind === 'counter') {
      out[f] = series.reduce((s, r) => s + (r[f] || 0), 0);
    } else {
      const last = [...series].reverse().find(r => r[f] != null);
      out[f] = last ? last[f] : 0;
    }
  }
  return out;
}

/** Latest non-null gauge values only (used to correct point-in-time figures). */
export function latestGauges(spec, series) {
  const out = {};
  for (const [f, kind] of Object.entries(spec.fields)) {
    if (kind !== 'gauge') continue;
    const last = [...(series || [])].reverse().find(r => r[f] != null);
    if (last) out[f] = last[f];
  }
  return out;
}

async function queryDaily(spec, apiKey, accountId, start, end) {
  const query = `query ($accountTag: string!, $s: Date!, $e: Date!) { viewer { accounts(filter: {accountTag: $accountTag}) { ${spec.query} } } }`;
  const res = await fetch(GRAPHQL_URL, {
    method: 'POST',
    headers: { Authorization: `Bearer ${apiKey}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ query, variables: { accountTag: accountId, s: start, e: end } }),
  });
  if (!res.ok) throw new Error(`daily GraphQL HTTP ${res.status}`);
  const data = await res.json();
  if (data.errors?.length) throw new Error(`daily GraphQL: ${data.errors[0].message}`);
  return spec.reduce(data.data?.viewer?.accounts?.[0] || {});
}

/**
 * Fetch daily series for the current and previous month for one account.
 * Returns { current: [...], previous: [...], previousComplete } or throws.
 */
export async function fetchDailyForAccount(product, apiKey, accountId, env, now = new Date()) {
  const spec = DAILY_SPECS[product];
  if (!spec) return null;
  const kv = env.CONFIG_KV;
  const win = monthWindows(now);
  const curKey = `${DAILY_CACHE_PREFIX}:${product}:${accountId}:${win.current.key}`;
  const prevKey = `${DAILY_CACHE_PREFIX}:${product}:${accountId}:${win.previous.key}`;

  // Clamp to retention so the query is accepted; older days come from the KV copy.
  const earliest = spec.retentionDays
    ? ymd(new Date(now.getTime() - spec.retentionDays * 86400000))
    : null;
  const clamp = (start) => (earliest && earliest > start ? earliest : start);

  // ---- current month (always live) ----
  const curStart = clamp(win.current.start);
  const [curLive, cachedCur, cachedPrev] = await Promise.all([
    queryDaily(spec, apiKey, accountId, curStart, win.current.end),
    curStart !== win.current.start ? kv.get(curKey, 'json') : null,
    kv.get(prevKey, 'json'),
  ]);
  const curByDate = { ...seriesToMap(cachedCur?.series), ...curLive };
  const current = toSeries(spec, curByDate, win.current.start, win.current.end);
  // Earliest day the API has covered for this month across all refreshes.
  const coveredFrom = [curStart, cachedCur?.coveredFrom].filter(Boolean).sort()[0];
  await kv.put(curKey, JSON.stringify({ series: current, complete: false, coveredFrom, updatedAt: Date.now() }), { expirationTtl: DAILY_TTL_SECONDS });

  // ---- previous month ----
  if (cachedPrev?.complete) {
    return { current, previous: cachedPrev.series, previousComplete: !!cachedPrev.fullCoverage };
  }

  let previous = cachedPrev?.series || toSeries(spec, {}, win.previous.start, win.previous.end);
  let fullCoverage = false;
  const prevStart = clamp(win.previous.start);
  if (prevStart <= win.previous.end) {
    const prevLive = await queryDaily(spec, apiKey, accountId, prevStart, win.previous.end);
    previous = toSeries(spec, { ...seriesToMap(cachedPrev?.series), ...prevLive }, win.previous.start, win.previous.end);
    // Full coverage when the API reached the 1st, or last month's refreshes already did.
    fullCoverage = prevStart === win.previous.start || (!!cachedPrev?.coveredFrom && cachedPrev.coveredFrom <= win.previous.start);
  }

  // A closed month is final once analytics have settled (from the 2nd onward).
  if (now.getUTCDate() >= 2) {
    await kv.put(prevKey, JSON.stringify({ series: previous, complete: true, fullCoverage, updatedAt: Date.now() }), { expirationTtl: DAILY_TTL_SECONDS });
    if (fullCoverage) await finalizeMonthlyRecord(spec, kv, accountId, win.previous.key, previous);
  }
  return { current, previous, previousComplete: fullCoverage };
}

function seriesToMap(series) {
  const m = {};
  (series || []).forEach(({ date, ...rest }) => { m[date] = rest; });
  return m;
}

/**
 * Overwrite the product's monthly history record for a closed month with totals
 * computed from its complete daily series. This replaces the snapshot taken
 * around the 28th, which missed the last days of the month.
 */
async function finalizeMonthlyRecord(spec, kv, accountId, monthKeyStr, series) {
  const key = `${spec.monthlyPrefix}:${accountId}:${monthKeyStr}`;
  try {
    const existing = (await kv.get(key, 'json')) || {};
    const totals = totalsFromSeries(spec, series);
    await kv.put(key, JSON.stringify({ ...existing, ...totals, finalizedFromDaily: true, cachedAt: Date.now() }), { expirationTtl: MONTHLY_TTL_SECONDS });
  } catch (e) {
    console.error(`Failed to finalize ${key}:`, e);
  }
}

/**
 * Patch a product fetcher's result with daily-derived values:
 *  - attaches `daily`
 *  - gauges (storage) in `current`/`previous` use the latest daily value
 *  - `previous` counters use the complete daily totals when available
 *  - the matching monthly point in `timeSeries` is kept consistent
 */
export function applyDaily(product, data, daily, now = new Date()) {
  if (!data || !daily) return data;
  const spec = DAILY_SPECS[product];
  const win = monthWindows(now);
  const cur = { ...data.current, ...latestGauges(spec, daily.current) };
  const prev = daily.previousComplete
    ? { ...data.previous, ...totalsFromSeries(spec, daily.previous) }
    : { ...data.previous, ...latestGauges(spec, daily.previous) };
  const fieldNames = Object.keys(spec.fields);
  const pick = (o) => Object.fromEntries(fieldNames.filter(f => f in o).map(f => [f, o[f]]));
  const timeSeries = (data.timeSeries || []).map(p => {
    if (p.month === win.current.key) return { ...p, ...pick(cur) };
    if (p.month === win.previous.key) return { ...p, ...pick(prev) };
    return p;
  });
  return { ...data, current: cur, previous: prev, timeSeries, daily: { current: daily.current, previous: daily.previous, fields: spec.fields } };
}

/** Merge per-account daily series into one (counters and gauges are both summed across accounts). */
export function mergeDaily(product, dailies) {
  const spec = DAILY_SPECS[product];
  const list = dailies.filter(Boolean);
  if (!spec || list.length === 0) return null;
  const mergeOne = (seriesList) => {
    const map = new Map();
    seriesList.flat().forEach(r => {
      const ex = map.get(r.date) || { date: r.date };
      for (const f of Object.keys(spec.fields)) {
        if (r[f] == null) { if (!(f in ex)) ex[f] = null; continue; }
        ex[f] = (ex[f] || 0) + r[f];
      }
      map.set(r.date, ex);
    });
    return [...map.values()].sort((a, b) => a.date.localeCompare(b.date));
  };
  return {
    current: mergeOne(list.map(d => d.current || [])),
    previous: mergeOne(list.map(d => d.previous || [])),
    fields: spec.fields,
  };
}
