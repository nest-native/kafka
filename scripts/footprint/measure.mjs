/**
 * Resource footprint of the Kafka clients behind @nest-native/kafka, measured
 * the same way for each: Confluent's driver, the @platformatic/kafka driver,
 * and kafkajs (what @nestjs/microservices uses) as the reference point.
 *
 * Local-only, like the rest of the full-mode tooling: it needs a broker
 * (`npm run infra:up`), the package built (`npm run build`), and Confluent's
 * client installed with --no-save. Run with `npm run footprint`; it prints a
 * Markdown table and writes the raw samples next to it.
 *
 * Each run is a fresh process: connect a producer and a consumer, sit idle,
 * then produce and consume FOOTPRINT_RECORDS records. This process samples
 * the child's resident memory and OS thread count from outside every 100 ms,
 * because neither is visible to a Node.js process for its native threads.
 */
import { execFileSync, spawn } from 'node:child_process';
import { readFileSync, statSync, readdirSync, writeFileSync, existsSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import os from 'node:os';

const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, '..', '..');
const require = createRequire(join(root, 'package.json'));

const clients = (process.env.FOOTPRINT_CLIENTS ?? 'confluent,platformatic,kafkajs').split(',');
const runs = Number(process.env.FOOTPRINT_RUNS ?? 3);
const brokers = process.env.FOOTPRINT_BROKERS ?? '127.0.0.1:19094';
const records = Number(process.env.FOOTPRINT_RECORDS ?? 100_000);
const PACKAGES = {
  confluent: '@confluentinc/kafka-javascript',
  platformatic: '@platformatic/kafka',
  kafkajs: 'kafkajs',
};

function sample(pid) {
  try {
    const rssKb = Number(execFileSync('ps', ['-o', 'rss=', '-p', String(pid)], { encoding: 'utf8' }).trim());
    const threads =
      process.platform === 'darwin'
        ? execFileSync('ps', ['-M', '-p', String(pid)], { encoding: 'utf8' }).trim().split('\n').length - 1
        : Number(execFileSync('ps', ['-o', 'nlwp=', '-p', String(pid)], { encoding: 'utf8' }).trim());
    return { at: performance.now(), rssKb, threads };
  } catch {
    return undefined;
  }
}

async function createTopic(name) {
  const { Kafka, logLevel } = require('kafkajs');
  const admin = new Kafka({ clientId: 'footprint-setup', brokers: brokers.split(','), logLevel: logLevel.NOTHING }).admin();
  await admin.connect();
  await admin.createTopics({ topics: [{ topic: name, numPartitions: 3 }], waitForLeaders: true });
  await admin.disconnect();
}

async function runOnce(client, index) {
  const topic = `footprint.${client}.${index}.${Date.now()}`;
  await createTopic(topic);
  const started = performance.now();
  const child = spawn(process.execPath, [join(here, 'workload.cjs')], {
    cwd: root,
    env: { ...process.env, FOOTPRINT_CLIENT: client, FOOTPRINT_TOPIC: topic, FOOTPRINT_BROKERS: brokers },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  const events = [];
  let buffer = '';
  child.stdout.on('data', chunk => {
    buffer += chunk;
    let newline;
    while ((newline = buffer.indexOf('\n')) >= 0) {
      const line = buffer.slice(0, newline);
      buffer = buffer.slice(newline + 1);
      // Client log output shares stdout; only the workload's own lines count.
      if (line.startsWith('FOOTPRINT ')) {
        events.push({ ...JSON.parse(line.slice('FOOTPRINT '.length)), seenAt: performance.now() });
      }
    }
  });
  const samples = [];
  const timer = setInterval(() => {
    const s = sample(child.pid);
    if (s) samples.push(s);
  }, 100);
  const code = await new Promise(done => child.on('exit', done));
  clearInterval(timer);
  const byName = Object.fromEntries(events.map(event => [event.event, event]));
  if (code !== 0 || !byName.closed) {
    throw new Error(`${client} run ${index} failed: ${JSON.stringify(byName.failed ?? { code })}`);
  }
  const between = (from, to) => samples.filter(s => s.at >= byName[from].seenAt && s.at <= byName[to].seenAt);
  const idle = between('idle-start', 'idle-end');
  const load = between('idle-end', 'consumed');
  const median = values => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)];
  return {
    loadMs: byName.loaded.loadMs,
    idleRssMb: median(idle.map(s => s.rssKb)) / 1024,
    idleThreads: median(idle.map(s => s.threads)),
    // maxRSS: Node.js reports it in kilobytes on every platform.
    peakRssMb: Math.max(...load.map(s => s.rssKb), byName.consumed.maxRssKb) / 1024,
    peakThreads: Math.max(...load.map(s => s.threads)),
    produceConsumeMs: byName.consumed.ms,
    cpuMs: byName.consumed.cpuUserMs + byName.consumed.cpuSystemMs,
    wallMs: performance.now() - started,
  };
}

/** Bytes on disk of a package and every dependency it installs, each counted once. */
function installedBytes(name) {
  const seen = new Set();
  let bytes = 0;
  const visit = (pkg, from) => {
    let manifestPath;
    try {
      manifestPath = createRequire(join(from, 'noop.js')).resolve(`${pkg}/package.json`);
    } catch {
      const found = findPackageDir(pkg, from);
      if (!found) return;
      manifestPath = join(found, 'package.json');
    }
    const dir = dirname(manifestPath);
    if (seen.has(dir)) return;
    seen.add(dir);
    bytes += dirBytes(dir, true);
    const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
    for (const dep of Object.keys({ ...manifest.dependencies, ...manifest.optionalDependencies })) {
      visit(dep, dir);
    }
  };
  visit(name, root);
  return bytes;
}

function findPackageDir(pkg, from) {
  for (let dir = from; ; dir = dirname(dir)) {
    const candidate = join(dir, 'node_modules', pkg);
    if (existsSync(join(candidate, 'package.json'))) return candidate;
    if (dirname(dir) === dir) return undefined;
  }
}

function dirBytes(dir, top) {
  let total = 0;
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (top && entry.name === 'node_modules') continue;
    const path = join(dir, entry.name);
    if (entry.isDirectory()) total += dirBytes(path, false);
    else if (entry.isFile()) total += statSync(path).size;
  }
  return total;
}

const median = values => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)];
const results = {};
for (const client of clients) {
  const measured = [];
  for (let index = 0; index < runs; index++) {
    process.stderr.write(`${client} run ${index + 1}/${runs}...\n`);
    measured.push(await runOnce(client, index));
  }
  // Read from disk: @platformatic/kafka's exports map does not expose package.json.
  const version = JSON.parse(readFileSync(join(findPackageDir(PACKAGES[client], root), 'package.json'), 'utf8')).version;
  results[client] = {
    version,
    installedMb: installedBytes(PACKAGES[client]) / 1024 / 1024,
    runs: measured,
    median: Object.fromEntries(Object.keys(measured[0]).map(key => [key, median(measured.map(run => run[key]))])),
  };
}

const environment = {
  date: new Date().toISOString().slice(0, 10),
  node: process.version,
  platform: `${os.platform()} ${os.arch()}`,
  cpus: os.cpus().length,
  records,
  recordBytes: Number(process.env.FOOTPRINT_RECORD_BYTES ?? 512),
  runs,
};
writeFileSync(join(here, 'results.json'), `${JSON.stringify({ environment, results }, null, 2)}\n`);

const fmt = (value, digits = 0) => value.toFixed(digits);
const rows = [
  ['Installed size (MB, with dependencies)', c => fmt(results[c].installedMb, 1)],
  ['Load time (ms)', c => fmt(results[c].median.loadMs)],
  ['Idle resident memory (MB)', c => fmt(results[c].median.idleRssMb)],
  ['Idle OS threads', c => fmt(results[c].median.idleThreads)],
  ['Peak resident memory under load (MB)', c => fmt(results[c].median.peakRssMb)],
  ['Peak OS threads under load', c => fmt(results[c].median.peakThreads)],
  [`Produce + consume ${records.toLocaleString('en')} records (ms)`, c => fmt(results[c].median.produceConsumeMs)],
  ['CPU time for that (ms)', c => fmt(results[c].median.cpuMs)],
];
const header = `| | ${clients.map(c => `${c} ${results[c].version}`).join(' | ')} |`;
console.log(JSON.stringify(environment));
console.log(header);
console.log(`|---|${clients.map(() => '---:').join('|')}|`);
for (const [label, cell] of rows) {
  console.log(`| ${label} | ${clients.map(cell).join(' | ')} |`);
}
