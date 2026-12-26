// Publishes the crates of the workspace in the current directory that crates.io does not have yet.
// It can be repeated after a failure, because a published version is never uploaded again.
//
//   node scripts/publish.mjs v0.1.0 [--dry-run]
import { execFileSync, spawnSync } from 'node:child_process';
import { setTimeout as sleep } from 'node:timers/promises';

const [tag, option] = process.argv.slice(2);
const dryRun = option === '--dry-run';
if (!tag || (option && !dryRun)) {
  console.error('usage: node scripts/publish.mjs <tag> [--dry-run]');
  process.exit(2);
}
if (!dryRun && !process.env.CARGO_REGISTRY_TOKEN) {
  console.error('the secret CARGO_REGISTRY_TOKEN is not set in the environment crates-io');
  process.exit(1);
}

const metadata = JSON.parse(
  execFileSync('cargo', ['metadata', '--no-deps', '--format-version', '1', '--locked'], {
    encoding: 'utf8',
    maxBuffer: 1 << 26,
  }),
);
// `publish = false` is an empty list here.
const crates = metadata.packages.filter((crate) => crate.publish === null);
const wrong = crates.filter((crate) => `v${crate.version}` !== tag);
if (wrong.length > 0) {
  console.error(`the version of ${wrong.map((crate) => crate.name).join(', ')} is not ${tag}`);
  process.exit(1);
}

async function isPublished({ name, version }) {
  const response = await fetch(`https://index.crates.io/${name.slice(0, 2)}/${name.slice(2, 4)}/${name}`, {
    headers: { 'user-agent': 'stepwell-release', 'cache-control': 'no-cache' },
  });
  if (response.status === 404) return false;
  if (!response.ok) throw new Error(`the index of crates.io answered ${response.status} for ${name}`);
  const lines = (await response.text()).trim().split('\n');
  return lines.some((line) => JSON.parse(line).vers === version);
}

// A burst of new names is followed by one name every ten minutes.
const PAUSE_MINUTES = 11;
for (let left = 6; ; left -= 1) {
  const missing = [];
  for (const crate of crates) {
    if (!(await isPublished(crate))) missing.push(crate.name);
  }
  if (missing.length === 0) {
    console.log(`crates.io has all ${crates.length} crates of ${tag}`);
    break;
  }
  console.log(`missing: ${missing.join(', ')}`);
  // Cargo uploads them in the order of their dependencies.
  const args = ['publish', '--locked', ...missing.flatMap((name) => ['-p', name])];
  if (dryRun) args.push('--dry-run');
  const { status, stderr } = spawnSync('cargo', args, {
    stdio: ['ignore', 'inherit', 'pipe'],
    encoding: 'utf8',
    maxBuffer: 1 << 26,
  });
  process.stderr.write(stderr);
  if (status === 0) break;
  if (!/\b429\b/.test(stderr) || left === 0) process.exit(1);
  console.log(`crates.io accepts no more new names for now, so this waits ${PAUSE_MINUTES} minutes`);
  await sleep(PAUSE_MINUTES * 60_000);
}
