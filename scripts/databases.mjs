// Runs the tests of the shared storage, and then those of the server once for each database.
// STEPWELL_TEST_DATABASES contains the addresses; see scripts/databases.yaml.
import { spawnSync } from "node:child_process";

const databases = (process.env.STEPWELL_TEST_DATABASES ?? "").split(",").filter(Boolean);
if (databases.length === 0) {
  console.error("STEPWELL_TEST_DATABASES is not set; CONTRIBUTING.md describes how to start databases");
  process.exit(1);
}

function test(name, args, environment = {}) {
  console.log(`\n== ${name}`);
  const { status } = spawnSync("cargo", ["test", "--locked", ...args], {
    env: { ...process.env, ...environment },
    stdio: "inherit",
  });
  if (status !== 0) process.exit(1);
}

test("storage", ["--release", "-p", "stepwell-shared"]);
for (const database of databases) {
  test(`server on ${new URL(database).host}`, ["-p", "stepwell-server"], {
    STEPWELL_TEST_STORAGE: database,
  });
}
