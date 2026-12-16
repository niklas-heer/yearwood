// Keep the deployment account's service name outside the public checkout.
import { readFileSync, mkdirSync, writeFileSync } from "node:fs";
const service = process.env.COUNTER_SERVICE;
if (!service || !/^[a-z0-9-]+$/.test(service))
  throw new Error("Set COUNTER_SERVICE to the private counter Worker name");
const config = JSON.parse(
  readFileSync(new URL("./wrangler.jsonc", import.meta.url), "utf8"),
);
config.services = [
  { binding: "COUNTERS", service, entrypoint: "YearwoodMetrics" },
];
config.main = "../" + config.main;
config.assets.directory = "../public";
const directory = new URL("./.wrangler/", import.meta.url);
mkdirSync(directory, { recursive: true });
writeFileSync(new URL("production.json", directory), JSON.stringify(config), {
  mode: 0o600,
});
