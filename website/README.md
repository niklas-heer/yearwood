# Yearwood website

The [ticket demo](https://yearwood.nheer.io/#demo) plays a recorded sale. Version 6 is the original history. Version 12 includes the rule fix on a separate branch. The browser reads [sale.json](public/sale.json) and needs no database server.

## Check the data

Run these commands from the repository root. The [integration test](../tests/replay_cli.rs) runs the CLI with seed 915 and reads both histories from the resulting file. It compares each request, decision, version and seat count with the published data.

```sh
cargo test --locked --no-default-features --test replay_cli
```

If the example changes intentionally, regenerate the recording and review the diff. Check the buyer names, explanations, branch point and version numbers on the page too.

```sh
UPDATE_WEBSITE_REPLAY=1 cargo test --locked --no-default-features --test replay_cli website_replay_matches_cli
git diff -- website/public/sale.json
```

With a running Docker engine and the tools from mise, `mise run ci-website` runs the same CLI tests in Linux through Dagger. The GitHub workflow checks pushes to main and pull requests.

## Website counters

The production page counts visible page loads, demo interactions, playback starts and finishes, rule switches, successful command copies and clicks on GitHub, Docs and releases. Starting playback, stepping through the sale or switching rules counts as interacting. Playback can finish after a manual jump. A release click tells us nothing about whether someone installed Yearwood.

The browser remembers which actions it counted until you reload. It skips local previews, automation, Do Not Track and Global Privacy Control. It sends a fixed action name to the same site, without a body, cookies or referrer. The Worker accepts only those actions and calls a private counter service. That service stores daily totals without visitor IDs. The demo works if a request fails. Neither the database nor the CLI sends usage data.

Run `node --test website/worker.test.mjs` to check the Worker. In a browser, check that changing rules twice sends one rule change and that the demo still works when you block `/_events/*`.

## Preview and publish

Use Node.js with npm from the repository root. Wrangler serves the files under `website/public/` directly. The illustration and the [OFL-licensed Fraunces font](public/fraunces-license.txt) ship with the page.

```sh
npx wrangler@4.173.1 dev --config website/wrangler.jsonc
```

Check the layout at phone and desktop widths. Tab to the fixed rule and press Space. The seats should change from three for Ada to one each for Ada, Ben and Cleo. Step back to request two, try both rules, play to the end and reset. Check the keyboard controls, local commands and a missing URL.

After the checks pass, publish from an authenticated Cloudflare session. Deploy the counter service first. Set `COUNTER_SERVICE` to the name of the Worker that exposes the `YearwoodMetrics` entrypoint in the same account. Generate the deployment configuration locally. Keep it out of Git.

```sh
node website/config.mjs
npx wrangler@4.173.1 deploy --config website/.wrangler/production.json
```

The `yearwood-site` Worker owns only `yearwood.nheer.io`. Confirm the live page, JSON and 404 response. To revert an update, redeploy the last working revision. To retire the site, remove its inbound links and detach only this custom domain.
