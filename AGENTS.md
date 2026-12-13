# Working on Yearwood

Yearwood explores how an embedded database can preserve history as applications grow. Start with the [README](README.md) for scope and examples.

- Run `mise run check` or the [Cargo checks](README.md#development) before committing. Test behavior through the CLI or public API.
- Keep experiments reproducible with synthetic data. Never commit database files, credentials or benchmark output.
- Keep commits small enough to test and review independently. Include the relevant behavior checks and documentation with each change.
- Consult [decisions](decisions/) before changing lasting behavior. Install vrdx with `brew install niklas-heer/tap/vrdx`, then run `vrdx guide` and `vrdx context "your question"`. Record consequential choices with `vrdx new` and check them with `vrdx validate`. Keep open questions marked as proposals.
