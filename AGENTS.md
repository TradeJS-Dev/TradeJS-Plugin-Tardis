# TradeJS-Plugin-Tardis

This repository owns the Tardis data provider, historical Bybit CSV parsing, order book reconstruction and execution diagnostics.

- Keep HTTP access inside collection through the host's `CollectorIO`. Importing the package and replaying archived data must work offline.
- Version changes to mapping, parsing and projection semantics. Both streams are execution-only. Verify historical instrument metadata, storage rights and budgets before collection. Keep trading decisions and order handling in the host.
- Keep TradeJS packages in `peerDependencies` and `devDependencies` with matching ranges. Use public package exports.
- Use Node.js 24 and Yarn 4. Run `yarn checks` before committing. For host changes also run the PostgreSQL integration test as described in the README.
- Use the shared workflows from TradeJS-Workflows for CI and npm releases. Keep secrets and generated files out of Git.
