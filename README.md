# Tardis execution replay for TradeJS

[По-русски](README.ru.md)

Estimate the cost of a historical market order on Bybit USDT perpetuals. The plugin reconstructs visible price levels from `incremental_book_L2` and reads `trades` separately. Both datasets are for offline execution diagnostics. TradeJS rejects them in strategy `dataInputs`.

## Install from source

Build with Node.js 24 and Yarn 4. Use PostgreSQL and a [TradeJS](https://github.com/TradeJS-Dev/TradeJS) build supporting ADR 0013 and `data:replay`. The public 3.1.30 types alone do not provide this host.

```sh
corepack enable
yarn install --immutable
yarn checks
yarn pack -o tradejs-plugin-tardis-0.1.0.tgz
```

In a test Project, run `yarn add file:../tradejs-plugin-tardis/tradejs-plugin-tardis-0.1.0.tgz`. Add `'@tradejs/plugin-tardis'` to `dataProviders` in `tradejs.config.ts`. Assign a unique, stable `dataProviderScope` to the project and license. Keep `data/providers` private and back it up together with PostgreSQL.

## Check the import plan

Select one completed UTC day, one symbol and one stream per job. Check [Bybit availability](https://docs.tardis.dev/historical-data-details/bybit) and [historical instrument terms](https://docs.tardis.dev/api/instruments-metadata-api) for the full day. The collector validates the supplied terms and checks each row against them. It cannot certify the source of the terms.

Save the following **synthetic example** as `terms.json`. Replace all instrument values, including the listing time, with verified values. Use UTC milliseconds and a non-secret reference to your evidence. Set `storageAllowed` to `true` only if your license permits local retention.

```json
{
  "market": "bybit-linear-perpetual",
  "symbol": "ETHUSDT",
  "amountUnit": "base",
  "listedAt": 1703980800000,
  "validFrom": 1704067200000,
  "validTo": 1704153600000,
  "priceStep": 0.01,
  "amountStep": 0.01,
  "evidence": "fixture-v1",
  "storageAllowed": false,
  "maxBytes": 536870912
}
```

- `maxBytes` caps compressed input plus replay blocks and index per job. The host checks free space first. For multiple jobs, `planCollection({files, previousBook, storageAllowed, maxBytes, maxRequests, availableBytes})` checks aggregate limits. Each file specifies `contract` (the instrument fields through `evidence`), `day`, `stream` (`bookL2` or `trades`) and `maxBytes`. The optional `previousBook` specifies the preceding day for seeding.
- Optionally provide `expectedSha256` for each source and `gapsUs` as an ascending comma-separated list of confirmed capture gaps, in epoch microseconds.
- The [datasets API](https://docs.tardis.dev/downloadable-csv-files/api) offers first-of-month samples. Other days require `TRADEJS_DATA_TARDIS_API_KEY` in the collector environment. Allow two requests per file for a storage redirect. Downloads use quota.

## Import and check coverage

From the Project, import both files in order. Review both reports before replay.

```sh
from=1704067200000
to=$((from+86400000))
params=$(cat terms.json)
for stream in bookL2 trades; do
  yarn exec tradejs data:backfill --dataset "tardis.$stream" --subjects ETHUSDT --from "$from" --to "$to" --maxRequests 2 --params "$params" || break
done
yarn exec tradejs data:coverage --dataset tardis.bookL2 --subjects ETHUSDT --from "$from" --to "$to"
```

The top-level `gaps` for each subject describe missing files. Each `partitions[].gaps` lists gaps within a file in microseconds. `objectBytes` covers the stored objects. Use `snapshot` from the final report. A corrected file creates a new revision. A truncated file leaves the previous snapshot intact.

## Compare the same orders

Save `execution.json` with the complete returned `snapshot`, your order timings, reference price at signal, original model price and fee in basis points. All fields ending in `Us` are integer microseconds. Set `previousDay` to `true` to use an imported preceding book if the day starts with deltas.

```json
{
  "snapshot": { "scope": "...", "sequence": 2, "hash": "..." },
  "symbol": "ETHUSDT",
  "previousDay": false,
  "orders": [
    {
      "id": "example-1",
      "signalUs": 1704110400000000,
      "sendDelayUs": 10000,
      "networkDelayUs": 30000,
      "feedDelayUs": 5000,
      "side": "buy",
      "quantity": 3,
      "feeBps": 5.5,
      "signalPrice": 2300,
      "baselinePrice": 2301
    }
  ]
}
```

```sh
yarn exec tradejs data:replay --dataset tardis.bookL2 --spec execution.json
```

The model observes data through `signalUs + sendDelayUs + networkDelayUs - feedDelayUs`. It walks asks for buys and bids for sells. With two units at 100 and one at 103 the average for three is 101. For four, the fourth stays unpriced. `costs` separates the move before dispatch, movement in transit, depth and the difference from the original model. The same fee rate applies to the filled quantity in both estimates. Positive costs are adverse. `total` includes `fee`.

Check `status` (`filled`, `partial` or `unavailable`), `remainder` and `activity.orderUncertain`. An incomplete snapshot, a crossed book or a confirmed gap invalidates the book until a complete snapshot. The [CSV format](https://docs.tardis.dev/downloadable-csv-files/data-types) cannot establish exchange sequence continuity. This model cannot prove real fills, hidden liquidity or queue position. Set `sequential: true` to compare with a replay from the beginning of the file.

## Integration test

Run from a Project with a test PostgreSQL connection in `.env`. The test uses temporary tables, synthetic files and the built CLI.

```sh
export TRADEJS_FRAMEWORK_REPOSITORY_ROOT=/path/to/TradeJS
node --env-file=.env --test ../tradejs-plugin-tardis/test/archive.integration.mjs
```

[MIT license](LICENSE)
