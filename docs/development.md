# Development

How to build and test the driver.

```shell
npm install
npm run build         # compile to dist/
npm test              # the offline tests
npm run test:coverage
npm run test:live     # the tests that need a running server
npm run lint
npm run typecheck
npm run format
```

## Offline tests

The offline tests need no CamusDB server. They use a real HTTP server on a loopback port.

## Live tests

The live tests run against a real server, over both transports. Set the server with these variables:

| Variable | Default |
| --- | --- |
| `CAMUS_LIVE_ENDPOINT` | `http://localhost:5095` |
| `CAMUS_LIVE_GRPC_ENDPOINT` | `http://localhost:5096` |
| `CAMUS_LIVE_DATABASE` | `camusdb_ts_live` |
| `CAMUS_LIVE_USER`, `CAMUS_LIVE_PASSWORD` | none, for a server with authentication off |

Some tests need a newer server or a server setting. Each group has its own variable, such as `CAMUS_LIVE_EDITIONS=true`. The comment at the top of `test/live/live.test.ts` lists them all.

Each test makes its own table and drops it after, so a run leaves nothing behind.
