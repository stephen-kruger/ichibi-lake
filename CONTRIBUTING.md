# Contributing

Thanks for considering a contribution to ichibi-lake. Issues and pull requests are welcome.

## Development setup

Prerequisites match [README §4.2](README.md#42-native-nodejs): Node.js 22 or newer.

```sh
npm ci
```

The gateway itself also needs PostgreSQL (and Kafka, if you exercise those paths). The Docker Compose stack in `docker/` is the supported way to run it; see [README §1](README.md#1-quick-start).

## Tests

Suites that do not need a running gateway:

```sh
npm run test:unit
npm run test:zip
npm run test:storage-config
```

GitHub Actions runs those three on every push and pull request (`.github/workflows/ci.yml`).

`npm test` runs the full suite, including integration tests. Start the Compose stack first and let the tests read the API key and port from `docker/.env`, or set `BASE_URL`, `API_KEY`, and optionally `ALT_API_KEY`. Details are in [README §15](README.md#15-testing).

## Pull requests

- Open a pull request against `main` with a short description of the behavior change and how you tested it.
- Keep the change focused. Match the style of the surrounding code.
- Update `README.md` when you change configuration, endpoints, or operator-facing behavior.
- Do not commit API keys, passwords, hostnames, or addresses from a private environment. The development key in `docker/.env.example` is a public local default; use your own key for anything shared.
- The license is MIT. By contributing, you agree that your contribution is licensed under the terms in `LICENSE`.

## Reporting issues

Use the bug report or feature request template. For a suspected vulnerability, follow `SECURITY.md` and do not open a public issue.
