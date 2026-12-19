# Security Policy

## Supported versions

Security fixes are applied to the latest release.

| Version | Supported |
| ------- | --------- |
| 1.7.1.7 | Yes |
| Older tagged releases | No |

## Reporting a vulnerability

Report a suspected vulnerability privately through [GitHub Security Advisories](https://github.com/stephen-kruger/ichibi-lake/security/advisories/new).

Please include:

- the ichibi-lake version (git tag or `package.json` `version`) and how you run it (Compose image, native Node.js)
- the steps to reproduce, including the endpoint or console page
- the impact you observe (for example authentication bypass, data exposure, or injection)

You will get an acknowledgement, and a fix will be coordinated with you before any public disclosure.

Do not open a public GitHub issue for a security report, and do not include live credentials in the report. The development API key shipped in `docker/.env.example` is a local default only.

## Scope

In scope: the gateway (REST, GraphQL, Grafana connector, Kafka endpoints), the admin console, authentication and SQL safeguards, and the published Docker image.

Out of scope: vulnerabilities in DuckDB, DuckLake, PostgreSQL, Kafka, or Grafana themselves. Report those to the upstream projects. A misconfiguration that uses the default development key or the default Postgres password on a network-exposed host is an operator issue; [README §4.3](README.md#43-production-checklist) covers the production checklist.
