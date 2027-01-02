# Switchyard usage ledger

**What every team spent, call by call.** The usage ledger is the [Switchyard](https://github.com/switchyard-hq/switchyard-platform) service that records the usage of every LLM call llm-gateway serves, keeps each team's daily spend totals, and answers two questions: what has finance spent (the admin spend reports) and what has this team spent this month (the internal API the gateway seeds its budgets from).

[![Quality checks](https://github.com/switchyard-hq/usage-ledger/actions/workflows/quality-checks.yml/badge.svg)](https://github.com/switchyard-hq/usage-ledger/actions/workflows/quality-checks.yml)
[![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=switchyard-hq_usage-ledger&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=switchyard-hq_usage-ledger)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=switchyard-hq_usage-ledger&metric=coverage)](https://sonarcloud.io/summary/new_code?id=switchyard-hq_usage-ledger)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

## Where it sits

```text
llm-gateway ──(Kafka: switchyard.usage.v1)──▶ usage-ledger ──▶ PostgreSQL (usage_ledger)
llm-gateway ──GET /internal/v1/teams/{id}/month-spend──▶ usage-ledger
usage-ledger ──POST /internal/v1/session-check──▶ team-manager
edge (/admin/v1/spend/, /admin/v1/reports/, /admin/v1/keys/last-used) ──▶ usage-ledger
```

It talks to the other services only through these contracts, whose canonical copies live in the switchyard-platform repo's [`contracts/`](https://github.com/switchyard-hq/switchyard-platform/tree/main/contracts); `resources/contracts/` holds this service's copies, and CI fails if they drift (`make check-contracts`).

| Contract | Role |
|---|---|
| `events/usage-event.v1.json` | consumes, as consumer group `switchyard-ledger` |
| `http/usage-ledger-internal.v1.yaml` | serves |
| `http/team-manager-internal.v1.yaml` | calls, to know who a console session belongs to |

## What it does

| | Behaviour | Proven by |
|---|---|---|
| Records usage once | Every usage event becomes one row; a redelivered event (same `event_id`) changes nothing; an event that breaks the contract is skipped and counted | `TestSpendReports_FinanceSeesEveryCallOnce` |
| Spend reports | Month-to-date spend per team; spend by team, model or day over up to a year; each key's last use | `TestSpendReports_FinanceSeesEveryCallOnce` |
| Console sign-in | The reports open to anyone signed in to the console, whatever their role, and to the admin token; team-manager is asked on every request, so signing out counts at once | `TestSpendReports_NeedASessionOrTheAdminToken` |
| Budget seeding | `GET /internal/v1/teams/{team_id}/month-spend?month=YYYY-MM`, behind the shared service token | `TestMonthSpend_*` |
| Retention | Raw events older than `retention.keep` (90 days) are deleted in batches; daily totals are kept | `internal/app/retention`, `internal/infra/postgres` |

A team the ledger has no usage for has spent 0: team-manager, not the ledger, knows which teams exist.

## API

| Route | Auth | Use |
|---|---|---|
| `GET /admin/v1/spend/month-to-date?team=&month=` | admin | a team's spend in a month |
| `GET /admin/v1/reports/spend?from=&to=&group_by=team\|model\|day` | admin | spend report |
| `GET /admin/v1/keys/last-used` | admin | each key's last use |
| `GET /internal/v1/teams/{team_id}/month-spend?month=` | service token | budget seeding (never routed by the edge) |
| `GET /health`, `GET /ready` | none | liveness; readiness (the database answers) |
| `GET /metrics` | none | Prometheus metrics (`switchyard_ledger_*`, `switchyard_http_*`) |
| `GET /openapi.yaml`, `GET /docs` | none | the spec, generated from code (`make docs`), and Swagger UI |

*admin* is the console's session cookie or `Authorization: Bearer <admin token>`. While team-manager is down, sessions get a 503 and the admin token still works.

## Configuration

One file per profile, `resources/config/configuration-<profile>.yaml`, picked by `PROFILE` (default `local`) or `-config <path>`. Secrets come only from the environment variables the file names:

| Variable | Holds |
|---|---|
| `DATABASE_URL` | the PostgreSQL DSN (`database.dsn_env`) |
| `SWITCHYARD_ADMIN_TOKEN` | the admin token, 32+ characters (`admin_api.admin_token_env`) |
| `SWITCHYARD_SERVICE_TOKEN` | the token the services share, 32+ characters (`internal_api.service_token_env`) |

## Development

Go 1.27 and Docker (for sqlc, integration and e2e tests). `make help` lists every target; the everyday ones:

```sh
make all              # tidy, docs, lint, unit tests, build: everything a PR needs without Docker
make test-integration # PostgreSQL and Kafka adapters against real containers
make test-e2e         # the real service, as main.go wires it, over PostgreSQL and Kafka
make cover            # unit, integration and e2e coverage merged; fails under 90%
make docker           # the image, failing over its 15 MB budget
```

Layout: `cmd/usage-ledger` (composition root and the e2e spec), `internal/domain/usage` (events, periods, report grouping), `internal/app/retention`, `internal/infra/{postgres,usageconsumer,rest,metrics}`, `internal/integrations/teammanager` (session check), `resources/` (configs, migrations, queries, contract copies). Start-up and shutdown, config, secrets, logging, telemetry, the Kafka consumer, the HTTP client and the standard routes come from [go-service-kit](https://github.com/hammadallauddin/go-service-kit).

To run the whole system, use the switchyard-platform repo's Docker Compose stack.

## License

[Apache 2.0](LICENSE)
