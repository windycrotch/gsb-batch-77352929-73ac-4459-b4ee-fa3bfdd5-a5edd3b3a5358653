---
organization: Turbot
category: ["internet"]
icon_url: "/images/plugins/turbot/hypothesis.svg"
brand_color: "#BD1C2B"
display_name: "Hypothesis"
short_name: "hypothesis"
description: "Steampipe plugin to query Hypothesis annotations."
og_description: "Query Hypothesis with SQL! Open source CLI. No DB required."
og_image: "/images/plugins/turbot/hypothesis-social-graphic.png"
engines: ["steampipe", "sqlite", "postgres", "export"]
---
# Hypothesis + Steampipe

[Hypothesis](https://hypothes.is) is a web annnotation system.

[Steampipe](https://steampipe.io) is an open-source zero-ETL engine to instantly query cloud APIs using SQL.

List annotations on `www.example.com`, with at least one tag, by a user other than `judell`:

```sql
select
  username,
  tags
from
  hypothesis_search
where
  query = 'uri=https://www.example.com'
and jsonb_array_length(tags) > 0
and username !~ 'judell'
```

```shell
+----------+--------------------------------------------------------------+
| username | tags                                                         |
+----------+--------------------------------------------------------------+
| ryany25  | ["asdf;","asdfaasdf"]                                        |
| ryany25  | ["T-cell acute lymphoblastic leukemia-associated antigen 1"] |
| robins80 | ["rikersierra1"]                                             |
| robins80 | ["HypothesisTest","3219099"]                                 |
| robins80 | ["HypothesisTest","3219099"]                                 |
+----------+--------------------------------------------------------------+
```

## Documentation

- **[Table definitions & examples →](/plugins/turbot/hypothesis/tables)**

## Get started

### Install

Download and install the latest Hypothesis plugin:

```bash
steampipe plugin install hypothesis
```

### Credentials

| Item | Description |
| - | - |
| Credentials | Get your API token from the [Hypothesis service](https://hypothes.is/account/developer) (you must be logged in to Hypothesis to view this page). The token is optional. Without it, you can still query the Hypothesis public layer.

### Configuration

Installing the latest hypothesis plugin will create a config file (`~/.steampipe/config/hypothesis.spc`) with a single connection named `hypothesis`:

If you are a Hypothesis user wanting to query your own private notes, or notes in private groups you belong to, then uncomment `#token` and provide your API token.

```hcl
connection "hypothesis" {
  plugin = "hypothesis"
  #token = "6879-35....3df5"
}
```

### Environment variables

| Variable | Description |
| - | - |
| `H_TOKEN` | API token, used when `token` is not set in the connection config. |
| `HYPOTHESIS_API_BASE` | API base URL, used when `base_url` is not set in the connection config. Defaults to `https://hypothes.is`. |

Connection config values take precedence over environment variables.

### Error reporting

Both tables classify upstream failures so you can tell them apart in query
results: `[auth]` (invalid token), `[rate_limit]` (HTTP 429), `[network]`
(connection failures), `[server]` (HTTP 5xx), `[config]` (missing token for
`hypothesis_profile`) and `[circuit_open]` (too many consecutive upstream
failures; queries fail fast for a cooldown period instead of retrying
endlessly). A failed query never crashes the plugin process.

### Local testing

A reproducible mock of the Hypothesis API lives in `mock/`:

```bash
go run ./mock -addr 127.0.0.1:9999 -token test-token
```

Point the plugin at it with `base_url = "http://127.0.0.1:9999"` (or
`HYPOTHESIS_API_BASE`). The mock serves 20 pages of 50 deterministic
annotations with 20ms latency per page, enforces the bearer token on
`/api/profile`, and injects 401/429/500 errors for
`user=trigger-auth|trigger-ratelimit|trigger-error|trigger-flaky` searches.


