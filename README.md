# MCP Web

A Rust MCP server for searching the web and reading public pages. Connect an MCP client at `https://<your-host>/mcp` with an `Authorization: Bearer <MCP_AUTH_TOKEN>` header. The dashboard at `/` can copy the endpoint, bearer key, or a complete client configuration.

| Tool | Input | Result |
| --- | --- | --- |
| `search` | `{"query":"How does Docker Compose wait for a healthy dependency?"}` | A Gemini summary with direct, numbered citations. Open each source to check details and differences of opinion. |
| `fetch` | `{"url":"https://www.postgresql.org/support/versioning/"}` | Page Markdown. |
| `fetch` with a prompt | Add `"prompt":"When does support for version 18 end?"` | An answer with quotations verified against the page and their line numbers. |

## Run with Docker Compose

1. Download [compose.yaml](compose.yaml). Set `GEMINI_API_KEY` and a random `MCP_AUTH_TOKEN` in a local `.env` file. Set `MCP_ALLOWED_HOSTS` to your public hostname.
2. Run `docker compose pull && docker compose up -d --no-build`. The app and browser generate and share a private browser key on first startup.
3. Point your reverse proxy at port 3000 on the app container. For local use, publish `127.0.0.1:3000:3000` on the `mcp-web` service. Open the dashboard and enter the MCP bearer token.

The app image is `ghcr.io/bgwastu/mcp-web:latest` for Linux amd64 and arm64. To build from source, clone this repository and run `docker compose up --build -d`.

## Gemini keys

Set `GEMINI_API_KEY` to one key or a comma-separated list. MCP Web shares requests across available keys. Prompted fetches try Gemma first, then Flash-Lite.

The dashboard shows key health, grounding quota, and Gemini API spending for every project linked to the billing account.

<details>
<summary>Show remaining grounding quota</summary>

1. [Create one service account](https://console.cloud.google.com/iam-admin/serviceaccounts). With Docker Compose, download its JSON key and save it as `google/credentials.json`. On Google Cloud you can attach the service account to the server instead.
2. In each Gemini project, [enable Cloud Monitoring](https://console.cloud.google.com/apis/library/monitoring.googleapis.com) and [grant that account Monitoring Viewer](https://console.cloud.google.com/iam-admin/iam). Use the same service account email even if another Google account owns the project.
3. Label the keys with their owning project IDs, for example `GEMINI_API_KEY=project-a:key1,project-a:key2,project-b:key3`, and run `docker compose up -d --force-recreate mcp-web camofox`.

Google includes 5,000 search queries per month on the Gemini 3+ paid plan. Each configured project has one monthly balance, even when it has several keys. The dashboard shows each project’s monitored usage. With project-labeled keys, MCP Web also enforces one shared limit of 5,000 queries across the server. Both tools pause at zero or if monthly usage cannot be checked. Requests already in flight and queries Google reports later can exceed the limit. A single request can run several queries. Google Cloud Monitoring reports project usage, while Google Billing determines which queries are free. [Google Search grounding pricing](https://ai.google.dev/gemini-api/docs/google-search#pricing)

</details>

<details>
<summary>Usage API and request logs</summary>

Use `/usage?period=month` or `/usage?period=all` for key health and call counts. Add `&source=google&project=PROJECT_ID` for quota details. To show project spending, enable standard usage cost export for your billing account and set `GOOGLE_BILLING_TABLE` to its table (`project.dataset.table`) and `GOOGLE_BILLING_ACCOUNT` to the account ID. The reporting account needs BigQuery Data Viewer on the dataset, BigQuery Job User on its project, and Billing Viewer on the account. Exported totals include credits and update daily. New exports can take up to five days to backfill.

Request logs expire after seven days. Clearing them keeps the usage counters.

</details>
