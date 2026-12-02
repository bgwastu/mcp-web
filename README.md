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

Start with one key in `GEMINI_API_KEY`. If you add more, separate them with commas. MCP Web takes turns using them. When a model hits its quota, MCP Web tries another available key. For page questions, it tries Gemma first, then Flash-Lite.

The dashboard shows which keys work and how many calls this server made. Google tracks remaining quota by project. Two keys in the same project share one allowance.

<details>
<summary>Show Google’s quota and spending in the dashboard (optional)</summary>

1. Label each key with its Google project ID, for example `GEMINI_API_KEY=project-a:key1,project-a:key2,project-b:key3`.
2. For **quota**, enable the Cloud Monitoring API and give one service account the Monitoring Viewer role on each project. With Compose, save its JSON as `google/credentials.json`. On Google Cloud, you can use an attached service account.
3. For **spending**, enable a [billing export to BigQuery](https://cloud.google.com/billing/docs/how-to/export-data-bigquery-setup) once per billing account. Set `GOOGLE_BILLING_TABLE` to `project.dataset.table`. Give the service account BigQuery Data Viewer on the dataset and BigQuery Job User on the project containing it.

Quota works without a billing export. If Google hasn’t reported a figure, the dashboard shows **Unavailable**. You can also check spending directly in [Google AI Studio](https://aistudio.google.com/spend).

</details>

<details>
<summary>Usage API and request logs</summary>

Use `/usage?period=month` or `/usage?period=all` for key health and call counts. Add `&source=google&project=PROJECT_ID` for Google’s figures. Spending uses the billing currency and covers the invoice month or the available export history.

Request logs expire after seven days. Clearing them keeps the usage counters.

</details>
