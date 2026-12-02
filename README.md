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

Use one key or a comma-separated list in `GEMINI_API_KEY`. For project reporting use `project-a:key1,project-a:key2,project-b:key3`. Search and prompted fetch share a round-robin key pool. A quota response temporarily pauses that model for keys in the same identified project. Prompted fetch tries Gemma 4 31B first, then Google’s latest Flash-Lite if Gemma is unavailable or its answer cannot be verified.

The dashboard checks key access against Google and shows observed call counts. Google reports grounding quota and billed costs at the **project** level. Keys in the same project see the same figures. Missing reports appear as unavailable.

## Optional Google reports

Use one reporting service account across all your Gemini projects. With Compose, place its JSON at `google/credentials.json` beside the Compose file. An attached service account on Google Cloud can also supply credentials. The server uses the project IDs attached to the Gemini keys to select each report.

- **Grounding left today** requires Monitoring Viewer on each Gemini project and the Cloud Monitoring API. The dashboard matches Google's daily limit and usage series since midnight Pacific. Metrics can arrive a few minutes late.
- **Billed cost** requires a [Cloud Billing export to BigQuery](https://cloud.google.com/billing/docs/how-to/export-data-bigquery-setup). Set `GOOGLE_BILLING_TABLE` to the standard or detailed `project.dataset.table`. Grant the reporting identity BigQuery Data Viewer on the dataset and BigQuery Job User on the query project (the project containing the table). The report sums exported Gemini API costs and credits in the billing currency. The period selector uses the invoice month or all available export history. One export or compatible view can cover multiple Gemini projects.

Authenticated endpoints include `/usage?period=month|all` for key health and local counters, and `/usage?source=google&project=PROJECT_ID&period=month|all` for Google's figures. The dashboard keeps request logs for seven days. Clearing logs deletes stored requests and responses while preserving usage counters.
