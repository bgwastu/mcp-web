# MCP Web

A small Rust MCP server for Google grounded web search and reading public pages. Connect to `https://<your-host>/mcp` with an `Authorization: Bearer <MCP_AUTH_TOKEN>` header. The dashboard at `/` shows usage and copies client configuration.

| Tool | Input | Result |
| --- | --- | --- |
| `search` | `{"query":"How does Docker Compose wait for a healthy dependency?"}` | Gemini summary with numbered citations. Open the cited pages to check details and differing views. |
| `fetch` | `{"url":"https://www.postgresql.org/support/versioning/"}` | Page Markdown. |
| `fetch` with a prompt | Add `"prompt":"When does support for version 18 end?"` | Answer with quotations checked against the page. |

## Run with Docker Compose

1. Download [compose.yaml](compose.yaml). Set `GEMINI_API_KEY`, `GOOGLE_PROJECT_ID`, and a random `MCP_AUTH_TOKEN` in `.env`.
2. Run `docker compose pull && docker compose up -d --no-build`.
3. Point your reverse proxy to port 3000 and open the dashboard.

The app image supports Linux amd64 and arm64 at `ghcr.io/bgwastu/mcp-web:latest`. To build locally, clone this repository and run `docker compose up --build -d`.

## Grounding quota and spending

MCP Web uses one Gemini API key from one Google Cloud project. Set `GOOGLE_PROJECT_ID` to that project. Search and prompted fetch pause when Google reports no monthly free grounding queries left. The dashboard checks the same project’s usage.

To show Gemini API spending, set `GOOGLE_BILLING_TABLE` to the standard billing export table. The reporting account needs BigQuery Data Viewer on the dataset, BigQuery Job User on the table’s project, and Billing Viewer on the billing account. Totals include credits and update daily. New exports can take up to five days to appear.

To show grounding usage, provide a Google service account at `google/credentials.json` with Monitoring Viewer on the Gemini project and Cloud Monitoring API enabled. On Google Cloud, an attached service account can be used instead.

Request logs expire after seven days. Clearing logs does not clear usage counters.
