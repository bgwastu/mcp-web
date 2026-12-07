# MCP Web

A small Rust MCP server for Google-grounded web search and reading public pages.

![MCP Web dashboard with sample data](screenshots/dashboard-demo.jpg)

The dashboard follows your device’s light or dark appearance.

## Tools

- `search` takes a question and returns a Markdown summary with numbered citations when available. Answers without citations are labeled.
- `fetch` takes a public URL and returns the page as Markdown. PDF, DOCX, XLSX, XLS, PPTX and IPYNB files are converted to Markdown as well, with a note on top to download the file for the full view. It does not call Gemini.

Successful results are cached in SQLite and survive restarts: searches for six hours, pages for 30 minutes. Failures are not cached.

## Run

1. Create one Gemini API key and note its Google Cloud project ID.
2. Give a service account Monitoring Viewer on that project. Enable the Cloud Monitoring API, then mount its JSON at `google/credentials.json`. On Google Cloud, attach the service account to the server instead.
3. Set `GEMINI_API_KEY`, `GOOGLE_PROJECT_ID`, and a random `MCP_AUTH_TOKEN` in `.env`.
4. Run `docker compose pull && docker compose up -d --no-build`, then point your reverse proxy to port 3000.

The dashboard is at `/`; connect an MCP client to `/mcp` with the bearer token. Search stops when Google reports that the project’s monthly free grounding allowance is used.

To show spending, enable standard Cloud Billing export and set `GOOGLE_BILLING_TABLE` to its `project.dataset.table` name. The image supports Linux amd64 and arm64: `ghcr.io/bgwastu/mcp-web:latest`.

Request logs expire after seven days. Clearing them keeps usage counts.

Licensed under the [MIT License](LICENSE).

AI-assisted and human-validated
