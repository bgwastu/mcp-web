# MCP Web

A small Rust MCP server for web search and reading public pages. Search is answered by Google AI Mode in your own browser, with [Parallel Search](https://docs.parallel.ai) as the fallback.

[![AI Assisted](https://www.aihonestybadge.com/badges/ai-assisted-small.svg)](https://www.aihonestybadge.com/ai-assisted-badge)

![MCP Web dashboard with sample data](screenshots/dashboard-demo.jpg)

## Tools

- `search` takes a question. When a browser is connected it returns the Google AI Mode answer and its sources. Otherwise it returns page excerpts from Parallel. Every result names which one answered.
- `fetch` takes a public URL and returns Markdown for web pages and supported documents (PDF, DOCX, XLSX, XLS, PPTX and IPYNB).

Google answers are cached for six hours and pages for 30 minutes, in SQLite, so they survive restarts. Parallel results and failures are not cached.

## Browsers

Any number of browsers can connect to the server with the extension in [`extension/`](extension). Each search goes to the least busy one, in a hidden frame: no tab or window opens. Parallel answers instead when:

- no browser is connected,
- a browser does not confirm a search within 3 seconds (a sleeping laptop),
- Google shows a CAPTCHA or a usage limit (that browser then rests for 30 minutes or 6 hours), or
- no browser has a finished answer in time.

The extension connects out to the server over a WebSocket, so the browser needs no open port.

> Google's terms do not allow automated access to Search. Running this uses your Google session and may get CAPTCHAs or limits on it. Decide whether you accept that.

### Install on macOS

```sh
curl -fsSL https://raw.githubusercontent.com/bgwastu/mcp-web/main/updater/install.sh | bash
```

This downloads the latest [release](https://github.com/bgwastu/mcp-web/releases) and checks for a new one every 15 minutes. Then:

1. Open `chrome://extensions`, turn on Developer mode, choose **Load unpacked** and pick `~/.local/share/mcp-web/extension`.
2. Open your dashboard, sign in with the token, click the extension's icon and choose **Connect this browser**.

It reconnects on its own after that, and reloads itself when a new version is downloaded. Because updates install unattended, protect the GitHub account that publishes them with two-factor authentication. On other systems, unpack the release zip and load that folder.

## Run

1. Get a [Parallel API key](https://platform.parallel.ai).
2. Set `PARALLEL_API_KEY` and a long random `MCP_AUTH_TOKEN` in `.env`.
3. Run `docker compose pull && docker compose up -d --no-build`, then point your reverse proxy to port 3000 and set `MCP_ALLOWED_HOSTS` to your host name. The proxy must pass WebSockets on `/ext`.

`MCP_AUTH_TOKEN` is the only secret you handle: MCP clients send it to `/mcp` as a bearer token, you sign in to the dashboard at `/` with it, and connected browsers use it. Changing it disconnects them all until they are connected again.

The image supports Linux amd64 and arm64: `ghcr.io/bgwastu/mcp-web:latest`. Request logs expire after seven days. Clearing them keeps search counts.

## License

[MIT](LICENSE). The extension adapts code from [google-ai-mode-mcp](https://github.com/timoncool/google-ai-mode-mcp) and bundles Turndown, both MIT; see [their notices](extension/LICENSE-google-ai-mode-mcp).
