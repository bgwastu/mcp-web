# <img src="extension/icons/mcp-web.svg" width="36" align="center" alt=""> MCP Web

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

`fetch` reads Reddit threads from the [Arctic Shift](https://github.com/ArthurHeitmann/arctic_shift) archive. When that fails, a connected browser loads the thread in a hidden frame, without your Reddit cookies, and returns the comments the page shows, which can be fewer than the whole thread.

### Install or update manually

1. [Download the latest extension ZIP](https://github.com/bgwastu/mcp-web/releases/latest/download/mcp-web-extension.zip) and unzip it into a permanent folder.
2. In Chrome open `chrome://extensions`, enable **Developer mode**, choose **Load unpacked** and select the folder containing `manifest.json`.
3. Sign in to the dashboard in that browser. Click the extension icon and choose **Connect this browser**.

To update, replace the contents of the same folder with the new release, then click **Reload** on the extension card. On Macs that used the former updater, keep using `~/.local/share/mcp-web/extension`. No scheduled downloads are needed.

**Remove** disconnects a browser and blocks its saved ID from reconnecting, even after a server restart. To pair again, use **Connect this browser** with an updated extension after it shows the rejection. Removal does not revoke the shared token. Rotate it if a device is lost.

## Run

1. Get a [Parallel API key](https://platform.parallel.ai).
2. Set `PARALLEL_API_KEY` and a long random `MCP_AUTH_TOKEN` in `.env`.
3. Run `docker compose pull && docker compose up -d --no-build`, then point your reverse proxy to port 3000 and set `MCP_ALLOWED_HOSTS` to your host name. The proxy must pass WebSockets on `/ext`.

`MCP_AUTH_TOKEN` is the only secret you handle: MCP clients send it to `/mcp` as a bearer token, you sign in to the dashboard at `/` with it, and connected browsers use it. Changing it disconnects them all until they are connected again.

The image supports Linux amd64 and arm64: `ghcr.io/bgwastu/mcp-web:latest`. Request logs expire after seven days. Clearing them keeps search counts.

## License

[MIT](LICENSE). The extension adapts code from [google-ai-mode-mcp](https://github.com/timoncool/google-ai-mode-mcp) and bundles Turndown, both MIT; see [their notices](extension/LICENSE-google-ai-mode-mcp).
