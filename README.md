# <img src="extension/icons/mcp-web.svg" width="36" align="center" alt=""> MCP Web

A small Rust MCP server for web search and reading public pages. Search is answered by Google AI Mode in your own browser, with [Parallel Search](https://docs.parallel.ai) as the fallback.

[![AI Assisted](https://www.aihonestybadge.com/badges/ai-assisted-small.svg)](https://www.aihonestybadge.com/ai-assisted-badge)

![MCP Web dashboard with sample data](screenshots/dashboard-demo.jpg)

## Tools

- `search` takes a question. When a browser is connected it returns the Google AI Mode answer with numbered source links. Otherwise it returns page excerpts from Parallel. The result says nothing about which answered; the request history in the dashboard does.
  - `raw` skips Google and returns Parallel's results as they are: ten, each with its title, link, publish date when it has one, and the start of what the page says. It needs `PARALLEL_API_KEY`.
  - `max_age_days` limits the age of the sources. Parallel gets it as a date. Google is asked in words, and said so when nothing recent had been published.
- `fetch` takes a public URL and returns Markdown for web pages and supported documents (PDF, DOCX, XLSX, XLS, PPTX and IPYNB). Links in a page come out as absolute URLs, and an RSS, Atom or JSON feed comes out as one dated, linked line per entry with the start of its text.
  - `max_chars` and `offset` read a long page in parts. Asked for neither, `fetch` returns the whole page: how much of it to keep is for the client to decide. A part that is not the end says where to go on.

SQLite keeps Google answers for six hours, Reddit pages for ten minutes and other pages for 30 minutes across restarts. Search cache entries distinguish case, internal whitespace and the age limit. Parallel results and failures are not cached.

## Browsers

Any number of browsers can connect to the server with the extension in [`extension/`](extension). A browser is asked one question at a time, a few seconds after the last, in a hidden frame: no tab or window opens. Each question ends with a request to research thoroughly, to be objective, not agreeable, and to link the primary source of each claim and date what it reports (`RESEARCH` in `src/search.rs`), which is why an answer can take a while.

A search waits for a browser that is busy or resting, up to 4 minutes, rather than fall back at once. While it waits, the server sends a notification every 20 seconds, which keeps a proxy such as Cloudflare from cutting the reply after 100 seconds of silence. Set your MCP client's tool timeout to 6 minutes or more: that is the longest a search takes before Parallel answers. A client that gives up sooner also cancels the browser's work.

Parallel answers instead when:

- the search asks for `raw` results,
- no browser is connected,
- every browser rests for longer than the search can wait (a usage limit rests one for 6 hours),
- a browser does not confirm a question within 3 seconds (a sleeping laptop),
- three questions in a row fail: a CAPTCHA, only a list of web results, or no finished answer within 90 seconds, or
- Google answers without citing a site the question asked for.

After a CAPTCHA a browser rests for a minute, then twice as long after each one in a row, up to 30 minutes, and the search that met it waits out the rest and asks again. Its next answer from Google, or solving the CAPTCHA, ends the rest: the extension icon shows `!` and its popup has a **Solve it** button, and a search that is waiting goes on at once.

Search operators are what make Google doubt a browser: 41% of the searches with `site:` met a CAPTCHA in a week of use, against 3% of those without. So operators are turned into words before Google gets the question (`site:docs.rs tokio` asks for `docs.rs tokio`), and Parallel gets them as source settings.

The extension connects out to the server over a WebSocket, so the browser needs no open port.

`fetch` reads Reddit through a connected browser that is signed in to Reddit, as the person who owns it. A thread comes with its scores and its first 500 comments (the rest are counted), and a subreddit's list in any sort (`hot`, `new`, `top` or `controversial` with a period, `rising`) as 25 posts with their points, comments and age. The extension does this in a Reddit tab it opens in the background and closes after about a minute of no use. The server sends it names and ids, never an address, and it builds what it fetches itself.

Reddit lets a session read 100 threads in 10 minutes and says how many are left with each answer. The server keeps 5 for the person, and when a browser is out of them it says when to retry instead of asking. Lists are loaded the way the page loads more posts, which has a larger limit. Reddit search is not read: `search` with `site:reddit.com` finds threads. Reddit's policy does not allow collecting its data without approval, and an account used this way can be limited, so sign the browser profile in to an account you can afford that for.

Without such a browser, or when Reddit turns it away, a thread comes from the [Arctic Shift](https://github.com/ArthurHeitmann/arctic_shift) archive, whole thread at once. The archive runs days behind and keeps a post's first score until it catches up, so scores are shown only for posts over five days old. A thread it does not have yet is loaded by a connected browser in a hidden frame, without your Reddit cookies, which returns the comments the page shows, often fewer than the whole thread. A thread that none of these read is last asked of Google AI Mode through a connected browser, and the answer says so: it reads Google's own copy of the page, with the comments word for word but no scores, and the copy can be hours old. A thread under about an hour old often has no copy yet, and lists are not asked of it, because it gave stale rankings for them. These reads have a 7½-minute deadline. Allow at least eight minutes in the client for Reddit threads. A subreddit's newest posts also come from the archive then. Pages are kept for 10 minutes.

### Install or update manually

1. [Download the latest extension ZIP](https://github.com/bgwastu/mcp-web/releases/latest/download/mcp-web-extension.zip) and unzip it into a permanent folder.
2. In Chrome open `chrome://extensions`, enable **Developer mode**, choose **Load unpacked** and select the folder containing `manifest.json`.
3. Sign in to the dashboard in that browser. Click the extension icon and choose **Connect this browser**.

To update, replace the contents of the same folder with the new release, then click **Reload** on the extension card. On Macs that used the former updater, keep using `~/.local/share/mcp-web/extension`. No scheduled downloads are needed.

**Remove** disconnects a browser and blocks its saved ID from reconnecting, even after a server restart. To pair again, use **Connect this browser** with an updated extension after it shows the rejection. Removal does not revoke the shared token. Rotate it if a device is lost.

## Run

1. Get a [Parallel API key](https://platform.parallel.ai).
2. Set `PARALLEL_API_KEY` and a long random `MCP_AUTH_TOKEN` in `.env`. Set `GITHUB_TOKEN` too if you read GitHub often: without it the API's shared limit blocks `fetch` from busy addresses.
3. Run `docker compose pull && docker compose up -d --no-build`, then point a reverse proxy on the host to `127.0.0.1:3000` (or `mcp-web:3000` on the Compose network) and set `MCP_ALLOWED_HOSTS` to your host name. The proxy must pass WebSockets on `/ext`.

`MCP_AUTH_TOKEN` is the only secret you handle: MCP clients send it to `/mcp` as a bearer token, you sign in to the dashboard at `/` with it, and connected browsers use it. Changing it disconnects them all until they are connected again.

The image supports Linux amd64 and arm64: `ghcr.io/bgwastu/mcp-web:latest`. Request logs expire after seven days. Clearing them keeps search counts.

## License

[MIT](LICENSE). The extension adapts code from [google-ai-mode-mcp](https://github.com/timoncool/google-ai-mode-mcp) and bundles Turndown, both MIT; see [their notices](extension/LICENSE-google-ai-mode-mcp).
