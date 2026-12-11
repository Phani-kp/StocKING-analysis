# Live Tape

A real-time stock dashboard. Prices stream trade by trade and the screen updates every second.

- **Green and red boards**: every tracked stock that is up or down today, side by side, filterable by FAANG, Nasdaq leaders, $100–200 and under $100
- **Charts**: Live (1 point per second), 1 day, 5 days, 1 month, 6 months, 1 year
- **Latest news** for the selected stock
- **Paper trading** with $10,000 of pretend money, and **price alerts** with sound and pop-ups (saved in your browser)
- Market status with countdown, light/dark theme, keyboard shortcuts (press `?`)

No npm packages. Needs Node.js 22 or newer.

## Run it on your computer

```bash
npm start
```

Open http://localhost:8787. In VS Code you can also press **F5** ("Run Live Tape"), which opens the browser for you.

## Project layout

| File | What it does |
|---|---|
| `server.mjs` | Connects to the price stream, keeps the latest prices, and pushes them to browsers every second. Also serves news and longer chart ranges. |
| `public/index.html` | The whole dashboard page (HTML, CSS and JavaScript). |
| `watchlist.json` | Created on first run: your ticker groups. Edit it to change the default lists. |

## Publish to GitHub from VS Code

1. Open this folder in VS Code.
2. Open **Source Control** (Ctrl+Shift+G) and click **Publish to GitHub**.
3. Pick **private** or **public**, and keep all files selected.

## Put it on your personal website

### Netlify (free)

Connect the repo in Netlify (Add new site > Import from GitHub). `netlify.toml` at the top of the repo sets everything up, so leave the build settings empty.
On Netlify there is no `server.mjs`: the page connects to the live price stream itself (`public/engine.js`), and a small function (`netlify/functions/api.mjs`) fetches history, charts, search and news.
Differences from the server version: your ticker list is saved in your browser, and `SITE_PASSWORD` / `LOCK_TICKERS` don't apply.

### Hosts that run the Node server

Options with free tiers:

- **Render**: New > Blueprint > choose your GitHub repo. `render.yaml` (at the top of the repo) sets everything up and asks you for a password.
- **Railway** or **Fly.io**: deploy from the repo; the `Dockerfile` works on both. Add a `SITE_PASSWORD` variable in their settings.

### Keep it private

Set the environment variable `SITE_PASSWORD` on the host. The browser then asks for a password before showing anything (type anything as the user name). Your browser remembers it, so you only enter it once. On your own computer, leave it unset.

You can still add and remove tickers from the page. If you ever want to freeze the list, set `LOCK_TICKERS=1`.

Tip: on Render's free plan the site sleeps after about 15 minutes with no visitors, and the first visit after that takes up to a minute to wake.

## Data source

Prices and news come from Yahoo Finance's public, unofficial endpoints. That's fine for a private dashboard you use yourself. Keep the password on so it stays personal, and note that Yahoo can change these endpoints without notice. If you ever open the site to other people, switch to a licensed market-data API (for example Finnhub, Polygon/Massive, Alpaca or Twelve Data).

Not investment advice. Paper trading uses pretend money.
