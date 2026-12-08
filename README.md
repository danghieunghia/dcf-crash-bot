# DCF Crash Bot

[![CI](https://github.com/danghieunghia/dcf-crash-bot/actions/workflows/ci.yml/badge.svg)](https://github.com/danghieunghia/dcf-crash-bot/actions/workflows/ci.yml)
[![CodeQL](https://github.com/danghieunghia/dcf-crash-bot/actions/workflows/codeql.yml/badge.svg)](https://github.com/danghieunghia/dcf-crash-bot/actions/workflows/codeql.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A Telegram-controlled auto-betting bot for the **Crash** game on [Degen Coin Flip](https://app.degencoinflip.com/crash) (Solana).

It talks to the Solana network and the game's API directly. You don't need a browser, a wallet extension or a PC that stays on. A small Linux VM, such as a free cloud instance, is enough, and you control everything from Telegram on your phone.

> ⚠️ **Read this first**
> - This is an unofficial, community project. It is not affiliated with Degen Coin Flip.
> - Crash is gambling. Every strategy in this bot can and will lose money. Only bet what you can afford to lose.
> - The bot needs the **private key** of the betting wallet. **Use a dedicated burner wallet** that only holds what you are willing to risk. Never reuse your main wallet.
> - Check that using bots is allowed by the game's terms and by the laws where you live. You use this software at your own risk. See [LICENSE](LICENSE).

---

## Features

- **Manual betting:** bet n rounds with a fixed amount and auto-cashout.
- **Signal-based chains**, on one server or both servers (Crashley and Baby) in parallel:
  - `/autoall`: the previous round crashed above a threshold, so bet a chain of up to n rounds.
  - `/autohot`: enough recent rounds ran hot (e.g. 2 of the last 5 above 10x), so bet a chain.
  - `/x100`: a background mode. After a round above 100x, bet on that server until a win or until the rounds run out.
- **Chain rules:**
  - What to do on a win: restart, shrink the chain, or stop after n extra rounds.
  - What to do after a chain: keep waiting, switch autohot→autoall, loop autohot⇄autoall, or go idle.
- **Live updates:** change SOL, cashout, threshold or rounds while a command is running, with no restart.
- **Money management:**
  - Balance check before every bet; the bot pauses until you top up.
  - Take profit / stop loss.
  - Auto-claim winnings.
  - Auto-withdraw a % of profit to another wallet, plus manual `/withdraw` with confirmation.
- **Monitoring:** high-round alerts (`/alert`), the last N rounds (`/history`), and gaps between big multipliers (`/gaps`).
- **Robustness:**
  - Resumes the running command after a restart.
  - Rebroadcasts bets until they land, and simulates them first so a failing bet is never sent.
  - Shares one round watcher per server, so several bots on one host don't trigger rate limits.
- **Quiet mode:** only wins/losses, chain summaries, errors and alerts.

## Screenshots

| `/settings`: every option on one screen | `/status`, results and a 🔔 high-round alert |
|---|---|
| ![Settings](docs/images/settings.png) | ![Status and results](docs/images/status.png) |

_Real numbers from a running bot; the wallet address is hidden._

A typical stretch of Crash results: most rounds bust early, and big multipliers are rare. That is why the bot waits for signals instead of betting every round.

```
🔴  1.19x  🟢  3.14x  🔴  1.22x  🔴  1.54x  🔴  1.07x
🟢  2.08x  🔴  1.29x  🔴  1.20x  🟢  2.10x  🔴  1.41x
🔴  1.12x  🟡 15.71x  🔴  1.34x  🟢  2.55x  🟢  4.96x
🟢  2.94x  🟡 43.46x  🟢  6.57x  🟡 26.49x  🔴  1.76x
🟢  2.01x  🟡 29.20x  🟢  2.46x  🟢  2.16x  🔴  1.27x
🟢  4.49x  🔴  1.78x  🟢  6.27x  🔴  1.62x  🟡277.04x
```

🔴 < 2x · 🟢 2x–10x · 🟡 ≥ 10x

## Requirements

- A Linux host with Python ≥ 3.10. Ubuntu 22.04/24.04 is tested, and a 1 GB RAM VM is enough.
- A Telegram bot token from [@BotFather](https://t.me/BotFather) and your Telegram user ID from [@userinfobot](https://t.me/userinfobot).
- A Solana wallet (burner!) funded with SOL, and its base58 private key.
- Optional but recommended: a free private RPC endpoint (e.g. Helius or QuickNode). The public endpoint is often rate-limited.

## Install (Ubuntu, runs as a systemd service)

```bash
git clone https://github.com/<you>/<repo>.git dcf-bot
cd dcf-bot
bash install.sh                 # installs Python deps, creates the "dcfbot" service
nano .env                       # fill in the values (see below)
sudo systemctl restart dcfbot
journalctl -u dcfbot -f         # follow the logs
```

Then open your bot in Telegram, press **Start**, and send `/help`.

**Update** later, which keeps `.env` and `config.json`:

```bash
cd dcf-bot && bash update.sh
```

**Run a second bot** with a different Telegram token **and** a different wallet. Never share either between two running bots:

```bash
git clone https://github.com/<you>/<repo>.git dcf-bot-2
cd dcf-bot-2 && SERVICE=dcfbot2 bash install.sh && nano .env && sudo systemctl restart dcfbot2
```

Both bots share a round cache in `/tmp/dcf-feed`, so they don't double the API load.

## Configuration (`.env`)

| Key | Meaning |
|---|---|
| `TELEGRAM_TOKEN` | Bot token from @BotFather |
| `ALLOWED_USER_ID` | Your Telegram user ID. The bot ignores everyone else |
| `WALLET_PUBKEY` / `PRIVATE_KEY` | Betting wallet address and its base58 private key |
| `DEFAULT_ZONE` | Server used when a command names none (`Crashley` or `Baby`) |
| `MAX_BET_SOL` | Hard limit per bet |
| `SOLANA_RPC` | RPC endpoint (a private one is strongly recommended) |
| `SEND_RPCS` | Extra RPCs to also broadcast bets/claims to (comma-separated) |
| `TAKE_PROFIT_PCT` / `STOP_LOSS_PCT` | Initial TP/SL in % of the starting balance (0 = off). `/tpsl` overrides these |
| `BALANCE_BUFFER_SOL` | Extra SOL required above the bet before betting |
| `AUTO_CLAIM` | Claim winnings automatically |
| `ALERT_*` | High-round alert rule and whether an alert may auto-start `/autoall` |
| `WITHDRAW_*` | Auto-withdraw: destination, % of profit, minimum, reserve to keep, delay after claim |
| `BET_OPEN_AFTER_SEC` / `BET_CLOSE_AFTER_SEC` | Betting window used by the bot (the game closes betting at ~24.5s) |

`chmod 600 .env` is applied by `install.sh`. Keep that file private.

## Commands

Numbers you leave out come from the defaults (`/set`). Servers can be abbreviated (`ba` = Baby). `all` means both servers.

### Betting

| Command | What it does |
|---|---|
| `/bet <SOL> <rounds> [cashout] [server]` | Bet n rounds right away |
| `/autoall <threshold> <SOL> <rounds> [cashout] [server]` | When the last round crashes above the threshold, bet a chain of up to n rounds. No server = both servers in parallel |
| `/autohot <x> <hits> <window> <SOL> <rounds> [cashout] [server]` | When `hits` of the last `window` rounds crashed above `x`, bet a chain |
| `/x100 on [threshold SOL rounds cashout] \| off` | Background mode: after a round above the threshold (default 100x), bet on that server until a win. Only active while no other command runs and `/alert auto` is off |
| `/stop [server]` | Stop everything, or just one server |

Sending `/autoall …` or `/autohot …` (or `/set autoall …`) **while it is running** updates it live. SOL and cashout change from the next bet; threshold and rounds change from the next chain.

### Chain rules

| Command | Options |
|---|---|
| `/onwin` | `reset` restarts the chain with n rounds · `shrink` gives n-1, n-2 … and stops at 0 · `stop [n]` stops the chain, optionally after n extra rounds |
| `/afterchain` | `wait` waits for the next signal · `autoall` makes an autohot server switch to autoall · `loop [n]` goes autohot → autoall and back to autohot after n lost autoall chains in a row · `idle` stops that server |

### Monitoring & settings

| Command | What it does |
|---|---|
| `/status` | Mode, server, balance, P/L, withdrawals |
| `/settings` | Every active setting on one screen |
| `/history [rounds]` | Last rounds of each server |
| `/gaps` / `/gaps 100 [count]` | Rounds since the last ≥100x … ≥1000x / gaps between consecutive ≥100x hits |
| `/alert <x> <hits> <window> \| on \| off \| auto on\|off` | High-round alerts, optionally auto-starting `/autoall` on the alerting server |
| `/tpsl <profit_%> <loss_%>` | Take profit / stop loss (0 = off) |
| `/set <command> <values…>` | Change defaults, e.g. `/set autoall 11 0.05 6 11.5` |
| `/quiet on\|off` | Hide or show step-by-step messages |
| `/claim` | Claim winnings now |
| `/withdraw <SOL\|all>` → `/confirm` | Send SOL to `WITHDRAW_TO` |

Settings changed from Telegram are saved in `config.json` and survive restarts.

## How it works

| File | Role |
|---|---|
| `bot.py` | Telegram commands, betting modes, chain rules, TP/SL, alerts |
| `chain.py` | Login (signed nonce), auto-cashout API, building, simulating, sending and confirming bets, claims |
| `dealer.py` | The game program's `join` / `claim` instructions and PDAs |
| `solana_lite.py` | Minimal pure-Python Solana helpers: base58, PDAs, v0 transactions, Ed25519 signing |
| `game.py` | Public rounds API reader with a cross-process cache, rate limiting and a shared round watcher |
| `withdraw.py` | Auto/manual withdrawals with balance checks and retries |
| `tests/` | Offline unit tests (`python -m unittest discover -s tests`) |

How a bet is placed:

1. The bot logs in by signing the game's nonce with the wallet key.
2. It sets the auto-cashout through the game API and verifies it.
3. It waits for the betting window.
4. It simulates the `join` transaction to size compute units, then sends it with a priority fee and rebroadcasts it until it lands.
5. It reads the result from the rounds API.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `429 Too Many Requests` from Solana | Set a private `SOLANA_RPC` (one per bot if you run several) |
| "Too late: second 2x of round …" | The host was too slow to catch the window. Reduce parallel bots/alerts, or use a faster RPC |
| "A SECOND bot instance is running with the same Telegram token" | Two processes use one token. Stop the extra one (`ps aux \| grep bot.py`) |
| "The wallet already has a bet in round …" | Another bot or app is using the same wallet |
| `KeyError: 'TELEGRAM_TOKEN'` / dotenv parse errors | `.env` has hidden characters or quotes. Re-type it with `nano`, one `KEY=value` per line |

## Authors

- **Dang Hieu Nghia** — idea, testing, operation ([danghieunghia@outlook.com](mailto:danghieunghia@outlook.com))
- **Claude** (Anthropic) — code

## License

[MIT](LICENSE) © 2026 Dang Hieu Nghia and Claude (Anthropic). Provided "as is", without warranty of any kind.
