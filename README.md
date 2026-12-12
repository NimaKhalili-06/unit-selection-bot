# ⚡ sharif-reg-client v4

> *Faster than your finger. Kinder to the server than v2. Actually works.*

It's 8:00:00.000 AM and forty people are clicking "register" for the last five seats in Organic Chemistry. The API has a tarpit: send two requests less than 1.050 seconds apart and you get "sorry, too fast" instead of a seat. Everyone loses the race at the same split second—except the one person who timed it to the millisecond and paced their requests *exactly* 1.05 seconds apart.

That person is you now.

## The Problem

Sharif course registration opens at a specific second, the good sections evaporate in a minute, and the server rate-limits you harder than Twitter. Two requests under 1.05 seconds apart and you get `REPEATED_REQUEST`. Every retry is another shot at the window, but you're racing against thirty other people and your own reaction time.

## The Solution

This script:

✅ **Fires at the right millisecond.** Measures the server's actual clock (not your potentially-drifting machine clock) and anchors a monotonic countdown so no NTP daemon can sabotage your shot mid-run.

✅ **Paces every request perfectly.** Sends requests exactly 1.055 seconds apart—fast enough to beat the window, slow enough to never trigger the tarpit, and smart enough to back off if the server says "too fast" (which, surprisingly, happens).

✅ **Warms up invisibly.** v2 warmed the socket with an *authenticated* request, which started the rate-limit clock and ate the first course. v4 warms the socket *anonymously*, so by the time your first POST flies, you've got a hot connection and the rate limiter has no idea you're even there.

✅ **Keeps going until you win.** Round-robins your course list and retries everything that might possibly change (capacity, network hiccups, timing) and gives up instantly on anything that won't (you already took it, prerequisites missing, class overlap).

✅ **Knows when to quit.** If you're about to run out of `remainingActions` (the server's way of locking you out), it stops *before* the lockout hits, so you don't lose the session over a retry that was never going to work anyway.

## Quick Start

```bash
# Install dependencies
python -m pip install "httpx[http2]" rich

# Run it
python sharif_reg_client_v4.py

# Answer the setup wizard, or drop a config.json next to it
```

Done. Sit back. Watch the live dashboard. Panic slightly. Succeed anyway.

## What You Need

### 1. Your Auth Token

Log into `my.edu.sharif.edu`, open DevTools (F12), Network tab, make any API call (refresh the courses page), and copy the `Authorization` header. Paste that JWT into the config.

```json
{
  "auth_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJz...",
  "target_time": "2026-09-20 08:00:00.000",
  "timezone": "Asia/Tehran",
  "network_offset_ms": 15,
  "courses": [
    { "course_id": "40103-1", "units": 1 },
    { "course_id": "40126-2", "units": 3 }
  ]
}
```

**Pro tip:** Tokens expire. Pull a fresh one the morning of registration. Stale token = early abort with time to grab a new one.

### 2. Your Course List in Priority Order

First course in the list is the one you'd cry about losing. The script does lap-based round-robin, so if Physics is taken but you get Discrete Math, the next lap will grab Physics when someone drops it.

### 3. Network Offset

This is the magic number. It's how many milliseconds early to fire so the request *arrives* at T0 instead of *leaving* at T0.

Run `--sync` a few days before to see your network latency:

```bash
python sharif_reg_client_v4.py --sync
```

Look at the RTT (round-trip time) numbers. On a decent connection, aim for 10–20 ms. Too high = `REGISTRATION_TIME_LIMIT` (you hit the window early), too low = you're just late.

### 4. Close Every Browser Tab

Seriously. If you have the portal open, your browser is making authenticated calls in the background. The rate limit is per-student, not per-connection. You will throttle yourself. Close them.

## Run It

```bash
# The real thing (starts T0-2 minutes, syncs, fires at T0)
python sharif_reg_client_v4.py

# Just test your token and clock without registering anything
python sharif_reg_client_v4.py --dry-run

# Push harder if you're brave (fewer margins against the window)
python sharif_reg_client_v4.py --pace 1.10

# Unlimited retries (default is 15 minutes)
python sharif_reg_client_v4.py --max-run 0

# You're 20 minutes late and you don't care
python sharif_reg_client_v4.py --force
```

**The dashboard shows you:**

- Countdown to T0 (hhh:mm:ss.mmm)
- Clock offset from the server (how wrong your machine is)
- Which course is going now
- Success/fail count in real-time
- Send-to-send pace (it only goes up, never down)

## What Happens When

| Time | What |
|---|---|
| startup | Token check: one GET, only if T0 is 15+ seconds away |
| T0-70s to T0-12s | Clock sync with the server (invisible, ~28 probes on anon connection) |
| T0-9s | Socket warm-up (anonymous, so it doesn't start the rate limit clock) |
| T0-2s to T0 | Monotonic countdown, then silent spin loop, then **FIRE** |
| T0+1s onward | Round-robin loop, keep going until done or deadline |

## Why This Actually Works

The server tells you exactly how long to wait: the tarpit is 1.050 seconds. Every request restarts that timer. So you want to send exactly 1.050 seconds apart and never closer. v2 would try to send faster and get throttled, v1 would retry infinitely and annoy the server, this one just *does it*.

The clock sync using HTTP `Date` headers is because precision NTP is hard to set up and the server's clock is the only one that matters anyway. By sampling the server's response times with jittered spacing, you can squeeze the offset down to tens of milliseconds even though the header has 1-second resolution.

The anonymous warm-up is the "aha" moment: one authenticated GET costs you a rate-limit lap. Warm the socket, then throw the auth header on the first POST instead, and suddenly the first request isn't burned.


This is a faster *finger*, not an exploit. Treat it accordingly.

---

**tl;dr:** Put your token, courses, and time in a JSON file. Run the script 2 minutes before registration opens. Watch it succeed. Cry with relief instead of regret.
