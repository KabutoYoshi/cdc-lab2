# Notes

**Team:** Abylaikhan Amanbayev, Diyar Yesset

**How to run my image:**

```bash
docker pull ghcr.io/kabutoyoshi/cdc-lab2:1312519d8e61148b034dfac46c3e18694ca24ee5
```

**One design decision and why:**

I used vector clocks to track the order of events between nodes.

For the replicated store, each version has its own vector clock. This helps the system detect concurrent writes and keep conflicting versions.

**One bug I had, how I found it, and a link to the commit that fixed it:**

I had problems with message ordering during distributed snapshots.

A snapshot marker must not overtake a transfer message sent through the same channel. I tested the implementation using the Part 6 snapshot tests and used a per-peer queue to preserve message order.

**Commit:** https://github.com/KabutoYoshi/cdc-lab2/commit/1312519d8e61148b034dfac46c3e18694ca24ee5
