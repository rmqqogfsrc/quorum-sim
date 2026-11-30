# quorum-sim

A deterministic, seed-replayable network simulator for Raft elections in Go.

Raft is easy to read and hard to trust: the interesting bugs live in the gaps
between a timeout, a dropped message and a healed partition. `quorum-sim` gives
you a tiny election kernel and a message bus whose delivery order is a function
of the seed, so a suspicious schedule reproduces exactly. Run it across many
seeds and it fails loudly on the one property that matters most: **no term may
ever produce two leaders**.

## Install

```
go install github.com/rmqqogfsrc/quorum-sim@latest
```

Or from a checkout: `go build ./...`.

## Usage

Five nodes, isolate nodes 0 and 1 from tick 10 to tick 40:

```
quorum-sim -nodes 5 -seed 7 -ticks 80 -schedule "10-40:0,1"
```

```
tick 10: partition [0 1]
tick 11: node 3 leader in term 1
tick 40: partition healed
tick 42: node 1 leader in term 4
ok: 2 terms, one leader each
```

Flags: `-nodes` (cluster size), `-seed` (replay the same run), `-ticks`,
`-schedule` (windows as `start-end:ids`, separated by `;`, empty for no fault).

Windows are half-open (`[start, end)`) and must not overlap, since applying one
replaces the current partition. A two-window run:

```
quorum-sim -ticks 120 -schedule "10-25:0,1; 60-90:2"
```

Exit code 1 means a safety or liveness check failed, and the offending term is
printed. Run the suite over a seed range with `go test ./...`.

## Fault model

- Messages are enqueued until `now + rng.IntN(MaxDelay+1)` and dropped with
  probability `DropPct` (defaults 3 ticks, 10%).
- A partition drops every message whose endpoints sit on different sides;
  links inside a side stay up.
- Election timeouts are drawn from `[8, 14]` ticks, heartbeats fire every 3.
- Ticks fire timers in node-ID order, then deliver due messages in send order.
  No wall clock, no goroutines, so one seed means one transcript.

## Safety and liveness assumptions

Checked:

- at most one leader per term, including while a partition is healing and two
  sides hold stale terms;
- the minority side of a partition never elects;
- the majority side always elects after a heal.

Not checked, and therefore assumed:

- majority quorums are `floor(n/2)+1` and membership is static;
- messages are not duplicated and arrive in order per sender;
- a node votes at most once per term and persists nothing across a restart;
- leadership is asserted only when a candidate counts a quorum of grants.

Log replication, snapshots, pre-vote and check-quorum are out of scope. A
leader that has lost its majority keeps claiming the old term until it hears a
higher one; that is visible in the transcript, and is why a stale leader is not
a violation.

## Layout

```
main.go          CLI: flags, run loop, transcript
faults/          schedule syntax for timed partition windows
sim/network.go   seeded bus, delay/loss/partition fault injection
sim/cluster.go   terms, votes, elections, heartbeat handling
sim/sim_test.go  safety and liveness checks over a seed range
```

## License

MIT, see [LICENSE](LICENSE).
