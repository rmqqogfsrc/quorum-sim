// Command quorum-sim runs a deterministic Raft election simulation and checks
// that no term ever produces two leaders.
package main

import (
	"flag"
	"fmt"
	"os"
	"sort"

	"github.com/rmqqogfsrc/quorum-sim/faults"
	"github.com/rmqqogfsrc/quorum-sim/sim"
)

func main() {
	nodes := flag.Int("nodes", 5, "cluster size")
	seed := flag.Int64("seed", 7, "PRNG seed; same seed, same run")
	ticks := flag.Int("ticks", 80, "ticks to simulate")
	spec := flag.String("schedule", "10-40:0,1", "partition windows as start-end:ids[; ...] (empty for none)")
	flag.Parse()

	if *nodes < 1 {
		fail("nodes must be positive")
	}
	schedule, err := faults.Parse(*spec)
	if err != nil {
		fail(err.Error())
	}

	cluster := sim.NewCluster(*nodes, *seed)
	seen := map[int]int{}
	for now := 0; now < *ticks; now++ {
		for _, w := range schedule {
			if now == w.Start {
				cluster.Net().Partition(w.IDs...)
				fmt.Printf("tick %d: partition %v\n", now, w.IDs)
			}
			if now == w.End {
				cluster.Net().Heal()
				fmt.Printf("tick %d: partition healed\n", now)
			}
		}
		cluster.Tick(now)
		report(now, cluster.Leaders(), seen)
	}

	violations := cluster.Violations()
	for _, v := range violations {
		fmt.Println("violation:", v)
	}
	if len(cluster.Leaders()) == 0 {
		fmt.Println("no leader was ever elected")
		os.Exit(1)
	}
	if len(violations) > 0 {
		os.Exit(1)
	}
	fmt.Printf("ok: %d terms, one leader each\n", len(cluster.Leaders()))
}

// report prints leadership changes in term order for a stable transcript.
func report(now int, leaders, seen map[int]int) {
	terms := make([]int, 0, len(leaders))
	for term := range leaders {
		if seen[term] != leaders[term] {
			terms = append(terms, term)
		}
	}
	sort.Ints(terms)
	for _, term := range terms {
		fmt.Printf("tick %d: node %d leader in term %d\n", now, leaders[term], term)
		seen[term] = leaders[term]
	}
}

func fail(msg string) {
	fmt.Fprintln(os.Stderr, "quorum-sim:", msg)
	os.Exit(2)
}
