// Command quorum-sim runs a deterministic Raft election simulation and checks
// that no term ever produces two leaders.
package main

import (
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/rmqqogfsrc/quorum-sim/sim"
)

func main() {
	nodes := flag.Int("nodes", 5, "cluster size")
	seed := flag.Int64("seed", 7, "PRNG seed; same seed, same run")
	ticks := flag.Int("ticks", 80, "ticks to simulate")
	part := flag.String("partition", "0,1", "comma-separated node ids to isolate (empty for none)")
	heal := flag.Int("heal", 40, "tick at which the partition heals (-1 to stay split)")
	flag.Parse()

	if *nodes < 1 {
		fail("nodes must be positive")
	}
	ids, err := parseIDs(*part)
	if err != nil {
		fail(err.Error())
	}

	cluster := sim.NewCluster(*nodes, *seed)
	if len(ids) > 0 && *heal != 0 {
		cluster.Net().Partition(ids...)
	}

	seen := map[int]int{}
	for now := 0; now < *ticks; now++ {
		if *heal >= 0 && now == *heal {
			cluster.Net().Heal()
			fmt.Printf("tick %d: partition healed\n", now)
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

func parseIDs(raw string) ([]int, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	fields := strings.Split(raw, ",")
	ids := make([]int, 0, len(fields))
	for _, f := range fields {
		id, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || id < 0 {
			return nil, fmt.Errorf("bad node id %q", f)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func fail(msg string) {
	fmt.Fprintln(os.Stderr, "quorum-sim:", msg)
	os.Exit(2)
}
