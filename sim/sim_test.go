package sim

import "testing"

// A minority partition must not elect anything, and after healing the
// majority must produce exactly one leader per term.
func TestSingleLeaderPerTermAcrossPartition(t *testing.T) {
	const healAt, ticks = 40, 110
	for seed := int64(1); seed <= 25; seed++ {
		c := NewCluster(5, seed)
		c.Net().Partition(0, 1)
		for now := 0; now < ticks; now++ {
			if now == healAt {
				c.Net().Heal()
			}
			c.Tick(now)
		}
		if got := c.Violations(); len(got) > 0 {
			t.Fatalf("seed %d: %v", seed, got)
		}
		if len(c.Leaders()) == 0 {
			t.Fatalf("seed %d: no leader within %d ticks after heal", seed, ticks-healAt)
		}
	}
}

func TestMinorityStaysLeaderless(t *testing.T) {
	c := NewCluster(5, 3)
	c.Net().Partition(2, 3, 4)
	for now := 0; now < 60; now++ {
		c.Tick(now)
	}
	for _, n := range c.Nodes[:2] {
		if n.State == Leader {
			t.Fatalf("node %d led without a majority of votes", n.ID)
		}
	}
	if len(c.Leaders()) == 0 {
		t.Fatal("majority side never elected a leader")
	}
}

func TestRejectsOversizedPartition(t *testing.T) {
	c := NewCluster(3, 9)
	c.Net().Partition(0, 1, 2)
	for now := 0; now < 40; now++ {
		c.Tick(now)
	}
	if len(c.Violations()) > 0 {
		t.Fatalf("full isolation split leadership: %v", c.Violations())
	}
}
