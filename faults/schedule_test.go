package faults

import (
	"reflect"
	"testing"
)

func TestParseMultiWindow(t *testing.T) {
	got, err := Parse("10-20:0,1; 30-45:2")
	if err != nil {
		t.Fatal(err)
	}
	want := []Window{
		{Start: 10, End: 20, IDs: []int{0, 1}},
		{Start: 30, End: 45, IDs: []int{2}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestParseEmptyIsNoFaults(t *testing.T) {
	for _, spec := range []string{"", "   ", " ; "} {
		got, err := Parse(spec)
		if err != nil || len(got) != 0 {
			t.Fatalf("spec %q: got %+v, %v", spec, got, err)
		}
	}
}

func TestParseRejects(t *testing.T) {
	cases := []string{
		"10:0,1",           // missing end
		"20-10:0",          // inverted range
		"10-20:",           // no ids
		"10-20:0,0",        // duplicate id
		"10-20:x",          // non-numeric id
		"10-20:0; 15-30:1", // overlap
	}
	for _, spec := range cases {
		if _, err := Parse(spec); err == nil {
			t.Errorf("spec %q: expected error", spec)
		}
	}
}
