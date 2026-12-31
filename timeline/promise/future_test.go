package promise

import (
	"errors"
	"testing"
)

func TestFanInPreservesOrder(t *testing.T) {
	first, second, third := NewFuture(), NewFuture(), NewFuture()
	failed := errors.New("second failed")
	combined := FanIn(first, second, third)
	third.Set("third", nil)
	second.Set(nil, failed)
	first.Set("first", nil)

	got, err := combined.FanInGet()
	if err != nil || len(got) != 3 {
		t.Fatalf("FanInGet returned %d results, err %v", len(got), err)
	}
	want := []FanResult{{Result: "first"}, {Err: failed}, {Result: "third"}}
	for i, result := range got {
		if result == nil || *result != want[i] {
			t.Errorf("result[%d] = %+v, want %+v", i, result, want[i])
		}
	}
}

func TestFanInEmpty(t *testing.T) {
	got, err := FanIn().FanInGet()
	if err != nil || len(got) != 0 {
		t.Fatalf("FanInGet returned %d results, err %v", len(got), err)
	}
}
