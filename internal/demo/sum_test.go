package demo

import "testing"

func TestSum(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want int64
	}{{[]string{"1", "100"}, 5050}, {[]string{"1", "1000000"}, 500000500000}, {[]string{"1000000", "1000000"}, 1000000}} {
		got, err := Sum(tc.args)
		if err != nil || got != tc.want {
			t.Fatalf("Sum(%v)=%d, %v", tc.args, got, err)
		}
	}
	for _, args := range [][]string{{"01", "2"}, {"+1", "2"}, {"0", "1"}, {"2", "1"}, {"1", "1000001"}, {"1"}} {
		if _, err := Sum(args); err == nil {
			t.Fatalf("invalid input accepted %v", args)
		}
	}
}
