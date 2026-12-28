package demo

import (
	"errors"
	"strconv"
)

// Sum validates the exact v1 argument format and sums inclusive endpoints.
func Sum(args []string) (int64, error) {
	if len(args) != 2 {
		return 0, errors.New("sum requires two integer endpoints")
	}
	var endpoints [2]int64
	for i, arg := range args {
		n, err := strconv.ParseInt(arg, 10, 64)
		if err != nil || n < 1 || n > 1_000_000 || strconv.FormatInt(n, 10) != arg {
			return 0, errors.New("endpoints must be canonical integers between 1 and 1000000")
		}
		endpoints[i] = n
	}
	a, b := endpoints[0], endpoints[1]
	if a > b {
		return 0, errors.New("start exceeds end")
	}
	return (b - a + 1) * (a + b) / 2, nil
}
