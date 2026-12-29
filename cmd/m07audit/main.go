// Command m07audit reports readiness without starting a data feed.
package main

import (
	"fmt"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/backtest"
)

func main() {
	b, err := (backtest.Service{}).Query("summary", 0, 1)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(b))
}
