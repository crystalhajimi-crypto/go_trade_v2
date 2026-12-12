package main

import (
	"flag"
	"fmt"
)

const version = "0.0.1-dev"

func main() {
	showVersion := flag.Bool("version", false, "print GoTrade version")
	flag.Parse()
	if *showVersion {
		fmt.Println("GoTrade", version)
		return
	}
	fmt.Println("GoTrade V2: design bootstrap; no collectors or trading enabled.")
	flag.PrintDefaults()
}
