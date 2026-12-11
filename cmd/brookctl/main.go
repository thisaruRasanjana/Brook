// Package main provides the entrypoint for the brookctl CLI client.
package main

import (
	"flag"
	"fmt"
)

var (
	version   = "0.1.0-dev (phase-0)"
	buildTime = "unknown"
)

func main() {
	versionFlag := flag.Bool("version", false, "print version information and exit")
	flag.Parse()

	if *versionFlag {
		fmt.Printf("brookctl version %s\n", version)
		return
	}

	fmt.Printf("brookctl version %s\n", version)
}
