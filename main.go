// Portunexia is a loopback proxy for the Venice AI API. It holds an ordered list
// of inference keys and picks one per request: the first key with credit in the
// best available tier (DIEM, then bundled credits, then USD).
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
)

func main() {
	listen := flag.String("listen", defaultListen, "loopback `address` to listen on")
	upstream := flag.String("upstream", defaultUpstream, "Venice API base `URL`; plain HTTP only for loopback")
	flag.Parse()

	if err := run(*listen, *upstream); err != nil {
		fmt.Fprintln(os.Stderr, "portunexia:", err)
		os.Exit(1)
	}
}

func run(listen, upstream string) error {
	if flag.NArg() > 0 {
		return errors.New("unexpected command-line arguments")
	}
	_, err := newConfig(os.Getenv("PORTUNEXIA_TOKEN"), os.Getenv("PORTUNEXIA_KEYS"), listen, upstream)
	if err != nil {
		return err
	}
	// TODO: serve (PLAN.md sections 2 and 3).
	return errors.New("configuration is valid, but proxying is not implemented yet")
}
