// SPDX-License-Identifier: MulanPSL-2.0
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"monitor"
	"os"
	"os/signal"
	"runtime"
	"syscall"
)

func main() {
	configPath := flag.String("conf", "/etc/omnistore/omnistore.json", "path of the config file")
	id := flag.String("id", "", "name of the monitor")
	maxCore := flag.Int("max-core", 1, "max cpu core can be used")
	flag.Parse()

	runtime.GOMAXPROCS(*maxCore)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err := monitor.Run(ctx, *configPath, *id)
	stop()
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
