/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package main

import (
	"fmt"
	"os"
	"strings"
)

func main() {
	args := os.Args[1:]
	if hasLegacyFlags(args) {
		Run(args)
		return
	}

	if err := newRootCommand().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// Existing deployment and regression scripts use the original -op interface.
// Keep that interface as an explicit legacy path while making all new usage
// go through the structured Cobra commands.
func hasLegacyFlags(args []string) bool {
	for _, arg := range args {
		if arg == "-op" || strings.HasPrefix(arg, "-op=") ||
			arg == "-set" || strings.HasPrefix(arg, "-set=") ||
			arg == "-unset" || strings.HasPrefix(arg, "-unset=") {
			return true
		}
	}
	return false
}
