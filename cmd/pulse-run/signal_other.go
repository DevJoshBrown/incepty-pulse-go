//go:build !unix

package main

import "os"

// signalOf: other platforms report a stopped process through its exit code only.
func signalOf(*os.ProcessState) (int, bool) { return 0, false }
