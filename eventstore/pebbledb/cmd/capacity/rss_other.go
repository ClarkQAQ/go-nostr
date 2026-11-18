//go:build !darwin && !linux

package main

func residentPeak() uint64 { return 0 }
