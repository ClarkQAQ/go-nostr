package pebblelog

import "os"

// Logger discards Pebble log output.
type Logger struct{}

func (Logger) Infof(string, ...any) {}

func (Logger) Errorf(string, ...any) {}

func (Logger) Fatalf(string, ...any) {
	os.Exit(1)
}
