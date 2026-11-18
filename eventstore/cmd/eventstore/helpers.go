package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"strings"

	"github.com/urfave/cli/v3"
)

const (
	LINE_PROCESSING_ERROR = iota
)

func detect(dir string) (string, error) {
	mayBeMMM := false
	if n := strings.Index(dir, "/"); n > 0 {
		mayBeMMM = true
		dir = filepath.Dir(dir)
	}

	f, err := os.Stat(dir)
	if err != nil {
		return "", err
	}
	if !f.IsDir() {
		// only boltdb is a file for now
		return "boltdb", nil
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}

	if mayBeMMM {
		for _, entry := range entries {
			if entry.Name() == "mmmm" {
				if entries, err := os.ReadDir(filepath.Join(dir, "mmmm")); err == nil {
					for _, e := range entries {
						if strings.HasSuffix(e.Name(), ".mdb") {
							return "mmm", nil
						}
					}
				}
			}
		}
	}

	return "", fmt.Errorf("undetected")
}

func getStdin() string {
	if isPiped() {
		read := bytes.NewBuffer(make([]byte, 0, 1000))
		_, err := io.Copy(read, os.Stdin)
		if err == nil {
			return read.String()
		}
	}
	return ""
}

func isPiped() bool {
	stat, err := os.Stdin.Stat()
	return err == nil && stat.Mode()&os.ModeCharDevice == 0
}

func getStdinLinesOrFirstArgument(c *cli.Command) iter.Seq2[string, error] {
	target := c.Args().First()
	if target != "" {
		return func(yield func(string, error) bool) { yield(target, nil) }
	}
	if isPiped() {
		return scanLines(os.Stdin)
	}
	return func(func(string, error) bool) {}
}

func getFileLines(filename string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		f, err := os.Open(filename)
		if err != nil {
			yield("", fmt.Errorf("open input file %q: %w", filename, err))
			return
		}
		defer f.Close()
		scanLines(f)(yield)
	}
}

func scanLines(r io.Reader) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		scanner := bufio.NewScanner(r)
		scanner.Buffer(make([]byte, 16*1024*1024), 256*1024*1024)
		for scanner.Scan() {
			if !yield(strings.TrimSpace(scanner.Text()), nil) {
				return
			}
		}
		if err := scanner.Err(); err != nil {
			yield("", fmt.Errorf("read input: %w", err))
		}
	}
}
