package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"fiatjaf.com/nostr/eventstore/codec/betterbinary"
)

const rareMarker = "UncommonNeedle"
const missingMarker = "⛷"

// Reserve enough room for the longest synthetic prefix. Corpus text is kept
// byte-for-byte, including leading and trailing whitespace.
const maxCorpusContent = betterbinary.MaxContentSize - len("relay note ffffffffffffffff 世界 "+rareMarker+"\n")

type corpusSample struct {
	bodies              []string
	bytes               int64
	oversize, conflicts int
}

func readCorpus(r io.Reader, limit int) (corpusSample, error) {
	var sample corpusSample
	lines := bufio.NewReader(r)
	// The capacity run may have hundreds of millions of events. Keep the
	// replay sample independent of that count even with a large JSONL input.
	limit = min(limit, 65_536)
	for lineNum := 1; len(sample.bodies) < limit && sample.bytes < 64<<20; lineNum++ {
		line, err := lines.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return sample, err
		}
		if len(bytes.TrimSpace(line)) > 0 {
			var ev struct {
				Content *string `json:"content"`
			}
			if err := json.Unmarshal(line, &ev); err != nil {
				return sample, fmt.Errorf("line %d: %w", lineNum, err)
			}
			if ev.Content == nil {
				return sample, fmt.Errorf("line %d: missing string content", lineNum)
			}
			body := *ev.Content
			switch {
			case len(body) > maxCorpusContent:
				sample.oversize++
			case strings.Contains(body, missingMarker) || strings.Contains(strings.ToLower(body), "uncommonneedle"):
				sample.conflicts++
			default:
				sample.bodies = append(sample.bodies, body)
				sample.bytes += int64(len(body))
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	if len(sample.bodies) == 0 {
		return sample, errors.New("no usable event contents")
	}
	return sample, nil
}
