package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCorpusPreservesQueriesAndRepeatsInOrder(t *testing.T) {
	var lines strings.Builder
	for _, content := range []string{"  example 世界\n", "", "UNCOMMONNEEDLE collision", "⛷️", strings.Repeat("x", maxCorpusContent+1)} {
		require.NoError(t, json.NewEncoder(&lines).Encode(map[string]string{"content": content}))
	}
	sample, err := readCorpus(strings.NewReader(lines.String()), 100)
	require.NoError(t, err)
	require.Equal(t, []string{"  example 世界\n", ""}, sample.bodies)
	require.Equal(t, 2, sample.conflicts)
	require.Equal(t, 1, sample.oversize)
	c := config{bodies: sample.bodies}
	for _, i := range []int{0, 1, 4096} {
		plain := (config{}).event(i)
		augmented := c.event(i)
		require.Equal(t, plain.Content+"\n"+sample.bodies[i%2], augmented.Content)
		require.Equal(t, augmented.GetID(), augmented.ID)
		require.Equal(t, augmented.ID, c.event(i).ID)
		require.NotEqual(t, plain.ID, augmented.ID)
	}
}

func TestCorpusInvalidRows(t *testing.T) {
	for _, text := range []string{"", "{}", "{\"content\":null}", "{\"content\":1}", "not-json"} {
		_, err := readCorpus(strings.NewReader(text), 10)
		require.Error(t, err)
	}
	sample, err := readCorpus(strings.NewReader("\n{\"content\":\"first\"}\nnot-read"), 1)
	require.NoError(t, err)
	require.Equal(t, []string{"first"}, sample.bodies)
}
