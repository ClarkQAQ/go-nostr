package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore"
	"fiatjaf.com/nostr/eventstore/boltdb"
	"fiatjaf.com/nostr/eventstore/pebbledb"
	"fiatjaf.com/nostr/eventstore/slicestore"
	"github.com/urfave/cli/v3"
)

var db eventstore.Store

var app = &cli.Command{
	Name:      "eventstore",
	Usage:     "a CLI for Nostr event stores",
	UsageText: "eventstore -d ./data <query|save|delete> ...",
	// Let run close the database before main translates errors into exit codes.
	ExitErrHandler: func(context.Context, *cli.Command, error) {},
	Flags: []cli.Flag{
		&cli.StringFlag{
			Name:     "store",
			Aliases:  []string{"d"},
			Usage:    "path to the database file or directory or database connection uri",
			Required: true,
		},
		&cli.StringFlag{
			Name:    "type",
			Aliases: []string{"t"},
			Usage:   "store type (pebbledb, boltdb, or file)",
		},
	},
	Before: func(ctx context.Context, c *cli.Command) (context.Context, error) {
		path := strings.TrimSuffix(c.String("store"), "/")
		typ := c.String("type")
		if typ != "" {
			// bypass automatic detection
			// this also works for creating disk databases from scratch
		} else {
			// try to detect based on url scheme
			switch {
			case strings.HasPrefix(path, "postgres://"), strings.HasPrefix(path, "postgresql://"):
				typ = "postgres"
			case strings.HasPrefix(path, "mysql://"):
				typ = "mysql"
			case strings.HasPrefix(path, "https://"):
				// if we ever add something else that uses URLs we'll have to modify this
				typ = "elasticsearch"
			case strings.HasSuffix(path, ".jsonl"):
				typ = "file"
			default:
				// try to detect based on the form and names of disk files
				dbname, err := detect(path)
				if err != nil {
					if os.IsNotExist(err) {
						return ctx, fmt.Errorf(
							"'%s' does not exist, to create a store there specify the --type argument", path)
					}
					return ctx, fmt.Errorf("failed to detect store type: %w", err)
				}
				typ = dbname
			}
		}

		switch typ {
		case "boltdb":
			store := &boltdb.BoltBackend{Path: path}
			if err := store.Init(ctx); err != nil {
				if store.DB != nil {
					err = errors.Join(err, store.Close())
				}
				return ctx, err
			}
			db = store
		case "pebbledb":
			store, err := pebbledb.OpenDir(path)
			if err != nil {
				return ctx, fmt.Errorf("open Pebble store %q: %w", path, err)
			}
			db = store
		case "file":
			store := &slicestore.SliceStore{}
			if err := store.Init(ctx); err != nil {
				return ctx, err
			}
			db = store

			// fill in the slicestore with the data from the file
			f, err := os.Open(path)
			if err != nil {
				return ctx, cli.Exit(fmt.Errorf("open JSONL %q: %w", path, err), 3)
			}
			defer f.Close()
			scanner := bufio.NewScanner(f)
			scanner.Buffer(make([]byte, 16*1024*1024), 256*1024*1024)
			i := 0
			for scanner.Scan() {
				var evt nostr.Event
				if err := json.Unmarshal(scanner.Bytes(), &evt); err != nil {
					log.Printf("invalid event read at line %d: %s (`%s`)\n", i, err, scanner.Text())
				}
				if e := db.SaveEvent(ctx, evt); e != nil {
					log.Printf("failed to save event: %s\n", e)
				}
				i++
			}

			if err := scanner.Err(); err != nil {
				return ctx, cli.Exit(fmt.Errorf("read JSONL %q: %w", path, err), 3)
			}
		case "":
			return ctx, fmt.Errorf("couldn't determine store type, you can use --type to specify it manually")
		default:
			return ctx, fmt.Errorf("'%s' store type is not supported by this CLI", typ)
		}

		return ctx, nil
	},
	Commands: []*cli.Command{
		queryOrSave,
		query,
		count,
		save,
		delete_,
		neg,
	},
	DefaultCommand: "query-or-save",
}

func run(ctx context.Context, args []string) (err error) {
	defer func() {
		if db != nil {
			if closeErr := db.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
			db = nil
		}
	}()
	return app.Run(ctx, args)
}

func main() {
	if err := run(context.Background(), os.Args); err != nil {
		if err.Error() != "" {
			fmt.Fprintln(os.Stderr, err)
		}
		var exit cli.ExitCoder
		if errors.As(err, &exit) {
			os.Exit(exit.ExitCode())
		}
		os.Exit(1)
	}
}
