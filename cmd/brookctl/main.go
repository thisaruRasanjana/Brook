// Package main provides the entrypoint for the brookctl CLI client.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/pkg/client"
)

var (
	version   = "0.1.0-dev (phase-2)"
	buildTime = "unknown"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "--version", "-version", "version":
		fmt.Printf("brookctl version %s\n", version)
	case "create-topic":
		runCreateTopic(os.Args[2:])
	case "list-topics":
		runListTopics(os.Args[2:])
	case "produce":
		runProduce(os.Args[2:])
	case "consume":
		runConsume(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `Usage: brookctl <command> [flags]

Commands:
  create-topic   Create a topic with N partitions
  list-topics    List topics and partitions
  produce        Produce message(s) to a topic partition
  consume        Consume messages from a topic partition
  version        Print version information`)
}

func dialOrExit(ctx context.Context, addr string) *client.Client {
	c, err := client.Dial(ctx, addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect %s: %v\n", addr, err)
		os.Exit(1)
	}
	return c
}

func runCreateTopic(args []string) {
	fs := flag.NewFlagSet("create-topic", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	topic := fs.String("topic", "", "topic name")
	partitions := fs.Int("partitions", 1, "number of partitions")
	_ = fs.Parse(args)

	if *topic == "" {
		fmt.Fprintln(os.Stderr, "--topic is required")
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c := dialOrExit(ctx, *addr)
	defer c.Close()

	if err := c.CreateTopic(ctx, *topic, int32(*partitions)); err != nil {
		fmt.Fprintf(os.Stderr, "create-topic failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("created topic %q (%d partitions)\n", *topic, *partitions)
}

func runListTopics(args []string) {
	fs := flag.NewFlagSet("list-topics", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	_ = fs.Parse(args)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c := dialOrExit(ctx, *addr)
	defer c.Close()

	meta, err := c.Metadata(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "list-topics failed: %v\n", err)
		os.Exit(1)
	}

	if len(meta.Topics) == 0 {
		fmt.Println("no topics")
		return
	}
	for _, t := range meta.Topics {
		if t.ErrorCode != api.ErrNone {
			fmt.Printf("%s\terror=%s\n", t.Name, t.ErrorCode)
			continue
		}
		fmt.Printf("%s\tpartitions=%d\n", t.Name, len(t.Partitions))
	}
}

func runProduce(args []string) {
	fs := flag.NewFlagSet("produce", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	topic := fs.String("topic", "", "topic name")
	partition := fs.Int("partition", 0, "partition id")
	key := fs.String("key", "", "optional record key")
	message := fs.String("message", "", "message value (reads lines from stdin if omitted)")
	acks := fs.Int("acks", 1, "acks (0 or 1)")
	_ = fs.Parse(args)

	if *topic == "" {
		fmt.Fprintln(os.Stderr, "--topic is required")
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c := dialOrExit(ctx, *addr)
	defer c.Close()

	var keyBytes []byte
	if *key != "" {
		keyBytes = []byte(*key)
	}

	if *message != "" {
		off, err := c.Produce(ctx, *topic, int32(*partition), int16(*acks), client.Record{
			Key:   keyBytes,
			Value: []byte(*message),
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "produce failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("offset=%d\n", off)
		return
	}

	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		line := scanner.Bytes()
		val := make([]byte, len(line))
		copy(val, line)
		off, err := c.Produce(ctx, *topic, int32(*partition), int16(*acks), client.Record{
			Key:   keyBytes,
			Value: val,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "produce failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("offset=%d\n", off)
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "read stdin: %v\n", err)
		os.Exit(1)
	}
}

func runConsume(args []string) {
	fs := flag.NewFlagSet("consume", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	topic := fs.String("topic", "", "topic name")
	partition := fs.Int("partition", 0, "partition id")
	offset := fs.Int64("offset", 0, "starting offset (-2 earliest, -1 latest)")
	follow := fs.Bool("follow", false, "keep polling for new records")
	_ = fs.Parse(args)

	if *topic == "" {
		fmt.Fprintln(os.Stderr, "--topic is required")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c := dialOrExit(ctx, *addr)
	defer c.Close()

	startOffset := *offset
	if startOffset == client.OffsetEarliest || startOffset == client.OffsetLatest {
		resolved, err := c.ListOffsets(ctx, *topic, int32(*partition), startOffset)
		if err != nil {
			fmt.Fprintf(os.Stderr, "resolve offset failed: %v\n", err)
			os.Exit(1)
		}
		startOffset = resolved
	}

	consumer := client.NewConsumer(c, *topic, int32(*partition), startOffset)
	for {
		wait := 500 * time.Millisecond
		if !*follow {
			wait = 0
		}
		recs, err := consumer.Poll(ctx, wait)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			fmt.Fprintf(os.Stderr, "consume failed: %v\n", err)
			os.Exit(1)
		}
		for _, rec := range recs {
			if rec.Key != nil {
				fmt.Printf("%d\t%s\t%s\n", rec.Offset, string(rec.Key), string(rec.Value))
			} else {
				fmt.Printf("%d\t%s\n", rec.Offset, string(rec.Value))
			}
		}
		if !*follow && len(recs) == 0 {
			return
		}
	}
}
