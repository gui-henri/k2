package main

import (
	"encoding/json"
	"flag"
	"io"
	"net"
	"os"

	"kafka2/broker/client"
	"kafka2/broker/server"
	"kafka2/broker/store"
)

func report(code string, offset uint64, addr string) {
	json.NewEncoder(os.Stdout).Encode(struct {
		Code    string `json:"code"`
		Offset  uint64 `json:"offset,omitempty"`
		Address string `json:"address,omitempty"`
	}{code, offset, addr})
}

func run(args []string) int {
	if len(args) == 0 {
		return 2
	}
	flags := flag.NewFlagSet("k2", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	addr := flags.String("addr", "127.0.0.1:9092", "loopback")
	var path string
	var offset uint64
	switch args[0] {
	case "serve":
		flags.StringVar(&path, "file", "", "dedicated log file")
	case "fetch":
		flags.Uint64Var(&offset, "offset", 1, "record position")
	case "publish":
	default:
		return 2
	}
	if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || !client.Local(*addr) {
		return 2
	}
	if args[0] == "serve" {
		if path == "" {
			return 2
		}
		ln, err := net.Listen("tcp", *addr)
		if err != nil {
			return 2
		}
		defer ln.Close()
		log, err := store.Open(path)
		if err != nil {
			report(err.Error(), 0, "")
			return 1
		}
		defer log.Close()
		report("READY", 0, ln.Addr().String())
		if server.Serve(ln, log) != nil {
			return 2
		}
		return 0
	}
	c, err := client.Dial(*addr)
	if err != nil {
		report("UNAVAILABLE", 0, "")
		return 1
	}
	defer c.Close()
	if args[0] == "publish" {
		n, err := c.Publish([]byte(`{"pedido":"p1","centavos":4200}`))
		if err != nil {
			report(err.Error(), 0, "")
			return 1
		}
		report("PUBLISHED", n, "")
	} else {
		_, err := c.Fetch(offset)
		if err == io.EOF {
			report("EMPTY", offset, "")
			return 0
		}
		if err != nil {
			report(err.Error(), 0, "")
			return 1
		}
		report("RECORD", offset, "")
	}
	return 0
}

func main() {
	code := run(os.Args[1:])
	if code == 2 {
		report("CLI_ERROR", 0, "")
	}
	os.Exit(code)
}
