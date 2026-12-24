// The demo terminates its own child broker after receiving a durable response.
package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"kafka2/broker/client"
	"kafka2/broker/server"
	"kafka2/broker/store"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

func child(path string) bool {
	log, err := store.Open(path)
	if err != nil {
		return false
	}
	defer log.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return false
	}
	defer ln.Close()
	fmt.Println(ln.Addr())
	return server.Serve(ln, log) == nil
}

func round(path string, publish, batch bool) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		return false
	}
	p := exec.CommandContext(ctx, exe, "child", path)
	output, err := p.StdoutPipe()
	if err != nil || p.Start() != nil {
		return false
	}
	defer func() { p.Process.Kill(); p.Wait() }()
	s := bufio.NewScanner(output)
	if !s.Scan() {
		return false
	}
	c, err := client.Dial(s.Text())
	if err != nil {
		return false
	}
	defer c.Close()
	if batch {
		records := make([][]byte, 100)
		for i := range records {
			records[i] = []byte{0, byte(i), 255}
		}
		if publish {
			first, err := c.PublishBatch(records)
			return err == nil && first == 1
		}
		for i, want := range records {
			body, err := c.Fetch(uint64(i + 1))
			if err != nil || !bytes.Equal(body, want) {
				return false
			}
		}
		_, err = c.Fetch(uint64(len(records) + 1))
		return err == io.EOF
	}
	payload := []byte{0, 1, 2, 255}
	if publish {
		offset, err := c.Publish(payload)
		return err == nil && offset == 1
	}
	body, err := c.Fetch(1)
	if err != nil || !bytes.Equal(body, payload) {
		return false
	}
	_, err = c.Fetch(2)
	return err == io.EOF
}

func demo(batch bool) bool {
	dir, err := os.MkdirTemp("", "k2-demo-")
	if err != nil {
		return false
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "events.k2")
	return round(path, true, batch) && round(path, false, batch)
}

func main() {
	if len(os.Args) == 3 && os.Args[1] == "child" {
		if !child(os.Args[2]) {
			os.Exit(1)
		}
		return
	}
	batch := len(os.Args) == 2 && os.Args[1] == "-batch"
	if (!batch && len(os.Args) != 1) || !demo(batch) {
		fmt.Println(`{"code":"DEMO_ERROR"}`)
		os.Exit(1)
	}
	if batch {
		fmt.Println(`{"code":"RECOVERED","first":1,"count":100,"sameBytes":true,"next":"EMPTY"}`)
		return
	}
	fmt.Println(`{"code":"RECOVERED","offset":1,"sameBytes":true,"next":"EMPTY"}`)
}
