package main

import (
	"io"
	"os"
	"testing"
)

// TestBoxTable checks the table against rabbitmq-queues rebalance output
// captured from RabbitMQ 4.3.8.
func TestBoxTable(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	boxTable([]string{"Node name", "Number of quorum queues"}, [][]any{{"rabbit@n1", 1}, {"rabbit@n2", 1}})
	os.Stdout = stdout
	w.Close()
	got, _ := io.ReadAll(r)
	want := "\x1b(0lqqqqqqqqqqqwqqqqqqqqqqqqqqqqqqqqqqqqqk\x1b(B\n" +
		"\x1b(0x\x1b(B \x1b[1mNode name\x1b[0m \x1b(0x\x1b(B \x1b[1mNumber of quorum queues\x1b[0m \x1b(0x\x1b(B\n" +
		"\x1b(0tqqqqqqqqqqqnqqqqqqqqqqqqqqqqqqqqqqqqqu\x1b(B\n" +
		"\x1b(0x\x1b(B rabbit@n1 \x1b(0x\x1b(B 1                       \x1b(0x\x1b(B\n" +
		"\x1b(0tqqqqqqqqqqqnqqqqqqqqqqqqqqqqqqqqqqqqqu\x1b(B\n" +
		"\x1b(0x\x1b(B rabbit@n2 \x1b(0x\x1b(B 1                       \x1b(0x\x1b(B\n" +
		"\x1b(0mqqqqqqqqqqqvqqqqqqqqqqqqqqqqqqqqqqqqqj\x1b(B\n"
	if string(got) != want {
		t.Fatalf("table:\n%q\nwant\n%q", got, want)
	}
}
