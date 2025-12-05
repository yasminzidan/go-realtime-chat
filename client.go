package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"strings"
)

func readServer(conn net.Conn) {
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			fmt.Println("\nDisconnected from server.")
			os.Exit(0)
		}
		// print server message
		fmt.Print(line)
	}
}

func main() {
	if len(os.Args) != 2 {
		fmt.Println("Usage: go run client.go <server:port>")
		fmt.Println("Example: go run client.go localhost:9000")
		return
	}
	addr := os.Args[1]
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		fmt.Println("Unable to connect:", err)
		return
	}
	defer conn.Close()

	// start goroutine to print messages from server
	go readServer(conn)

	// forward stdin lines to server
	stdin := bufio.NewReader(os.Stdin)
	for {
		text, err := stdin.ReadString('\n')
		if err != nil {
			fmt.Println("Input error:", err)
			return
		}
		text = strings.TrimSpace(text)
		if text == "" {
			continue
		}
		_, err = fmt.Fprintln(conn, text)
		if err != nil {
			fmt.Println("Send error:", err)
			return
		}
		if strings.ToLower(text) == "exit" {
			return
		}
	}
}
