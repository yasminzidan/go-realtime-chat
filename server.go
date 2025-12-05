package main

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

type Client struct {
	id   int
	name string
	ch   chan string
	conn net.Conn
}

type Server struct {
	mu        sync.Mutex
	clients   map[int]*Client
	nextID    int
	broadcast chan Broadcast
	add       chan *Client
	remove    chan int
}

type Broadcast struct {
	fromID  int
	message string
}

func NewServer() *Server {
	return &Server{
		clients:   make(map[int]*Client),
		nextID:    1,
		broadcast: make(chan Broadcast, 16),
		add:       make(chan *Client),
		remove:    make(chan int, 16),
	}
}

func (s *Server) Run() {
	for {
		select {
		case c := <-s.add:
			s.mu.Lock()
			s.clients[c.id] = c
			s.mu.Unlock()

			// start writer for this client
			go s.clientWriter(c)

			// notify others
			joinMsg := fmt.Sprintf("User [%d] joined (%s)", c.id, c.name)
			s.broadcast <- Broadcast{fromID: c.id, message: joinMsg}

		case id := <-s.remove:
			s.mu.Lock()
			if cl, ok := s.clients[id]; ok {
				close(cl.ch)
				cl.conn.Close()
				delete(s.clients, id)
			}
			s.mu.Unlock()
			leaveMsg := fmt.Sprintf("User [%d] left", id)
			s.broadcast <- Broadcast{fromID: id, message: leaveMsg}

		case bm := <-s.broadcast:
			// send to all clients except sender (no self-echo)
			s.mu.Lock()
			for id, cl := range s.clients {
				if id == bm.fromID {
					continue
				}
				// non-blocking send to avoid blocking if client slow
				select {
				case cl.ch <- bm.message:
				default:
				}
			}
			s.mu.Unlock()
		}
	}
}

func (s *Server) clientWriter(c *Client) {
	for msg := range c.ch {
		// add timestamp to outgoing message
		timestamp := time.Now().Format("15:04:05")
		full := fmt.Sprintf("[%s] %s\n", timestamp, msg)
		_, err := fmt.Fprint(c.conn, full)
		if err != nil {
			// if write fails, remove client
			s.remove <- c.id
			return
		}
	}
}

func handleConn(conn net.Conn, srv *Server) {
	defer conn.Close()
	reader := bufio.NewReader(conn)

	// ask for name
	fmt.Fprint(conn, "Enter your name: ")
	nameRaw, err := reader.ReadString('\n')
	if err != nil {
		return
	}
	name := strings.TrimSpace(nameRaw)
	if name == "" {
		name = "anonymous"
	}

	// assign id
	srv.mu.Lock()
	id := srv.nextID
	srv.nextID++
	srv.mu.Unlock()

	client := &Client{
		id:   id,
		name: name,
		ch:   make(chan string, 16),
		conn: conn,
	}

	// add client to server (Run will start writer and broadcast join)
	srv.add <- client

	// welcome message to this client only
	fmt.Fprintf(conn, "Welcome %s! Your ID is %d. Type 'exit' to leave.\n", client.name, client.id)

	// read loop — read lines from this client and broadcast
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			// client disconnected
			srv.remove <- client.id
			return
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if strings.ToLower(line) == "exit" {
			srv.remove <- client.id
			return
		}
		msg := fmt.Sprintf("%s [%d]: %s", client.name, client.id, line)
		srv.broadcast <- Broadcast{fromID: client.id, message: msg}
	}
}

func main() {
	ln, err := net.Listen("tcp", ":9000")
	if err != nil {
		fmt.Println("Listen error:", err)
		return
	}
	defer ln.Close()

	fmt.Println("Real-time broadcast chat server listening on :9000")

	srv := NewServer()
	go srv.Run()

	for {
		conn, err := ln.Accept()
		if err != nil {
			fmt.Println("Accept error:", err)
			continue
		}
		go handleConn(conn, srv)
	}
}
