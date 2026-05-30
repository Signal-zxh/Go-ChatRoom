package main

import (
	"bufio"
	"fmt"
	"net"
	"sync"
	"time"
)

var clients = make(map[net.Conn]*Client)
var mu sync.Mutex

type Client struct {
	msgChan chan string
}

func main() {
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		panic(err)
	}

	fmt.Println("服务器启动成功")

	defer listener.Close()

	for {
		conn, err := listener.Accept()
		if err != nil {
			continue
		}

		go handleConnection(conn)
	}
}

func broadcast(msg string) {
	mu.Lock()
	toRemove := make([]net.Conn, 0)
	for conn, client := range clients {
		select {
		case client.msgChan <- msg:
		default:
			fmt.Println("客户端信箱已满或阻塞，准备移除")
			toRemove = append(toRemove, conn)
		}
	}

	for _, c := range toRemove {
		delete(clients, c)
		c.Close()
	}
	mu.Unlock()
}

func handleConnection(conn net.Conn) {
	defer conn.Close()

	mu.Lock()
	clients[conn] = &Client{
		msgChan: make(chan string, 10),
	}
	mu.Unlock()

	go func() {
		for msg := range clients[conn].msgChan {
			conn.Write([]byte(msg + "\n"))
		}
	}()

	broadcast("一位新用户加入了聊天室！\n")

	reader := bufio.NewReader(conn)
	for {
		conn.SetReadDeadline(time.Now().Add(5 * time.Minute))
		msg, err := reader.ReadString('\n')
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				fmt.Println("客户端长时间未发言，连接超时，即将断开")
				return
			}
			mu.Lock()
			delete(clients, conn)
			mu.Unlock()
			broadcast("一位用户离开了聊天室...\n")
			return
		}
		fmt.Println("收到：", msg)
		if msg == "exit\n" {
			mu.Lock()
			delete(clients, conn)
			mu.Unlock()
			broadcast("一位用户离开了聊天室...\n")
			return
		}
		broadcast(msg)
	}
}
