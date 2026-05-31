package main

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

var clients = make(map[net.Conn]*Client)
var mu sync.Mutex

type Client struct {
	msgChan chan string
	name    string
}

func main() {
	//监听TCP端口
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		panic(err)
	}
	fmt.Println("服务器启动成功")
	defer listener.Close()
	//循环接受客户端连接
	for {
		conn, err := listener.Accept()
		if err != nil {
			continue
		}
		//开启一个新的协程处理客户端连接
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
			fmt.Println("客户端信箱已满或阻塞，准备移除客户端")
			toRemove = append(toRemove, conn)
		}
	}

	for _, c := range toRemove {
		delete(clients, c)
	}
	mu.Unlock()

	for _, c := range toRemove {
		c.Close()
	}
}

func handleConnection(conn net.Conn) {
	//结束自动关闭TCP连接
	defer conn.Close()
	//创建一个消息通道用于发送消息给客户端
	msgChan := make(chan string, 10)
	go startWriter(conn, msgChan)
	//创建读取器用于读取客户端发送的消息
	reader := bufio.NewReader(conn)
	// 注册用户并获取昵称，如果注册失败则直接返回
	name := registerUser(conn, reader)
	if name == "" {
		return
	}
	//将新客户端添加到客户端列表中
	mu.Lock()
	clients[conn] = &Client{
		msgChan: msgChan,
		name:    name,
	}
	mu.Unlock()
	broadcast("[" + name + "] 加入了聊天室...\n")
	// 跟踪客户端是否已经离开聊天室
	joined := true
	defer func() {
		if joined {
			mu.Lock()
			delete(clients, conn)
			mu.Unlock()
			broadcast("[" + name + "] 离开了聊天室...\n")
		}
		close(msgChan)
	}()

	//循环读取客户端发送的消息
	for {
		// 设置读取超时时间，如果客户端长时间未发言则断开连接
		conn.SetReadDeadline(time.Now().Add(5 * time.Minute))
		msg, err := reader.ReadString('\n')
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				fmt.Println("客户端长时间未发言，连接超时，即将断开")
			}
			return
		}
		if isExitCommand(msg) {
			return
		}
		fmt.Println("收到：", "["+name+"]: "+strings.TrimSpace(msg))
		broadcast("[" + name + "]: " + strings.TrimSpace(msg))
	}
}

// 写协程
func startWriter(conn net.Conn, msgChan chan string) {
	for msg := range msgChan {
		_, err := conn.Write([]byte(msg + "\n"))
		if err != nil {
			fmt.Println("写入失败，关闭连接", err)
			return
		}
	}
}

// 注册用户并获取昵称
func registerUser(conn net.Conn, reader *bufio.Reader) string {
	conn.Write([]byte("欢迎来到聊天室！请输入你的昵称："))
	msg, err := reader.ReadString('\n')
	if err != nil {
		return ""
	}
	return strings.TrimSpace(msg)
}

// 判断是否是退出命令
func isExitCommand(msg string) bool {
	return strings.TrimSpace(msg) == "exit"
}
