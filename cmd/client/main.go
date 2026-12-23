package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"example.com/live-stream-danmaku/internal/model"
	"github.com/gorilla/websocket"
)

// 读键盘: 每按一次回车, 就把一行文字交给当前会话
func readInput(lines chan<- string) {
	defer close(lines)

	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		lines <- scanner.Text()
	}
	if err := scanner.Err(); err != nil {
		log.Print(err)
	}
}

// 读广播: 连接结束时, 把原因交给当前会话
func receive(conn *websocket.Conn, done chan<- error) {
	defer close(done)

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				err = nil
			}
			done <- err
			return
		}
		fmt.Printf(
			"[%s] %s\n",
			time.Now().Format("15:04:05.000"),
			message,
		)
	}
}

func SendInput(conn *websocket.Conn, line string) error {
	packet := model.WsPacket{Type: model.ActionLike}
	if line != "1" {
		data, err := json.Marshal(struct {
			Content string `json:"content"`
		}{Content: line})
		if err != nil {
			return err
		}
		packet.Type = model.TypeDanmaku
		packet.Data = data
	}

	if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	return conn.WriteJSON(packet)
}

// 一次调用对应一次连接, 只有输入 /reconnect 才返回 true
func runSession(address string, lines <-chan string) (bool, error) {
	conn, _, err := websocket.DefaultDialer.Dial(address, nil)
	if err != nil {
		return false, err
	}

	done := make(chan error, 1)
	go receive(conn, done)
	defer func() {
		conn.Close()
		<-done
	}()

	for {
		select {
		case err := <-done:
			return false, err

		case line, ok := <-lines:
			if !ok || line == "/quit" || line == "/reconnect" {
				fmt.Printf(
					"[%s] 客户端主动关闭连接\n",
					time.Now().Format("15:04:05.000"),
				)
				frame := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
				err := conn.WriteControl(websocket.CloseMessage, frame, time.Now().Add(time.Second))
				return line == "/reconnect", err
			}

			if strings.TrimSpace(line) == "" {
				continue
			}

			if err := SendInput(conn, line); err != nil {
				return false, err
			}
		}
	}
}

func main() {
	userID := flag.Uint64("user", 1, "用户 ID")
	roomID := flag.String("room", "1001", "房间号")
	port := flag.Int("port", 8080, "服务端端口")
	flag.Parse()

	if *userID == 0 || strings.TrimSpace(*roomID) == "" || *port < 1 || *port > 65535 {
		log.Fatal("用户 ID 必须大于 0, 房间号不能为空, 端口范围为 1~65535")
	}

	query := url.Values{}
	query.Set("user_id", strconv.FormatUint(*userID, 10))
	query.Set("room_id", *roomID)
	address := fmt.Sprintf("ws://127.0.0.1:%d/ws?%s", *port, query.Encode())

	lines := make(chan string)
	go readInput(lines)

	for {
		reconnect, err := runSession(address, lines)
		if err != nil {
			log.Fatal(err)
		}
		if !reconnect {
			return
		}
	}
}
