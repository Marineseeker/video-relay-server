package main

import (
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

type Message struct {
	Type string `json:"type"`
	Data string `json:"data"`
}

type Client struct {
	conn *websocket.Conn
	deviceID string
	lastSeen time.Time
}

var clients = make(map[*Client]bool)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	// 1. HTTP → WebSocket 升级
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("upgrade failed:", err)
		return
	}	
	client := &Client{conn: conn}
	clients[client] = true
	log.Printf("client connected, total: %d", len(clients))

	defer client.conn.Close()
	defer func() {
		delete(clients, client)
		log.Println("client disconnected, total:", len(clients))
	}()

	for {
		// 2. 读消息
		msgType, msg, err := client.conn.ReadMessage()
		if err != nil {
			log.Println("read failed:", err)
			return
		}

		var m Message
		if err := json.Unmarshal(msg, &m); err != nil {
			log.Println("invalid json:", err)
			continue
		}
		log.Printf("type=%s data=%s\n", m.Type, m.Data)

		switch m.Type {
		case "ping":
			resp := Message{
				Type: "pong",
				Data: "ok",
			}
			b, _ := json.Marshal(resp)
			client.conn.WriteMessage(msgType, b)

		case "echo":
			resp := Message{
				Type: "echo",
				Data: m.Data,
			}
			b, _ := json.Marshal(resp)
			client.conn.WriteMessage(msgType, b)

		default:
			resp := Message{
				Type: "error",
				Data: "unknown message type",
			}
			b, _ := json.Marshal(resp)
			client.conn.WriteMessage(msgType, b)
		}
	}
}

func main() {
	http.HandleFunc("/ws", wsHandler)
	http.ListenAndServe(":8080", nil)
}
