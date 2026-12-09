package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	_ "modernc.org/sqlite"
)

type ChatMessage struct {
	ID            int64  `json:"id,omitempty"`
	Type          string `json:"type"`
	Author        string `json:"author"`
	Recipient     string `json:"recipient,omitempty"`
	Text          string `json:"text"`
	Time          string `json:"time"`
	IsRead        bool   `json:"is_read"`
	ReplyToID     int64  `json:"reply_to_id,omitempty"`
	ReplyToAuthor string `json:"reply_to_author,omitempty"`
	ReplyToText   string `json:"reply_to_text,omitempty"`
}

const (
	historyLimit = 12
	writeWait    = 10 * time.Second
	pongWait     = 60 * time.Second
	pingPeriod   = 45 * time.Second
)

type Client struct {
	conn *websocket.Conn
	mu   sync.Mutex
}

func (c *Client) writeJSON(v any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.conn.SetWriteDeadline(time.Now().Add(writeWait))
	return c.conn.WriteJSON(v)
}

func (c *Client) writePing() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.conn.SetWriteDeadline(time.Now().Add(writeWait))
	return c.conn.WriteMessage(websocket.PingMessage, nil)
}

var upgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
var clients = make(map[string]*Client)
var mu sync.Mutex
var db *sql.DB

func isAcceptedContact(user1, user2 string) bool {
	var count int
	err := db.QueryRow(`
		SELECT COUNT(*) FROM contacts
		WHERE ((sender = ? AND receiver = ?) OR (sender = ? AND receiver = ?))
		  AND status = 'accepted'
	`, user1, user2, user2, user1).Scan(&count)
	return err == nil && count > 0
}

func sendToUser(username string, msg ChatMessage) {
	mu.Lock()
	client, ok := clients[username]
	mu.Unlock()
	if ok {
		client.writeJSON(msg)
	}
}

func fetchMessages(user1, user2 string, beforeID int64, limit int) ([]ChatMessage, error) {
	var rows *sql.Rows
	var err error

	if beforeID > 0 {
		rows, err = db.Query(`
			SELECT m.id, m.author, m.recipient, m.content, m.time, COALESCE(m.is_read, 0),
			       COALESCE(m.reply_to_id, 0), COALESCE(r.author, ''), COALESCE(r.content, '')
			FROM messages m
			LEFT JOIN messages r ON m.reply_to_id = r.id
			WHERE ((m.author = ? AND m.recipient = ?) OR (m.author = ? AND m.recipient = ?))
			  AND m.id < ?
			ORDER BY m.id DESC
			LIMIT ?
		`, user1, user2, user2, user1, beforeID, limit)
	} else {
		rows, err = db.Query(`
			SELECT m.id, m.author, m.recipient, m.content, m.time, COALESCE(m.is_read, 0),
			       COALESCE(m.reply_to_id, 0), COALESCE(r.author, ''), COALESCE(r.content, '')
			FROM messages m
			LEFT JOIN messages r ON m.reply_to_id = r.id
			WHERE (m.author = ? AND m.recipient = ?) OR (m.author = ? AND m.recipient = ?)
			ORDER BY m.id DESC
			LIMIT ?
		`, user1, user2, user2, user1, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var msgs []ChatMessage
	for rows.Next() {
		var msg ChatMessage
		var isReadInt int
		rows.Scan(&msg.ID, &msg.Author, &msg.Recipient, &msg.Text, &msg.Time, &isReadInt,
			&msg.ReplyToID, &msg.ReplyToAuthor, &msg.ReplyToText)
		msg.IsRead = isReadInt == 1
		msgs = append(msgs, msg)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return msgs, nil
}

func hashPassword(password string) string {
	sum := sha256.Sum256([]byte(password))
	return hex.EncodeToString(sum[:])
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func handleRegister(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Неверный формат"})
		return
	}
	req.Username = strings.TrimSpace(req.Username)
	if req.Username == "" || len(req.Password) < 3 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Имя не пустое, пароль от 3 символов"})
		return
	}

	_, err := db.Exec(`INSERT INTO users (username, password_hash) VALUES (?, ?)`,
		req.Username, hashPassword(req.Password))
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Такое имя уже занято"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "username": req.Username})
}

func handleLogin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Неверный формат"})
		return
	}
	req.Username = strings.TrimSpace(req.Username)

	var storedHash string
	err := db.QueryRow(`SELECT password_hash FROM users WHERE username = ?`, req.Username).Scan(&storedHash)
	if err != nil || storedHash != hashPassword(req.Password) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "Неверный логин или пароль"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "username": req.Username})
}

func handleSearch(w http.ResponseWriter, r *http.Request) {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	me := strings.TrimSpace(r.URL.Query().Get("me"))
	if q == "" || q == me {
		writeJSON(w, http.StatusOK, map[string]any{"found": false})
		return
	}

	var foundUser string
	err := db.QueryRow(`SELECT username FROM users WHERE username = ?`, q).Scan(&foundUser)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"found": false})
		return
	}

	var status string
	db.QueryRow(`
		SELECT status FROM contacts
		WHERE (sender = ? AND receiver = ?) OR (sender = ? AND receiver = ?)
		LIMIT 1
	`, me, foundUser, foundUser, me).Scan(&status)

	writeJSON(w, http.StatusOK, map[string]any{
		"found":    true,
		"username": foundUser,
		"status":   status, // "", "pending", "accepted", "rejected"
	})
}

func handleContactRequest(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Sender   string `json:"sender"`
		Receiver string `json:"receiver"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Sender == "" || req.Receiver == "" || req.Sender == req.Receiver {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Некорректный запрос"})
		return
	}

	var existingStatus string
	err := db.QueryRow(`
		SELECT status FROM contacts
		WHERE (sender = ? AND receiver = ?) OR (sender = ? AND receiver = ?)
	`, req.Sender, req.Receiver, req.Receiver, req.Sender).Scan(&existingStatus)
	if err == nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Запрос уже существует (" + existingStatus + ")"})
		return
	}

	_, err = db.Exec(`INSERT INTO contacts (sender, receiver, status) VALUES (?, ?, 'pending')`, req.Sender, req.Receiver)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Ошибка базы данных"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "pending"})
}

func handleContactRespond(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Sender   string `json:"sender"`
		Receiver string `json:"receiver"`
		Action   string `json:"action"` // "accept" или "reject"
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Неверный формат"})
		return
	}

	newStatus := "rejected"
	if req.Action == "accept" {
		newStatus = "accepted"
	}
	_, err := db.Exec(`UPDATE contacts SET status = ? WHERE sender = ? AND receiver = ?`,
		newStatus, req.Sender, req.Receiver)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Ошибка обновления"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": newStatus})
}

func handleContactRemove(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Me   string `json:"me"`
		Peer string `json:"peer"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Неверный формат"})
		return
	}
	_, err := db.Exec(`
		DELETE FROM contacts
		WHERE (sender = ? AND receiver = ?) OR (sender = ? AND receiver = ?)
	`, req.Me, req.Peer, req.Peer, req.Me)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Ошибка удаления"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "removed"})
}

func handleGetContacts(w http.ResponseWriter, r *http.Request) {
	me := strings.TrimSpace(r.URL.Query().Get("me"))
	accepted := []string{}
	pending := []string{}

	rows, err := db.Query(`
		SELECT sender, receiver, status FROM contacts
		WHERE (sender = ? OR receiver = ?) AND status IN ('accepted', 'pending')
	`, me, me)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var s, rec, st string
			rows.Scan(&s, &rec, &st)
			if st == "accepted" {
				if s == me {
					accepted = append(accepted, rec)
				} else {
					accepted = append(accepted, s)
				}
			} else if st == "pending" && rec == me {
				pending = append(pending, s)
			}
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"dialogs": accepted,
		"pending": pending,
	})
}

func main() {
	var err error
	db, err = sql.Open("sqlite", "chat.db")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS users (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			username TEXT UNIQUE NOT NULL,
			password_hash TEXT NOT NULL
		);

		CREATE TABLE IF NOT EXISTS contacts (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			sender TEXT NOT NULL,
			receiver TEXT NOT NULL,
			status TEXT NOT NULL DEFAULT 'pending',
			UNIQUE(sender, receiver)
		);

		CREATE TABLE IF NOT EXISTS messages (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			author TEXT NOT NULL,
			recipient TEXT NOT NULL DEFAULT '',
			content TEXT NOT NULL,
			time TEXT NOT NULL,
			is_read INTEGER DEFAULT 0,
			reply_to_id INTEGER DEFAULT 0
		);
	`)

	if err != nil {
		log.Fatal(err)
	}

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "index.html")
	})

	http.HandleFunc("/api/register", handleRegister)
	http.HandleFunc("/api/login", handleLogin)
	http.HandleFunc("/api/search", handleSearch)
	http.HandleFunc("/api/contacts/request", handleContactRequest)
	http.HandleFunc("/api/contacts/respond", handleContactRespond)
	http.HandleFunc("/api/contacts/remove", handleContactRemove)
	http.HandleFunc("/api/contacts", handleGetContacts)

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		user := strings.TrimSpace(r.URL.Query().Get("user"))
		if user == "" {
			http.Error(w, "Не указан пользователь", http.StatusUnauthorized)
			return
		}

		var exists int
		if err := db.QueryRow(`SELECT COUNT(*) FROM users WHERE username = ?`, user).Scan(&exists); err != nil || exists == 0 {
			http.Error(w, "Пользователь не найден", http.StatusUnauthorized)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		client := &Client{conn: conn}

		mu.Lock()
		if oldClient, ok := clients[user]; ok {
			oldClient.conn.Close()
		}
		clients[user] = client
		mu.Unlock()

		// Канал для остановки горутины пинга при закрытии соединения
		done := make(chan struct{})

		defer func() {
			close(done)
			mu.Lock()
			if clients[user] == client {
				delete(clients, user)
			}
			mu.Unlock()
			conn.Close()
		}()

		// Если клиент не ответил на Ping за 60 сек — ReadJSON вернёт ошибку и цикл завершится
		conn.SetReadDeadline(time.Now().Add(pongWait))
		conn.SetPongHandler(func(string) error {
			conn.SetReadDeadline(time.Now().Add(pongWait))
			return nil
		})

		// Фоновая отправка Ping каждые 45 секунд
		go func() {
			ticker := time.NewTicker(pingPeriod)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					if err := client.writePing(); err != nil {
						conn.Close()
						return
					}
				case <-done:
					return
				}
			}
		}()

		for {
			var msg ChatMessage
			if err := conn.ReadJSON(&msg); err != nil {
				break
			}

			peer := strings.TrimSpace(msg.Recipient)
			if peer == "" {
				continue
			}

			// Загрузка последних сообщений при открытии диалога
			// Загрузка последних сообщений при открытии диалога
			if msg.Type == "load_history" {
				if !isAcceptedContact(user, peer) {
					continue
				}
				if msgs, err := fetchMessages(user, peer, 0, historyLimit); err == nil {
					for i := len(msgs) - 1; i >= 0; i-- {
						msgs[i].Type = "chat"
						client.writeJSON(msgs[i]) // <-- 1
					}
					if len(msgs) < historyLimit {
						client.writeJSON(ChatMessage{Type: "no_more_history", Recipient: peer}) // <-- 2
					}
				}
				continue
			}

			// Подгрузка старых сообщений при скролле вверх
			if msg.Type == "load_more" {
				if !isAcceptedContact(user, peer) {
					continue
				}
				if msgs, err := fetchMessages(user, peer, msg.ID, historyLimit); err == nil {
					for _, m := range msgs {
						m.Type = "old_chat"
						client.writeJSON(m) // <-- 3
					}
					if len(msgs) < historyLimit {
						client.writeJSON(ChatMessage{Type: "no_more_history", Recipient: peer}) // <-- 4
					}
				}
				continue
			}

			// Прочтение сообщений в конкретном диалоге
			if msg.Type == "read" {
				res, err := db.Exec(
					"UPDATE messages SET is_read = 1 WHERE author = ? AND recipient = ? AND is_read = 0",
					peer, user,
				)
				if err == nil {
					affected, _ := res.RowsAffected()
					if affected > 0 {
						sendToUser(peer, ChatMessage{
							Type:      "read",
							Author:    user,
							Recipient: peer,
						})
					}
				}
				continue
			}

			// Индикатор набора текста
			if msg.Type == "typing" {
				if isAcceptedContact(user, peer) {
					sendToUser(peer, ChatMessage{
						Type:      "typing",
						Author:    user,
						Recipient: peer,
					})
				}
				continue
			}

			// Обычное личное сообщение
			if !isAcceptedContact(user, peer) {
				continue
			}

			msg.Type = "chat"
			msg.Author = user
			msg.Recipient = peer
			msg.Time = time.Now().Format("15:04")
			msg.IsRead = false

			if msg.ReplyToID > 0 {
				err := db.QueryRow("SELECT author, content FROM messages WHERE id = ?", msg.ReplyToID).
					Scan(&msg.ReplyToAuthor, &msg.ReplyToText)
				if err != nil {
					msg.ReplyToID = 0
				}
			}

			res, err := db.Exec(
				"INSERT INTO messages (author, recipient, content, time, is_read, reply_to_id) VALUES (?, ?, ?, ?, 0, ?)",
				msg.Author, msg.Recipient, msg.Text, msg.Time, msg.ReplyToID,
			)
			if err == nil {
				msg.ID, _ = res.LastInsertId()
			}

			sendToUser(user, msg)
			sendToUser(peer, msg)
		}
	})

	fmt.Println("Сервер запущен на http://localhost:8080")
	http.ListenAndServe(":8080", nil)
}
