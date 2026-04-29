package main

import (
	"flag"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// структура очередей для хранения элементов и ожидающих клиентов
type Queue struct {
	items   []string
	waiters []chan string
}

func (q *Queue) Add(item string) {
	q.items = append(q.items, item)
}

func (q *Queue) Remove() (string, bool) {
	if len(q.items) == 0 {
		return "", false
	}
	item := q.items[0]
	q.items = q.items[1:]
	return item, true
}

func main() {
	// получаем порт для HTTP сервера из командной строки
	port := flag.String("port", "80", "порт для HTTP сервера")
	flag.Parse()

	queueHandler := NewQueueHandler()

	mux := http.NewServeMux()
	mux.HandleFunc("PUT /{name}", queueHandler.Enqueue)
	mux.HandleFunc("GET /{name}", queueHandler.Dequeue)

	if err := http.ListenAndServe(":"+*port, mux); err != nil {
		log.Fatal(err)
	}
}

// структура для обработки запросов к очередям
type QueueHandler struct {
	Queues map[string]*Queue
	mu     sync.Mutex
}

func NewQueueHandler() *QueueHandler {
	return &QueueHandler{Queues: make(map[string]*Queue)}
}

// метод для добавления элемента в очередь
func (h *QueueHandler) Enqueue(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	item := r.URL.Query().Get("v")
	if item == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	q, ok := h.Queues[name]
	if !ok {
		q = &Queue{}
		h.Queues[name] = q
	}

	if len(q.waiters) > 0 {
		waiter := q.waiters[0]
		q.waiters = q.waiters[1:]
		waiter <- item
	} else {
		q.Add(item)
	}

	w.WriteHeader(http.StatusOK)
}

// метод для удаления ожидающего клиента из очереди
func (h *QueueHandler) removeWaiter(name string, target chan string) {
	q, ok := h.Queues[name]
	if !ok {
		return
	}
	for i, ch := range q.waiters {
		if ch == target {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return
		}
	}
}

// метод для удаления элемента из очереди
func (h *QueueHandler) Dequeue(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	timeoutRaw := r.URL.Query().Get("timeout")

	h.mu.Lock()
	q, ok := h.Queues[name]
	if !ok {
		if timeoutRaw == "" {
			h.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}
		q = &Queue{}
		h.Queues[name] = q
	}

	if item, ok := q.Remove(); ok {
		h.mu.Unlock()
		_, _ = w.Write([]byte(item))
		return
	}

	if timeoutRaw == "" {
		h.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
		return
	}

	timeoutSec, err := strconv.Atoi(timeoutRaw)
	if err != nil || timeoutSec < 0 {
		h.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	waiter := make(chan string, 1)
	q.waiters = append(q.waiters, waiter)
	h.mu.Unlock()

	timer := time.NewTimer(time.Duration(timeoutSec) * time.Second)
	defer timer.Stop()

	select {
	case item := <-waiter:
		_, _ = w.Write([]byte(item))
	case <-timer.C:
		h.mu.Lock()
		h.removeWaiter(name, waiter)
		h.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
	case <-r.Context().Done():
		h.mu.Lock()
		h.removeWaiter(name, waiter)
		h.mu.Unlock()
		select {
		case item := <-waiter:
			_, _ = w.Write([]byte(item))
		default:
			return
		}
	}
}
