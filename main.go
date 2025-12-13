package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

type KV struct {
	mu   sync.Mutex
	data map[string]string
}

func NewKey() *KV {
	return &KV{data: make(map[string]string)}
}

type Data struct {
	Value string
}

type Request struct {
	Key   string
	Value string
}

func main() {
	kv := NewKey()
	kv.data["example"] = "value testing"

	slog.Info("key-value store initialized", slog.Any("kv", kv.data))

	h := NewHandler(kv)

	r := chi.NewRouter()
	r.Use(middleware.Logger)
	r.Use(middleware.RequestID)

	r.Get("/kv/{key}", h.Get)

	r.Put("/kv", h.Put) // receive the key + value

	r.Delete("/kv/{key}", h.Remove)

	http.ListenAndServe(":4000", r)
}

type KvHandler struct {
	kv *KV
}

func NewHandler(kv *KV) *KvHandler {
	return &KvHandler{kv}
}

func (h *KvHandler) Put(w http.ResponseWriter, r *http.Request) {
	var request Request
	err := json.NewDecoder(r.Body).Decode(&request)

	if err != nil {
		w.WriteHeader(400)
		w.Write([]byte("failed to decode the body"))
		return
	}

	slog.Info(fmt.Sprintf("key %s value %s", request.Key, request.Value))

	h.kv.mu.Lock()
	defer h.kv.mu.Unlock()

	h.kv.data[request.Key] = request.Value

	w.WriteHeader(200)
	w.Write([]byte("put endpoint 2"))
}

func (h *KvHandler) Get(w http.ResponseWriter, r *http.Request) {

	key := chi.URLParam(r, "key")

	if key == "" {
		w.WriteHeader(400)
		w.Write([]byte("The key should be set"))
		return
	}

	h.kv.mu.Lock()
	defer h.kv.mu.Unlock()
	value := h.kv.data[key]

	w.WriteHeader(200)
	w.Write([]byte(fmt.Sprintf("Result %s", value)))
}

func (h *KvHandler) Remove(w http.ResponseWriter, r *http.Request) {
	h.kv.mu.Lock()
	defer h.kv.mu.Unlock()

	key := chi.URLParam(r, "key")

	if key != "" {
		w.WriteHeader(400)
		w.Write([]byte("The key should be set"))
		return
	}

	if _, ok := h.kv.data[key]; !ok {
		w.WriteHeader(400)
		w.Write([]byte("the key doesnt exit"))
		return
	}

	delete(h.kv.data, key)

	w.WriteHeader(200)
	w.Write([]byte("Key successfully deleted"))
}
