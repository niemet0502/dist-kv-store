package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb"

	"flag"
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

type Command struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value"`
}

type FSM struct {
	Kv *KV
}

func (fsm *FSM) Apply(log *raft.Log) interface{} {
	var cmd Command

	if err := json.Unmarshal(log.Data, &cmd); err != nil {

	}

	switch cmd.Op {
	case "put":
		fsm.Kv.mu.Lock()
		fsm.Kv.data[cmd.Key] = cmd.Value
		fsm.Kv.mu.Unlock()
	case "del":
		fsm.Kv.mu.Lock()
		delete(fsm.Kv.data, cmd.Key)
		fsm.Kv.mu.Unlock()
	}

	return nil
}

func (fsm *FSM) Snapshot() (raft.FSMSnapshot, error) {
	return nil, nil
}

func (fsm *FSM) Restore(snapshot io.ReadCloser) error {
	return nil
}

func startNodeRaft(bindAddr string, fsm *FSM, nodeID string, role bool) (*raft.Raft, error) {

	dataDir := fmt.Sprintf("./data/%s", nodeID)
	os.MkdirAll(dataDir, 0755)

	slog.Debug(fmt.Sprintf("nodeid %s", nodeID))

	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(nodeID)

	logStore, err := raftboltdb.NewBoltStore(filepath.Join(dataDir, "log.bolt"))

	if err != nil {
		slog.Error("failed to init the logStore")
		return nil, err
	}

	stableStore, err := raftboltdb.NewBoltStore(filepath.Join(dataDir, "stable-log.bolt"))

	if err != nil {
		slog.Error("failed to init the stableStore")
		return nil, err
	}

	// Snapshot store
	snapStore, err := raft.NewFileSnapshotStore(filepath.Join(dataDir, "snapshots"), 2, os.Stdout)
	if err != nil {
		slog.Error("failed to init the snapStore")

		return nil, err
	}

	// Transport (communication)
	transport, err := raft.NewTCPTransport(bindAddr, nil, 3, 10*time.Second, os.Stdout)
	if err != nil {
		slog.Error("failed to init the transport")

		return nil, err
	}

	raftNode, err := raft.NewRaft(
		config,
		fsm,
		logStore,
		stableStore,
		snapStore,
		transport,
	)

	if err != nil {
		slog.Error("failed create the raft node")
		return nil, err
	}

	hasState, err := raft.HasExistingState(logStore, stableStore, snapStore)
	if err != nil {
		return nil, err
	}

	if !hasState && role {
		// should not let all cluster Bootstrap the cluster
		raftNode.BootstrapCluster(raft.Configuration{
			Servers: []raft.Server{{
				ID:      config.LocalID,
				Address: transport.LocalAddr(),
			}},
		})
	}

	slog.Info("node setup")

	return raftNode, nil

}

func main() {
	nodeID := flag.String("nodeId", "", "the node id")
	bindAddr := flag.String("bindAddr", "", "the cluster address")
	port := flag.String("port", "", "http port")
	role := flag.Bool("role", false, "Node role")

	flag.Parse()

	kv := NewKey()
	kv.data["example"] = "value testing"

	slog.Info("key-value store initialized", slog.Any("kv", kv.data))

	// create the raft node
	raftNode, err := startNodeRaft(fmt.Sprintf("127.0.0.1:%s", *bindAddr), &FSM{kv}, *nodeID, *role)

	if err != nil {
		slog.Error("Failed to create the raft node")
		return
	}
	h := NewHandler(raftNode, kv)

	r := chi.NewRouter()
	r.Use(middleware.Logger)
	r.Use(middleware.RequestID)

	r.Get("/kv/{key}", h.Get)

	r.Put("/kv", h.Put)

	r.Delete("/kv/{key}", h.Remove)
	r.Post("/join", h.JoinCluster)

	r.Get("/cluster/status", h.Status)

	http.ListenAndServe(fmt.Sprintf(":%s", *port), r)
}

type KvHandler struct {
	raftNode *raft.Raft
	Kv       *KV
}

func NewHandler(raftNode *raft.Raft, Kv *KV) *KvHandler {
	return &KvHandler{raftNode, Kv}
}

func (h *KvHandler) Put(w http.ResponseWriter, r *http.Request) {
	var request Request
	err := json.NewDecoder(r.Body).Decode(&request)

	if err != nil {
		w.WriteHeader(400)
		w.Write([]byte("failed to decode the body"))
		return
	}

	if h.raftNode.State() != raft.Leader {
		slog.Debug("I'm not the leader")
		w.WriteHeader(400)
		w.Write([]byte("Write should be handled by the leader"))
		return
	}

	slog.Info(fmt.Sprintf("key %s value %s", request.Key, request.Value))

	// create the command
	var cmd Command

	cmd.Key = request.Key
	cmd.Value = request.Value
	cmd.Op = "put"

	data, _ := json.Marshal(cmd)

	h.raftNode.Apply(data, 5*time.Second)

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

	h.Kv.mu.Lock()
	defer h.Kv.mu.Unlock()
	value := h.Kv.data[key]

	w.WriteHeader(200)
	w.Write([]byte(fmt.Sprintf("Result %s", value)))
}

func (h *KvHandler) Remove(w http.ResponseWriter, r *http.Request) {

	key := chi.URLParam(r, "key")

	if key != "" {
		w.WriteHeader(400)
		w.Write([]byte("The key should be set"))
		return
	}

	// if _, ok := h.kv.data[key]; !ok {
	// 	w.WriteHeader(400)
	// 	w.Write([]byte("the key doesnt exit"))
	// 	return
	// }

	cmd := Command{Op: "del", Key: key}

	data, _ := json.Marshal(cmd)

	h.raftNode.Apply(data, 5*time.Second)

	w.WriteHeader(200)
	w.Write([]byte("Key successfully deleted"))
}

func (h *KvHandler) JoinCluster(w http.ResponseWriter, r *http.Request) {
	nodeId := r.URL.Query().Get("nodeId")
	addres := r.URL.Query().Get("addres")

	future := h.raftNode.AddVoter(raft.ServerID(nodeId), raft.ServerAddress(fmt.Sprintf("127.0.0.1:%s", addres)), 0, 3*time.Second)

	if err := future.Error(); err != nil {
		slog.Error("Failed to add ")
	}

	slog.Info("node successfully added ")
	w.WriteHeader(200)
	w.Write([]byte("Key successfully deleted"))
}

func (h *KvHandler) Status(w http.ResponseWriter, r *http.Request) {

	configFuture := h.raftNode.GetConfiguration()
	if err := configFuture.Error(); err != nil {
		// handle error
	}

	config := configFuture.Configuration()
	nodes := config.Servers

	for _, srv := range nodes {
		slog.Info("cluster member",
			"id", srv.ID,
			"address", srv.Address,
			"voter", srv.Suffrage == raft.Voter,
		)
	}
}
