package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"
)

// leaseReservation is a locally accepted lease (budget + probed ports).
type leaseReservation struct {
	LeaseID  string
	SlotID   string
	Cores    int
	MemMB    int64
	FabricIP string
	Ports    []int
}

// buildJob is a RUN_BUILD in flight on this node (counts against capacity).
type buildJob struct {
	BuildHash string
	Cores     int
	MemMB     int64
}

// Agent is the simulator-agnostic worker runtime.
type Agent struct {
	cfg    Config
	client ControlPlane

	osName string
	arch   string
	libc   string

	mu            sync.Mutex
	paused        bool
	leases        map[string]*leaseReservation
	running       map[string]*runningSlot
	builds        map[string]*buildJob
	reservedPorts map[int]string // port -> lease/build id owning it
}

func NewAgent(cfg Config) *Agent {
	return &Agent{
		cfg:           cfg,
		client:        NewClient(cfg.ControlURL, cfg.Token),
		osName:        runtime.GOOS,
		arch:          runtime.GOARCH,
		libc:          detectLibcSig(),
		leases:        map[string]*leaseReservation{},
		running:       map[string]*runningSlot{},
		builds:        map[string]*buildJob{},
		reservedPorts: map[int]string{},
	}
}

// Run registers, then serves heartbeats, command polling and the local control
// port until the context is cancelled.
func (a *Agent) Run(ctx context.Context) error {
	for _, dir := range []string{a.cfg.WorkDir, filepath.Join(a.cfg.WorkDir, "slots"), filepath.Join(a.cfg.WorkDir, "out")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("prepare work dir %s: %w", dir, err)
		}
	}
	if err := a.registerWithRetry(ctx); err != nil {
		return err
	}
	go a.heartbeatLoop(ctx)
	go a.pollLoop(ctx)
	control := a.startControlServer()

	<-ctx.Done()
	log.Printf("shutting down: killing %d running slot(s)", a.runningCount())
	a.killAll()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = control.Shutdown(shutdownCtx)
	return nil
}

func (a *Agent) registerWithRetry(ctx context.Context) error {
	for attempt := 1; ; attempt++ {
		err := a.register(ctx)
		if err == nil {
			log.Printf("registered node=%s tier=%s fabrics=%v simulators=%v",
				a.cfg.NodeID, a.cfg.Tier, a.cfg.Fabrics, a.cfg.Simulators)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Printf("register attempt %d failed: %v", attempt, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

func (a *Agent) register(ctx context.Context) error {
	m, err := a.metrics()
	if err != nil {
		return fmt.Errorf("collect metrics: %w", err)
	}
	totalMB, _, err := readMemory()
	if err != nil {
		return fmt.Errorf("read memory: %w", err)
	}
	hostname, _ := os.Hostname()
	reg := NodeRegister{
		NodeID:       a.cfg.NodeID,
		Hostname:     hostname,
		Roles:        a.cfg.Roles,
		Tier:         a.cfg.Tier,
		OS:           a.osName,
		Arch:         a.arch,
		LibcSig:      a.libc,
		Fabrics:      a.cfg.Fabrics,
		Simulators:   a.cfg.Simulators,
		CPUTotal:     runtime.NumCPU(),
		MemTotalMB:   totalMB,
		DiskFreeGB:   m.DiskFreeGB,
		DiskFloorGB:  a.cfg.DiskFloorGB,
		NiceLevel:    a.cfg.NiceLevel,
		ReserveCPU:   a.cfg.ReserveCPU,
		ReserveMemMB: a.cfg.ReserveMemMB,
		AgentVersion: agentVersion,
	}
	return a.client.Register(ctx, reg)
}

func (a *Agent) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(a.cfg.HeartbeatSec) * time.Second)
	defer ticker.Stop()
	a.beat(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.beat(ctx)
		}
	}
}

func (a *Agent) beat(ctx context.Context) {
	m, err := a.metrics()
	if err != nil {
		log.Printf("heartbeat metrics failed: %v", err)
		return
	}
	req := HeartbeatRequest{
		NodeID:        a.cfg.NodeID,
		Status:        a.status(),
		CPUFree:       m.CPUFree,
		MemFreeMB:     m.MemFreeMB,
		DiskFreeGB:    m.DiskFreeGB,
		ActiveSlotIDs: a.activeSlotIDs(),
		AgentVersion:  agentVersion,
	}
	resp, err := a.client.Heartbeat(ctx, req)
	if err != nil {
		var statusErr *httpStatusError
		if errors.As(err, &statusErr) && statusErr.Code == http.StatusConflict {
			log.Printf("control plane lost this node; re-registering")
			if regErr := a.register(ctx); regErr != nil {
				log.Printf("re-register failed: %v", regErr)
			}
			return
		}
		if ctx.Err() == nil {
			log.Printf("heartbeat failed: %v", err)
		}
		return
	}
	for _, cmd := range resp.Commands {
		a.dispatch(ctx, cmd)
	}
}

func (a *Agent) pollLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		commands, err := a.client.PollCommands(ctx, a.cfg.NodeID, a.cfg.PollWaitSec)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("command poll failed: %v", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		}
		for _, cmd := range commands {
			a.dispatch(ctx, cmd)
		}
	}
}

func (a *Agent) dispatch(ctx context.Context, cmd Command) {
	log.Printf("command %s %s", cmd.Kind, cmd.CommandID)
	switch cmd.Kind {
	case "RESERVE_LEASE":
		var payload ReserveLeasePayload
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			log.Printf("bad RESERVE_LEASE payload: %v", err)
			return
		}
		a.handleReserve(ctx, payload)
	case "START_SLOT":
		var payload StartSlotPayload
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			log.Printf("bad START_SLOT payload: %v", err)
			return
		}
		go a.handleStart(ctx, payload)
	case "ABORT_SLOT":
		var payload AbortSlotPayload
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			log.Printf("bad ABORT_SLOT payload: %v", err)
			return
		}
		a.handleAbort(payload)
	case "RELEASE_LEASE":
		var payload ReleaseLeasePayload
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			log.Printf("bad RELEASE_LEASE payload: %v", err)
			return
		}
		a.handleRelease(payload)
	case "SET_STATE":
		var payload SetStatePayload
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			log.Printf("bad SET_STATE payload: %v", err)
			return
		}
		a.setPaused(payload.State == "PAUSED")
	case "RUN_BUILD":
		var payload RunBuildPayload
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			log.Printf("bad RUN_BUILD payload: %v", err)
			return
		}
		go a.handleRunBuild(ctx, payload)
	default:
		log.Printf("unknown command kind %q", cmd.Kind)
	}
}

func (a *Agent) handleReserve(ctx context.Context, payload ReserveLeasePayload) {
	ack := LeaseAck{LeaseID: payload.LeaseID, FabricIP: payload.FabricIP}

	refuse := func(reason string) {
		log.Printf("refusing lease %s: %s", payload.LeaseID, reason)
		ack.Accepted = false
		ack.Reason = reason
		a.sendAck(ctx, ack)
	}

	if a.isPaused() {
		refuse("node is PAUSED")
		return
	}
	free, err := diskFreeGB(a.cfg.WorkDir)
	if err != nil {
		refuse("cannot stat work dir: " + err.Error())
		return
	}
	if free < a.cfg.DiskFloorGB {
		refuse(fmt.Sprintf("disk_free_gb=%d below disk_floor_gb=%d", free, a.cfg.DiskFloorGB))
		return
	}
	usedCPU, usedMem := a.usage()
	if usedCPU+payload.Cores > runtime.NumCPU()-a.cfg.ReserveCPU {
		refuse("insufficient cpu budget")
		return
	}
	_, availMB, err := readMemory()
	if err != nil {
		refuse("cannot read memory: " + err.Error())
		return
	}
	if availMB-a.cfg.ReserveMemMB-usedMem < payload.MemMB {
		refuse("insufficient memory budget")
		return
	}

	// Resolve the fabric name to this node's IP and probe ports under the
	// reservation lock so two concurrent leases cannot claim the same port.
	fabricIP := payload.FabricIP
	if payload.Fabric != "" {
		if ip, ok := a.cfg.Fabrics[payload.Fabric]; ok && ip != "" {
			fabricIP = ip
		}
	}
	ports, err := a.allocatePorts(fabricIP, payload.PortsNeeded, payload.LeaseID)
	if err != nil {
		refuse("cannot bind ports: " + err.Error())
		return
	}

	a.mu.Lock()
	a.leases[payload.LeaseID] = &leaseReservation{
		LeaseID:  payload.LeaseID,
		SlotID:   payload.SlotID,
		Cores:    payload.Cores,
		MemMB:    payload.MemMB,
		FabricIP: fabricIP,
		Ports:    ports,
	}
	a.mu.Unlock()

	ack.Accepted = true
	if ports == nil {
		ports = []int{}
	}
	ack.Ports = ports
	ack.FabricIP = fabricIP
	if a.sendAck(ctx, ack) && len(ports) > 0 {
		log.Printf("lease %s accepted with ports %s", payload.LeaseID, portString(ports))
	}
}

func (a *Agent) sendAck(ctx context.Context, ack LeaseAck) bool {
	resp, err := a.client.AckLease(ctx, a.cfg.NodeID, ack)
	if err != nil {
		log.Printf("lease ack %s failed: %v", ack.LeaseID, err)
		return false
	}
	if !resp.Accepted {
		log.Printf("control plane rejected lease %s (%s); freeing local budget", ack.LeaseID, resp.Reason)
		a.releaseLease(ack.LeaseID)
		return false
	}
	return true
}

func (a *Agent) handleRelease(payload ReleaseLeasePayload) {
	a.releaseLease(payload.LeaseID)
}

func (a *Agent) releaseLease(leaseID string) {
	a.mu.Lock()
	_, ok := a.leases[leaseID]
	if ok {
		delete(a.leases, leaseID)
	}
	a.mu.Unlock()
	if ok {
		a.freePorts(leaseID)
	}
}

// takeLease converts a lease into a running-slot budget slot.
func (a *Agent) takeLease(leaseID string) leaseReservation {
	a.mu.Lock()
	lease, ok := a.leases[leaseID]
	if ok {
		delete(a.leases, leaseID)
	}
	a.mu.Unlock()
	if !ok {
		return leaseReservation{}
	}
	// Ports stay reserved (in memory) until the slot finishes so no other lease
	// reuses them while the child is binding.
	return *lease
}

func (a *Agent) usage() (int, int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var cpu int
	var mem int64
	for _, lease := range a.leases {
		cpu += lease.Cores
		mem += lease.MemMB
	}
	for _, slot := range a.running {
		cpu += slot.Cores
		mem += slot.MemMB
	}
	for _, build := range a.builds {
		cpu += build.Cores
		mem += build.MemMB
	}
	return cpu, mem
}

func (a *Agent) metrics() (Metrics, error) {
	cpu, mem := a.usage()
	return collectMetrics(a.cfg.WorkDir, a.cfg.ReserveCPU, a.cfg.ReserveMemMB, cpu, mem)
}

func (a *Agent) activeSlotIDs() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	ids := make([]string, 0, len(a.running))
	for id := range a.running {
		ids = append(ids, id)
	}
	return ids
}

func (a *Agent) runningCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.running)
}

func (a *Agent) isPaused() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.paused
}

func (a *Agent) setPaused(paused bool) {
	a.mu.Lock()
	changed := a.paused != paused
	a.paused = paused
	a.mu.Unlock()
	if changed {
		log.Printf("worker paused=%v", paused)
	}
}

func (a *Agent) status() string {
	if a.isPaused() {
		return "PAUSED"
	}
	return "ONLINE"
}

func (a *Agent) killAll() {
	a.mu.Lock()
	pids := make([]int, 0, len(a.running))
	for _, slot := range a.running {
		pids = append(pids, slot.PID)
	}
	a.mu.Unlock()
	for _, pid := range pids {
		killProcessGroup(pid)
	}
}

// startControlServer exposes PAUSE/RESUME locally on 127.0.0.1.
func (a *Agent) startControlServer() *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/state", func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		leaseCount := len(a.leases)
		a.mu.Unlock()
		writeJSON(w, map[string]any{
			"node_id":       a.cfg.NodeID,
			"status":        a.status(),
			"running_slots": a.activeSlotIDs(),
			"lease_count":   leaseCount,
		})
	})
	mux.HandleFunc("/pause", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		a.setPaused(true)
		writeJSON(w, map[string]any{"status": a.status()})
	})
	mux.HandleFunc("/resume", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		a.setPaused(false)
		writeJSON(w, map[string]any{"status": a.status()})
	})

	addr := fmt.Sprintf("127.0.0.1:%d", a.cfg.ControlPort)
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("local control server stopped: %v", err)
		}
	}()
	log.Printf("local control server on http://%s", addr)
	return server
}

func writeJSON(w http.ResponseWriter, payload any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(payload)
}
