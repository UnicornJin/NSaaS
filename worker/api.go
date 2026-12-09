package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// ControlPlane is the slice of the API the agent needs (fakeable in tests).
type ControlPlane interface {
	Register(ctx context.Context, reg NodeRegister) error
	Heartbeat(ctx context.Context, hb HeartbeatRequest) (HeartbeatResponse, error)
	PollCommands(ctx context.Context, nodeID string, waitSec int) ([]Command, error)
	AckLease(ctx context.Context, nodeID string, ack LeaseAck) (LeaseAck, error)
	SendSlotEvent(ctx context.Context, nodeID string, ev SlotEvent) error
	SendBuildEvent(ctx context.Context, nodeID string, ev BuildEvent) error
	SendLogChunk(ctx context.Context, nodeID, slotID string, chunk LogChunk) error
	UploadObject(ctx context.Context, objectPath, filePath string) error
	DownloadObject(ctx context.Context, objectPath, destPath string) error
}

// Client is a minimal typed client for the NSaaS control plane.
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

func NewClient(baseURL, token string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		http:    &http.Client{},
	}
}

// ---- wire types -----------------------------------------------------------

type NodeRegister struct {
	NodeID       string            `json:"node_id"`
	Hostname     string            `json:"hostname"`
	Roles        []string          `json:"roles"`
	Tier         string            `json:"tier"`
	OS           string            `json:"os"`
	Arch         string            `json:"arch"`
	LibcSig      string            `json:"libc_sig"`
	ControlURL   string            `json:"control_url,omitempty"`
	Fabrics      map[string]string `json:"fabrics"`
	Simulators   []string          `json:"simulators"`
	CPUTotal     int               `json:"cpu_total"`
	MemTotalMB   int64             `json:"mem_total_mb"`
	DiskFreeGB   int64             `json:"disk_free_gb"`
	DiskFloorGB  int64             `json:"disk_floor_gb"`
	NiceLevel    int               `json:"nice_level"`
	ReserveCPU   int               `json:"reserve_cpu"`
	ReserveMemMB int64             `json:"reserve_mem_mb"`
	AgentVersion string            `json:"agent_version"`
}

type HeartbeatRequest struct {
	NodeID        string   `json:"node_id"`
	Status        string   `json:"status"`
	CPUFree       int      `json:"cpu_free"`
	MemFreeMB     int64    `json:"mem_free_mb"`
	DiskFreeGB    int64    `json:"disk_free_gb"`
	ActiveSlotIDs []string `json:"active_slot_ids"`
	AgentVersion  string   `json:"agent_version"`
}

type Command struct {
	CommandID string          `json:"command_id"`
	Kind      string          `json:"kind"`
	Payload   json.RawMessage `json:"payload"`
}

type HeartbeatResponse struct {
	ServerTime float64   `json:"server_time"`
	Commands   []Command `json:"commands"`
}

type LeaseAck struct {
	LeaseID  string `json:"lease_id"`
	Accepted bool   `json:"accepted"`
	Ports    []int  `json:"ports"`
	FabricIP string `json:"fabric_ip,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type SlotEvent struct {
	SlotID     string `json:"slot_id"`
	State      string `json:"state"`
	ExitCode   *int   `json:"exit_code,omitempty"`
	ResultPath string `json:"result_path,omitempty"`
	LogPath    string `json:"log_path,omitempty"`
	Message    string `json:"message,omitempty"`

	// Live resources reported with RUNNING so the control plane can release the
	// lease reservation and refresh node capacity atomically.
	CPUFree    *int   `json:"cpu_free,omitempty"`
	MemFreeMB  *int64 `json:"mem_free_mb,omitempty"`
	DiskFreeGB *int64 `json:"disk_free_gb,omitempty"`
}

// RunPlan mirrors control_plane.models.RunPlan.
type RunPlan struct {
	Argv               []string          `json:"argv"`
	Cwd                string            `json:"cwd"`
	SetupCmd           string            `json:"setup_cmd,omitempty"`
	TeardownCmd        string            `json:"teardown_cmd,omitempty"`
	SetupTimeoutSec    int               `json:"setup_timeout_sec,omitempty"`
	TeardownTimeoutSec int               `json:"teardown_timeout_sec,omitempty"`
	Env                map[string]string `json:"env"`
	FilesToWrite       map[string]string `json:"files_to_write"`
	CollectGlobs       []string          `json:"collect_globs"`
	TimeoutSec         *int              `json:"timeout_sec"`
	NiceLevel          int               `json:"nice_level"`
}

// ReserveLeasePayload is the RESERVE_LEASE command body.
type ReserveLeasePayload struct {
	LeaseID     string `json:"lease_id"`
	SlotID      string `json:"slot_id"`
	GroupID     string `json:"group_id"`
	ExpID       string `json:"exp_id"`
	Rank        int    `json:"rank"`
	GangSize    int    `json:"gang_size"`
	Cores       int    `json:"cores"`
	MemMB       int64  `json:"mem_mb"`
	PortsNeeded int    `json:"ports_needed"`
	Fabric      string `json:"fabric"`
	FabricIP    string `json:"fabric_ip"`
	Tier        string `json:"tier"`
}

// StartSlotPayload is the START_SLOT command body.
type StartSlotPayload struct {
	SlotID             string    `json:"slot_id"`
	LeaseID            string    `json:"lease_id"`
	GroupID            string    `json:"group_id"`
	SnapshotPath       string    `json:"snapshot_path"`
	ArtifactObjectPath string    `json:"artifact_object_path"`
	BuildHash          string    `json:"build_hash"`
	RunPlan            RunPlan   `json:"run_plan"`
	BuildPlan          BuildPlan `json:"build_plan"`
}

// RunBuildPayload asks this worker to compile once and publish an artifact.
type RunBuildPayload struct {
	BuildHash    string    `json:"build_hash"`
	SnapshotPath string    `json:"snapshot_path"`
	BuildPlan    BuildPlan `json:"build_plan"`
	Cores        int       `json:"cores"`
	MemMB        int64     `json:"mem_mb"`
}

// LogChunk is an incremental stdout/stderr slice.
type LogChunk struct {
	Stream string `json:"stream"`
	Data   string `json:"data"`
	Offset *int64 `json:"offset,omitempty"`
}

type BuildEvent struct {
	BuildHash  string `json:"build_hash"`
	State      string `json:"state"`
	ObjectPath string `json:"object_path,omitempty"`
	LogPath    string `json:"log_path,omitempty"`
	Message    string `json:"message,omitempty"`
}

type SetStatePayload struct {
	State string `json:"state"`
}

type ReleaseLeasePayload struct {
	LeaseID string `json:"lease_id"`
}

type AbortSlotPayload struct {
	SlotID  string `json:"slot_id"`
	LeaseID string `json:"lease_id"`
	Reason  string `json:"reason"`
}

// ---- transport ------------------------------------------------------------

type httpStatusError struct {
	Code int
	Body string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("control plane returned HTTP %d: %s", e.Code, strings.TrimSpace(e.Body))
}

func (c *Client) doJSON(ctx context.Context, method, path string, in any, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("marshal request: %w", err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &httpStatusError{Code: resp.StatusCode, Body: string(raw)}
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c *Client) Register(ctx context.Context, reg NodeRegister) error {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/workers/register", reg, nil)
}

func (c *Client) Heartbeat(ctx context.Context, hb HeartbeatRequest) (HeartbeatResponse, error) {
	var out HeartbeatResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/workers/heartbeat", hb, &out)
	return out, err
}

func (c *Client) PollCommands(ctx context.Context, nodeID string, waitSec int) ([]Command, error) {
	query := url.Values{}
	query.Set("wait", strconv.Itoa(waitSec))
	var out struct {
		Commands []Command `json:"commands"`
	}
	path := "/api/v1/workers/" + url.PathEscape(nodeID) + "/commands?" + query.Encode()
	// Long poll: allow the server-side wait plus generous slack.
	pollCtx, cancel := context.WithTimeout(ctx, time.Duration(waitSec+20)*time.Second)
	defer cancel()
	if err := c.doJSON(pollCtx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return out.Commands, nil
}

func (c *Client) AckLease(ctx context.Context, nodeID string, ack LeaseAck) (LeaseAck, error) {
	var out LeaseAck
	path := "/api/v1/workers/" + url.PathEscape(nodeID) + "/leases/" + url.PathEscape(ack.LeaseID) + "/ack"
	err := c.doJSON(ctx, http.MethodPost, path, ack, &out)
	return out, err
}

func (c *Client) SendSlotEvent(ctx context.Context, nodeID string, ev SlotEvent) error {
	path := "/api/v1/workers/" + url.PathEscape(nodeID) + "/slots/" + url.PathEscape(ev.SlotID) + "/event"
	return c.doJSON(ctx, http.MethodPost, path, ev, nil)
}

// SendLogChunk appends live log bytes for a running slot.
func (c *Client) SendLogChunk(ctx context.Context, nodeID, slotID string, chunk LogChunk) error {
	path := "/api/v1/workers/" + url.PathEscape(nodeID) + "/slots/" + url.PathEscape(slotID) + "/log_chunk"
	return c.doJSON(ctx, http.MethodPost, path, chunk, nil)
}

// SendBuildEvent reports the outcome of a RUN_BUILD command.
func (c *Client) SendBuildEvent(ctx context.Context, nodeID string, ev BuildEvent) error {
	path := "/api/v1/workers/" + url.PathEscape(nodeID) + "/builds/" + url.PathEscape(ev.BuildHash) + "/event"
	return c.doJSON(ctx, http.MethodPost, path, ev, nil)
}

// UploadObject streams a local file to the object store.
func (c *Client) UploadObject(ctx context.Context, objectPath, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("open %s: %w", filePath, err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(
		ctx, http.MethodPut, c.baseURL+"/api/v1/objects/"+trimLeadingSlash(objectPath), file,
	)
	if err != nil {
		return err
	}
	req.ContentLength = info.Size()
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &httpStatusError{Code: resp.StatusCode, Body: string(raw)}
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

// DownloadObject streams an object from the store into a local file.
func (c *Client) DownloadObject(ctx context.Context, objectPath, destPath string) error {
	req, err := http.NewRequestWithContext(
		ctx, http.MethodGet, c.baseURL+"/api/v1/objects/"+trimLeadingSlash(objectPath), nil,
	)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &httpStatusError{Code: resp.StatusCode, Body: string(raw)}
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return err
	}
	out, err := os.Create(destPath)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, resp.Body); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

func trimLeadingSlash(path string) string {
	for len(path) > 0 && path[0] == '/' {
		path = path[1:]
	}
	return path
}
