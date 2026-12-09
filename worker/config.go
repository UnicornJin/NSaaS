package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config is the worker's YAML configuration file.
type Config struct {
	NodeID     string            `yaml:"node_id"`
	ControlURL string            `yaml:"control_url"`
	Token      string            `yaml:"token"`
	Tier       string            `yaml:"tier"`
	Roles      []string          `yaml:"roles"`
	Fabrics    map[string]string `yaml:"fabrics"`
	Simulators []string          `yaml:"simulators"`

	WorkDir string `yaml:"work_dir"`

	ReserveCPU   int   `yaml:"reserve_cpu"`
	ReserveMemMB int64 `yaml:"reserve_mem_mb"`
	DiskFloorGB  int64 `yaml:"disk_floor_gb"`
	NiceLevel    int   `yaml:"nice_level"`

	ControlPort  int `yaml:"control_port"`
	HeartbeatSec int `yaml:"heartbeat_sec"`
	PollWaitSec  int `yaml:"poll_wait_sec"`

	// Incremental build workspaces.
	MaxBuildStreams    int `yaml:"max_build_streams"`
	MaxTotalWorkspaces int `yaml:"max_total_workspaces"`
	BuildLockWaitSec   int `yaml:"build_lock_wait_sec"`
	BuildTimeoutSec    int `yaml:"build_timeout_sec"`

	// Local disk hygiene.
	MaxCachedArtifacts int `yaml:"max_cached_artifacts"`
	KeepFailedSlots    int `yaml:"keep_failed_slots"`

	// Optional overrides; detected automatically when empty.
	OS      string `yaml:"os"`
	Arch    string `yaml:"arch"`
	LibcSig string `yaml:"libc_sig"`
}

const agentVersion = "0.2.0"

func defaultConfigPath() string {
	if path := os.Getenv("NSAAS_WORKER_CONFIG"); path != "" {
		return path
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "worker.yaml"
	}
	return filepath.Join(home, ".config", "nsaas", "worker.yaml")
}

// LoadConfig reads and validates the worker configuration.
func LoadConfig(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config %s: %w", path, err)
	}
	if token := os.Getenv("NSAAS_TOKEN"); token != "" {
		cfg.Token = token
	}
	if control := os.Getenv("NSAAS_CONTROL_URL"); control != "" {
		cfg.ControlURL = control
	}
	if cfg.NodeID == "" {
		return Config{}, errors.New("config: node_id is required")
	}
	if cfg.ControlURL == "" {
		return Config{}, errors.New("config: control_url is required")
	}
	if cfg.Token == "" {
		return Config{}, errors.New("config: token is required (or set NSAAS_TOKEN)")
	}
	if cfg.Tier == "" {
		cfg.Tier = "stable"
	}
	if cfg.Tier != "stable" && cfg.Tier != "ephemeral" {
		return Config{}, fmt.Errorf("config: tier must be stable|ephemeral, got %q", cfg.Tier)
	}
	if len(cfg.Roles) == 0 {
		cfg.Roles = []string{"worker"}
	}
	if len(cfg.Simulators) == 0 {
		cfg.Simulators = []string{"mock"}
	}
	if cfg.WorkDir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return Config{}, fmt.Errorf("resolve home: %w", err)
		}
		cfg.WorkDir = filepath.Join(home, ".local", "nsaas", "work")
	}
	cfg.WorkDir = expandHome(cfg.WorkDir)
	if cfg.HeartbeatSec <= 0 {
		cfg.HeartbeatSec = 5
	}
	if cfg.PollWaitSec <= 0 {
		cfg.PollWaitSec = 20
	}
	if cfg.ControlPort <= 0 {
		cfg.ControlPort = 8099
	}
	if cfg.DiskFloorGB <= 0 {
		cfg.DiskFloorGB = 50
	}
	if cfg.MaxBuildStreams <= 0 {
		cfg.MaxBuildStreams = 3
	}
	if cfg.MaxTotalWorkspaces <= 0 {
		cfg.MaxTotalWorkspaces = 6
	}
	if cfg.BuildLockWaitSec <= 0 {
		cfg.BuildLockWaitSec = 1800
	}
	if cfg.BuildTimeoutSec <= 0 {
		cfg.BuildTimeoutSec = 3600
	}
	if cfg.MaxCachedArtifacts <= 0 {
		cfg.MaxCachedArtifacts = 3
	}
	if cfg.KeepFailedSlots <= 0 {
		cfg.KeepFailedSlots = 5
	}
	cfg.ControlURL = strings.TrimRight(cfg.ControlURL, "/")
	return cfg, nil
}

func expandHome(path string) string {
	if !strings.HasPrefix(path, "~") {
		return path
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return path
	}
	return filepath.Join(home, strings.TrimPrefix(path, "~"))
}
