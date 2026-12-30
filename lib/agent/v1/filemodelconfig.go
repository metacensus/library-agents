package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"sigs.k8s.io/yaml"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

// FileModelConfig is the built-in model config named file. It reads the YAML
// file MODEL_CONFIG_FILE names on each Routes call, so an edit reaches the
// next run without a restart:
//
//	jobs:
//	  author:
//	    flex: same-tier   # pinned, same-tier, same-model or any-capable
//	    order:
//	      - {provider: anthropic, model: claude-opus-5-5, tier: frontier}
//	      - {provider: anthropic, model: claude-sonnet-5-5, tier: frontier, effort: high}
//
// A route may also hold max_output, timeout (a Go duration), endpoint, zdr and
// price (in, write, read and out, USD per million tokens). YAML anchors let
// two jobs share a route.
//
// A job the file does not hold has no routes.
type FileModelConfig struct {
	path string // empty where MODEL_CONFIG does not select file
}

// NewFileModelConfig reads MODEL_CONFIG_FILE where MODEL_CONFIG is file: the
// variable is required there, and the file must parse, so a file the worker
// cannot use stops it at start.
func NewFileModelConfig() (*FileModelConfig, error) {
	if os.Getenv("MODEL_CONFIG") != fileConfigName {
		return &FileModelConfig{}, nil
	}
	path := os.Getenv("MODEL_CONFIG_FILE")
	if path == "" {
		return nil, errors.New("MODEL_CONFIG_FILE is required where MODEL_CONFIG is file")
	}
	c := &FileModelConfig{path: path}
	if _, _, err := c.read(); err != nil {
		return nil, fmt.Errorf("MODEL_CONFIG_FILE: %w", err)
	}
	return c, nil
}

const fileConfigName = "file"

// Name is file.
func (*FileModelConfig) Name() string { return fileConfigName }

// Routes reads the file again and answers q's job from it.
func (c *FileModelConfig) Routes(_ context.Context, q RouteQuery) (Routes, error) {
	if c.path == "" {
		return Routes{}, errors.New("MODEL_CONFIG_FILE is not set")
	}
	f, revision, err := c.read()
	if err != nil {
		return Routes{}, fmt.Errorf("MODEL_CONFIG_FILE: %w", err)
	}
	routes := Routes{Revision: revision}
	if job, ok := f.Jobs[q.Job]; ok {
		routes.Flex = flexes[job.Flex]
		for _, r := range job.Order {
			route, err := r.route()
			if err != nil {
				return Routes{}, fmt.Errorf("MODEL_CONFIG_FILE: %w", err)
			}
			routes.Order = append(routes.Order, route)
		}
	}
	return routes, nil
}

var flexes = map[string]agentv1.Flex{
	"pinned":      agentv1.Flex_FLEX_PINNED,
	"same-tier":   agentv1.Flex_FLEX_SAME_TIER,
	"same-model":  agentv1.Flex_FLEX_SAME_MODEL,
	"any-capable": agentv1.Flex_FLEX_ANY_CAPABLE,
}

var efforts = []string{"low", "medium", "high", "xhigh", "max"}

type fileRoute struct {
	Provider  string `json:"provider"`
	Model     string `json:"model"`
	Tier      string `json:"tier"`
	Effort    string `json:"effort"`
	MaxOutput uint32 `json:"max_output"`
	Timeout   string `json:"timeout"`
	Endpoint  string `json:"endpoint"`
	ZDR       bool   `json:"zdr"`
	Price     struct {
		In    float64 `json:"in"`
		Write float64 `json:"write"`
		Read  float64 `json:"read"`
		Out   float64 `json:"out"`
	} `json:"price"`
}

// route is r as a Route, where its timeout parses.
func (r fileRoute) route() (Route, error) {
	var timeout time.Duration
	if r.Timeout != "" {
		var err error
		if timeout, err = time.ParseDuration(r.Timeout); err != nil {
			return Route{}, fmt.Errorf("timeout: %w", err)
		}
	}
	return Route{
		Provider: r.Provider, Model: r.Model, Tier: r.Tier, Effort: r.Effort, MaxOutput: r.MaxOutput,
		Timeout: timeout, Endpoint: r.Endpoint, ZDR: r.ZDR,
		Price: Price{Input: r.Price.In, CacheWrite: r.Price.Write, CacheRead: r.Price.Read, Output: r.Price.Out},
	}, nil
}

type modelConfigFile struct {
	Jobs map[string]struct {
		Flex  string      `json:"flex"`
		Order []fileRoute `json:"order"`
	} `json:"jobs"`
}

// read parses the file and returns it with the sha256 of the bytes read.
func (c *FileModelConfig) read() (*modelConfigFile, string, error) {
	data, err := os.ReadFile(c.path)
	if err != nil {
		return nil, "", err
	}
	var f modelConfigFile
	if err := yaml.UnmarshalStrict(data, &f); err != nil {
		return nil, "", fmt.Errorf("%s: %w", c.path, err)
	}
	for name, job := range f.Jobs {
		if name == "" {
			return nil, "", fmt.Errorf("%s: a job has no type", c.path)
		}
		if _, ok := flexes[job.Flex]; !ok {
			return nil, "", fmt.Errorf("%s: job %q: flex %q is not pinned, same-tier, same-model or any-capable", c.path, name, job.Flex)
		}
		if len(job.Order) == 0 {
			return nil, "", fmt.Errorf("%s: job %q: order holds no route", c.path, name)
		}
		for i, r := range job.Order {
			if r.Provider == "" || r.Model == "" {
				return nil, "", fmt.Errorf("%s: job %q: route %d needs a provider and a model", c.path, name, i+1)
			}
			if job.Flex == "same-tier" && r.Tier == "" {
				return nil, "", fmt.Errorf("%s: job %q: route %d has no tier, which flex same-tier compares", c.path, name, i+1)
			}
			if r.Effort != "" && !slices.Contains(efforts, r.Effort) {
				return nil, "", fmt.Errorf("%s: job %q: route %d: effort %q is not low, medium, high, xhigh or max", c.path, name, i+1, r.Effort)
			}
			if _, err := r.route(); err != nil {
				return nil, "", fmt.Errorf("%s: job %q: route %d: %w", c.path, name, i+1, err)
			}
		}
	}
	sum := sha256.Sum256(data)
	return &f, "sha256:" + hex.EncodeToString(sum[:]), nil
}
