package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"

	"sigs.k8s.io/yaml"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// FileModelConfig is the built-in model config named file. It reads the YAML
// file MODEL_CONFIG_FILE names on each Routes call, so an edit reaches the
// next run without a restart:
//
//	jobs:
//	  author:
//	    flex: same-tier   # pinned, same-tier or any-capable
//	    order:
//	      - {provider: anthropic, model: claude-opus-5-5}
//	      - {provider: anthropic, model: claude-sonnet-5-5}
//
// A job the file does not hold has no routes.
type FileModelConfig struct {
	path string // empty where MODEL_CONFIG does not select file
}

// NewFileModelConfig reads MODEL_CONFIG_FILE where MODEL_CONFIG is file: the
// variable is required there, and the file must parse, so a file the worker
// cannot use stops it at start.
func NewFileModelConfig(cfg *config.Config) (*FileModelConfig, error) {
	if cfg.Model.Config != fileConfigName {
		return &FileModelConfig{}, nil
	}
	path := cfg.Model.ConfigFile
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
			routes.Order = append(routes.Order, Route{Provider: r.Provider, Model: r.Model})
		}
	}
	return routes, nil
}

var flexes = map[string]agentv1.Flex{
	"pinned":      agentv1.Flex_FLEX_PINNED,
	"same-tier":   agentv1.Flex_FLEX_SAME_TIER,
	"any-capable": agentv1.Flex_FLEX_ANY_CAPABLE,
}

type modelConfigFile struct {
	Jobs map[string]struct {
		Flex  string `json:"flex"`
		Order []struct {
			Provider string `json:"provider"`
			Model    string `json:"model"`
		} `json:"order"`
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
			return nil, "", fmt.Errorf("%s: job %q: flex %q is not pinned, same-tier or any-capable", c.path, name, job.Flex)
		}
		if len(job.Order) == 0 {
			return nil, "", fmt.Errorf("%s: job %q: order holds no route", c.path, name)
		}
		for i, r := range job.Order {
			if r.Provider == "" || r.Model == "" {
				return nil, "", fmt.Errorf("%s: job %q: route %d needs a provider and a model", c.path, name, i+1)
			}
		}
	}
	sum := sha256.Sum256(data)
	return &f, "sha256:" + hex.EncodeToString(sum[:]), nil
}
