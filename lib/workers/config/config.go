package config

import (
	"cmp"
	"errors"
	"os"
)

// Config is what every worker reads from its environment.
type Config struct {
	TemporalAddress   string
	TemporalNamespace string
	TaskQueue         string
	HealthAddress     string
}

func FromEnv() (*Config, error) {
	c := &Config{
		TemporalAddress:   cmp.Or(os.Getenv("TEMPORAL_ADDRESS"), "localhost:7233"),
		TemporalNamespace: cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "default"),
		TaskQueue:         os.Getenv("TEMPORAL_TASK_QUEUE"),
		HealthAddress:     cmp.Or(os.Getenv("HEALTH_CHECK_ADDRESS"), ":8080"),
	}
	if c.TaskQueue == "" {
		return nil, errors.New("TEMPORAL_TASK_QUEUE is required")
	}
	return c, nil
}

// KubernetesConfig is read by the worker that holds cluster credentials.
// An empty KubeconfigPath means in-cluster credentials.
type KubernetesConfig struct {
	KubeconfigPath string
}

func KubernetesFromEnv() *KubernetesConfig {
	return &KubernetesConfig{KubeconfigPath: os.Getenv("KUBECONFIG")}
}

// TranscriptConfig is read by the operant worker, which writes the transcripts.
// Its credentials are the ambient chain's: AWS_* then MINIO_* env, then IAM.
type TranscriptConfig struct {
	Endpoint, Bucket, Region string
}

// TranscriptFromEnv refuses a worker with no store to write to.
func TranscriptFromEnv() (*TranscriptConfig, error) {
	c := &TranscriptConfig{Endpoint: os.Getenv("TRANSCRIPT_ENDPOINT"), Bucket: os.Getenv("TRANSCRIPT_BUCKET"), Region: os.Getenv("TRANSCRIPT_REGION")}
	if c.Endpoint == "" || c.Bucket == "" {
		return nil, errors.New("TRANSCRIPT_ENDPOINT and TRANSCRIPT_BUCKET are required")
	}
	return c, nil
}
