// Package s3worker runs a seeded concurrent S3 workload and records
// one history.OpRecord per completed call.
package s3worker

import (
	"errors"
	"fmt"
	"time"

	"github.com/kriyanshii/fuss/internal/s3client"
)

const (
	defaultKeyCount         = 6
	defaultConcurrency      = 4
	defaultPayloadBytes     = 256
	defaultStaleETagPercent = 15
)

// OpWeights is the relative mix of single-part S3 operations.
type OpWeights struct {
	Get         int `yaml:"get"`
	Put         int `yaml:"put"`
	PutIfAbsent int `yaml:"put_if_absent"`
	PutIfMatch  int `yaml:"put_if_match"`
	Delete      int `yaml:"delete"`
	ListV2      int `yaml:"list_v2"`
}

func (w OpWeights) withDefaults(enableCond, enableList bool) OpWeights {
	if w.Get == 0 && w.Put == 0 && w.PutIfAbsent == 0 &&
		w.PutIfMatch == 0 && w.Delete == 0 && w.ListV2 == 0 {
		w = OpWeights{Get: 30, Put: 25, PutIfAbsent: 15, PutIfMatch: 15, Delete: 10, ListV2: 5}
	}
	if !enableCond {
		w.PutIfAbsent = 0
		w.PutIfMatch = 0
	}
	if !enableList {
		w.ListV2 = 0
	}
	return w
}

func (w OpWeights) total() int {
	return w.Get + w.Put + w.PutIfAbsent + w.PutIfMatch + w.Delete + w.ListV2
}

// Config is the s3worker runner configuration.
type Config struct {
	Client            s3client.Config
	Endpoints         []string
	NodeFile          string
	KeyPrefix         string
	KeyCount          int
	Concurrency       int
	Seed              int64
	OpInterval        time.Duration
	EnableConditional bool
	EnableListCheck   bool
	StaleETagPercent  int
	Weights           OpWeights
}

func (c Config) normalized() (Config, error) {
	if len(c.Endpoints) == 0 && c.NodeFile == "" {
		return Config{}, errors.New("s3worker: at least one endpoint or node_file is required")
	}
	if c.KeyCount <= 0 {
		c.KeyCount = defaultKeyCount
	}
	if c.Concurrency <= 0 {
		c.Concurrency = defaultConcurrency
	}
	if c.Client.PayloadBytes <= 0 {
		c.Client.PayloadBytes = defaultPayloadBytes
	}
	if c.StaleETagPercent < 0 {
		c.StaleETagPercent = 0
	} else if c.StaleETagPercent == 0 {
		c.StaleETagPercent = defaultStaleETagPercent
	} else if c.StaleETagPercent > 100 {
		c.StaleETagPercent = 100
	}
	c.Weights = c.Weights.withDefaults(c.EnableConditional, c.EnableListCheck)
	if c.Weights.total() <= 0 {
		return Config{}, fmt.Errorf("s3worker: sum of enabled operation weights must be positive")
	}
	return c, nil
}
