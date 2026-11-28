// Package configcenter manages versioned agent configs and etcd-watched canary routing.
package configcenter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type Config struct {
	System  string          `json:"system"`
	FewShot []model.Message `json:"few_shot,omitempty"`
	Model   string          `json:"model"`
}

const VersionsPrefix = "/evohelix/config/versions/"

func Get(ctx context.Context, c *clientv3.Client, version string) (Config, error) {
	res, err := c.Get(ctx, VersionsPrefix+version)
	if err != nil {
		return Config{}, err
	}
	if len(res.Kvs) == 0 {
		return Config{}, fmt.Errorf("unknown configuration %q", version)
	}
	var cfg Config
	return cfg, json.Unmarshal(res.Kvs[0].Value, &cfg)
}

func Put(ctx context.Context, c *clientv3.Client, version string, cfg Config) error {
	if version == "" || cfg.Model == "" {
		return errors.New("version and model required")
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	key := VersionsPrefix + version
	res, err := c.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, string(raw))).
		Else(clientv3.OpGet(key)).
		Commit()
	if err != nil {
		return err
	}
	if !res.Succeeded && string(res.Responses[0].GetResponseRange().Kvs[0].Value) != string(raw) {
		return errors.New("version already exists with different configuration")
	}
	return nil
}

func BuildMessages(cfg Config, input string, history []model.Message) []model.Message {
	msgs := make([]model.Message, 0, 2+len(cfg.FewShot)+len(history))
	if cfg.System != "" {
		msgs = append(msgs, model.Message{Role: "system", Content: cfg.System})
	}
	msgs = append(msgs, cfg.FewShot...)
	msgs = append(msgs, history...)
	return append(msgs, model.Message{Role: "user", Content: input})
}
