package storage

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
)

type ClickHouseConfig struct {
	URL      string
	User     string
	Password string
}

func ClickHouseConfigFromEnv() ClickHouseConfig {
	return ClickHouseConfig{
		URL:      platform.Env("CK_URL", "http://localhost:8123"),
		User:     platform.Env("CK_USER", "evohelix"),
		Password: platform.Env("CK_PASSWORD", "evohelix-local"),
	}
}

// ClickHouse is a lightweight HTTP client for Append-Only OLAP ingestion and queries.
type ClickHouse struct {
	cfg  ClickHouseConfig
	http *http.Client
}

func NewClickHouse(cfg ClickHouseConfig, httpClient *http.Client) *ClickHouse {
	if httpClient == nil {
		httpClient = platform.Client(30 * time.Second)
	}
	return &ClickHouse{cfg: cfg, http: httpClient}
}

// InsertJSONEachRow streams an NDJSON payload into table.
func (c *ClickHouse) InsertJSONEachRow(ctx context.Context, table string, body io.Reader) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.URL, body)
	if err != nil {
		return err
	}
	req.URL.RawQuery = url.Values{
		"query":                 {"INSERT INTO " + table + " FORMAT JSONEachRow"},
		"date_time_input_format": {"best_effort"},
	}.Encode()
	req.SetBasicAuth(c.cfg.User, c.cfg.Password)

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		reason, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("clickhouse insert %s: %s", resp.Status, strings.TrimSpace(string(reason)))
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

// QueryJSONEachRow executes a SELECT query returning FORMAT JSONEachRow and invokes
// handle for each non-empty JSON line.
func (c *ClickHouse) QueryJSONEachRow(ctx context.Context, query string, handle func(line []byte) error) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.URL, strings.NewReader(query))
	if err != nil {
		return err
	}
	req.SetBasicAuth(c.cfg.User, c.cfg.Password)

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		reason, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("clickhouse query %s: %s", resp.Status, strings.TrimSpace(string(reason)))
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 16<<20)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		if err := handle(line); err != nil {
			return err
		}
	}
	return scanner.Err()
}
