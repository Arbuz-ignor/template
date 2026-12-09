package push

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

type Client struct {
	http     *http.Client
	endpoint string
}

type request struct {
	Data        map[string]string `json:"data"`
	Kind        string            `json:"kind"`
	RequestID   uuid.UUID         `json:"request_id"`
	RecipientID uuid.UUID         `json:"recipient_id"`
}

func New(baseURL string, timeout time.Duration) (*Client, error) {
	base, err := url.ParseRequestURI(baseURL)
	if err != nil || base.Hostname() == "" || (base.Scheme != "http" && base.Scheme != "https") || base.RawQuery != "" || base.User != nil {
		return nil, fmt.Errorf("PUSH_HTTP_URL must be an HTTP or HTTPS base URL")
	}
	client := &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			Proxy:           http.ProxyFromEnvironment,
			IdleConnTimeout: time.Minute,
		},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &Client{http: client, endpoint: base.JoinPath("api", "v1", "push").String()}, nil
}

func (c *Client) RequestPosition(ctx context.Context, job trip.PositionRequest) error {
	id, err := uuid.NewRandom()
	if err != nil {
		return fmt.Errorf("generate push request id: %w", err)
	}

	data, err := json.Marshal(request{
		RequestID:   id,
		RecipientID: job.DriverID,
		Kind:        "REQUEST_POSITION",
		Data:        map[string]string{"trip_id": job.TripID.String()},
	})
	if err != nil {
		return fmt.Errorf("encode push request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("build push request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(req.Header))

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("push transport: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))

	switch {
	case resp.StatusCode == http.StatusAccepted:
		return nil
	case resp.StatusCode >= 500:
		return fmt.Errorf("push server response: HTTP %d", resp.StatusCode)
	case resp.StatusCode >= 400:
		return fmt.Errorf("push client response: HTTP %d", resp.StatusCode)
	default:
		return fmt.Errorf("unexpected push response: HTTP %d", resp.StatusCode)
	}
}

func (c *Client) Close() {
	c.http.CloseIdleConnections()
}
