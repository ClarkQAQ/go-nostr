package blossom

import (
	"net"
	"strings"
	"sync"
	"time"

	"fiatjaf.com/nostr"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttpproxy"
)

// Client represents a Blossom client for interacting with a media server
type Client struct {
	mediaserver string
	httpClient  *fasthttp.Client
	signer      nostr.Signer
}

// NewClient creates a new Blossom client
func NewClient(mediaserver string, signer nostr.Signer) *Client {
	mediaserver = "http" + nostr.NormalizeURL(mediaserver)[2:]

	return &Client{
		mediaserver: strings.TrimSuffix(mediaserver, "/") + "/",
		httpClient:  createHTTPClient(),
		signer:      signer,
	}
}

// createHTTPClient creates a properly configured HTTP client
func createHTTPClient() *fasthttp.Client {
	d := fasthttpproxy.Dialer{
		Timeout:        10 * time.Second,
		ConnectTimeout: 10 * time.Second,
		TCPDialer: fasthttp.TCPDialer{
			// increase DNS cache time to an hour instead of default minute
			Concurrency:      4096,
			DNSCacheDuration: time.Hour,
		},
		DialDualStack: true,
	}
	baseDial, _ := d.GetDialFunc(true)
	dialFunc := func(addr string) (net.Conn, error) {
		conn, err := baseDial(addr)
		if err != nil {
			return nil, err
		}
		return &idleTimeoutConn{Conn: conn}, nil
	}

	return &fasthttp.Client{
		MaxIdleConnDuration:           time.Hour,
		DisableHeaderNamesNormalizing: true, // because our headers are properly constructed
		DisablePathNormalizing:        true,

		Name: "nl-b", // user-agent

		Dial: dialFunc,
	}
}

// GetSigner returns the client's signer
func (c *Client) GetSigner() nostr.Signer {
	return c.signer
}

// GetMediaServer returns the client's media server URL
func (c *Client) GetMediaServer() string {
	return c.mediaserver
}

// idleTimeout is how long a read or write can go without making any progress before we give up.
// this prevents hanging forever when a server stops reading or responding mid-request.
const idleTimeout = 60 * time.Second

// idleTimeoutConn renews the connection deadline on every read and write, but never
// extends it past a deadline set explicitly by fasthttp (i.e. from DoDeadline).
type idleTimeoutConn struct {
	net.Conn

	mu            sync.Mutex
	readDeadline  time.Time
	writeDeadline time.Time
}

func (c *idleTimeoutConn) Read(b []byte) (int, error) {
	c.mu.Lock()
	deadline := earliest(c.readDeadline, time.Now().Add(idleTimeout))
	c.mu.Unlock()
	if err := c.Conn.SetReadDeadline(deadline); err != nil {
		return 0, err
	}
	return c.Conn.Read(b)
}

func (c *idleTimeoutConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	deadline := earliest(c.writeDeadline, time.Now().Add(idleTimeout))
	c.mu.Unlock()
	if err := c.Conn.SetWriteDeadline(deadline); err != nil {
		return 0, err
	}
	return c.Conn.Write(b)
}

func (c *idleTimeoutConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.writeDeadline = t
	c.mu.Unlock()
	return c.Conn.SetDeadline(t)
}

func (c *idleTimeoutConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.mu.Unlock()
	return c.Conn.SetReadDeadline(t)
}

func (c *idleTimeoutConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func earliest(explicit time.Time, idle time.Time) time.Time {
	if !explicit.IsZero() && explicit.Before(idle) {
		return explicit
	}
	return idle
}
