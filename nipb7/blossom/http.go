package blossom

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"strconv"

	"fiatjaf.com/nostr"
	"github.com/valyala/fasthttp"
)

// httpCall makes an HTTP request to the media server
func (c *Client) httpCall(
	ctx context.Context,
	method string,
	path string,
	contentType string,
	addAuthorization func() string,
	headers map[string]string,
	body io.Reader,
	contentSize int64,
	result any,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)

	ru := c.mediaserver.JoinPath(path).String()

	req.SetRequestURI(ru)
	req.Header.SetMethod(method)
	req.Header.SetContentType(contentType)

	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	if addAuthorization != nil {
		auth := addAuthorization()
		if auth != "" {
			req.Header.Add("Authorization", auth)
		}
	}

	for k, v := range headers {
		req.Header.Set(k, v)
	}

	if body != nil {
		req.SetBodyStream(body, int(contentSize))
	}

	var err error
	if deadline, ok := ctx.Deadline(); ok {
		err = c.httpClient.DoDeadline(req, resp, deadline)
	} else {
		err = c.httpClient.Do(req, resp)
	}

	if err != nil {
		return fmt.Errorf("failed to call %s: %w\n", ru, err)
	}
	if resp.Header.StatusCode() >= 300 {
		reason := resp.Header.Peek("X-Reason")
		if len(reason) < 1 {
			reason = resp.Body()
			if len(reason) > 200 {
				reason = append(reason[0:199], []byte("…")...)
			}
		}
		return fmt.Errorf("%s returned an error (%d): %s", ru, resp.StatusCode(), string(reason))
	}

	if result != nil {
		return json.Unmarshal(resp.Body(), &result)
	}

	return nil
}

// authorizationHeader creates a Nostr-signed authorization header
func (c *Client) authorizationHeader(
	ctx context.Context,
	modify func(*nostr.Event),
) string {
	header, _ := signAuthorization(ctx, c.signer, modify)
	return header
}

// signAuthorization signs a kind:24242 event and returns it as an authorization header,
// along with its expiration. since it has no "server" tags it is valid on any server.
func signAuthorization(
	ctx context.Context,
	signer nostr.Signer,
	modify func(*nostr.Event),
) (string, nostr.Timestamp) {
	expiration := nostr.Now() + 60
	evt := nostr.Event{
		CreatedAt: nostr.Now(),
		Kind:      24242,
		Content:   "blossom stuff",
		Tags: nostr.Tags{
			nostr.Tag{"expiration", strconv.FormatInt(int64(expiration), 10)},
		},
	}

	if modify != nil {
		modify(&evt)
	}

	if err := signer.SignEvent(ctx, &evt); err != nil {
		return "", 0
	}

	jevt, _ := json.Marshal(evt)
	return "Nostr " + base64.RawURLEncoding.EncodeToString(jevt), expiration
}
