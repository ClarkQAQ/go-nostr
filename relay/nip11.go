package relay

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"

	"fiatjaf.com/nostr"
)

func (rl *Relay) HandleNIP11(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/nostr+json")

	info := *rl.Info

	if nil != rl.DeleteEvent {
		info.AddSupportedNIP(9)
	}
	if nil != rl.Count {
		info.AddSupportedNIP(45)
	}
	if rl.Negentropy {
		info.AddSupportedNIP(77)
	}

	baseURL := nostr.HTTPURL(r, nostr.DefaultIPChecker)
	info.Icon = resolveRelativeURL(info.Icon, baseURL)
	info.Banner = resolveRelativeURL(info.Banner, baseURL)

	if nil != rl.OverwriteRelayInformation {
		info = rl.OverwriteRelayInformation(r.Context(), r, info)
	}

	json.NewEncoder(w).Encode(info)
}

func resolveRelativeURL(ref string, baseURL *url.URL) string {
	if ref == "" {
		return ref
	}
	u, err := url.Parse(ref)
	if err != nil || u.IsAbs() {
		return ref
	}
	if u.Host == "" && u.Path != "" {
		// Asset paths are relative to the relay's mount point, including paths written with a leading slash.
		if strings.HasPrefix(u.EscapedPath(), "/") {
			u.Path = strings.TrimPrefix(u.Path, "/")
			u.RawPath = strings.TrimPrefix(u.RawPath, "/")
		}
		mount := *baseURL
		mount.Path = strings.TrimSuffix(mount.Path, "/") + "/"
		return mount.ResolveReference(u).String()
	}
	return baseURL.ResolveReference(u).String()
}
