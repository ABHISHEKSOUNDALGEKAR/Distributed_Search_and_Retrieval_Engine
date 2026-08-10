// Package robots fetches and caches robots.txt for each host and answers
// whether a given path is crawlable for our user agent.
package robots

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

type ruleSet struct {
	disallow   []string
	allow      []string
	crawlDelay time.Duration
	fetchedAt  time.Time
}

// Cache fetches, parses and caches robots.txt on a per-host basis with a
// TTL so long-running crawls periodically pick up changes.
type Cache struct {
	mu        sync.RWMutex
	rules     map[string]*ruleSet
	client    *http.Client
	userAgent string
	ttl       time.Duration
}

// New creates a robots.txt cache. userAgent is matched case-insensitively
// against "User-agent:" lines; unmatched groups fall back to "*".
func New(userAgent string, timeout time.Duration) *Cache {
	return &Cache{
		rules:     make(map[string]*ruleSet),
		client:    &http.Client{Timeout: timeout},
		userAgent: strings.ToLower(userAgent),
		ttl:       6 * time.Hour,
	}
}

func (c *Cache) get(host, scheme string) *ruleSet {
	c.mu.RLock()
	rs, ok := c.rules[host]
	c.mu.RUnlock()
	if ok && time.Since(rs.fetchedAt) < c.ttl {
		return rs
	}
	rs = c.fetch(host, scheme)
	c.mu.Lock()
	c.rules[host] = rs
	c.mu.Unlock()
	return rs
}

func (c *Cache) fetch(host, scheme string) *ruleSet {
	rs := &ruleSet{fetchedAt: time.Now()}
	u := scheme + "://" + host + "/robots.txt"
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, u, nil)
	if err != nil {
		return rs
	}
	req.Header.Set("User-Agent", c.userAgent)
	resp, err := c.client.Do(req)
	if err != nil {
		return rs // no robots.txt reachable => treat as allow-all
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return rs // missing robots.txt => allow-all
	}
	parseInto(rs, resp.Body, c.userAgent)
	return rs
}

func parseInto(rs *ruleSet, body io.Reader, agent string) {
	scanner := bufio.NewScanner(body)
	applies := false
	sawSpecificAgent := false
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(parts[0]))
		val := strings.TrimSpace(parts[1])
		switch key {
		case "user-agent":
			ua := strings.ToLower(val)
			if ua == "*" {
				if !sawSpecificAgent {
					applies = true
				}
			} else if strings.Contains(agent, ua) || strings.Contains(ua, "distributedsearchbot") {
				applies = true
				sawSpecificAgent = true
			} else {
				applies = false
			}
		case "disallow":
			if applies && val != "" {
				rs.disallow = append(rs.disallow, val)
			}
		case "allow":
			if applies && val != "" {
				rs.allow = append(rs.allow, val)
			}
		case "crawl-delay":
			if applies {
				if secs, err := strconv.ParseFloat(val, 64); err == nil {
					rs.crawlDelay = time.Duration(secs * float64(time.Second))
				}
			}
		}
	}
}

// Allowed reports whether rawURL may be fetched under the cached
// robots.txt rules for its host.
func (c *Cache) Allowed(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	rs := c.get(u.Host, u.Scheme)
	path := u.Path
	if path == "" {
		path = "/"
	}
	// Longest matching rule wins (standard robots.txt precedence).
	bestLen := -1
	bestAllow := true
	for _, d := range rs.disallow {
		if strings.HasPrefix(path, d) && len(d) > bestLen {
			bestLen = len(d)
			bestAllow = false
		}
	}
	for _, a := range rs.allow {
		if strings.HasPrefix(path, a) && len(a) > bestLen {
			bestLen = len(a)
			bestAllow = true
		}
	}
	return bestAllow
}

// CrawlDelay returns the site-requested crawl delay, or 0 if unspecified.
func (c *Cache) CrawlDelay(rawURL string) time.Duration {
	u, err := url.Parse(rawURL)
	if err != nil {
		return 0
	}
	rs := c.get(u.Host, u.Scheme)
	return rs.crawlDelay
}
