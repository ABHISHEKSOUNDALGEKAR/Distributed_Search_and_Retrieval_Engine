// Package fetcher performs the actual HTTP GET for a URL and extracts a
// title, plain-text body, and outbound links from the returned HTML.
package fetcher

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"golang.org/x/net/html"
)

// Page is the result of successfully fetching and parsing a URL.
type Page struct {
	URL         string
	FinalURL    string
	Title       string
	Body        string
	Links       []string
	StatusCode  int
	ContentType string
	FetchedAt   time.Time
}

// Fetcher wraps an *http.Client configured with sane crawler defaults:
// bounded redirects, a timeout, and a descriptive User-Agent.
type Fetcher struct {
	client    *http.Client
	userAgent string
	maxBytes  int64
}

// New creates a Fetcher with the given timeout and User-Agent string.
func New(timeout time.Duration, userAgent string) *Fetcher {
	return &Fetcher{
		client: &http.Client{
			Timeout: timeout,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return fmt.Errorf("stopped after 5 redirects")
				}
				return nil
			},
		},
		userAgent: userAgent,
		maxBytes:  5 << 20, // 5MB cap per page
	}
}

// Fetch retrieves rawURL and, if it is HTML, extracts title/body/links.
func (f *Fetcher) Fetch(ctx context.Context, rawURL string) (*Page, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", f.userAgent)
	req.Header.Set("Accept", "text/html,application/xhtml+xml")

	resp, err := f.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	page := &Page{
		URL:         rawURL,
		FinalURL:    resp.Request.URL.String(),
		StatusCode:  resp.StatusCode,
		ContentType: resp.Header.Get("Content-Type"),
		FetchedAt:   time.Now(),
	}
	if resp.StatusCode != http.StatusOK {
		return page, fmt.Errorf("non-200 status: %d", resp.StatusCode)
	}
	if !strings.Contains(page.ContentType, "text/html") && page.ContentType != "" {
		return page, nil // not HTML, nothing to extract
	}

	limited := io.LimitReader(resp.Body, f.maxBytes)
	title, body, links, err := extract(limited, page.FinalURL)
	if err != nil {
		return page, err
	}
	page.Title = title
	page.Body = body
	page.Links = links
	return page, nil
}

// extract walks the HTML token stream once, pulling out the <title>,
// visible text (skipping script/style), and resolved <a href> links.
func extract(r io.Reader, baseURL string) (title, body string, links []string, err error) {
	base, _ := url.Parse(baseURL)
	tokenizer := html.NewTokenizer(r)
	var textBuf strings.Builder
	var inTitle, skip bool
	seenLinks := make(map[string]struct{})

	for {
		tt := tokenizer.Next()
		switch tt {
		case html.ErrorToken:
			if tokenizer.Err() == io.EOF {
				return strings.TrimSpace(title), strings.TrimSpace(textBuf.String()), links, nil
			}
			return strings.TrimSpace(title), strings.TrimSpace(textBuf.String()), links, tokenizer.Err()

		case html.StartTagToken, html.SelfClosingTagToken:
			tok := tokenizer.Token()
			switch tok.Data {
			case "title":
				inTitle = true
			case "script", "style", "noscript":
				skip = true
			case "a":
				for _, attr := range tok.Attr {
					if attr.Key == "href" {
						if link := resolve(base, attr.Val); link != "" {
							if _, dup := seenLinks[link]; !dup {
								seenLinks[link] = struct{}{}
								links = append(links, link)
							}
						}
					}
				}
			}

		case html.EndTagToken:
			tok := tokenizer.Token()
			switch tok.Data {
			case "title":
				inTitle = false
			case "script", "style", "noscript":
				skip = false
			}

		case html.TextToken:
			if skip {
				continue
			}
			text := string(tokenizer.Text())
			if inTitle {
				title += text
			} else if s := strings.TrimSpace(text); s != "" {
				textBuf.WriteString(s)
				textBuf.WriteString(" ")
			}
		}
	}
}

func resolve(base *url.URL, href string) string {
	if href == "" || strings.HasPrefix(href, "#") || strings.HasPrefix(href, "javascript:") || strings.HasPrefix(href, "mailto:") {
		return ""
	}
	u, err := url.Parse(href)
	if err != nil {
		return ""
	}
	if base == nil {
		if u.IsAbs() {
			return u.String()
		}
		return ""
	}
	resolved := base.ResolveReference(u)
	if resolved.Scheme != "http" && resolved.Scheme != "https" {
		return ""
	}
	return resolved.String()
}
