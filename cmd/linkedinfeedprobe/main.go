// mautrix-linkedin - A Matrix-LinkedIn puppeting bridge.
// Copyright (C) 2026 Keith A. Holloway
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

// linkedinfeedprobe is a read-only Phase-0 probe for the LinkedIn
// home-feed mirror. It fetches chronFeed pages with a real session
// (cookie header, or cookies read straight out of a bridge SQLite DB)
// and prints per-post timestamps so chronology can be proven or
// refuted before the room is labelled chronological.
//
// Usage:
//
//	linkedinfeedprobe -cookie-file /path/to/cookie.txt [-pages 2] [-including-ads]
//	linkedinfeedprobe -cookie-header "li_at=…; JSESSIONID=…" [-pages 2]   # exposed to ps/history
//	linkedinfeedprobe -from-db /path/to/sh-linkedin.db -login <id> [-pages 2]
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

const probeRequestTimeout = 60 * time.Second

func main() {
	cookieHeader := flag.String("cookie-header", "", "LinkedIn cookie header (li_at + JSESSIONID). Visible in ps/history — prefer -cookie-file")
	cookieFile := flag.String("cookie-file", "", "file containing the cookie header (mode 0600 recommended)")
	fromDB := flag.String("from-db", "", "bridge SQLite DB with user_login.metadata cookies")
	pages := flag.Int("pages", 2, "pages to fetch")
	count := flag.String("count", "10", "page size")
	includingAds := flag.Bool("including-ads", false, "keep promoted posts (flagged) for diagnostics")
	loginSel := flag.String("login", "", "login id to use with -from-db (required when the DB has more than one login)")
	xliTrack := flag.String("x-li-track", "", "x-li-track header value (from login metadata)")
	xliPage := flag.String("x-li-page-instance", "", "X-LI-Page-Instance header value")
	rawOut := flag.String("raw-out", "", "write the first fetched page's raw JSON here")
	q := flag.String("q", "chronFeed", "updatesV2 q value: chronFeed (recent) or feed (For You)")
	flag.Parse()

	ctx := zerolog.New(os.Stderr).With().Timestamp().Logger().WithContext(context.Background())

	var jar *linkedingo.StringCookieJar
	var err error
	if *fromDB != "" {
		jar, err = jarFromDB(*fromDB, *loginSel)
		if err != nil {
			fmt.Fprintf(os.Stderr, "from-db: %v\n", err)
			os.Exit(1)
		}
	} else if *cookieFile != "" || *cookieHeader != "" {
		header := *cookieHeader
		if *cookieFile != "" {
			raw, ferr := os.ReadFile(*cookieFile)
			if ferr != nil {
				fmt.Fprintf(os.Stderr, "cookie-file: %v\n", ferr)
				os.Exit(1)
			}
			header = strings.TrimSpace(string(raw))
		} else {
			fmt.Fprintln(os.Stderr, "warning: -cookie-header puts a live session token in the process list and shell history; use -cookie-file")
		}
		jar, err = linkedingo.NewJarFromCookieHeader(header)
		if err != nil {
			fmt.Fprintf(os.Stderr, "cookie header: %v\n", err)
			os.Exit(1)
		}
	} else {
		fmt.Fprintln(os.Stderr, "need -cookie-file, -cookie-header or -from-db")
		os.Exit(2)
	}

	if jar.GetCookie("li_at") == "" {
		fmt.Fprintln(os.Stderr, "no li_at cookie: session is not logged in (JSESSIONID alone means pre-auth)")
		os.Exit(1)
	}
	if jar.GetCookie(linkedingo.LinkedInCookieJSESSIONID) == "" {
		fmt.Fprintln(os.Stderr, "no JSESSIONID cookie")
		os.Exit(1)
	}

	client := linkedingo.NewClient(ctx, linkedingo.NewURN(""), jar, *xliPage, *xliTrack, "", linkedingo.Handlers{})

	start := "0"
	var prevTime time.Time
	monotonic := true
	anyTimestamp := false
	missingTimestamp := 0
	for p := 0; p < *pages; p++ {
		// -q selects the surface for BOTH the raw capture and the
		// parsed pages below (previously it only affected raw-out,
		// so a `-q feed` probe silently printed chronFeed posts).
		probeKind := linkedingo.FeedKindRecent
		if *q == "feed" {
			probeKind = linkedingo.FeedKindForYou
		}
		if *rawOut != "" && p == 0 {
			rawCtx, cancel := context.WithTimeout(ctx, probeRequestTimeout)
			raw, rerr := client.FetchFeedPageRawKind(rawCtx, probeKind, start, *count)
			cancel()
			if rerr == nil {
				if werr := os.WriteFile(*rawOut, raw, 0o600); werr != nil {
					fmt.Fprintf(os.Stderr, "raw-out: %v\n", werr)
				} else {
					fmt.Printf("wrote raw page (%d bytes) to %s\n", len(raw), *rawOut)
					os.Exit(0)
				}
			} else {
				fmt.Fprintf(os.Stderr, "raw fetch failed: %v\n", rerr)
				os.Exit(1)
			}
		}
		var page *linkedingo.FeedPage
		var ferr error
		// Bound each request: the client sets no HTTP timeout, so a
		// stalled LinkedIn or proxy would hang the probe before it
		// prints a verdict.
		pageCtx, cancel := context.WithTimeout(ctx, probeRequestTimeout)
		if *includingAds && probeKind == linkedingo.FeedKindRecent {
			page, ferr = client.GetFeedPageIncludingAds(pageCtx, start, *count)
		} else {
			if *includingAds {
				fmt.Fprintln(os.Stderr, "warning: -including-ads only applies to the Recent surface; -q feed has no ads variant, fetching normally")
			}
			page, ferr = client.GetFeedPageKind(pageCtx, probeKind, start, *count)
		}
		cancel()
		if ferr != nil {
			fmt.Fprintf(os.Stderr, "page %d fetch failed: %v\n", p, ferr)
			os.Exit(1)
		}
		fmt.Printf("== page %d (start=%s) raw=%d posts=%d next=%s ==\n", p, start, page.RawCount, len(page.Posts), page.NextStart)
		for _, post := range page.Posts {
			if post == nil {
				continue
			}
			ts := post.Timestamp
			if post.Reshare != nil && post.Reshare.Timestamp.After(ts) {
				ts = post.Reshare.Timestamp
			}
			order := "?"
			if ts.IsZero() {
				missingTimestamp++
			}
			if !ts.IsZero() {
				anyTimestamp = true
				if !prevTime.IsZero() {
					if ts.After(prevTime) {
						order = "OUT-OF-ORDER (newer than previous)"
						monotonic = false
					} else {
						order = "ok"
					}
				}
				prevTime = ts
			}
			author := ""
			if a := post.EffectiveAuthor(); a != nil {
				author = a.Name
				if author == "" {
					author = a.ID
				}
			}
			text := strings.ReplaceAll(post.EffectiveText(), "\n", " ")
			if runes := []rune(text); len(runes) > 80 {
				text = string(runes[:80]) + "…"
			}
			fmt.Printf("%s  %-28s promoted=%v(%s) media=%d likes=%d  %s [%s]\n",
				ts.Format(time.RFC3339), post.ID, post.Promoted, post.PromotedMarker,
				len(post.Media), post.Likes, author, order)
			if text != "" {
				fmt.Printf("    %s\n", text)
			}
		}
		if page.NextStart == "" || page.NextStart == start {
			fmt.Println("== no next page ==")
			break
		}
		start = page.NextStart
	}

	fmt.Println("== verdict ==")
	if !anyTimestamp {
		// Live payloads serve no createdAt (verified against a captured
		// page), so this is the expected outcome today: ordering rests
		// on activity ids alone, which is consistent with chronological
		// serving but does not prove it.
		fmt.Println("NO SERVED TIMESTAMPS in this sample (updateMetadata.createdAt absent): chronology rests on activity-id order alone — consistent with chronological serving, not proof of it.")
		os.Exit(1)
	}
	if missingTimestamp > 0 {
		fmt.Printf("INCONCLUSIVE: %d post(s) had no derivable timestamp, so a monotonic run proves nothing about the whole sample.\n", missingTimestamp)
		os.Exit(1)
	}
	if monotonic {
		fmt.Println("CHRONOLOGICAL: served createdAt values are non-increasing across fetched pages (id order agrees where timestamps exist).")
	} else {
		fmt.Println("NOT chronological: out-of-order served timestamps observed (algorithmic or non-time ordering).")
		os.Exit(1)
	}
}

// jarFromDB reads one login's cookies out of a bridgev2 SQLite DB.
// The login must be named when the DB holds more than one, so a probe
// never silently spends another account's session.
func jarFromDB(path, loginID string) (*linkedingo.StringCookieJar, error) {
	// Absolute path: a relative one makes url.URL treat the first
	// segment as a host, producing a URI SQLite cannot open.
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve db path: %w", err)
	}
	dsn := url.URL{Scheme: "file", Path: absPath, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite3", dsn.String())
	if err != nil {
		return nil, err
	}
	defer db.Close()

	type row struct {
		id       string
		metadata string
	}
	var rows []row
	res, err := db.Query(`SELECT id, metadata FROM user_login ORDER BY rowid DESC`)
	if err != nil {
		return nil, fmt.Errorf("read user_login: %w", err)
	}
	defer res.Close()
	for res.Next() {
		var r row
		if err := res.Scan(&r.id, &r.metadata); err != nil {
			return nil, fmt.Errorf("scan user_login: %w", err)
		}
		rows = append(rows, r)
	}
	if err := res.Err(); err != nil {
		return nil, fmt.Errorf("iterate user_login: %w", err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("no logins in %s", path)
	}

	chosen := -1
	for i, r := range rows {
		if r.id == loginID {
			chosen = i
			break
		}
	}
	if chosen < 0 {
		if loginID == "" && len(rows) == 1 {
			chosen = 0
		} else {
			ids := make([]string, len(rows))
			for i, r := range rows {
				ids[i] = r.id
			}
			return nil, fmt.Errorf("login %q not found; pass -login with one of: %s",
				loginID, strings.Join(ids, ", "))
		}
	}
	fmt.Fprintf(os.Stderr, "using login %s\n", rows[chosen].id)

	var meta struct {
		Cookies json.RawMessage `json:"cookies,omitempty"`
	}
	if err := json.Unmarshal([]byte(rows[chosen].metadata), &meta); err != nil {
		return nil, fmt.Errorf("parse login metadata: %w", err)
	}
	if len(meta.Cookies) == 0 {
		return nil, fmt.Errorf("login %s has no cookies", rows[chosen].id)
	}
	jar := linkedingo.NewEmptyStringCookieJar()
	if err := jar.UnmarshalJSON(meta.Cookies); err != nil {
		return nil, fmt.Errorf("unmarshal cookies: %w", err)
	}
	return jar, nil
}
