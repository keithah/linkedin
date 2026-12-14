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

package connector

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

const (
	feedTestA1 = "urn:li:activity:7489213448686600101"
	feedTestA2 = "urn:li:activity:7489213448686600102"
	feedTestA3 = "urn:li:activity:7489213448686600103"
)

func TestDeliverGuardBlocks(t *testing.T) {
	// Head poll: at/below live watermark blocked.
	if !deliverGuardBlocks(feedTestA1, feedTestA2, false, "") {
		t.Fatal("older post should be blocked by live watermark")
	}
	if deliverGuardBlocks(feedTestA3, feedTestA2, false, "") {
		t.Fatal("newer post should flow")
	}
	if deliverGuardBlocks(feedTestA1, "", false, "") {
		t.Fatal("empty live watermark never blocks")
	}
	// Resumed gap: strictly below the stop is blocked, the stop
	// post itself flows (retry boundary), empty stop never blocks.
	if !deliverGuardBlocks(feedTestA1, feedTestA3, true, feedTestA2) {
		t.Fatal("below stop should be blocked in resumed gap")
	}
	if deliverGuardBlocks(feedTestA2, feedTestA3, true, feedTestA2) {
		t.Fatal("stop post itself must flow (retry boundary)")
	}
	if deliverGuardBlocks(feedTestA1, feedTestA3, true, "") {
		t.Fatal("empty stop must never block resumed delivery")
	}
}

func TestCommitWatermarkMonotonic(t *testing.T) {
	var mu sync.Mutex
	fm := &FeedPortalMetadata{LastPostID: feedTestA2}
	if !commitWatermark(&mu, fm, feedTestA3) {
		t.Fatal("advancing should commit")
	}
	if commitWatermark(&mu, fm, feedTestA1) {
		t.Fatal("watermark must never go backward")
	}
	if fm.LastPostID != feedTestA3 {
		t.Fatalf("watermark = %s", fm.LastPostID)
	}
}

func TestRetryBookkeeping(t *testing.T) {
	var mu sync.Mutex
	fm := &FeedPortalMetadata{}
	if !recordRetryLocked(&mu, fm, feedTestA2, "10") {
		t.Fatal("first record should change state")
	}
	if !postIDInRetryLocked(&mu, fm, feedTestA2) {
		t.Fatal("retry id missing")
	}
	if got := retryOriginLocked(&mu, fm, feedTestA2); got != "10" {
		t.Fatalf("origin = %q", got)
	}
	// Distinct keys: all retained, sorted ascending.
	recordRetryLocked(&mu, fm, feedTestA1, "0")
	recordRetryLocked(&mu, fm, feedTestA3, "20")
	if len(fm.RetryIDs) != 3 {
		t.Fatalf("retry ids = %v", fm.RetryIDs)
	}
	if fm.RetryIDs[0] != feedTestA1 || fm.RetryIDs[2] != feedTestA3 {
		t.Fatalf("retry ids not sorted: %v", fm.RetryIDs)
	}
	if !clearRetryLocked(&mu, fm, feedTestA2) {
		t.Fatal("clear should report change")
	}
	if postIDInRetry(fm, feedTestA2) {
		t.Fatal("cleared id still present")
	}
}

func feedTestPortal(vars *FeedVariables) *bridgev2.Portal {
	return &bridgev2.Portal{
		Portal: &database.Portal{
			PortalKey: networkid.PortalKey{ID: networkid.PortalID(feedPortalHomeID)},
			Metadata: &PortalMetadata{
				Feed: &FeedPortalMetadata{Variables: vars},
			},
		},
	}
}

func TestFilterFeedPostsEffectiveAuthorAndKeywords(t *testing.T) {
	l := &LinkedInClient{
		feedAuthorCache: map[string]*linkedingo.FeedAuthor{},
	}
	orig := &linkedingo.FeedPost{
		ID:     feedTestA1,
		Text:   "original body with secretword",
		Author: &linkedingo.FeedAuthor{ID: "111", Name: "Jane Doe"},
	}
	reshare := &linkedingo.FeedPost{
		ID:      feedTestA2,
		Text:    "my take",
		Author:  &linkedingo.FeedAuthor{ID: "222", Name: "Bob Smith"},
		Reshare: orig,
	}

	filter := func(posts []*linkedingo.FeedPost, vars *FeedVariables) []*linkedingo.FeedPost {
		return l.filterFeedPosts(posts, feedTestPortal(vars))
	}

	// Blocked effective author drops the reshare even though the
	// outer (reposter) author is allowed.
	if got := filter([]*linkedingo.FeedPost{reshare}, &FeedVariables{BlockedUsers: []string{"111"}}); len(got) != 0 {
		t.Fatal("reshare by blocked effective author should be filtered")
	}
	// Keyword present only in the original's text drops the reshare
	// ("my take" does not contain it) — proves the original-text check.
	if got := filter([]*linkedingo.FeedPost{reshare}, &FeedVariables{BlockedKeywords: []string{"secretword"}}); len(got) != 0 {
		t.Fatal("keyword in original text should filter the reshare")
	}
	// Keyword in outer text also filters (control).
	if got := filter([]*linkedingo.FeedPost{reshare}, &FeedVariables{BlockedKeywords: []string{"my take"}}); len(got) != 0 {
		t.Fatal("keyword in outer text should filter")
	}
	if got := filter([]*linkedingo.FeedPost{reshare}, &FeedVariables{}); len(got) != 1 {
		t.Fatal("unfiltered post should pass")
	}
}

// --- Scan stop/resume (the head-poll defect both reviewers found) --------

func feedTestPage(ids []string, next string) *linkedingo.FeedPage {
	page := &linkedingo.FeedPage{NextStart: next}
	for _, id := range ids {
		page.Posts = append(page.Posts, &linkedingo.FeedPost{ID: id, URNumeric: id[len("urn:li:activity:"):]})
	}
	return page
}

func TestCollectFeedPagesStopsAtWatermark(t *testing.T) {
	// The live poller's head cursor is "" (fetchFeedPageKind maps it to
	// offset 0), so the head page is keyed by "".
	pages := map[string]*linkedingo.FeedPage{
		"":  feedTestPage([]string{feedTestA3, feedTestA2}, "2"),
		"2": feedTestPage([]string{feedTestA1}, "3"),
	}
	fetches := 0
	fetch := func(_ context.Context, cursor string) (*linkedingo.FeedPage, error) {
		fetches++
		page, ok := pages[cursor]
		if !ok {
			t.Fatalf("unexpected cursor %q", cursor)
		}
		return page, nil
	}
	// The head page already contains the watermark, so the scan must
	// stop there: one request, no crawl into older pages.
	res := collectFeedPagesWith(context.Background(), fetch, "", feedTestA2, 3)
	if res.Reason != stopCaughtUp {
		t.Fatalf("reason = %v, want stopCaughtUp", res.Reason)
	}
	if fetches != 1 {
		t.Fatalf("fetches = %d, want 1 (stop reached on the first page)", fetches)
	}
	if len(res.Posts) != 2 {
		t.Fatalf("posts = %d, want 2", len(res.Posts))
	}
	if res.BottomCursor != "2" {
		t.Fatalf("bottom cursor = %q, want 2", res.BottomCursor)
	}
}

func TestCollectFeedPagesResumesGapToStop(t *testing.T) {
	pages := map[string]*linkedingo.FeedPage{
		"5": feedTestPage([]string{feedTestA3}, "6"),
		"6": feedTestPage([]string{feedTestA1}, "7"),
	}
	var got []string
	fetch := func(_ context.Context, cursor string) (*linkedingo.FeedPage, error) {
		got = append(got, cursor)
		return pages[cursor], nil
	}
	res := collectFeedPagesWith(context.Background(), fetch, "5", feedTestA1, 3)
	if res.Reason != stopCaughtUp {
		t.Fatalf("reason = %v, want stopCaughtUp", res.Reason)
	}
	if len(got) != 2 || got[0] != "5" || got[1] != "6" {
		t.Fatalf("cursors = %v, want [5 6]", got)
	}
	if res.BottomCursor != "7" {
		t.Fatalf("bottom cursor = %q, want 7", res.BottomCursor)
	}
}

func TestCollectFeedPagesCapsWithoutStop(t *testing.T) {
	pages := map[string]*linkedingo.FeedPage{
		"":  feedTestPage([]string{feedTestA3}, "1"),
		"1": feedTestPage([]string{feedTestA2}, "2"),
		"2": feedTestPage([]string{feedTestA1}, "3"),
	}
	fetches := 0
	fetch := func(_ context.Context, cursor string) (*linkedingo.FeedPage, error) {
		fetches++
		return pages[cursor], nil
	}
	res := collectFeedPagesWith(context.Background(), fetch, "", "", 3)
	if res.Reason != stopCapMore {
		t.Fatalf("reason = %v, want stopCapMore", res.Reason)
	}
	if fetches != 3 {
		t.Fatalf("fetches = %d, want 3 (page cap)", fetches)
	}
}

func TestCollectFeedPagesKeepsPostsWhenBudgetRunsOut(t *testing.T) {
	calls := 0
	fetch := func(_ context.Context, cursor string) (*linkedingo.FeedPage, error) {
		calls++
		if calls > 1 {
			return nil, errFeedBudgetExhausted
		}
		return feedTestPage([]string{feedTestA3}, "1"), nil
	}
	res := collectFeedPagesWith(context.Background(), fetch, "", "", 3)
	if res.FetchErr != errFeedBudgetExhausted {
		t.Fatalf("err = %v, want budget exhausted", res.FetchErr)
	}
	// The page fetched before the cap hit must survive: dropping it
	// would re-fetch the same page tomorrow and never progress.
	if len(res.Posts) != 1 {
		t.Fatalf("posts = %d, want 1 collected before the budget ran out", len(res.Posts))
	}
	if res.Reason == stopCaughtUp || res.Reason == stopExhausted {
		t.Fatalf("reason = %v, want an incomplete-scan reason", res.Reason)
	}
}

// --- Converter: links part must survive MergeCaption --------------------

func TestFeedLinksPartAfterMergeCaption(t *testing.T) {
	text := &bridgev2.ConvertedMessagePart{
		ID:      "text",
		Type:    event.EventMessage,
		Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "hello"},
	}
	image := &bridgev2.ConvertedMessagePart{
		ID:      "media-0",
		Type:    event.EventMessage,
		Content: &event.MessageEventContent{MsgType: event.MsgImage, Body: "photo.jpg"},
	}
	cm := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{text, image}}
	if !cm.MergeCaption() {
		t.Fatal("expected MergeCaption to fold text into the image")
	}
	links := feedLinksPart(cm, text)
	if links.ID != "links" {
		t.Fatalf("links part id = %q, want links (must not collide with the merged caption)", links.ID)
	}
	if len(cm.Parts) != 2 || cm.Parts[0] != links {
		t.Fatalf("parts = %d, want the links part prepended", len(cm.Parts))
	}
	if cm.Parts[1].ID == links.ID {
		t.Fatal("links part id collides with the merged caption id")
	}
	applyFeedLinks(links, "https://www.linkedin.com/in/janedoe/", "https://www.linkedin.com/feed/update/x/")
	if !strings.Contains(links.Content.Body, "(profile)") || !strings.Contains(links.Content.Body, "(link)") {
		t.Fatalf("links line missing from the surviving part: %q", links.Content.Body)
	}
}

// --- Retry bookkeeping is bounded ---------------------------------------

func TestPruneFeedRetries(t *testing.T) {
	// Populate the way production does: recordRetryOrigin keeps
	// RetryIDs sorted ascending (oldest first), so the cap must drop
	// from the front, not the tail.
	fm := &FeedPortalMetadata{}
	for _, id := range []string{feedTestA3, feedTestA1, feedTestA2} {
		recordRetryOrigin(fm, id, "10")
	}
	if len(fm.RetryIDs) != 3 || fm.RetryIDs[0] != feedTestA1 {
		t.Fatalf("retry ids = %v, want oldest first", fm.RetryIDs)
	}

	// Attempt exhaustion drops the entry and its bookkeeping.
	fm.RetryGenerations[feedTestA2] = maxFeedRetryAttempts
	dropped := pruneFeedRetriesLocked(fm, maxFeedRetryAttempts, 32)
	if len(dropped) != 1 || dropped[0] != feedTestA2 {
		t.Fatalf("dropped = %v, want [%s]", dropped, feedTestA2)
	}
	if _, ok := fm.RetryOrigins[feedTestA2]; ok {
		t.Fatal("dropped retry origin should be removed")
	}

	// List cap: the OLDEST entries go, recent failures stay.
	dropped = pruneFeedRetriesLocked(fm, maxFeedRetryAttempts, 1)
	if len(dropped) != 1 || dropped[0] != feedTestA1 {
		t.Fatalf("cap drop = %v, want the oldest entry", dropped)
	}
	if len(fm.RetryIDs) != 1 || fm.RetryIDs[0] != feedTestA3 {
		t.Fatalf("remaining retries = %v, want the newest entry kept", fm.RetryIDs)
	}
}

func TestFeedPollPlan(t *testing.T) {
	// Head poll with a watermark stops at it.
	stop, seedMode, gap := feedPollPlan(false, feedTestA3, "")
	if stop != feedTestA3 || seedMode || !gap {
		t.Fatalf("head poll plan = (%q,%v,%v)", stop, seedMode, gap)
	}

	// First seed: bounded first batch, and NO gap persisted. Persisting
	// one makes every later poll resume a gap whose stop is empty,
	// which can only end on the page cap — the unbounded crawl.
	stop, seedMode, gap = feedPollPlan(false, "", "")
	if stop != "" || !seedMode || gap {
		t.Fatalf("seed plan = (%q,%v,%v), want bounded seed with no gap", stop, seedMode, gap)
	}

	// A resumed gap keeps its own stop even though the watermark moved.
	stop, seedMode, gap = feedPollPlan(true, feedTestA3, feedTestA1)
	if stop != feedTestA1 || seedMode || !gap {
		t.Fatalf("resume plan = (%q,%v,%v)", stop, seedMode, gap)
	}
}

func TestFilterFeedPostsChecksWholeReshareChain(t *testing.T) {
	newFilter := func(portal *bridgev2.Portal) func([]*linkedingo.FeedPost, *FeedVariables) []*linkedingo.FeedPost {
		client := &LinkedInClient{}
		original := portal.Metadata.(*PortalMetadata).Feed
		return func(posts []*linkedingo.FeedPost, vars *FeedVariables) []*linkedingo.FeedPost {
			original.Variables = vars
			return client.filterFeedPosts(posts, portal)
		}
	}
	portal := &bridgev2.Portal{Portal: &database.Portal{Metadata: &PortalMetadata{Feed: &FeedPortalMetadata{}}}}
	filter := newFilter(portal)

	a := &linkedingo.FeedPost{ID: "urn:li:activity:1", Text: "A body", Author: &linkedingo.FeedAuthor{ID: "authorA"}}
	b := &linkedingo.FeedPost{ID: "urn:li:activity:2", Text: "B commentary", Author: &linkedingo.FeedAuthor{ID: "authorB"}, Reshare: a}
	c := &linkedingo.FeedPost{ID: "urn:li:activity:3", Text: "C commentary", Author: &linkedingo.FeedAuthor{ID: "authorC"}, Reshare: b}

	// Blocking the INTERMEDIATE reposter must drop the post: the
	// reader sees B's words even though the displayed author is A.
	if got := filter([]*linkedingo.FeedPost{c}, &FeedVariables{BlockedUsers: []string{"authorB"}}); len(got) != 0 {
		t.Fatal("intermediate reposter block should filter the post")
	}
	// Same for a keyword that only appears in B's commentary.
	if got := filter([]*linkedingo.FeedPost{c}, &FeedVariables{BlockedKeywords: []string{"b commentary"}}); len(got) != 0 {
		t.Fatal("keyword in intermediate commentary should filter the post")
	}
	if got := filter([]*linkedingo.FeedPost{c}, &FeedVariables{}); len(got) != 1 {
		t.Fatal("unfiltered post should pass")
	}
}

func TestFeedRetryOriginNormalizesHead(t *testing.T) {
	// The head page is offset "0"; recording "" as an origin made a
	// head-page failure unretryable, because "" means "no origin".
	if got := feedRetryOrigin(""); got != "0" {
		t.Fatalf("feedRetryOrigin(\"\") = %q, want \"0\"", got)
	}
	if got := feedRetryOrigin("20"); got != "20" {
		t.Fatalf("feedRetryOrigin keeps other offsets, got %q", got)
	}
}

func TestGroupFeedRetriesByOrigin(t *testing.T) {
	ids := []string{feedTestA1, feedTestA2, feedTestA3, "urn:li:activity:orphan"}
	origins := map[string]string{
		feedTestA1: "10",
		feedTestA2: "10",
		feedTestA3: "20",
	}
	order, byOrigin, noOrigin := groupFeedRetriesByOrigin(ids, origins)

	// Two IDs share origin 10: one fetch must serve both.
	if len(order) != 2 || order[0] != "10" || order[1] != "20" {
		t.Fatalf("origin order = %v, want [10 20] in first-seen order", order)
	}
	if got := byOrigin["10"]; len(got) != 2 {
		t.Fatalf("origin 10 bucket = %v, want both ids", got)
	}
	// An entry whose origin was dropped is reported, not silently
	// skipped: it still has to age out.
	if len(noOrigin) != 1 || noOrigin[0] != "urn:li:activity:orphan" {
		t.Fatalf("noOrigin = %v", noOrigin)
	}
}

func TestCheckpointFeedPendingRollsBackOnSaveFailure(t *testing.T) {
	fm := &FeedPortalMetadata{PendingCursor: "5", PendingStopBefore: "1", PendingActive: true}

	err := checkpointFeedPending(fm, "9", "2", func() error { return errors.New("db down") })
	if err == nil {
		t.Fatal("expected the save error to surface")
	}
	if fm.PendingCursor != "5" || fm.PendingStopBefore != "1" || !fm.PendingActive {
		t.Fatalf("failed checkpoint did not roll back: %+v", fm)
	}

	// A successful save keeps the new cursor.
	if err := checkpointFeedPending(fm, "9", "2", func() error { return nil }); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if fm.PendingCursor != "9" || fm.PendingStopBefore != "2" {
		t.Fatalf("successful checkpoint not applied: %+v", fm)
	}
}

func TestFeedArticleLines(t *testing.T) {
	lines := feedArticleLines([]linkedingo.FeedMedia{
		{Kind: "image", URL: "https://img.example/a.jpg"},
		{Kind: "article", Title: "A headline", URL: "https://example.com/story"},
		{Kind: "article", URL: "https://example.com/no-title"},
		{Kind: "article"},
	})
	if len(lines) != 2 {
		t.Fatalf("lines = %v, want one per titled/URL article", lines)
	}
	if lines[0] != "A headline — https://example.com/story" {
		t.Fatalf("first line = %q", lines[0])
	}
	if lines[1] != "https://example.com/no-title" {
		t.Fatalf("second line = %q", lines[1])
	}
}

func TestAgeOriginlessFeedRetries(t *testing.T) {
	fm := &FeedPortalMetadata{
		RetryIDs:         []string{feedTestA1, feedTestA2},
		RetryOrigins:     map[string]string{feedTestA2: "10"},
		RetryGenerations: map[string]uint64{},
	}
	ageOriginlessFeedRetries(fm, []string{feedTestA1})
	if fm.RetryGenerations[feedTestA1] != 1 {
		t.Fatalf("originless entry should gain one attempt, got %d", fm.RetryGenerations[feedTestA1])
	}
	// Repeating the pass ages it out rather than leaving it forever.
	for i := 0; i < maxFeedRetryAttempts; i++ {
		ageOriginlessFeedRetries(fm, []string{feedTestA1})
	}
	dropped := pruneFeedRetriesLocked(fm, maxFeedRetryAttempts, 32)
	if len(dropped) != 1 || dropped[0] != feedTestA1 {
		t.Fatalf("originless entry should age out, dropped = %v", dropped)
	}
	if len(fm.RetryIDs) != 1 || fm.RetryIDs[0] != feedTestA2 {
		t.Fatalf("entry with an origin must survive: %v", fm.RetryIDs)
	}
}

func TestFeedPostAuthorsWalksWholeChain(t *testing.T) {
	a := &linkedingo.FeedPost{ID: feedTestA1, Author: &linkedingo.FeedAuthor{ID: "authorA"}}
	b := &linkedingo.FeedPost{ID: feedTestA2, Author: &linkedingo.FeedAuthor{ID: "authorB"}, Reshare: a}
	c := &linkedingo.FeedPost{ID: feedTestA3, Author: &linkedingo.FeedAuthor{ID: "authorC"}, Reshare: b}

	authors := feedPostAuthors(c)
	if len(authors) != 3 {
		t.Fatalf("authors = %d, want every level of the chain", len(authors))
	}
	// The deepest author is the one delivery attributes the post to,
	// so it must be in the set the cache walks.
	if authors[2].ID != "authorA" {
		t.Fatalf("deepest author = %q, want authorA", authors[2].ID)
	}
}

func TestFeedMediaHostAllowed(t *testing.T) {
	allowed := []string{
		"https://media.licdn.com/dms/image/abc.jpg",
		"https://static.licdn.com/a/b.png",
		"https://media-ei.licdn-ei.com/x.mp4",
		"https://www.linkedin.com/media/1.jpg",
	}
	for _, u := range allowed {
		if !feedMediaHostAllowed(u) {
			t.Fatalf("%s should be allowed", u)
		}
	}
	denied := []string{
		"http://127.0.0.1:8080/internal",
		"http://169.254.169.254/latest/meta-data/",
		"https://evil.example.com/a.jpg",
		"https://licdn.com.evil.example/a.jpg",
		"https://notlicdn.com/a.jpg",
		"file:///etc/passwd",
		"",
	}
	for _, u := range denied {
		if feedMediaHostAllowed(u) {
			t.Fatalf("%s must be refused", u)
		}
	}
}

func TestFeedKindOfAndQueryParam(t *testing.T) {
	// Portal ids → connector kind → transport q value. The recent
	// room keeps the legacy feed/home id; For You gets feed/foryou.
	if got := feedKindOf("feed/home"); got != feedKindRecent {
		t.Fatalf("feed/home kind = %q, want %q", got, feedKindRecent)
	}
	if got := feedKindOf("feed/foryou"); got != feedKindForYou {
		t.Fatalf("feed/foryou kind = %q, want %q", got, feedKindForYou)
	}
	if got := feedKindOf("dm:123"); got != "" {
		t.Fatalf("DM kind = %q, want empty", got)
	}
	if got := feedClientKind(feedKindRecent).QueryParam(); got != "chronFeed" {
		t.Fatalf("recent q = %q, want chronFeed", got)
	}
	if got := feedClientKind(feedKindForYou).QueryParam(); got != "feed" {
		t.Fatalf("foryou q = %q, want feed", got)
	}
	if got := feedClientKind("").QueryParam(); got != "chronFeed" {
		t.Fatalf("empty kind q = %q, want chronFeed (zero-value default)", got)
	}
	// Both ids must be recognised as feed portals (read-only guards,
	// backfill dispatch, chat info).
	if !isFeedPortalID("feed/home") || !isFeedPortalID("feed/foryou") {
		t.Fatal("isFeedPortalID must accept both feed rooms")
	}
	if kinds := feedKinds(); len(kinds) != 2 || kinds[0] != feedKindRecent {
		t.Fatalf("feedKinds = %v, want [recent foryou]", kinds)
	}
}

func TestFeedGalleryGrouping(t *testing.T) {
	// Consecutive images collapse into one dm.filament.gallery part;
	// a lone image stays m.image; a video breaks the run.
	mkImage := func(url string) *event.MessageEventContent {
		return &event.MessageEventContent{MsgType: event.MsgImage, Body: "image", URL: id.ContentURIString(url)}
	}
	parts := []*bridgev2.ConvertedMessagePart{
		{ID: "media-0", Type: event.EventMessage, Content: mkImage("mxc://a/1")},
		{ID: "media-1", Type: event.EventMessage, Content: mkImage("mxc://a/2")},
		{ID: "media-2", Type: event.EventMessage, Content: mkImage("mxc://a/3")},
	}
	grouped := groupFeedImageParts(parts)
	if len(grouped) != 1 {
		t.Fatalf("grouped = %d parts, want 1 gallery", len(grouped))
	}
	g := grouped[0]
	if g.ID != "media-0" {
		t.Fatalf("gallery id = %q, want media-0 (first image keeps its id)", g.ID)
	}
	if g.Content.MsgType != event.MsgUnstableGallery {
		t.Fatalf("msgtype = %q, want %q", g.Content.MsgType, event.MsgUnstableGallery)
	}
	if g.Content.UnstableGalleryItemType != event.MsgImage {
		t.Fatalf("gallery item type = %q, want m.image", g.Content.UnstableGalleryItemType)
	}
	if len(g.Content.GalleryItems) != 3 {
		t.Fatalf("gallery items = %d, want 3", len(g.Content.GalleryItems))
	}

	// Lone image: unchanged.
	lone := groupFeedImageParts(parts[:1])
	if len(lone) != 1 || lone[0].Content.MsgType != event.MsgImage {
		t.Fatalf("lone image = %+v, want single m.image", lone)
	}

	// Video breaks the run: image, video, image stays three parts
	// with the images ungrouped (non-consecutive).
	video := &bridgev2.ConvertedMessagePart{ID: "media-1", Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgVideo, Body: "video"}}
	mixed := groupFeedImageParts([]*bridgev2.ConvertedMessagePart{parts[0], video, parts[2]})
	if len(mixed) != 3 {
		t.Fatalf("mixed grouped = %d parts, want 3 (run broken by video)", len(mixed))
	}
}

func TestSortFeedOldestFirstByIDOnly(t *testing.T) {
	// A reshare (id 102) whose timestamp falls back to its older
	// original must NOT sort ahead of post 101: delivering 102 first
	// commits watermark 102 and the guard drops 101. Sort is by
	// activity id only.
	posts := []*linkedingo.FeedPost{
		{ID: "urn:li:activity:102"},
		{ID: "urn:li:activity:101"},
		{ID: "urn:li:activity:103"},
	}
	sortFeedOldestFirst(posts)
	want := []string{"urn:li:activity:101", "urn:li:activity:102", "urn:li:activity:103"}
	for i, w := range want {
		if posts[i].ID != w {
			t.Fatalf("sorted[%d] = %s, want %s", i, posts[i].ID, w)
		}
	}
}

func TestFeedPostMessageIDScopesKind(t *testing.T) {
	// The same LinkedIn post in both rooms must not collide:
	// bridgev2 dedupe is by (login, message id) alone.
	recent := feedPostMessageID(feedKindRecent, "urn:li:activity:1")
	foryou := feedPostMessageID(feedKindForYou, "urn:li:activity:1")
	if recent == foryou {
		t.Fatalf("kind-scoped ids collide: %q", recent)
	}
	if recent != "recent:urn:li:activity:1" || foryou != "foryou:urn:li:activity:1" {
		t.Fatalf("unexpected scoped ids: %q %q", recent, foryou)
	}
}
