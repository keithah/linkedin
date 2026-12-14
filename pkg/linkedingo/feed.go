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

package linkedingo

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/jsontime"
)

// Feed fetching for the home-timeline mirror (see pkg/connector feed*).
//
// LinkedIn's web feed is backed by the Voyager Rest.li endpoint
// GET /voyager/api/feed/updatesV2?q=chronFeed, which answers with the
// normalized envelope: thin references under "data" pointers and the
// full decorated entities in "included[]". The chronFeed variant is
// the member-setting chronological feed (the "Latest" / "Most recent"
// sort in the web UI), as opposed to the algorithmic main feed. Its
// ordering must still be proven live per account (see the feedprobe
// command) before the room is labelled chronological; the parser
// defensively re-sorts every batch by timestamp regardless.
//
// Payload anatomy (verified against August 2026 live captures):
//   - data.elements[] (or "*elements" pointers) lists update URNs in
//     feed order, promoted updates included.
//   - included[] carries one com.linkedin.voyager.feed.UpdateV2 per
//     post, plus decorations: SocialDetail/SocialActivityCounts,
//     MiniProfile/MiniCompany (authors), VectorImage (media), and
//     VideoPlayMetadata. Roughly 39 of 44 nodes are not content.
//   - Promoted (sponsored) updates carry sponsoredTracking metadata;
//     they are hard-filtered in the parser, never delivered.

const linkedInVoyagerFeedUpdatesV2URL = "https://www.linkedin.com/voyager/api/feed/updatesV2"

// FeedAuthor is the post author as embedded in a feed payload.
type FeedAuthor struct {
	// ID is the numeric member/company id (the last component of the
	// actor URN). This is the bridgev2 ghost/login ID space.
	ID string
	// Name is the display name ("Jane Doe" / "Acme Corp").
	Name string
	// Headline is the member headline / company tagline, when present.
	Headline string
	// PublicIdentifier is the vanity slug ("/in/<slug>/"), when present.
	PublicIdentifier string
	// ProfileURL is the full profile URL, when present.
	ProfileURL string
	// Avatar is the author's profile picture, when present.
	Avatar *VectorImage
}

// FeedMedia is one media attachment on a feed post.
type FeedMedia struct {
	Kind     string // "image" or "video"
	Image    *VectorImage
	Video    *VideoPlayMetadata
	Title    string
	URL      string // external/article URL, when the post links out
	Activity string // activity URN of a linked article, when present
}

// FeedComment is one comment already embedded in a feed page. The
// chronFeed payload ships highlighted comments inline; they are not
// fetched with a second request. They must not be confused with the
// post's numeric comment count.
type FeedComment struct {
	ID        string
	Author    *FeedAuthor
	Text      string
	Attrs     []Attribute
	ParentID  string // comment entity URN; empty for a top-level comment
	Timestamp time.Time
	Permalink string
}

// FeedPost is one promoted-filtered home-feed update, normalized for
// conversion. Ordering fields: Timestamp is authoritative when
// present; URNumeric (the numeric part of the activity URN) is the
// tie-break and the monotonic watermark key (activity ids are
// time-ordered snowflake-like values, so numeric compare is valid).
type FeedPost struct {
	// ID is the full activity URN ("urn:li:activity:<n>"), used as the
	// bridge message ID. URNumeric is its numeric part.
	ID        string
	URNumeric string
	// ShareURN is the ugcPost URN backing the activity, when known.
	// Social endpoints key off this, not the activity URN.
	ShareURN string
	// Permalink is the canonical post URL.
	Permalink string

	Author  *FeedAuthor
	Text    string
	Attrs   []Attribute
	Media   []FeedMedia
	Reshare *FeedPost // the reshared original, when this update reshares one
	// InlineComments are the highlighted comments shipped in this
	// page for this update, ordered oldest first. Nested replies keep
	// their parent pointer and are flattened under the post by the
	// converter (Beeper threads have one level).
	InlineComments []FeedComment

	Timestamp time.Time
	// Promoted marks sponsored updates. The parser hard-drops them;
	// the flag only survives on the *IncludingAds probe parse.
	Promoted bool
	// PromotedMarker records which marker fired, for probe diagnostics.
	PromotedMarker string

	Likes    int
	Comments int
	Shares   int
}

// EffectiveAuthor returns the author whose content is displayed: the
// reshared original's author for reshares, else the post's author.
func (p *FeedPost) EffectiveAuthor() *FeedAuthor {
	if p == nil {
		return nil
	}
	if p.Reshare != nil {
		if a := p.Reshare.EffectiveAuthor(); a != nil {
			return a
		}
	}
	return p.Author
}

// EffectiveText returns the displayed text: a reshare's own commentary
// is shown above the original's text by the converter, so callers
// that need "the text the reader sees" use EffectiveText; filters
// match against both (see connector feed filtering).
func (p *FeedPost) EffectiveText() string {
	if p == nil {
		return ""
	}
	if p.Reshare != nil {
		return p.Reshare.EffectiveText()
	}
	return p.Text
}

// EffectivePost returns the post whose CONTENT is displayed: the
// deepest reshare in the chain. EffectiveAuthor walks the same chain,
// so conversion, sender selection, and filtering must all start here
// or a reshare-of-a-reshare would render B's text while attributing
// (and filtering) A.
func (p *FeedPost) EffectivePost() *FeedPost {
	if p == nil {
		return nil
	}
	if p.Reshare != nil {
		if inner := p.Reshare.EffectivePost(); inner != nil {
			return inner
		}
	}
	return p
}

// FeedPage is one chronFeed page.
type FeedPage struct {
	Posts []*FeedPost
	// NextStart is the start offset for the following page (paging
	// total/count arithmetic). Empty string means the feed is done.
	NextStart string
	RawCount  int // update refs in the page, promoted included
	// PagingKnown records whether the response carried paging
	// metadata. When it did, an empty NextStart means explicit
	// exhaustion and must not be second-guessed by the full-page
	// fallback in getFeedPage.
	PagingKnown bool
}

// feedIncluded is a loosely-typed normalized entity: every field the
// parser reads is decoded explicitly below, unknown shapes stay raw.
type feedIncluded struct {
	Type      string `json:"$type"`
	EntityURN *URN   `json:"entityUrn,omitempty"`
	URNValue  string `json:"urn,omitempty"`
	// Raw is the node's original JSON. Pointer targets ("*content")
	// can be the component itself rather than a wrapper carrying a
	// "content" union, so the raw form is needed to normalize them.
	Raw json.RawMessage `json:"-"`

	// UpdateV2 fields
	UpdateMetadata *struct {
		URN string `json:"urn,omitempty"`
		// Served creation time, epoch milliseconds. This is the real
		// timestamp; ids are only used for ordering.
		CreatedAt int64 `json:"createdAt,omitempty"`
	} `json:"updateMetadata,omitempty"`
	ActorRef string `json:"*actor,omitempty"`
	Actor    *struct {
		URNValue          string          `json:"urn,omitempty"`
		Name              *AttributedText `json:"name,omitempty"`
		Subtext           *AttributedText `json:"subtext,omitempty"`
		Description       *AttributedText `json:"description,omitempty"`
		EntityURN         *URN            `json:"entityUrn,omitempty"`
		Image             json.RawMessage `json:"image,omitempty"`
		NavigationContext *struct {
			ActionTarget string `json:"actionTarget,omitempty"`
		} `json:"navigationContext,omitempty"`
	} `json:"actor,omitempty"`
	// Live chronFeed updates reference their inline highlighted
	// comments and carry the comment thread id in two spellings.
	HighlightedComments    []string `json:"*highlightedComments,omitempty"`
	HighlightedCommentsAlt []string `json:"highlightedComments,omitempty"`
	Commentary             *struct {
		Text *AttributedText `json:"text,omitempty"`
	} `json:"commentary,omitempty"`
	ContentRef string          `json:"*content,omitempty"`
	Content    json.RawMessage `json:"content,omitempty"`
	// "*socialDetail" and "*resharedUpdate" / "resharedUpdate" pointers.
	SocialDetailRef string `json:"*socialDetail,omitempty"`
	// On SocialDetail nodes: pointer to the counts node.
	TotalSocialActivityCountsRef string `json:"*totalSocialActivityCounts,omitempty"`
	ResharedRef                  string `json:"*resharedUpdate,omitempty"`
	Reshared                     *URN   `json:"resharedUpdate,omitempty"`
	// Sponsored markers: several shapes observed across surfaces.
	SponsoredTracking json.RawMessage `json:"sponsoredTracking,omitempty"`
	PromotedMetadata  json.RawMessage `json:"promotedMetadata,omitempty"`
	IsPromoted        *bool           `json:"isPromoted,omitempty"`

	// MiniProfile / MiniCompany fields
	FirstName        string              `json:"firstName,omitempty"`
	LastName         string              `json:"lastName,omitempty"`
	Headline         string              `json:"headline,omitempty"`
	Occupation       string              `json:"occupation,omitempty"`
	PublicIdentifier string              `json:"publicIdentifier,omitempty"`
	NameText         string              `json:"name,omitempty"`
	Tagline          string              `json:"tagline,omitempty"`
	Logo             *VectorImage        `json:"logo,omitempty"`
	ProfilePicture   *feedProfilePicture `json:"profilePicture,omitempty"`
	Picture          *feedPicture        `json:"picture,omitempty"`

	// SocialActivityCounts fields
	NumLikes    int `json:"numLikes,omitempty"`
	NumComments int `json:"numComments,omitempty"`
	NumShares   int `json:"numShares,omitempty"`

	// Comment fields (voyager.feed.Comment). commentV2 is the TextViewModel
	// the live feed actually populates; commenterForDashConversion is
	// the Dash-shaped author record carrying the opaque profile id.
	CommentV2          *AttributedText `json:"commentV2,omitempty"`
	CommenterProfileID string          `json:"commenterProfileId,omitempty"`
	Commenter          *struct {
		URN string `json:"urn,omitempty"`
	} `json:"commenter,omitempty"`
	CommenterForDash *struct {
		CommenterProfileID string          `json:"commenterProfileId,omitempty"`
		URN                string          `json:"urn,omitempty"`
		NavigationURL      string          `json:"navigationUrl,omitempty"`
		Title              *AttributedText `json:"title,omitempty"`
		Subtitle           string          `json:"subtitle,omitempty"`
		Image              json.RawMessage `json:"image,omitempty"`
	} `json:"commenterForDashConversion,omitempty"`
	ParentCommentURN        string `json:"parentCommentUrn,omitempty"`
	DashParentCommentURN    string `json:"dashParentCommentUrn,omitempty"`
	ParentCommentBackendURN string `json:"parentCommentBackendUrn,omitempty"`
	ThreadID                string `json:"threadId,omitempty"`
	CreatedTimeMS           int64  `json:"createdTime,omitempty"`
	Permalink               string `json:"permalink,omitempty"`

	// VectorImage entities arrive as their own included nodes.
	RootURL   string           `json:"rootUrl,omitempty"`
	Artifacts []VectorArtifact `json:"artifacts,omitempty"`

	// VideoPlayMetadata is embedded in content unions.
	Video *VideoPlayMetadata `json:"video,omitempty"`
}

type feedProfilePicture struct {
	DisplayImageReferenceResolutionResult *struct {
		VectorImage *VectorImage `json:"vectorImage,omitempty"`
	} `json:"displayImageReferenceResolutionResult,omitempty"`
}

func (p *feedProfilePicture) vectorImage() *VectorImage {
	if p == nil || p.DisplayImageReferenceResolutionResult == nil {
		return nil
	}
	return p.DisplayImageReferenceResolutionResult.VectorImage
}

type feedPicture struct {
	VectorImage *VectorImage `json:"vectorImage,omitempty"`
}

// feedUpdatesV2Response is the normalized envelope. Element refs may
// arrive under "elements" or as "*elements" pointers depending on
// decoration level; both are collected.
type feedUpdatesV2Response struct {
	Data *struct {
		Elements     []string `json:"elements,omitempty"`
		StarElements []string `json:"*elements,omitempty"`
		Paging       *struct {
			Start int `json:"start,omitempty"`
			Count int `json:"count,omitempty"`
			Total int `json:"total,omitempty"`
		} `json:"paging,omitempty"`
		Metadata *struct {
			PaginationToken string `json:"paginationToken,omitempty"`
		} `json:"metadata,omitempty"`
	} `json:"data,omitempty"`
	Included []json.RawMessage `json:"included,omitempty"`
	Status   int               `json:"status,omitempty"`
}

func (r *feedUpdatesV2Response) elementRefs() []string {
	if r == nil || r.Data == nil {
		return nil
	}
	if len(r.Data.Elements) > 0 {
		return r.Data.Elements
	}
	return r.Data.StarElements
}

func isFeedUpdateType(t string) bool {
	return strings.HasSuffix(t, ".UpdateV2") || strings.HasSuffix(t, ".feed.Update")
}

func isSocialCountsType(t string) bool {
	return strings.HasSuffix(t, "SocialActivityCounts")
}

// urnNumeric extracts the trailing NUMERIC id from an activity/ugcPost
// URN ("urn:li:activity:7489…" → "7489…"). Returns "" when the tail is
// not all digits. Use this only for activity ids (watermark compare,
// timestamp decode); member/profile URNs carry opaque ids, so those
// must use urnTail instead.
func urnNumeric(urn string) string {
	i := strings.LastIndex(urn, ":")
	if i < 0 || i == len(urn)-1 {
		return ""
	}
	tail := urn[i+1:]
	if isAllDigits(tail) {
		return tail
	}
	// Wrapped URNs ("urn:li:fs_update:(urn:li:activity:123,FLAGS)")
	// carry the activity id in the middle. Without this the id has no
	// numeric core, CompareFeedIDs degrades to a string compare, and an
	// fs_update string sorts above every activity string — which
	// poisons the watermark and blocks every later post.
	if j := strings.LastIndex(urn, "urn:li:activity:"); j >= 0 {
		rest := urn[j+len("urn:li:activity:"):]
		end := 0
		for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
			end++
		}
		if end > 0 {
			return rest[:end]
		}
	}
	return ""
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// FeedIDNumeric exposes the numeric activity core of a feed id, so the
// connector can refuse to advance a watermark to an id it cannot order.
func FeedIDNumeric(id string) string { return urnNumeric(id) }

// urnTail returns the last URN component whatever its shape.
// Member and organization URNs ("urn:li:fsd_profile:ACoAA…") end in
// opaque ids, which is the id space the rest of the connector uses
// for ghosts and logins (linkedingo.URN.ID()), so author ids must
// come from here rather than urnNumeric.
func urnTail(urn string) string {
	i := strings.LastIndex(urn, ":")
	if i < 0 || i == len(urn)-1 {
		return ""
	}
	return urn[i+1:]
}

// compareActivityIDs compares two numeric activity ids (equal-length
// compare after zero-pad). Negative when a < b.
func compareActivityIDs(a, b string) int {
	if len(a) < len(b) {
		a = strings.Repeat("0", len(b)-len(a)) + a
	} else if len(b) < len(a) {
		b = strings.Repeat("0", len(a)-len(b)) + b
	}
	return strings.Compare(a, b)
}

// CompareFeedIDs compares two activity URNs (or bare numeric ids) by
// their numeric component.
func CompareFeedIDs(a, b string) int {
	na, nb := urnNumeric(a), urnNumeric(b)
	if na == "" {
		na = a
	}
	if nb == "" {
		nb = b
	}
	return compareActivityIDs(na, nb)
}

func attributedTextString(at *AttributedText) (string, []Attribute) {
	if at == nil {
		return "", nil
	}
	return at.Text, at.Attributes
}

// promotedMarker reports why an update counts as sponsored, or "".
// Live surfaces mark promoted updates inconsistently (tracking
// metadata, a boolean, promotedMetadata), so every observed marker
// counts — a false-positive drop costs one post, a false negative
// breaks the no-ads rule.
func promotedMarker(u *feedIncluded) string {
	if u == nil {
		return ""
	}
	if len(u.SponsoredTracking) > 0 && string(u.SponsoredTracking) != "null" {
		return "sponsoredTracking"
	}
	if len(u.PromotedMetadata) > 0 && string(u.PromotedMetadata) != "null" {
		return "promotedMetadata"
	}
	if u.IsPromoted != nil && *u.IsPromoted {
		return "isPromoted"
	}
	return ""
}

// parseFeedPage parses one chronFeed response body into posts.
// Promoted updates are dropped unless includingAds is true (probe
// diagnostics only). Posts come back newest-first as served; the
// caller re-sorts for delivery and proves chronology from timestamps.
func parseFeedPage(raw []byte, includingAds bool) (*FeedPage, error) {
	var resp feedUpdatesV2Response
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("decode feed page: %w", err)
	}
	if resp.Status != 0 && resp.Status != 200 {
		return nil, fmt.Errorf("feed page status %d", resp.Status)
	}

	byURN := make(map[string]*feedIncluded, len(resp.Included))
	for _, rawNode := range resp.Included {
		inc := &feedIncluded{}
		if json.Unmarshal(rawNode, inc) != nil {
			continue
		}
		inc.Raw = rawNode
		if inc.EntityURN != nil && !inc.EntityURN.IsEmpty() {
			byURN[inc.EntityURN.String()] = inc
		}
		if inc.URNValue != "" {
			byURN[inc.URNValue] = inc
		}
	}

	// Counts nodes keyed by the numeric part of their URN. Iterating
	// sorted keys keeps first-wins resolution deterministic instead
	// of depending on map order.
	countsByNumeric := map[string]*feedIncluded{}
	{
		keys := make([]string, 0, len(byURN))
		for key := range byURN {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			node := byURN[key]
			if node == nil || !isSocialCountsType(node.Type) {
				continue
			}
			urn := node.URNValue
			if urn == "" && node.EntityURN != nil {
				urn = node.EntityURN.String()
			}
			if n := urnNumeric(urn); n != "" {
				if _, seen := countsByNumeric[n]; !seen {
					countsByNumeric[n] = node
				}
			}
		}
	}
	// countsForPost resolves a post's counts node. Live payloads do NOT
	// key counts by the update's activity id: the chain is update →
	// *socialDetail → *totalSocialActivityCounts, and that node's
	// entity urn carries the SHARE activity id, which differs from both
	// the update id and updateMetadata.shareUrn. Following the chain is
	// the only reliable resolution; the exact numeric match against the
	// post's own ids is the fallback for payloads that do key directly.
	countsForPost := func(inc *feedIncluded, post *FeedPost) *feedIncluded {
		if post == nil {
			return nil
		}
		if inc != nil && inc.SocialDetailRef != "" {
			if sd := byURN[inc.SocialDetailRef]; sd != nil && sd.TotalSocialActivityCountsRef != "" {
				if node := byURN[sd.TotalSocialActivityCountsRef]; node != nil {
					return node
				}
			}
		}
		for _, cand := range []string{post.ID, post.URNumeric, post.ShareURN} {
			if cand == "" {
				continue
			}
			if n := urnNumeric(cand); n != "" {
				if node := countsByNumeric[n]; node != nil {
					return node
				}
			}
		}
		return nil
	}

	refs := resp.elementRefs()
	page := &FeedPage{RawCount: len(refs)}

	// Resolve authors/profiles once per page.
	authorFor := func(urnStr string) *FeedAuthor {
		inc := byURN[urnStr]
		if inc == nil {
			return nil
		}
		a := &FeedAuthor{ID: urnTail(urnStr)}
		a.Headline = inc.Headline
		if a.Headline == "" {
			a.Headline = inc.Occupation
		}
		a.PublicIdentifier = inc.PublicIdentifier
		switch {
		case inc.FirstName != "" || inc.LastName != "":
			a.Name = strings.TrimSpace(inc.FirstName + " " + inc.LastName)
		case inc.NameText != "":
			a.Name = inc.NameText
		}
		if a.Headline == "" {
			a.Headline = inc.Tagline
		}
		if inc.ProfilePicture != nil {
			a.Avatar = inc.ProfilePicture.vectorImage()
		}
		if a.Avatar == nil && inc.Picture != nil {
			a.Avatar = inc.Picture.VectorImage
		}
		if a.Avatar == nil && inc.Logo != nil {
			a.Avatar = inc.Logo
		}
		if a.PublicIdentifier != "" {
			a.ProfileURL = "https://www.linkedin.com/in/" + a.PublicIdentifier + "/"
		}
		return a
	}

	var buildPost func(inc *feedIncluded, depth int) *FeedPost
	buildPost = func(inc *feedIncluded, depth int) *FeedPost {
		if inc == nil || depth > 4 {
			return nil
		}
		activityURN := ""
		if inc.UpdateMetadata != nil && inc.UpdateMetadata.URN != "" {
			activityURN = inc.UpdateMetadata.URN
		} else if inc.EntityURN != nil {
			activityURN = inc.EntityURN.String()
		}
		if activityURN == "" {
			return nil
		}
		post := &FeedPost{
			ID:        activityURN,
			URNumeric: urnNumeric(activityURN),
			Permalink: "https://www.linkedin.com/feed/update/" + activityURN + "/",
		}
		// Canonicalize the id: the same activity can arrive as
		// urn:li:activity:123 (direct) or wrapped as
		// urn:li:fs_update:(urn:li:activity:123,FLAGS). Only rewrite
		// when the URN actually names an activity — a numeric tail on
		// some other entity type must keep its own identity.
		if post.URNumeric != "" && strings.Contains(activityURN, ":activity:") {
			post.ID = "urn:li:activity:" + post.URNumeric
			post.Permalink = "https://www.linkedin.com/feed/update/" + post.ID + "/"
		}
		if m := promotedMarker(inc); m != "" {
			post.Promoted = true
			post.PromotedMarker = m
		}

		// Author: embedded actor first, then the MiniProfile node it
		// points at.
		if inc.Actor != nil {
			name, nameAttrs := attributedTextString(inc.Actor.Name)
			headline, _ := attributedTextString(inc.Actor.Subtext)
			if headline == "" && inc.Actor.Description != nil {
				headline, _ = attributedTextString(inc.Actor.Description)
			}
			slug := ""
			if inc.Actor.NavigationContext != nil {
				if i := strings.Index(inc.Actor.NavigationContext.ActionTarget, "/in/"); i >= 0 {
					slug = inc.Actor.NavigationContext.ActionTarget[i+4:]
					if j := strings.IndexAny(slug, "/?"); j >= 0 {
						slug = slug[:j]
					}
				}
			}
			post.Author = &FeedAuthor{Name: name, Headline: headline, PublicIdentifier: slug}
			// Live chronFeed actor names carry PROFILE_FULLNAME /
			// COMPANY_NAME TextAttributes pointing at the opaque
			// fs_miniProfile / fs_miniCompany URN. That opaque tail is
			// the ghost ID space the DM bridge already uses
			// (urnTail("urn:li:fs_miniProfile:ACoAA…") == "ACoAA…").
			// The numeric actor.urn (urn:li:member:93808838) is a
			// different id space with no ghost behind it, so it is
			// only a last-resort fallback. Without this the sender
			// resolves to the bot and Beeper shows no author.
			for _, attr := range nameAttrs {
				if attr.AttributeKind.Entity != nil && !attr.AttributeKind.Entity.URN.IsEmpty() {
					post.Author.ID = urnTail(attr.AttributeKind.Entity.URN.String())
					break
				}
			}
			if post.Author.ID == "" && inc.Actor.EntityURN != nil && !inc.Actor.EntityURN.IsEmpty() {
				post.Author.ID = urnTail(inc.Actor.EntityURN.String())
			}
			// Prefer a resolved *actor MiniProfile (opaque ghost id
			// space) over the numeric actor.urn fallback above: the
			// same author can arrive embedded in one update and
			// referenced in the next, and splitting them across id
			// spaces creates two ghosts and defeats id filters.
			if inc.ActorRef != "" {
				if a := authorFor(inc.ActorRef); a != nil && a.ID != "" {
					post.Author.ID = a.ID
				}
			}
			if post.Author.ID == "" && inc.Actor.URNValue != "" {
				post.Author.ID = urnTail(inc.Actor.URNValue)
			}
			if len(inc.Actor.Image) > 0 {
				post.Author.Avatar = feedImageViewModelVector(inc.Actor.Image)
			}
			if slug != "" {
				post.Author.ProfileURL = "https://www.linkedin.com/in/" + slug + "/"
			}
		}
		if inc.ActorRef != "" {
			if a := authorFor(inc.ActorRef); a != nil {
				if post.Author == nil {
					post.Author = a
				} else {
					if post.Author.ID == "" {
						post.Author.ID = a.ID
					}
					if post.Author.Name == "" {
						post.Author.Name = a.Name
					}
					if post.Author.Headline == "" {
						post.Author.Headline = a.Headline
					}
					if post.Author.PublicIdentifier == "" {
						post.Author.PublicIdentifier = a.PublicIdentifier
						post.Author.ProfileURL = a.ProfileURL
					}
					if post.Author.Avatar == nil {
						post.Author.Avatar = a.Avatar
					}
				}
			}
		}
		if post.Author != nil && post.Author.ID == "" {
			// Actor URN without a resolvable MiniProfile: keep the
			// opaque id from the ref (same id space as ghosts).
			if inc.ActorRef != "" {
				post.Author.ID = urnTail(inc.ActorRef)
			}
		}

		if inc.Commentary != nil && inc.Commentary.Text != nil {
			post.Text, post.Attrs = attributedTextString(inc.Commentary.Text)
		}
		post.InlineComments = feedInlineComments(inc, byURN)

		// Media from the content union (inline, or the entity a
		// "*content" pointer names).
		post.Media = feedMediaFromContent(feedContentUnion(inc, byURN), byURN)

		// Counts/share-URN node by exact numeric id (deterministic,
		// no substring scan across every included node).
		if node := countsForPost(inc, post); node != nil {
			post.Likes = node.NumLikes
			post.Comments = node.NumComments
			post.Shares = node.NumShares
			nodeURN := node.URNValue
			if nodeURN == "" && node.EntityURN != nil {
				nodeURN = node.EntityURN.String()
			}
			if strings.Contains(nodeURN, "ugcPost") {
				post.ShareURN = nodeURN
			}
		}

		// Reshare: display the original's content, keep our own
		// commentary as the outer text (already in post.Text).
		reshareURN := ""
		if inc.ResharedRef != "" {
			reshareURN = inc.ResharedRef
		} else if inc.Reshared != nil {
			reshareURN = inc.Reshared.String()
		}
		if reshareURN != "" && reshareURN != activityURN {
			if orig := byURN[reshareURN]; orig != nil {
				post.Reshare = buildPost(orig, depth+1)
			}
		}
		// A sponsored ORIGINAL stays sponsored however it is wrapped:
		// the marker can sit on the reshared node rather than the outer
		// update, and dropping on the outer node alone lets an ad
		// through as a "reshare".
		if post.Reshare != nil && post.Reshare.Promoted && !post.Promoted {
			post.Promoted = true
			post.PromotedMarker = "reshared:" + post.Reshare.PromotedMarker
		}

		// Timestamp: live feed payloads serve no createdAt (verified
		// on a captured page), so this is zero in practice;
		// feedPostTime passes any served value through and ordering
		// rests on activity ids. A zero timestamp breaks ordering,
		// so the reshare's time is the fallback rather than
		// epoch-zero passthrough.
		if inc.UpdateMetadata != nil {
			post.Timestamp = feedPostTime(inc.UpdateMetadata.CreatedAt, post.Reshare)
		} else {
			post.Timestamp = feedPostTime(0, post.Reshare)
		}
		return post
	}

	seen := map[string]bool{}
	for _, ref := range refs {
		inc := byURN[ref]
		if inc == nil {
			continue
		}
		post := buildPost(inc, 0)
		if post == nil || post.ID == "" || seen[post.ID] {
			continue
		}
		seen[post.ID] = true
		if post.Promoted && !includingAds {
			continue
		}
		page.Posts = append(page.Posts, post)
	}
	// Fallback: some decorations omit element refs; collect UpdateV2
	// nodes directly when the ref list resolved to nothing. Iterate
	// the URN index in sorted order so page content is deterministic.
	if len(page.Posts) == 0 && len(refs) == 0 {
		keys := make([]string, 0, len(byURN))
		for key := range byURN {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		recovered := 0
		for _, key := range keys {
			inc := byURN[key]
			if inc == nil || !isFeedUpdateType(inc.Type) {
				continue
			}
			post := buildPost(inc, 0)
			if post == nil || post.ID == "" || seen[post.ID] {
				continue
			}
			seen[post.ID] = true
			// Count the update before the ads filter, mirroring the
			// refs path: a full page that happens to carry a promoted
			// item is still a full page, and the continuation offset
			// must advance past it.
			recovered++
			if post.Promoted && !includingAds {
				continue
			}
			page.Posts = append(page.Posts, post)
		}
		// A refs-less page reports nothing about its own size; the
		// recovered count is the only evidence that the page was
		// full, without which the continuation fallback never fires.
		page.RawCount = recovered
	}

	// Pagination: start/count arithmetic over paging metadata.
	if resp.Data != nil && resp.Data.Paging != nil {
		page.PagingKnown = true
		p := resp.Data.Paging
		next := p.Start + p.Count
		// Continuation depends on paging metadata, not on whether this
		// page carried element refs: a page whose updates were all
		// shaped unexpectedly still knows where the next one starts.
		switch {
		case p.Total > 0:
			if next < p.Total {
				page.NextStart = strconv.Itoa(next)
			}
		case p.Count > 0 && page.RawCount >= p.Count:
			// A response that carries paging but omits total is not
			// saying "exhausted": a full page means there may be more,
			// and getFeedPage stops at the first short page.
			page.NextStart = strconv.Itoa(next)
		}
	}
	// No fallback here: NextStart is synthesized in getFeedPage, which
	// knows the requested count and can tell a full page from a short
	// one.
	return page, nil
}

// feedImageViewModelVector extracts the VectorImage from a live
// ImageViewModel: attributes[].vectorImage (the shape chronFeed actor
// and commenter images use), falling back to detailData.vectorImage
// (the legacy shape the media parser already handles).
func feedImageViewModelVector(raw json.RawMessage) *VectorImage {
	if len(raw) == 0 {
		return nil
	}
	var vm struct {
		Attributes []struct {
			VectorImage *VectorImage `json:"vectorImage,omitempty"`
			DetailData  *struct {
				VectorImage *VectorImage `json:"vectorImage,omitempty"`
			} `json:"detailData,omitempty"`
		} `json:"attributes,omitempty"`
	}
	if err := json.Unmarshal(raw, &vm); err != nil {
		return nil
	}
	for _, attr := range vm.Attributes {
		if attr.VectorImage != nil {
			return attr.VectorImage
		}
		if attr.DetailData != nil && attr.DetailData.VectorImage != nil {
			return attr.DetailData.VectorImage
		}
	}
	return nil
}

// feedCommentAuthor builds a FeedAuthor for a voyager.feed.Comment
// node. The opaque profile id (commenterProfileId / the
// actorUnion profile URN tail) is the ghost ID space; the numeric
// commenter urn is only a fallback.
func feedCommentAuthor(inc *feedIncluded) *FeedAuthor {
	if inc == nil {
		return nil
	}
	a := &FeedAuthor{}
	if inc.CommenterForDash != nil {
		d := inc.CommenterForDash
		// commenterProfileId is already the bare opaque id (no URN
		// prefix), so urnTail would return "" for it.
		a.ID = d.CommenterProfileID
		if d.Title != nil {
			a.Name, _ = attributedTextString(d.Title)
		}
		a.Headline = strings.TrimSpace(d.Subtitle)
		a.ProfileURL = d.NavigationURL
		if a.ProfileURL == "" && d.URN != "" {
			// navigationUrl is the vanity URL when present; the urn
			// field here is numeric, so only keep it as a last resort
			// identifier, never as a profile link.
			_ = d.URN
		}
		if len(d.Image) > 0 {
			a.Avatar = feedImageViewModelVector(d.Image)
		}
	}
	if a.ID == "" {
		a.ID = inc.CommenterProfileID
	}
	if a.ID == "" && inc.Commenter != nil {
		a.ID = urnTail(inc.Commenter.URN)
	}
	// Deliberately no fallback to the comment node's own urn: that is
	// the comment id, not the author. An empty ID renders as the bot
	// sender, which is wrong but visible; a comment-id ghost is worse.
	return a
}

// feedInlineComments resolves an update's highlighted comment refs to
// FeedComment values, oldest first. The update names them under
// "*highlightedComments" (or the non-star spelling), and each comment
// node is keyed in the page index by its fs_objectComment entity URN
// and/or its urn:li:comment URN.
func feedInlineComments(inc *feedIncluded, byURN map[string]*feedIncluded) []FeedComment {
	if inc == nil {
		return nil
	}
	refs := inc.HighlightedComments
	if len(refs) == 0 {
		refs = inc.HighlightedCommentsAlt
	}
	if len(refs) == 0 {
		return nil
	}
	out := make([]FeedComment, 0, len(refs))
	for _, ref := range refs {
		node := byURN[ref]
		if node == nil {
			// The ref may be the fs_objectComment spelling while the
			// node indexed under its urn:li:comment URN (or vice
			// versa). Both spellings name the same comment id pair;
			// try the alternate key forms before giving up.
			for _, alt := range commentRefAlternates(ref) {
				if altNode := byURN[alt]; altNode != nil {
					node = altNode
					break
				}
			}
		}
		if node == nil || !isFeedCommentType(node.Type) {
			continue
		}
		id := ""
		if node.EntityURN != nil && !node.EntityURN.IsEmpty() {
			id = node.EntityURN.String()
		} else if node.URNValue != "" {
			id = node.URNValue
		} else {
			id = ref
		}
		text, attrs := attributedTextString(node.CommentV2)
		parent := node.ParentCommentURN
		if parent == "" {
			parent = node.DashParentCommentURN
		}
		if parent == "" {
			parent = node.ParentCommentBackendURN
		}
		c := FeedComment{
			ID:        id,
			Author:    feedCommentAuthor(node),
			Text:      text,
			Attrs:     attrs,
			ParentID:  parent,
			Permalink: node.Permalink,
		}
		if node.CreatedTimeMS > 0 {
			c.Timestamp = time.UnixMilli(node.CreatedTimeMS).UTC()
		}
		if c.Text != "" || (c.Author != nil && c.Author.ID != "") {
			out = append(out, c)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].Timestamp.Equal(out[j].Timestamp) {
			return out[i].Timestamp.Before(out[j].Timestamp)
		}
		return commentIDLess(out[i].ID, out[j].ID)
	})
	return out
}

func isFeedCommentType(t string) bool {
	return strings.HasSuffix(t, ".Comment") || t == "com.linkedin.voyager.feed.Comment"
}

// commentRefAlternates yields the other URN spelling for a comment ref
// so the page index can be probed under either key.
func commentRefAlternates(ref string) []string {
	// fs_objectComment:(<cid>,activity:<aid>) ↔
	// comment:(activity:<aid>,<cid>) — the two live spellings.
	if strings.Contains(ref, "fs_objectComment:(") {
		inner := strings.TrimSuffix(strings.TrimPrefix(ref, "urn:li:fs_objectComment:("), ")")
		parts := strings.SplitN(inner, ",", 2)
		if len(parts) == 2 {
			return []string{"urn:li:comment:(" + parts[1] + "," + parts[0] + ")"}
		}
	}
	if strings.Contains(ref, "comment:(") {
		inner := strings.TrimSuffix(strings.TrimPrefix(ref, "urn:li:comment:("), ")")
		parts := strings.SplitN(inner, ",", 2)
		if len(parts) == 2 {
			return []string{"urn:li:fs_objectComment:(" + parts[1] + "," + parts[0] + ")"}
		}
	}
	return nil
}

func commentIDLess(a, b string) bool {
	na, nb := commentNumericID(a), commentNumericID(b)
	if na != "" && nb != "" && na != nb {
		return len(na) < len(nb) || (len(na) == len(nb) && na < nb)
	}
	return a < b
}

func commentNumericID(urnStr string) string {
	// First comma-separated component that is all digits.
	u := urnStr
	u = strings.TrimPrefix(u, "urn:li:fs_objectComment:")
	u = strings.TrimPrefix(u, "urn:li:comment:")
	u = strings.Trim(u, "()")
	for _, part := range strings.Split(u, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		allDigits := true
		for _, r := range part {
			if r < '0' || r > '9' {
				allDigits = false
				break
			}
		}
		if allDigits {
			return part
		}
	}
	return ""
}

// feedContentUnion returns the content union for an update:
// the inline "content" object when present, else the entity named by
// the "*content" pointer. A pointer target is often the component
// itself rather than a wrapper with a "content" key, so the node's
// own type is used as the union key in that case. Without this an
// update whose media only exists behind the pointer loses it.
func feedContentUnion(inc *feedIncluded, byURN map[string]*feedIncluded) json.RawMessage {
	if inc == nil {
		return nil
	}
	if len(inc.Content) > 0 && string(inc.Content) != "null" {
		return normalizeFeedContentComponent(inc.Content)
	}
	if inc.ContentRef == "" {
		return nil
	}
	node := byURN[inc.ContentRef]
	if node == nil {
		return nil
	}
	if len(node.Content) > 0 && string(node.Content) != "null" {
		return normalizeFeedContentComponent(node.Content)
	}
	if len(node.Raw) == 0 || node.Type == "" {
		return nil
	}
	synth, err := json.Marshal(map[string]json.RawMessage{node.Type: node.Raw})
	if err != nil {
		return nil
	}
	return synth
}

// normalizeFeedContentComponent rewrites a live inline component
// payload into the union-map shape feedMediaFromContent walks. Live
// chronFeed sends the component itself as the update's "content"
// ({"$type":"…ImageComponent","images":[…]} or
// {"$type":"…LinkedInVideoComponent","*videoPlayMetadata":"…"}), while
// the legacy shape is already a union ({"imageComponent":{…}}).
// Without this the component's own keys ($type, images, …) are walked
// as if they were union kinds and no media is ever found.
func normalizeFeedContentComponent(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return raw
	}
	typeRaw, ok := obj["$type"]
	if !ok {
		return raw // already a union map
	}
	var typeStr string
	if err := json.Unmarshal(typeRaw, &typeStr); err != nil || typeStr == "" {
		return raw
	}
	synth, err := json.Marshal(map[string]json.RawMessage{typeStr: raw})
	if err != nil {
		return raw
	}
	return synth
}

// feedMediaFromContent extracts media from an UpdateV2 content union.
// The union arrives either inline (content.<kind>) or as a "*content"
// pointer to its own included node.
func feedMediaFromContent(raw json.RawMessage, byURN map[string]*feedIncluded) []FeedMedia {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var union map[string]json.RawMessage
	if err := json.Unmarshal(raw, &union); err != nil {
		return nil
	}
	var out []FeedMedia
	// Sort the union keys: Go map order is randomized, and media order
	// decides the media-N part ids, so an unsorted walk makes part ids
	// vary between runs (and between a post's first delivery and its
	// retry).
	keys := make([]string, 0, len(union))
	for kind := range union {
		keys = append(keys, kind)
	}
	sort.Strings(keys)
	for _, kind := range keys {
		payload := union[kind]
		lk := strings.ToLower(kind)
		switch {
		case strings.Contains(lk, "image"):
			var ic struct {
				Images []struct {
					Attributes []struct {
						VectorImage *VectorImage `json:"vectorImage,omitempty"`
						DetailData  *struct {
							VectorImage *VectorImage `json:"vectorImage,omitempty"`
						} `json:"detailData,omitempty"`
					} `json:"attributes,omitempty"`
				} `json:"images,omitempty"`
			}
			if json.Unmarshal(payload, &ic) == nil {
				for _, img := range ic.Images {
					for _, attr := range img.Attributes {
						if attr.VectorImage != nil {
							out = append(out, FeedMedia{Kind: "image", Image: attr.VectorImage})
							break
						}
						if attr.DetailData != nil && attr.DetailData.VectorImage != nil {
							out = append(out, FeedMedia{Kind: "image", Image: attr.DetailData.VectorImage})
							break
						}
					}
				}
			}
		case strings.Contains(lk, "video"):
			var vc struct {
				Video                *VideoPlayMetadata `json:"video,omitempty"`
				VideoPlayMetadata    *VideoPlayMetadata `json:"videoPlayMetadata,omitempty"`
				VideoPlayMetadataRef string             `json:"*videoPlayMetadata,omitempty"`
			}
			decoded := json.Unmarshal(payload, &vc) == nil
			var video *VideoPlayMetadata
			switch {
			case decoded && vc.Video != nil:
				video = vc.Video
			case decoded && vc.VideoPlayMetadata != nil && len(vc.VideoPlayMetadata.ProgressiveStreams) > 0:
				video = vc.VideoPlayMetadata
			case decoded && vc.VideoPlayMetadataRef != "":
				// Live LinkedInVideoComponent points at a
				// digitalmediaAsset node whose Video field carries
				// the metadata. The page index keys that node by
				// its entityUrn; also try the bare asset URN.
				for _, key := range []string{vc.VideoPlayMetadataRef, "urn:li:digitalmediaAsset:" + vc.VideoPlayMetadataRef} {
					if node := byURN[key]; node != nil && node.Video != nil {
						video = node.Video
						break
					}
				}
			}
			if video != nil {
				out = append(out, FeedMedia{Kind: "video", Video: video})
			} else {
				var direct VideoPlayMetadata
				if json.Unmarshal(payload, &direct) == nil && len(direct.ProgressiveStreams) > 0 {
					v := direct
					out = append(out, FeedMedia{Kind: "video", Video: &v})
				}
			}
		case strings.Contains(lk, "article"):
			var ac struct {
				Title             string `json:"title,omitempty"`
				Category          string `json:"category,omitempty"`
				NavigationURL     string `json:"navigationUrl,omitempty"`
				NavigationContext *struct {
					ActionTarget string `json:"actionTarget,omitempty"`
				} `json:"navigationContext,omitempty"`
				Description *struct {
					Text string `json:"text,omitempty"`
				} `json:"description,omitempty"`
				Thumbnail *VectorImage `json:"thumbnail,omitempty"`
			}
			if json.Unmarshal(payload, &ac) == nil {
				// The article's target URL lives in navigationUrl
				// or the navigation action target; without it the
				// post renders with no way to reach the article.
				url := ac.NavigationURL
				if url == "" && ac.NavigationContext != nil {
					url = ac.NavigationContext.ActionTarget
				}
				title := ac.Title
				if title == "" && ac.Description != nil {
					title = ac.Description.Text
				}
				out = append(out, FeedMedia{
					Kind:  "article",
					Title: title,
					URL:   url,
					Image: ac.Thumbnail,
				})
			}
		case strings.Contains(lk, "external"):
			var ec struct {
				Title string `json:"title,omitempty"`
				URL   string `json:"url,omitempty"`
			}
			if json.Unmarshal(payload, &ec) == nil && (ec.URL != "" || ec.Title != "") {
				out = append(out, FeedMedia{Kind: "external", Title: ec.Title, URL: ec.URL})
			}
		}
	}
	return out
}

// feedPostTime returns the post time from the served creation time, or
// the reshare's time when the outer post carries none. Zero means "no
// timestamp": callers use it for ordering only, never as a 1970 time.
// The activity id is NOT decoded into a time — the shift guess was
// wrong (a 2026 id decodes to 1975), and a fabricated timestamp is
// worse than none.
func feedPostTime(createdAtMS int64, reshare *FeedPost) time.Time {
	if createdAtMS > 0 {
		t := time.UnixMilli(createdAtMS).UTC()
		if t.Year() >= 2020 && t.Year() <= 2035 {
			return t
		}
	}
	if reshare != nil {
		return reshare.Timestamp
	}
	return time.Time{}
}

// FeedKind selects which home-feed surface a page comes from. The
// two surfaces LinkedIn serves on /feed/updatesV2:
//
//   - FeedKindRecent ("chronFeed"): reverse-chronological posts from
//     followed people/companies.
//   - FeedKindForYou ("feed"): the algorithmic For You feed —
//     ranked, not chronological; the same post can resurface across
//     polls, so polling dedupes by post id (bridgev2 message ids)
//     rather than relying on activity-id order.
//
// The zero value is Recent, so existing callers keep their behaviour.
type FeedKind int

const (
	// FeedKindRecent is the chronological Following feed (q=chronFeed).
	FeedKindRecent FeedKind = iota
	// FeedKindForYou is the algorithmic feed (q=feed).
	FeedKindForYou
)

// QueryParam returns the updatesV2 q value for this kind.
func (k FeedKind) QueryParam() string {
	if k == FeedKindForYou {
		return "feed"
	}
	return "chronFeed"
}

// GetFeedPage fetches one chronFeed page (start offset, count).
// includingAds=false (production) hard-drops promoted updates.
func (c *Client) GetFeedPage(ctx context.Context, start, count string) (*FeedPage, error) {
	return c.getFeedPage(ctx, start, count, false)
}

// GetFeedPageKind fetches one page of the given feed kind. The
// ForYou surface is algorithmic: pages are not id-ordered, so callers
// must not assume a monotonic watermark across polls.
func (c *Client) GetFeedPageKind(ctx context.Context, kind FeedKind, start, count string) (*FeedPage, error) {
	return c.getFeedPageKind(ctx, kind, start, count, false)
}

func (c *Client) GetFeedPageKindIncludingAds(ctx context.Context, kind FeedKind, start, count string) (*FeedPage, error) {
	return c.getFeedPageKind(ctx, kind, start, count, true)
}

// GetFeedPageIncludingAds is the probe variant: promoted updates are
// kept and flagged, for chronology/ad diagnostics only.
func (c *Client) GetFeedPageIncludingAds(ctx context.Context, start, count string) (*FeedPage, error) {
	return c.getFeedPage(ctx, start, count, true)
}

// FetchFeedPageRaw returns one chronFeed page's raw JSON body. It is
// exported for the diagnostic probe, which needs the live payload shape
// (served timestamps, attribute kinds, counts) rather than the parsed
// projection.
func (c *Client) FetchFeedPageRaw(ctx context.Context, start, count string) (json.RawMessage, error) {
	return c.fetchFeedPageRaw(ctx, start, count)
}

func (c *Client) fetchFeedPageRaw(ctx context.Context, start, count string) (json.RawMessage, error) {
	return c.fetchFeedPageRawKind(ctx, FeedKindRecent, start, count)
}

// FetchFeedPageRawKind returns one page's raw JSON body for the given
// feed kind (diagnostic probe).
func (c *Client) FetchFeedPageRawKind(ctx context.Context, kind FeedKind, start, count string) (json.RawMessage, error) {
	return c.fetchFeedPageRawKind(ctx, kind, start, count)
}

func (c *Client) fetchFeedPageRawKind(ctx context.Context, kind FeedKind, start, count string) (json.RawMessage, error) {
	if c == nil {
		return nil, ErrClientIsNil
	}
	if start == "" {
		start = "0"
	}
	if count == "" {
		count = "10"
	}
	zerolog.Ctx(ctx).Debug().
		Str("q", kind.QueryParam()).Str("start", start).Str("count", count).
		Msg("Getting feed page")
	var raw json.RawMessage
	_, err := c.newAuthedRequest(http.MethodGet, linkedInVoyagerFeedUpdatesV2URL).
		WithQueryParam("q", kind.QueryParam()).
		WithQueryParam("start", start).
		WithQueryParam("count", count).
		WithCSRF().
		WithXLIHeaders().
		WithHeader("accept", contentTypeJSONLinkedInNormalized).
		WithNoRetry().
		Do(ctx, &raw)
	return raw, err
}

func (c *Client) getFeedPage(ctx context.Context, start, count string, includingAds bool) (*FeedPage, error) {
	return c.getFeedPageKind(ctx, FeedKindRecent, start, count, includingAds)
}

func (c *Client) getFeedPageKind(ctx context.Context, kind FeedKind, start, count string, includingAds bool) (*FeedPage, error) {
	raw, err := c.fetchFeedPageRawKind(ctx, kind, start, count)
	if err != nil {
		return nil, err
	}
	page, err := parseFeedPage(raw, includingAds)
	if err != nil {
		return nil, err
	}
	// NextStart fallback: only when the page came back FULL and the
	// response carried no paging metadata at all. A short page means
	// the feed is exhausted, and when paging metadata said so
	// explicitly, inferring an offset would spend another request.
	// Apply the same default the fetch used for an empty count, or a
	// caller passing "" gets a full page with no continuation.
	effCount := count
	if effCount == "" {
		effCount = "10"
	}
	if page.NextStart == "" && !page.PagingKnown {
		if want, cerr := strconv.Atoi(effCount); cerr == nil && want > 0 && page.RawCount >= want {
			startN, _ := strconv.Atoi(start)
			page.NextStart = strconv.Itoa(startN + page.RawCount)
		}
	}
	zerolog.Ctx(ctx).Debug().
		Int("posts", len(page.Posts)).Int("raw", page.RawCount).
		Str("next_start", page.NextStart).
		Msg("Got chronFeed page")
	return page, nil
}

// FeedPageTimeOf is a small helper for probes/tests: the served
// timestamp of a post, or the derived fallback.
func FeedPageTimeOf(p *FeedPost) jsontime.UnixMilli {
	if p == nil {
		return jsontime.UnixMilli{}
	}
	return jsontime.UnixMilli{Time: p.Timestamp}
}
