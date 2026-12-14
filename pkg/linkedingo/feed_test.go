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
	"encoding/json"
	"testing"
	"time"
)

// Synthetic chronFeed page in the normalized envelope shape: two
// organic posts (one text+image, one reshare), one promoted update,
// plus decoration noise. Built programmatically so the nested JSON
// stays balanced.
func feedFixture() []byte {
	mkMiniProfile := func(id, first, last, slug string) map[string]any {
		return map[string]any{
			"$type":            "com.linkedin.voyager.identity.shared.MiniProfile",
			"entityUrn":        "urn:li:fs_miniProfile:" + id,
			"firstName":        first,
			"lastName":         last,
			"occupation":       "Engineer",
			"publicIdentifier": slug,
		}
	}
	mkUpdate := func(activity, actorRef, text string, extra map[string]any) map[string]any {
		u := map[string]any{
			"$type":          "com.linkedin.voyager.feed.UpdateV2",
			"entityUrn":      "urn:li:fs_update:(urn:li:activity:" + activity + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
			"updateMetadata": map[string]any{"urn": "urn:li:activity:" + activity},
			"*actor":         actorRef,
			"commentary": map[string]any{
				"text": map[string]any{"text": text},
			},
		}
		for k, v := range extra {
			u[k] = v
		}
		return u
	}

	a1 := "7489213448686600101"
	a2 := "7489213448686600102"
	a3 := "7489213448686600103" // reshared original
	aAds := "7489213448686600104"

	included := []any{
		mkMiniProfile("111", "Jane", "Doe", "janedoe"),
		mkMiniProfile("222", "Bob", "Smith", "bobsmith"),
		mkUpdate(a1, "urn:li:fs_miniProfile:111", "Hello feed", map[string]any{
			"content": map[string]any{
				"imageComponent": map[string]any{
					"images": []any{
						map[string]any{
							"attributes": []any{
								map[string]any{
									"detailData": map[string]any{
										"vectorImage": map[string]any{
											"rootUrl":   "https://media.licdn.com/dms/image/v2/D1/photo",
											"artifacts": []any{map[string]any{"width": 800, "height": 600, "fileIdentifyingUrlPathSegment": "/large"}},
										},
									},
								},
							},
						},
					},
				},
			},
		}),
		mkUpdate(a2, "urn:li:fs_miniProfile:222", "Sharing this", map[string]any{
			"*resharedUpdate": "urn:li:fs_update:(urn:li:activity:" + a3 + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
		}),
		mkUpdate(a3, "urn:li:fs_miniProfile:111", "Original post body", map[string]any{}),
		mkUpdate(aAds, "urn:li:fs_miniProfile:111", "Buy things", map[string]any{
			"sponsoredTracking": map[string]any{"campaignId": "x"},
		}),
		map[string]any{
			"$type":       "com.linkedin.voyager.feed.SocialActivityCounts",
			"urn":         "urn:li:ugcPost:7489213448686600101",
			"numLikes":    5,
			"numComments": 2,
			"numShares":   1,
		},
	}
	doc := map[string]any{
		"data": map[string]any{
			"elements": []string{
				"urn:li:fs_update:(urn:li:activity:" + a1 + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
				"urn:li:fs_update:(urn:li:activity:" + a2 + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
				"urn:li:fs_update:(urn:li:activity:" + aAds + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
			},
			"paging": map[string]any{"start": 0, "count": 3, "total": 30},
		},
		"included": included,
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return raw
}

func TestParseFeedPageLiveChronFeedShape(t *testing.T) {
	// Captured live chronFeed shapes (2026-12-14): the update embeds
	// the actor (actor.urn is the NUMERIC member id; the opaque
	// fs_miniProfile tail rides on the name TextAttribute), media
	// arrives as an inline component (content is the component, not a
	// union wrapper), video metadata sits behind a
	// *videoPlayMetadata pointer to a digitalmediaAsset node, and
	// highlighted comments are referenced from the update and keyed
	// by fs_objectComment entity URNs.
	activity := "7538154587145433091"
	shareActivity := "7538146925301338113"
	comment1 := "7538154544116187136"
	comment2 := "7538154906717962241"
	asset := "urn:li:digitalmediaAsset:D4E10AQEhUtQY8JQ51A"
	doc := map[string]any{
		"data": map[string]any{
			"elements": []string{"urn:li:fs_update:(urn:li:activity:" + activity + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)"},
			"paging":   map[string]any{"start": 0, "count": 1, "total": 1},
		},
		"included": []any{
			map[string]any{
				"$type":          "com.linkedin.voyager.feed.UpdateV2",
				"entityUrn":      "urn:li:fs_update:(urn:li:activity:" + activity + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
				"updateMetadata": map[string]any{"urn": "urn:li:activity:" + activity},
				"actor": map[string]any{
					"urn": "urn:li:member:93808838",
					"name": map[string]any{
						"text": "Jon Regueiro Martin",
						"attributes": []any{map[string]any{
							"*miniProfile": "urn:li:fs_miniProfile:ACoAAAWXaMYBSBIoHNzzPvtkEB9M0kOSdidLcQA",
							"start":        0, "length": 19, "type": "PROFILE_FULLNAME",
							"$type": "com.linkedin.voyager.common.TextAttribute",
						}},
					},
					"image": map[string]any{
						"$type": "com.linkedin.voyager.common.ImageViewModel",
						"attributes": []any{map[string]any{
							"sourceType":   "PROFILE_PICTURE",
							"*miniProfile": "urn:li:fs_miniProfile:ACoAAAWXaMYBSBIoHNzzPvtkEB9M0kOSdidLcQA",
							"vectorImage": map[string]any{
								"rootUrl":   "https://media.licdn.com/dms/image/v2/ABC/avatar-",
								"artifacts": []any{map[string]any{"width": 800, "height": 800, "fileIdentifyingUrlPathSegment": "/large"}},
							},
						}},
					},
				},
				"*highlightedComments": []string{
					"urn:li:fs_objectComment:(" + comment2 + ",activity:" + shareActivity + ")",
					"urn:li:fs_objectComment:(" + comment1 + ",activity:" + shareActivity + ")",
				},
				"commentary": map[string]any{"text": map[string]any{"text": "Excited to share"}},
				"content": map[string]any{
					"$type": "com.linkedin.voyager.feed.render.ImageComponent",
					"images": []any{map[string]any{
						"$type": "com.linkedin.voyager.common.ImageViewModel",
						"attributes": []any{map[string]any{
							"$type":      "com.linkedin.voyager.common.ImageAttribute",
							"sourceType": "VECTOR",
							"vectorImage": map[string]any{
								"rootUrl":   "https://media.licdn.com/dms/image/v2/XYZ/feedshare-",
								"artifacts": []any{map[string]any{"width": 1280, "height": 1536, "fileIdentifyingUrlPathSegment": "/large"}},
							},
						}},
					}},
				},
			},
			map[string]any{
				"$type":       "com.linkedin.voyager.feed.Comment",
				"entityUrn":   "urn:li:fs_objectComment:(" + comment1 + ",activity:" + shareActivity + ")",
				"urn":         "urn:li:comment:(activity:" + shareActivity + "," + comment1 + ")",
				"createdTime": 1797236181000,
				"commentV2": map[string]any{
					"text": "Jean-Baptiste Kempf <3",
					"attributes": []any{map[string]any{
						"*miniProfile": "urn:li:fs_miniProfile:ACoAAADYxd4BC7QPsVcSSXPEv3d0hWCp2ARHz7w",
						"start":        0, "length": 19, "type": "PROFILE_MENTION",
						"$type": "com.linkedin.voyager.common.TextAttribute",
					}},
				},
				"commenterForDashConversion": map[string]any{
					"commenterProfileId": "ACoAAADYxd4BC7QPsVcSSXPEv3d0hWCp2ARHz7w",
					"urn":                "urn:li:member:14206430",
					"title":              map[string]any{"text": "Jean-Baptiste Kempf"},
					"subtitle":           "Kyber",
					"navigationUrl":      "https://www.linkedin.com/in/jbkempf",
				},
			},
			map[string]any{
				"$type":                "com.linkedin.voyager.feed.Comment",
				"entityUrn":            "urn:li:fs_objectComment:(" + comment2 + ",activity:" + shareActivity + ")",
				"urn":                  "urn:li:comment:(activity:" + shareActivity + "," + comment2 + ")",
				"dashParentCommentUrn": "urn:li:fsd_comment:(" + comment1 + ",urn:li:activity:" + shareActivity + ")",
				"parentCommentUrn":     "urn:li:comment:(activity:" + shareActivity + "," + comment1 + ")",
				"createdTime":          1797236181908,
				"commentV2":            map[string]any{"text": "author reply"},
				"commenterForDashConversion": map[string]any{
					"commenterProfileId": "ACoAAAWXaMYBSBIoHNzzPvtkEB9M0kOSdidLcQA",
					"title":              map[string]any{"text": "Jon Regueiro Martin"},
				},
			},
			map[string]any{
				"$type":     "com.linkedin.videocontent.VideoPlayMetadata",
				"entityUrn": asset,
				"urn":       asset,
				"video": map[string]any{
					"progressiveStreams": []any{map[string]any{
						"mediaType": "video/mp4", "width": 1080, "height": 1080, "size": 25941836,
						"streamingLocations": []any{map[string]any{"url": "https://dms.licdn.com/playlist/vid/v2/ABC/video.mp4"}},
					}},
				},
			},
		},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	page, err := parseFeedPage(raw, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Posts) != 1 {
		t.Fatalf("posts = %d, want 1", len(page.Posts))
	}
	post := page.Posts[0]
	// Author identity: opaque miniProfile tail, NOT the numeric member id.
	if post.Author == nil || post.Author.ID != "ACoAAAWXaMYBSBIoHNzzPvtkEB9M0kOSdidLcQA" {
		t.Fatalf("author = %+v, want opaque miniProfile id", post.Author)
	}
	if post.Author.Avatar == nil {
		t.Fatal("author avatar missing from embedded actor image")
	}
	// Inline ImageComponent must yield image media.
	if len(post.Media) != 1 || post.Media[0].Kind != "image" || post.Media[0].Image == nil {
		t.Fatalf("media = %+v, want one image", post.Media)
	}
	// Highlighted comments: both, oldest first, parent preserved.
	if len(post.InlineComments) != 2 {
		t.Fatalf("inline comments = %d, want 2: %+v", len(post.InlineComments), post.InlineComments)
	}
	if !post.InlineComments[0].Timestamp.Before(post.InlineComments[1].Timestamp) {
		t.Fatalf("comments not oldest-first: %+v", post.InlineComments)
	}
	if post.InlineComments[0].Author == nil || post.InlineComments[0].Author.ID != "ACoAAADYxd4BC7QPsVcSSXPEv3d0hWCp2ARHz7w" {
		t.Fatalf("comment[0] author = %+v", post.InlineComments[0].Author)
	}
	if post.InlineComments[1].ParentID == "" {
		t.Fatal("nested comment lost its parent pointer")
	}
	// Video pointer resolution (direct helper, same byURN the parser builds).
	// Exercised via a second tiny page below.
	_ = asset
}

func TestParseFeedPageLiveVideoComponent(t *testing.T) {
	activity := "7538153118270869505"
	asset := "urn:li:digitalmediaAsset:D4E10AQEhUtQY8JQ51A"
	doc := map[string]any{
		"data": map[string]any{
			"elements": []string{"urn:li:fs_update:(urn:li:activity:" + activity + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)"},
			"paging":   map[string]any{"start": 0, "count": 1, "total": 1},
		},
		"included": []any{
			map[string]any{
				"$type":          "com.linkedin.voyager.feed.UpdateV2",
				"entityUrn":      "urn:li:fs_update:(urn:li:activity:" + activity + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
				"updateMetadata": map[string]any{"urn": "urn:li:activity:" + activity},
				"actor": map[string]any{
					"urn": "urn:li:member:589395408",
					"name": map[string]any{
						"text": "Momchil Binev",
						"attributes": []any{map[string]any{
							"*miniProfile": "urn:li:fs_miniProfile:ACoAACMhddABo7nIJ_FmHpVksoBBf9EzV-mgFxE",
							"start":        0, "length": 13, "type": "PROFILE_FULLNAME",
						}},
					},
				},
				"commentary": map[string]any{"text": map[string]any{"text": "Watch this"}},
				"content": map[string]any{
					"$type":              "com.linkedin.voyager.feed.render.LinkedInVideoComponent",
					"*videoPlayMetadata": asset,
				},
			},
			map[string]any{
				"$type":     "com.linkedin.videocontent.VideoPlayMetadata",
				"entityUrn": asset,
				"video": map[string]any{
					"progressiveStreams": []any{map[string]any{
						"mediaType": "video/mp4", "width": 1080, "height": 1080, "size": 25941836,
						"streamingLocations": []any{map[string]any{"url": "https://dms.licdn.com/playlist/vid/v2/ABC/video.mp4"}},
					}},
				},
			},
		},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	page, err := parseFeedPage(raw, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Posts) != 1 {
		t.Fatalf("posts = %d, want 1", len(page.Posts))
	}
	post := page.Posts[0]
	if len(post.Media) != 1 || post.Media[0].Kind != "video" || post.Media[0].Video == nil || len(post.Media[0].Video.ProgressiveStreams) == 0 {
		t.Fatalf("media = %+v, want one video with streams", post.Media)
	}
}

func TestParseFeedPageDropsPromoted(t *testing.T) {
	page, err := parseFeedPage(feedFixture(), false)
	if err != nil {
		t.Fatal(err)
	}
	if page.RawCount != 3 {
		t.Fatalf("raw count = %d, want 3", page.RawCount)
	}
	if len(page.Posts) != 2 {
		t.Fatalf("posts = %d, want 2 (promoted dropped): %+v", len(page.Posts), page.Posts)
	}
	if page.NextStart != "3" {
		t.Fatalf("next start = %q, want 3", page.NextStart)
	}
}

func TestParseFeedPageIncludingAdsKeepsPromotedFlagged(t *testing.T) {
	page, err := parseFeedPage(feedFixture(), true)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Posts) != 3 {
		t.Fatalf("posts = %d, want 3", len(page.Posts))
	}
	found := false
	for _, p := range page.Posts {
		if p.Promoted {
			found = true
			if p.PromotedMarker == "" {
				t.Fatal("promoted post without marker")
			}
		}
	}
	if !found {
		t.Fatal("no promoted post flagged")
	}
}

func TestParseFeedPageReshareAndMedia(t *testing.T) {
	page, err := parseFeedPage(feedFixture(), false)
	if err != nil {
		t.Fatal(err)
	}
	var withImage, withReshare *FeedPost
	for _, p := range page.Posts {
		if p.Author != nil && p.Author.Name == "Jane Doe" && len(p.Media) > 0 {
			withImage = p
		}
		if p.Reshare != nil {
			withReshare = p
		}
	}
	if withImage == nil {
		t.Fatalf("image post not found: %+v", page.Posts)
	}
	if len(withImage.Media) != 1 || withImage.Media[0].Kind != "image" || withImage.Media[0].Image == nil {
		t.Fatalf("media = %+v", withImage.Media)
	}
	if withImage.Likes != 5 || withImage.Comments != 2 || withImage.Shares != 1 {
		t.Fatalf("counts = likes %d comments %d shares %d", withImage.Likes, withImage.Comments, withImage.Shares)
	}
	if withImage.Author.PublicIdentifier != "janedoe" {
		t.Fatalf("author slug = %q", withImage.Author.PublicIdentifier)
	}
	if withReshare == nil {
		t.Fatal("reshare post not found")
	}
	if withReshare.Reshare.Text != "Original post body" {
		t.Fatalf("reshare text = %q", withReshare.Reshare.Text)
	}
	if withReshare.EffectiveText() != "Original post body" {
		t.Fatalf("effective text = %q", withReshare.EffectiveText())
	}
	if withReshare.EffectiveAuthor() == nil || withReshare.EffectiveAuthor().Name != "Jane Doe" {
		t.Fatalf("effective author = %+v", withReshare.EffectiveAuthor())
	}
}

func TestCompareFeedIDs(t *testing.T) {
	a := "urn:li:activity:7489213448686600101"
	b := "urn:li:activity:7489213448686600102"
	if CompareFeedIDs(a, b) >= 0 {
		t.Fatal("101 should sort before 102")
	}
	if CompareFeedIDs(b, a) <= 0 {
		t.Fatal("102 should sort after 101")
	}
	if CompareFeedIDs(a, a) != 0 {
		t.Fatal("equal ids should compare 0")
	}
}

// opaqueFixture mirrors real member id shapes: profile URNs end in
// opaque ids, not numbers. The parser's author id must survive that
// (ghosts, blocked_users, and IsFromMe all key off the same id space).
const opaqueMemberID = "ACoAAB3xYzQB1234567890abcdef"

func opaqueFeedFixture() []byte {
	const (
		a1 = "7489213448686600201"
		a2 = "7489213448686600202"
	)
	imageComponentURN := "urn:li:fs_imageComponent:(urn:li:activity:" + a2 + ",IMAGE)"
	included := []any{
		map[string]any{
			"$type":            "com.linkedin.voyager.identity.shared.MiniProfile",
			"entityUrn":        "urn:li:fsd_profile:" + opaqueMemberID,
			"firstName":        "Opaque",
			"lastName":         "Member",
			"publicIdentifier": "opaque-member",
		},
		map[string]any{
			"$type":          "com.linkedin.voyager.feed.UpdateV2",
			"entityUrn":      "urn:li:fs_update:(urn:li:activity:" + a1 + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
			"updateMetadata": map[string]any{"urn": "urn:li:activity:" + a1},
			"*actor":         "urn:li:fsd_profile:" + opaqueMemberID,
			"commentary":     map[string]any{"text": map[string]any{"text": "Read this"}},
			"content": map[string]any{
				"articleComponent": map[string]any{
					"title": "A good article",
					"navigationContext": map[string]any{
						"actionTarget": "https://example.com/article?x=1",
					},
					"thumbnail": map[string]any{
						"rootUrl":   "https://media.licdn.com/dms/image/article",
						"artifacts": []any{map[string]any{"width": 100, "height": 100, "fileIdentifyingUrlPathSegment": "/thumb"}},
					},
				},
			},
		},
		// Media that exists only behind a "*content" pointer.
		map[string]any{
			"$type":          "com.linkedin.voyager.feed.UpdateV2",
			"entityUrn":      "urn:li:fs_update:(urn:li:activity:" + a2 + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
			"updateMetadata": map[string]any{"urn": "urn:li:activity:" + a2},
			"*actor":         "urn:li:fsd_profile:" + opaqueMemberID,
			"commentary":     map[string]any{"text": map[string]any{"text": "Pointer media"}},
			"*content":       imageComponentURN,
		},
		map[string]any{
			"$type":     "com.linkedin.voyager.feed.render.ImageComponent",
			"entityUrn": imageComponentURN,
			"images": []any{
				map[string]any{
					"attributes": []any{
						map[string]any{
							"detailData": map[string]any{
								"vectorImage": map[string]any{
									"rootUrl":   "https://media.licdn.com/dms/image/pointer",
									"artifacts": []any{map[string]any{"width": 640, "height": 480, "fileIdentifyingUrlPathSegment": "/large"}},
								},
							},
						},
					},
				},
			},
		},
	}
	doc := map[string]any{
		"data": map[string]any{
			"elements": []string{
				"urn:li:fs_update:(urn:li:activity:" + a1 + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
				"urn:li:fs_update:(urn:li:activity:" + a2 + ",COM.LINKEDIN.FEED.REGULAR_UPDATE)",
			},
			"paging": map[string]any{"start": 0, "count": 2, "total": 20},
		},
		"included": included,
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return raw
}

func TestParseFeedPageOpaqueAuthorID(t *testing.T) {
	page, err := parseFeedPage(opaqueFeedFixture(), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Posts) != 2 {
		t.Fatalf("posts = %d, want 2", len(page.Posts))
	}
	for _, post := range page.Posts {
		if post.Author == nil {
			t.Fatalf("post %s has no author", post.ID)
		}
		// An opaque profile id must survive as the author id; a
		// numeric-only extraction would leave this empty and break
		// ghost, blocklist, and IsFromMe handling.
		if post.Author.ID != opaqueMemberID {
			t.Fatalf("author id = %q, want %q", post.Author.ID, opaqueMemberID)
		}
	}
}

func TestParseFeedPageArticleURL(t *testing.T) {
	page, err := parseFeedPage(opaqueFeedFixture(), false)
	if err != nil {
		t.Fatal(err)
	}
	var article *FeedPost
	for _, post := range page.Posts {
		if len(post.Media) > 0 && post.Media[0].Kind == "article" {
			article = post
		}
	}
	if article == nil {
		t.Fatal("article post not found")
	}
	m := article.Media[0]
	if m.URL != "https://example.com/article?x=1" {
		t.Fatalf("article url = %q, want the navigation target", m.URL)
	}
	if m.Title != "A good article" {
		t.Fatalf("article title = %q", m.Title)
	}
	if m.Image == nil {
		t.Fatal("article thumbnail missing")
	}
}

func TestParseFeedPageContentPointerMedia(t *testing.T) {
	page, err := parseFeedPage(opaqueFeedFixture(), false)
	if err != nil {
		t.Fatal(err)
	}
	var pointer *FeedPost
	for _, post := range page.Posts {
		if post.Text == "Pointer media" {
			pointer = post
		}
	}
	if pointer == nil {
		t.Fatal("pointer-media post not found")
	}
	if len(pointer.Media) != 1 || pointer.Media[0].Kind != "image" || pointer.Media[0].Image == nil {
		t.Fatalf("media = %+v, want one image resolved from *content", pointer.Media)
	}
}

func TestURNHelpers(t *testing.T) {
	if got := urnTail("urn:li:fsd_profile:" + opaqueMemberID); got != opaqueMemberID {
		t.Fatalf("urnTail opaque = %q", got)
	}
	if got := urnNumeric("urn:li:activity:7489213448686600101"); got != "7489213448686600101" {
		t.Fatalf("urnNumeric activity = %q", got)
	}
	// Numeric extraction must refuse an opaque tail (that is the bug
	// the author-id fix exists to avoid).
	if got := urnNumeric("urn:li:fsd_profile:" + opaqueMemberID); got != "" {
		t.Fatalf("urnNumeric opaque = %q, want empty", got)
	}
	if got := urnTail("urn:li:activity:7489213448686600101"); got != "7489213448686600101" {
		t.Fatalf("urnTail activity = %q", got)
	}
}

func TestEffectivePostWalksFullReshareChain(t *testing.T) {
	// C reshares B reshares A: the displayed content and the displayed
	// author must both resolve to A, or the room shows B's text under
	// A's name (and filters miss B's words entirely).
	a := &FeedPost{ID: "urn:li:activity:1", Text: "A body", Author: &FeedAuthor{ID: "authorA"}}
	b := &FeedPost{ID: "urn:li:activity:2", Text: "B commentary", Author: &FeedAuthor{ID: "authorB"}, Reshare: a}
	c := &FeedPost{ID: "urn:li:activity:3", Text: "C commentary", Author: &FeedAuthor{ID: "authorC"}, Reshare: b}

	if got := c.EffectivePost(); got != a {
		t.Fatalf("effective post = %v, want the deepest reshare", got)
	}
	if got := c.EffectiveText(); got != "A body" {
		t.Fatalf("effective text = %q, want A body", got)
	}
	if got := c.EffectiveAuthor(); got == nil || got.ID != "authorA" {
		t.Fatalf("effective author = %+v, want authorA", got)
	}
	// A plain post is its own effective post.
	if got := a.EffectivePost(); got != a {
		t.Fatalf("plain post effective post = %v, want itself", got)
	}
}

func TestParseFeedPageKeepsPagingWithoutRefs(t *testing.T) {
	// Paging metadata is present, but the included array is empty (every
	// update was shaped unexpectedly). The page still knows where the
	// next one starts, and dropping that continuation would end scroll
	// history at a page whose updates simply failed to parse.
	raw := []byte(`{
		"data": {
			"*elements": ["urn:li:fsd_update:1"],
			"paging": {"start": 0, "count": 10, "total": 40}
		},
		"included": []
	}`)
	page, err := parseFeedPage(raw, false)
	if err != nil {
		t.Fatal(err)
	}
	if !page.PagingKnown {
		t.Fatal("paging metadata should be recorded as known")
	}
	if page.NextStart != "10" {
		t.Fatalf("next start = %q, want 10 from paging arithmetic", page.NextStart)
	}
}

func TestParseFeedPageExplicitExhaustion(t *testing.T) {
	// With paging metadata and start+count >= total, the feed is done:
	// NextStart must stay empty so getFeedPage does not infer another
	// page and spend a request.
	raw := []byte(`{
		"data": {
			"*elements": ["urn:li:fsd_update:1"],
			"paging": {"start": 0, "count": 10, "total": 10}
		},
		"included": []
	}`)
	page, err := parseFeedPage(raw, false)
	if err != nil {
		t.Fatal(err)
	}
	if page.NextStart != "" {
		t.Fatalf("next start = %q, want empty at explicit exhaustion", page.NextStart)
	}
}

func TestParseFeedPagePagingWithoutTotal(t *testing.T) {
	// Paging metadata present but no total: a FULL page must still offer
	// a continuation (getFeedPage stops at the first short page), rather
	// than reading a missing total as "exhausted".
	raw := []byte(`{
		"data": {
			"*elements": ["urn:li:fsd_update:1"],
			"paging": {"start": 0, "count": 2}
		},
		"included": []
	}`)
	page, err := parseFeedPage(raw, false)
	if err != nil {
		t.Fatal(err)
	}
	if page.RawCount != 1 {
		t.Fatalf("raw count = %d, want 1", page.RawCount)
	}
	// One ref in a page that declares count=2 is a SHORT page, so no
	// continuation is offered.
	if page.NextStart != "" {
		t.Fatalf("next start = %q, want empty for a short page", page.NextStart)
	}
}

func TestParseFeedPagePagingWithoutTotalFullPage(t *testing.T) {
	// No total, and the page came back full: offer the continuation so
	// the fetcher can ask for the next page and stop at the first short
	// one.
	raw := []byte(`{
		"data": {
			"*elements": ["urn:li:fsd_update:1", "urn:li:fsd_update:2"],
			"paging": {"start": 0, "count": 2}
		},
		"included": []
	}`)
	page, err := parseFeedPage(raw, false)
	if err != nil {
		t.Fatal(err)
	}
	if page.RawCount != 2 {
		t.Fatalf("raw count = %d, want 2", page.RawCount)
	}
	if page.NextStart != "2" {
		t.Fatalf("next start = %q, want 2 for a full page with no total", page.NextStart)
	}
}

func TestURNNumericWrappedActivity(t *testing.T) {
	// A payload variant without updateMetadata falls back to the
	// fs_update entity URN, whose activity id sits in the middle. It
	// must still yield a numeric core, or CompareFeedIDs degrades to a
	// string compare that sorts it above every activity id and poisons
	// the watermark.
	cases := map[string]string{
		"urn:li:activity:748921344868660101":                                                     "748921344868660101",
		"urn:li:fs_update:(urn:li:activity:748921344868660101,COM.LINKEDIN.FEED.REGULAR_UPDATE)": "748921344868660101",
		"urn:li:fsd_update:(urn:li:activity:748921344868660101,FLAGS)":                           "748921344868660101",
		"urn:li:fs_update:no-activity":                                                           "",
		"":                                                                                       "",
	}
	for in, want := range cases {
		if got := FeedIDNumeric(in); got != want {
			t.Fatalf("FeedIDNumeric(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFeedPostTime(t *testing.T) {
	want := time.Date(2026, 8, 1, 7, 0, 29, 0, time.UTC)
	if got := feedPostTime(want.UnixMilli(), nil); !got.Equal(want) {
		t.Fatalf("served time decoded to %v, want %v", got, want)
	}
	// Implausible or missing values yield no time rather than a wrong one.
	for _, ms := range []int64{0, -5, 1_000, 99_999_999_999_999} {
		if got := feedPostTime(ms, nil); !got.IsZero() {
			t.Errorf("createdAt=%d decoded to %v, want zero time", ms, got)
		}
	}
	// A reshare's time is the fallback when the outer post has none.
	re := &FeedPost{Timestamp: want}
	if got := feedPostTime(0, re); !got.Equal(want) {
		t.Errorf("reshare fallback = %v, want %v", got, want)
	}
}

func TestCompareFeedIDsLengthsAndJunk(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"urn:li:activity:748921344868660101", "urn:li:activity:748921344868660100", 1},
		{"urn:li:activity:99", "urn:li:activity:748921344868660101", -1},
		{"urn:li:activity:1000", "urn:li:activity:999", 1},
		{"", "", 0},
		{"urn:li:activity:1", "", 1},
	}
	for _, c := range cases {
		got := CompareFeedIDs(c.a, c.b)
		if (got > 0) != (c.want > 0) || (got < 0) != (c.want < 0) {
			t.Errorf("CompareFeedIDs(%q,%q) = %d, want sign %d", c.a, c.b, got, c.want)
		}
	}
}

func TestParseFeedPageCanonicalizesWrappedActivityID(t *testing.T) {
	// The same activity arriving as urn:li:activity:123 and as
	// urn:li:fs_update:(urn:li:activity:123,FLAGS) must produce ONE
	// post id, or delivery double-sends.
	act := func() string {
		return `{"$type":"com.linkedin.voyager.feed.Update","entityUrn":"urn:li:activity:123","updateMetadata":{"urn":"urn:li:activity:123"},"actor":{"urn":"urn:li:member:9","name":{"text":"N","textAttributes":[]}}}`
	}
	wrapped := func() string {
		return `{"$type":"com.linkedin.voyager.feed.Update","entityUrn":"urn:li:fs_update:(urn:li:activity:123,bytes)","actor":{"urn":"urn:li:member:9","name":{"text":"N","textAttributes":[]}}}`
	}
	_ = act
	page := `{"data":{"*elements":["urn:li:activity:123","urn:li:fs_update:(urn:li:activity:123,bytes)"]},"included":[` + act() + `,` + wrapped() + `]}`
	parsed, err := parseFeedPage([]byte(page), false)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	seen := map[string]int{}
	for _, p := range parsed.Posts {
		seen[p.ID]++
	}
	if seen["urn:li:activity:123"] == 0 {
		t.Fatalf("canonical id missing; got %v", seen)
	}
	for id, n := range seen {
		if n > 1 {
			t.Fatalf("id %s delivered %d times", id, n)
		}
	}
}

func TestTextAttributeClassification(t *testing.T) {
	// Decorative/known-unrendered kinds must be marked ignorable so
	// they do not log as "unhandled" on every post; a genuinely new
	// kind must stay loud. Every TextAttribute records its type name
	// for diagnostics either way.
	cases := []struct {
		typ       string
		ignorable bool
	}{
		{"SYSTEM_IMAGE", true},
		{"ART_DECO_ICON", true},
		{"HASHTAG", true},
		{"COMPANY_NAME", true},
		{"SOMETHING_NEW", false},
		{"BOLD", false},
		// A link kind without a URL cannot become a hyperlink; it must
		// not warn as an unknown kind.
		{"TEXT_LINK", true},
	}
	for _, tc := range cases {
		var attr Attribute
		raw := `{"start":0,"length":3,"type":"` + tc.typ + `"}`
		if err := json.Unmarshal([]byte(raw), &attr); err != nil {
			t.Fatalf("%s: unmarshal: %v", tc.typ, err)
		}
		if attr.AttributeKind.Ignorable != tc.ignorable {
			t.Fatalf("%s: Ignorable = %v, want %v", tc.typ, attr.AttributeKind.Ignorable, tc.ignorable)
		}
		want := "textattr:" + tc.typ
		found := false
		for _, k := range attr.AttributeKind.RawKeys {
			if k == want {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s: RawKeys = %v, want %q", tc.typ, attr.AttributeKind.RawKeys, want)
		}
	}
}
