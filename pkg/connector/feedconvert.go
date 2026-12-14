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

// Feed post conversion: linkedingo.FeedPost → bridgev2.ConvertedMessage.
//
// Rendering follows the other feed forks:
//   - (profile) (link) short last line on the first text part (plain
//     Body keeps full URLs; FormattedBody gets the short anchors).
//   - Reshares show the original's author/text/media, with an outer
//     commentary quote when present and a "Forwarded by" line.
//   - Caption text on media goes through bridgev2.MergeCaption with
//     an explicit stable part ID per media part; a media part whose
//     FileName is empty loses its Body in EnsureHasHTML downstream,
//     so the merged shape is load-bearing.
//   - Roomless bot uploads only: hungryserv 500s on room-scoped PUTs.
package connector

import (
	"context"
	"fmt"
	"html"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-linkedin/pkg/connector/linkedinfmt"
	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

// feedMediaTimeout bounds one media part's upload. Each image or video
// part gets its own window (a video's thumbnail is a separate part);
// hungryserv PUTs from the bridge host run tens of seconds, so 180s per
// part matches the Meta fork calibration.
const feedMediaTimeout = 180 * time.Second

// feedConvertTimeoutFor bounds one whole post's conversion. Each media
// part gets its own feedMediaTimeout and a video's thumbnail another, so
// a fixed parent deadline shorter than the parts it contains fails the
// post those long uploads are for. It scales with the post's media
// count, capped so one pathological post cannot pin a poll.
func feedConvertTimeoutFor(mediaCount int) time.Duration {
	if mediaCount < 1 {
		mediaCount = 1
	}
	d := time.Duration(2*mediaCount) * feedMediaTimeout
	d += 60 * time.Second
	// Cap below the poll deadline (feedPollMaxDuration): a per-post
	// timeout longer than the whole poll can never be reached, and it
	// would let one post consume the entire poll's budget.
	if max := 10 * time.Minute; d > max {
		return max
	}
	return d
}

// feedMediaHostAllowed reports whether a payload-supplied media URL may
// be fetched. Media URLs come from other people's posts, so without an
// allowlist any member whose post reaches the feed could make the
// bridge GET an internal address and mirror the response into a room.
func feedMediaHostAllowed(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Host == "" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	for _, suffix := range []string{"licdn.com", "linkedin.com", "licdn-ei.com"} {
		if host == suffix || strings.HasSuffix(host, "."+suffix) {
			return true
		}
	}
	return false
}

// downloadFeedMedia fetches a media URL only when it points at a
// LinkedIn media host.
func (l *LinkedInClient) downloadFeedMedia(ctx context.Context, w io.Writer, rawURL string) error {
	if !feedMediaHostAllowed(rawURL) {
		return fmt.Errorf("refusing to fetch media from non-LinkedIn host: %s", rawURL)
	}
	return l.client.Download(ctx, w, rawURL)
}

// convertFeedPost converts one feed post for the home room.
// intent must be roomless-capable (the bot intent). Conversion is
// bounded by a per-post timeout at the call site.
func (l *LinkedInClient) convertFeedPost(ctx context.Context, portal *bridgev2.Portal, post *linkedingo.FeedPost) (cm *bridgev2.ConvertedMessage, err error) {
	// A malformed post must degrade to a retry record, never crash the
	// bridge: feed payloads are far less exercised than DM text, and a
	// live unknown attribute kind already panicked the poller once.
	defer func() {
		if r := recover(); r != nil {
			zerolog.Ctx(ctx).Error().Interface("recover", r).Str("post_id", post.ID).Msg("Recovered from panic converting feed post")
			cm, err = nil, fmt.Errorf("converted feed post %s panicked: %v", post.ID, r)
		}
	}()
	cm = &bridgev2.ConvertedMessage{}
	eff := post.EffectiveAuthor()
	// Display the deepest reshare's content, matching the author that
	// EffectiveAuthor/EffectiveText resolve to.
	effPost := post.EffectivePost()
	if effPost == nil {
		return nil, fmt.Errorf("feed post %s has no content", post.ID)
	}

	// Text part from the effective (displayed) post.
	var textPart *bridgev2.ConvertedMessagePart
	if body := effPost.Text; body != "" || len(effPost.Attrs) > 0 {
		content, err := linkedinfmt.Parse(ctx, body, effPost.Attrs, l.linkedinFmtParams)
		if err != nil {
			zerolog.Ctx(ctx).Debug().Err(err).Msg("failed to parse feed post text")
			content = &event.MessageEventContent{MsgType: event.MsgText, Body: body}
		}
		textPart = &bridgev2.ConvertedMessagePart{
			ID:      "text",
			Type:    event.EventMessage,
			Content: content,
		}
		cm.Parts = append(cm.Parts, textPart)
	}

	// Reshare chain: quote EACH level's own commentary above the
	// displayed content, outermost first. Rendering only the outer
	// level dropped an intermediate reposter's words while filtering
	// still matched them — the two disagreed about what is displayed.
	var outerAuthor *linkedingo.FeedAuthor
	var chainTexts []string
	if post.Reshare != nil {
		outerAuthor = post.Author
		for node := post; node != nil && node != effPost; node = node.Reshare {
			if txt := strings.TrimSpace(node.Text); txt != "" && txt != effPost.Text {
				chainTexts = append(chainTexts, txt)
			}
		}
	}
	if len(chainTexts) > 0 {
		quotes := make([]*bridgev2.ConvertedMessagePart, 0, len(chainTexts))
		for i, txt := range chainTexts {
			quotes = append(quotes, &bridgev2.ConvertedMessagePart{
				// Stable per-level id: an empty id made part mapping
				// for reshares depend on how bridgev2 handled it.
				ID:   networkid.PartID(fmt.Sprintf("quote-%d", i)),
				Type: event.EventMessage,
				Content: &event.MessageEventContent{
					MsgType:       event.MsgText,
					Body:          txt,
					Format:        event.FormatHTML,
					FormattedBody: event.TextToHTML(txt),
				},
			})
		}
		cm.Parts = append(quotes, cm.Parts...)
		if textPart == nil {
			// Media-only original: the innermost quote carries the
			// links line instead (appended below).
			textPart = quotes[len(quotes)-1]
		}
	}

	// Media from the effective post, re-hosted roomless via the bot.
	mediaParts := make([]*bridgev2.ConvertedMessagePart, 0, len(effPost.Media))
	for i, m := range effPost.Media {
		part, err := l.convertFeedMedia(ctx, portal, &m, i)
		if err != nil {
			zerolog.Ctx(ctx).Debug().Err(err).Int("media_index", i).Msg("feed media conversion failed; falling back to link")
			fallback := feedMediaFallbackPart(&m, i)
			if fallback != nil {
				mediaParts = append(mediaParts, fallback)
			}
			continue
		}
		if part != nil {
			mediaParts = append(mediaParts, part)
		}
	}
	cm.Parts = append(cm.Parts, groupFeedImageParts(mediaParts)...)

	// (profile) (link) line + attribution on the first text-bearing
	// part. Media captions must not carry it folded (MergeCaption
	// moves text into Body); decorate after merging instead.
	cm.MergeCaption()
	// MergeCaption folds a text part into its media part and removes
	// that text part from cm.Parts, so the pre-merge pointer may no
	// longer be part of the message. Re-resolve the decoration target
	// against the surviving parts, and give the links part its own
	// stable id: reusing "text" would collide with the merged
	// caption's id and lose one of the two part mappings.
	linksPart := feedLinksPart(cm, textPart)
	applyFeedLinks(linksPart, feedProfileURL(eff), effPost.Permalink)
	// Article shares carry their target and title in the payload; the
	// thumbnail alone gives no way to reach the article, so render the
	// link line too.
	for _, line := range feedArticleLines(effPost.Media) {
		appendFeedLine(linksPart, line)
	}
	if outerAuthor != nil {
		name := feedAuthorLabel(l, outerAuthor)
		if name != "" {
			appendFeedLine(linksPart, "↷ Forwarded by "+name)
		}
	}
	// A links part that ended up carrying nothing (no profile/post
	// links, no article lines, no attribution) must not ship as an
	// empty text event.
	if linksPart.Content != nil && linksPart.Content.Body == "" {
		filtered := cm.Parts[:0]
		for _, p := range cm.Parts {
			if p != linksPart {
				filtered = append(filtered, p)
			}
		}
		cm.Parts = filtered
	}

	if len(cm.Parts) == 0 {
		return nil, fmt.Errorf("feed post %s produced no parts", post.ID)
	}
	return cm, nil
}

// feedCommentMessageID scopes a comment under its (kind-scoped) post
// so the same comment id in two posts or two rooms cannot collide.
func feedCommentMessageID(postID, commentID string) networkid.MessageID {
	return networkid.MessageID(postID + "#" + commentID)
}

// feedPostMessageID scopes a post id to its feed kind: the same
// LinkedIn post can legitimately appear in Recent AND For You, and
// bridgev2 dedupe is by (login, message id) alone — an unscoped id
// would make the second room's delivery a silent no-op.
func feedPostMessageID(kind, postID string) networkid.MessageID {
	return networkid.MessageID(kind + ":" + postID)
}

// feedCommentSender builds the EventSender for a comment author.
func feedCommentSender(c linkedingo.FeedComment) bridgev2.EventSender {
	authorID := ""
	if c.Author != nil {
		authorID = c.Author.ID
	}
	return bridgev2.EventSender{
		Sender:      networkid.UserID(authorID),
		SenderLogin: networkid.UserLoginID(authorID),
	}
}

// convertFeedComment converts one inline comment. Text formatting
// follows the post path; no media is re-hosted for comments (v1).
func (l *LinkedInClient) convertFeedComment(ctx context.Context, c linkedingo.FeedComment) (*bridgev2.ConvertedMessage, error) {
	cm := &bridgev2.ConvertedMessage{}
	if c.Text != "" || len(c.Attrs) > 0 {
		content, err := linkedinfmt.Parse(ctx, c.Text, c.Attrs, l.linkedinFmtParams)
		if err != nil {
			zerolog.Ctx(ctx).Debug().Err(err).Msg("failed to parse feed comment text")
			content = &event.MessageEventContent{MsgType: event.MsgText, Body: c.Text}
		}
		cm.Parts = append(cm.Parts, &bridgev2.ConvertedMessagePart{
			ID:      "text",
			Type:    event.EventMessage,
			Content: content,
		})
	}
	if c.Permalink != "" {
		applyFeedLinks(feedLinksPart(cm, nil), "", c.Permalink)
	}
	if len(cm.Parts) == 0 {
		return nil, fmt.Errorf("feed comment %s produced no parts", c.ID)
	}
	return cm, nil
}

// feedProfileURL resolves the author's profile URL, or "" to omit the
// (profile) link entirely. Never points (profile) at the post URL.
func feedProfileURL(a *linkedingo.FeedAuthor) string {
	if a == nil {
		return ""
	}
	if a.ProfileURL != "" {
		return a.ProfileURL
	}
	if a.PublicIdentifier != "" {
		return "https://www.linkedin.com/in/" + a.PublicIdentifier + "/"
	}
	return ""
}

// feedAuthorLabel resolves a display label: embedded name → cache → id.
func feedAuthorLabel(l *LinkedInClient, a *linkedingo.FeedAuthor) string {
	if a == nil {
		return ""
	}
	if a.Name != "" {
		return a.Name
	}
	if cached := l.cachedFeedAuthor(a.ID); cached != nil && cached.Name != "" {
		return cached.Name
	}
	return a.ID
}

// feedArticleLines renders one line per article share: its title and
// target URL, so an article post always has a way to reach the article
// even when only the thumbnail could be uploaded.
func feedArticleLines(media []linkedingo.FeedMedia) []string {
	var lines []string
	for _, m := range media {
		if m.Kind != "article" {
			continue
		}
		title := strings.TrimSpace(m.Title)
		switch {
		case title != "" && m.URL != "":
			lines = append(lines, title+" — "+m.URL)
		case m.URL != "":
			lines = append(lines, m.URL)
		case title != "":
			lines = append(lines, title)
		}
	}
	return lines
}

// feedLinksPart returns the part that carries the (profile)/(link)
// line. The post's own text part is reused when it survives
// MergeCaption; otherwise (text folded into a media caption, or no
// text at all) a dedicated "links" part is prepended. The distinct id
// keeps it from colliding with the merged caption's id, which
// MergeCaption sets to the text part's id.
func feedLinksPart(cm *bridgev2.ConvertedMessage, textPart *bridgev2.ConvertedMessagePart) *bridgev2.ConvertedMessagePart {
	if textPart != nil {
		for _, part := range cm.Parts {
			if part == textPart && part.Content != nil && part.Content.MsgType == event.MsgText {
				return part
			}
		}
	}
	links := &bridgev2.ConvertedMessagePart{
		ID:   "links",
		Type: event.EventMessage,
		Content: &event.MessageEventContent{
			MsgType: event.MsgText,
		},
	}
	cm.Parts = append([]*bridgev2.ConvertedMessagePart{links}, cm.Parts...)
	return links
}

// applyFeedLinks appends the short "(profile) (link)" last line.
func applyFeedLinks(part *bridgev2.ConvertedMessagePart, profileURL, postURL string) {
	if part == nil || part.Content == nil {
		return
	}
	part.Content.EnsureHasHTML()
	var plainLinks []string
	var htmlLinks []string
	if profileURL != "" {
		plainLinks = append(plainLinks, "(profile) "+profileURL)
		htmlLinks = append(htmlLinks, fmt.Sprintf(`<a href="%s">(profile)</a>`, html.EscapeString(profileURL)))
	}
	if postURL != "" {
		plainLinks = append(plainLinks, "(link) "+postURL)
		htmlLinks = append(htmlLinks, fmt.Sprintf(`<a href="%s">(link)</a>`, html.EscapeString(postURL)))
	}
	if len(plainLinks) == 0 {
		return
	}
	plain := strings.Join(plainLinks, " ")
	htmlLine := strings.Join(htmlLinks, " ")
	if part.Content.Body == "" {
		part.Content.Body = plain
		part.Content.FormattedBody = htmlLine
		part.Content.Format = event.FormatHTML
		return
	}
	part.Content.Body += "\n" + plain
	part.Content.FormattedBody += "<br>" + htmlLine
}

func appendFeedLine(part *bridgev2.ConvertedMessagePart, line string) {
	if part == nil || part.Content == nil {
		return
	}
	part.Content.EnsureHasHTML()
	if part.Content.Body == "" {
		part.Content.Body = line
		part.Content.FormattedBody = event.TextToHTML(line)
		part.Content.Format = event.FormatHTML
		return
	}
	part.Content.Body += "\n" + line
	part.Content.FormattedBody += "<br>" + html.EscapeString(line)
}

// groupFeedImageParts collapses runs of consecutive m.image parts
// into ONE dm.filament.gallery event so clients stack them as a
// photo grid instead of N full-size messages. The gallery keeps the
// FIRST image's part id (part mapping stays stable); a lone image
// stays a plain m.image; any non-image part breaks the run.
func groupFeedImageParts(parts []*bridgev2.ConvertedMessagePart) []*bridgev2.ConvertedMessagePart {
	var out []*bridgev2.ConvertedMessagePart
	var run []*event.MessageEventContent
	var runID networkid.PartID
	flush := func() {
		switch len(run) {
		case 0:
		case 1:
			out = append(out, &bridgev2.ConvertedMessagePart{ID: runID, Type: event.EventMessage, Content: run[0]})
		default:
			out = append(out, &bridgev2.ConvertedMessagePart{
				ID:   runID,
				Type: event.EventMessage,
				Content: &event.MessageEventContent{
					MsgType:                 event.MsgUnstableGallery,
					Body:                    "",
					UnstableGalleryItemType: event.MsgImage,
					GalleryItems:            run,
				},
			})
		}
		run = nil
	}
	for _, p := range parts {
		if p != nil && p.Content != nil && p.Content.MsgType == event.MsgImage {
			if len(run) == 0 {
				runID = p.ID
			}
			run = append(run, p.Content)
			continue
		}
		flush()
		out = append(out, p)
	}
	flush()
	return out
}

// convertFeedMedia re-hosts one media item roomless via the bot intent.
func (l *LinkedInClient) convertFeedMedia(ctx context.Context, portal *bridgev2.Portal, m *linkedingo.FeedMedia, index int) (*bridgev2.ConvertedMessagePart, error) {
	partID := fmt.Sprintf("media-%d", index)
	switch m.Kind {
	case "image":
		if m.Image == nil {
			return nil, nil
		}
		content := &event.MessageEventContent{
			MsgType: event.MsgImage,
			Body:    "image",
			Info:    &event.FileInfo{MimeType: "image/jpeg"},
		}
		partCtx, cancel := context.WithTimeout(ctx, feedMediaTimeout)
		defer cancel()
		url, file, err := l.main.Bridge.Bot.UploadMediaStream(partCtx, "", 0, true, func(w io.Writer) (*bridgev2.FileStreamResult, error) {
			if err := l.downloadFeedMedia(partCtx, w, m.Image.GetLargestArtifactURL()); err != nil {
				return nil, err
			}
			return &bridgev2.FileStreamResult{MimeType: "image/jpeg", FileName: "image.jpeg"}, nil
		})
		if err != nil {
			return nil, err
		}
		content.URL = url
		content.File = file
		content.FileName = "image.jpeg"
		return &bridgev2.ConvertedMessagePart{
			ID:      networkid.PartID(partID),
			Type:    event.EventMessage,
			Content: content,
		}, nil
	case "video":
		if m.Video == nil || len(m.Video.ProgressiveStreams) == 0 {
			return nil, nil
		}
		stream := m.Video.ProgressiveStreams[0]
		if len(stream.StreamingLocations) == 0 {
			return nil, nil
		}
		content := &event.MessageEventContent{
			MsgType: event.MsgVideo,
			Body:    "video",
			Info: &event.FileInfo{
				MimeType: stream.MediaType,
				Width:    stream.Width,
				Height:   stream.Height,
				Duration: int(m.Video.Duration.Milliseconds()),
				Size:     stream.Size,
			},
		}
		if content.Info.MimeType == "" {
			content.Info.MimeType = "video/mp4"
		}
		partCtx, cancel := context.WithTimeout(ctx, feedMediaTimeout)
		defer cancel()
		url, file, err := l.main.Bridge.Bot.UploadMediaStream(partCtx, "", 0, true, func(w io.Writer) (*bridgev2.FileStreamResult, error) {
			if err := l.downloadFeedMedia(partCtx, w, stream.StreamingLocations[0].URL); err != nil {
				return nil, err
			}
			return &bridgev2.FileStreamResult{MimeType: content.Info.MimeType, FileName: "video.mp4"}, nil
		})
		if err != nil {
			return nil, err
		}
		content.URL = url
		content.File = file
		content.FileName = "video.mp4"
		// Poster thumbnail, best-effort.
		if m.Video.Thumbnail != nil {
			if thumb, terr := l.convertFeedMedia(ctx, portal, &linkedingo.FeedMedia{Kind: "image", Image: m.Video.Thumbnail}, index); terr == nil && thumb != nil {
				content.Info.ThumbnailInfo = thumb.Content.Info
				content.Info.ThumbnailURL = thumb.Content.URL
				content.Info.ThumbnailFile = thumb.Content.File
			}
		}
		return &bridgev2.ConvertedMessagePart{
			ID:      networkid.PartID(partID),
			Type:    event.EventMessage,
			Content: content,
		}, nil
	case "article":
		// The article's link line is rendered from the parsed media
		// (see feedArticleLines); the thumbnail is best-effort.
		if m.Image != nil {
			return l.convertFeedMedia(ctx, portal, &linkedingo.FeedMedia{Kind: "image", Image: m.Image}, index)
		}
		return nil, nil
	case "external":
		if m.URL == "" {
			return nil, nil
		}
		return &bridgev2.ConvertedMessagePart{
			ID:   networkid.PartID(partID),
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType: event.MsgText,
				Body:    m.URL,
			},
		}, nil
	default:
		return nil, nil
	}
}

func feedMediaFallbackPart(m *linkedingo.FeedMedia, index int) *bridgev2.ConvertedMessagePart {
	var url string
	switch m.Kind {
	case "image":
		if m.Image != nil {
			url = m.Image.GetLargestArtifactURL()
		}
	case "video":
		if m.Video != nil && len(m.Video.ProgressiveStreams) > 0 && len(m.Video.ProgressiveStreams[0].StreamingLocations) > 0 {
			url = m.Video.ProgressiveStreams[0].StreamingLocations[0].URL
		}
	case "external":
		url = m.URL
	}
	// Articles are not rendered here: feedArticleLines already emits
	// their title+URL in the links part, and a fallback part would
	// print the same link twice.
	if url == "" {
		return nil
	}
	return &bridgev2.ConvertedMessagePart{
		ID:   networkid.PartID(fmt.Sprintf("media-%d", index)),
		Type: event.EventMessage,
		Content: &event.MessageEventContent{
			MsgType: event.MsgText,
			Body:    url,
		},
	}
}
