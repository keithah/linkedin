// mautrix-linkedin - A Matrix-LinkedIn puppeting bridge.
// Copyright (C) 2025 Sumner Evans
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

package linkedinfmt

import (
	"context"
	"html"
	"slices"
	"strings"

	"github.com/rs/zerolog"
	"golang.org/x/exp/maps"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

// urnEntityExactRange reports whether an attribute's entity mention
// carries an exact-range name (feed TextAttribute translations).
// Native Pemberly entity ranges conventionally include a leading
// space, which the formatter strips with start+1.
func urnEntityExactRange(a linkedingo.Attribute) bool {
	return a.AttributeKind.Entity != nil && a.AttributeKind.Entity.ExactRange
}

// attributeKindName names an attribute kind for logging: the raw JSON
// keys when present (so unknown kinds stay diagnosable), else the first
// modelled field that is set.
func attributeKindName(ak linkedingo.AttributeKind) string {
	if len(ak.RawKeys) > 0 {
		return strings.Join(ak.RawKeys, ",")
	}
	switch {
	case ak.Bold != nil:
		return "bold"
	case ak.Entity != nil:
		return "entity"
	case ak.Hyperlink != nil:
		return "hyperlink"
	case ak.Italic != nil:
		return "italic"
	case ak.LineBreak != nil:
		return "lineBreak"
	case ak.List != nil:
		return "list"
	case ak.ListItem != nil:
		return "listItem"
	case ak.Paragraph != nil:
		return "paragraph"
	case ak.Subscript != nil:
		return "subscript"
	case ak.Superscript != nil:
		return "superscript"
	case ak.Underline != nil:
		return "underline"
	}
	return "(none)"
}

type UserInfo struct {
	MXID id.UserID
	Name string
}

type FormatParams struct {
	GetMXIDByURN func(ctx context.Context, entityURN linkedingo.URN) (id.UserID, error)
}

type formatContext struct {
	IsInCodeblock bool
}

func (ctx formatContext) TextToHTML(text string) string {
	if ctx.IsInCodeblock {
		return html.EscapeString(text)
	}
	return event.TextToHTML(text)
}

func Parse(ctx context.Context, message string, attributes []linkedingo.Attribute, params FormatParams) (content *event.MessageEventContent, err error) {
	log := zerolog.Ctx(ctx).With().Str("func", "Parse").Logger()
	content = &event.MessageEventContent{
		MsgType:  event.MsgText,
		Body:     message,
		Mentions: &event.Mentions{},
	}
	if len(attributes) == 0 {
		return content, nil
	}

	lrt := &LinkedRangeTree{}
	mentions := map[id.UserID]struct{}{}
	charArr := []rune(message)
	maxLength := len(charArr)
	slices.SortFunc(attributes, func(l, r linkedingo.Attribute) int {
		if l.Start-r.Start == 0 {
			return r.Length - l.Length
		}
		return l.Start - r.Start
	})
	for _, a := range attributes {
		if a.Start < 0 || a.Length <= 0 || a.Start >= maxLength {
			log.Warn().
				Int("start", a.Start).
				Int("length", a.Length).
				Int("text_length", maxLength).
				Msg("Skipping attribute outside of text")
			continue
		}
		br := BodyRange{
			Start:  a.Start,
			Length: a.Length,
		}.TruncateEnd(maxLength)
		switch {
		case a.AttributeKind.Bold != nil:
			br.Value = Style{Type: StyleBold}
		case a.AttributeKind.Entity != nil:
			urn := a.AttributeKind.Entity.URN
			var userInfo UserInfo
			userInfo.MXID, err = params.GetMXIDByURN(ctx, urn)
			if err != nil {
				log.Warn().Err(err).
					Stringer("mentioned_user", urn).
					Msg("Failed to get user info for mention")
				continue // Skip this mention
			}
			name := string(charArr[br.Start+1 : br.End()])
			if urnEntityExactRange(a) {
				name = string(charArr[br.Start:br.End()])
			}
			userInfo.Name = name
			mentions[userInfo.MXID] = struct{}{}
			br.Value = Mention{userInfo, networkid.UserID(urn.ID())}
		case a.AttributeKind.Hyperlink != nil:
			br.Value = Style{Type: StyleHyperlink, URL: a.AttributeKind.Hyperlink.URL}
		case a.AttributeKind.Italic != nil:
			br.Value = Style{Type: StyleItalic}
		case a.AttributeKind.LineBreak != nil:
			br.Value = Style{Type: StyleLineBreak}
		case a.AttributeKind.List != nil:
			br.Value = Style{Type: StyleList, Ordered: a.AttributeKind.List.Ordered}
		case a.AttributeKind.ListItem != nil:
			br.Value = Style{Type: StyleListItem}
		case a.AttributeKind.Paragraph != nil:
			br.Value = Style{Type: StyleParagraph}
		case a.AttributeKind.Subscript != nil:
			br.Value = Style{Type: StyleSubscript}
		case a.AttributeKind.Superscript != nil:
			br.Value = Style{Type: StyleSuperscript}
		case a.AttributeKind.Underline != nil:
			br.Value = Style{Type: StyleUnderline}
		default:
			// Unknown kind: the payload carries formatting kinds this
			// bridge does not model (seen live on chronFeed posts).
			// Skip the range instead of inserting a node with a nil
			// value, which panicked Format() and crash-looped the
			// whole bridge. The raw kind keys are logged so the
			// payload shape stays diagnosable, never silently dropped.
			// Decorative kinds (inline emoji, hashtag/company ranges
			// whose link rides on a sibling HYPERLINK) are expected on
			// most posts, so they log at debug — otherwise the noise
			// hides a genuinely new kind.
			if a.AttributeKind.Ignorable {
				log.Debug().
					Str("kind", attributeKindName(a.AttributeKind)).
					Int("start", a.Start).
					Int("length", a.Length).
					Msg("Rendering known decorative attribute as plain text")
				continue
			}
			log.Warn().
				Str("kind", attributeKindName(a.AttributeKind)).
				Int("start", a.Start).
				Int("length", a.Length).
				Msg("Skipping unhandled attribute kind on feed text")
			continue
		}
		if br.Value == nil {
			continue
		}
		lrt.Add(br)
	}

	content.Mentions.UserIDs = maps.Keys(mentions)
	content.FormattedBody = lrt.Format(charArr, formatContext{})
	content.Format = event.FormatHTML
	return content, nil
}
