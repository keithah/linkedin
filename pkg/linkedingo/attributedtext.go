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

package linkedingo

import (
	"encoding/json"
	"sort"
)

// AttributedText represents a com.linkedin.pemberly.text.AttributedText
// object.
type AttributedText struct {
	Attributes []Attribute `json:"attributes,omitempty"`
	Text       string      `json:"text,omitempty"`
}

// Attribute represents a com.linkedin.pemberly.text.Attribute object.
type Attribute struct {
	Start         int           `json:"start"`
	Length        int           `json:"length"`
	AttributeKind AttributeKind `json:"attributeKind"`
}

// textAttribute is the OTHER attributed-text shape: the
// com.linkedin.voyager.common.TextAttribute objects chronFeed posts
// actually carry. They have no attributeKind at all — a `type`
// discriminant plus flat fields:
//
//	{"start":38,"length":6,"type":"HYPERLINK","link":"https://…"}
//	{"start":514,"length":12,"type":"PROFILE_MENTION","*miniProfile":"urn:li:fs_miniProfile:…"}
//	{"start":38,"length":6,"type":"COMPANY_NAME","*miniCompany":"urn:li:fs_miniCompany:1110"}
//	{"type":"HASHTAG",…}, {"type":"BOLD",…}, {"type":"TEXT_LINK",…}
type textAttribute struct {
	Start       int    `json:"start"`
	Length      int    `json:"length"`
	Type        string `json:"type"`
	Link        string `json:"link,omitempty"`
	MiniProfile string `json:"*miniProfile,omitempty"`
	MiniCompany string `json:"*miniCompany,omitempty"`
	MiniHashtag string `json:"*miniHashtag,omitempty"`
}

// UnmarshalJSON accepts both the Pemberly shape (attributeKind) and the
// voyager TextAttribute shape (type + flat fields), translating the
// latter into the modelled kinds so one formatter serves both. Unknown
// TextAttribute types are left kindless: linkedinfmt skips them and
// logs the raw type, rather than panicking the bridge.
func (a *Attribute) UnmarshalJSON(data []byte) error {
	type alias Attribute
	aux := &struct{ *alias }{alias: (*alias)(a)}
	if err := json.Unmarshal(data, aux); err != nil {
		return err
	}
	if len(a.AttributeKind.RawKeys) > 0 {
		return nil // Pemberly shape: already decoded.
	}
	var ta textAttribute
	if err := json.Unmarshal(data, &ta); err != nil {
		return err
	}
	a.Start, a.Length = ta.Start, ta.Length
	if ta.Type == "" {
		return nil
	}
	// Record the payload's own type name on every translated attribute:
	// diagnostics then say `textattr:SYSTEM_IMAGE` instead of `(none)`
	// when a range is skipped.
	a.AttributeKind.RawKeys = []string{"textattr:" + ta.Type}
	switch ta.Type {
	case "BOLD":
		a.AttributeKind.Bold = &Bold{}
	case "HYPERLINK", "TEXT_LINK":
		if ta.Link != "" {
			a.AttributeKind.Hyperlink = &Hyperlink{URL: ta.Link}
		} else {
			// A link attribute with no URL is unactionable: render the
			// text, do not warn about a "new kind" every time.
			a.AttributeKind.Ignorable = true
		}
	case "PROFILE_MENTION", "PROFILE_FULLNAME":
		if ta.MiniProfile != "" {
			a.AttributeKind.Entity = &Entity{URN: NewURN(ta.MiniProfile), ExactRange: true}
		}
	case "HASHTAG":
		// No hashtag kind is modelled; the payload's own HYPERLINK
		// attribute covers the same range in practice, so leave this
		// kindless rather than inventing a link.
		a.AttributeKind.Ignorable = true
	case "COMPANY_NAME":
		// Company pages are not ghost users in this bridge; the
		// paired HYPERLINK attribute carries the link.
		a.AttributeKind.Ignorable = true
	case "SYSTEM_IMAGE", "ART_DECO_ICON", "EMOJI":
		// Inline images inside rich text: the range is an emoji or a
		// decorative glyph. The text itself already carries a
		// placeholder, so rendering it as text is correct.
		a.AttributeKind.Ignorable = true
	default:
		// Genuinely unknown: keep it loud so a new payload shape is
		// visible in logs. RawKeys above names the type.
		a.AttributeKind.Ignorable = false
	}
	return nil
}

type AttributeKind struct {
	Bold        *Bold        `json:"bold,omitempty"`
	Entity      *Entity      `json:"entity,omitempty"` // Entity is a user mention.
	Hyperlink   *Hyperlink   `json:"hyperlink,omitempty"`
	Italic      *Italic      `json:"italic,omitempty"`
	LineBreak   *LineBreak   `json:"lineBreak,omitempty"`
	List        *List        `json:"list,omitempty"`
	ListItem    *ListItem    `json:"listItem,omitempty"`
	Paragraph   *Paragraph   `json:"paragraph,omitempty"`
	Subscript   *Subscript   `json:"subscript,omitempty"`
	Superscript *Superscript `json:"superscript,omitempty"`
	Underline   *Underline   `json:"underline,omitempty"`

	// RawKeys records every key present in the attributeKind object,
	// including kinds this bridge does not model. chronFeed posts carry
	// kinds the DM parser never sees; without this the payload shape is
	// invisible in logs and the unknown kind is silently unformattable.
	RawKeys []string `json:"-"`

	// Ignorable marks a TextAttribute type this bridge recognises but
	// deliberately renders as plain text (decorative inline emoji, a
	// hashtag/company whose link rides on a sibling HYPERLINK). Those
	// are expected on every other post, so they must not log as
	// "unhandled" — that noise hides a genuinely new kind.
	Ignorable bool `json:"-"`
}

// UnmarshalJSON captures the raw kind keys alongside the known fields.
func (ak *AttributeKind) UnmarshalJSON(data []byte) error {
	type alias AttributeKind
	aux := &struct{ *alias }{alias: (*alias)(ak)}
	if err := json.Unmarshal(data, aux); err != nil {
		return err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	ak.RawKeys = ak.RawKeys[:0]
	for k := range raw {
		ak.RawKeys = append(ak.RawKeys, k)
	}
	sort.Strings(ak.RawKeys)
	return nil
}

// Bold represents a com.linkedin.pemberly.text.Bold object.
type Bold struct{}

// Entity represents a com.linkedin.pemberly.text.Entity object.
type Entity struct {
	URN URN `json:"urn,omitempty"`

	// ExactRange marks mentions translated from a feed TextAttribute
	// (PROFILE_MENTION): those ranges cover the name exactly, unlike
	// native Pemberly entity ranges which include a leading space.
	// The formatter uses the exact slice when this is set.
	ExactRange bool `json:"-"`
}

// Hyperlink represents a com.linkedin.pemberly.text.Hyperlink object.
type Hyperlink struct {
	URL string `json:"url,omitempty"`
}

// Italic represents a com.linkedin.pemberly.text.Italic object.
type Italic struct{}

// LineBreak represents a com.linkedin.pemberly.text.LineBreak object.
type LineBreak struct{}

// List represents a com.linkedin.pemberly.text.List object.
type List struct {
	Ordered bool `json:"ordered,omitempty"`
}

// ListItem represents a com.linkedin.pemberly.text.ListItem object.
type ListItem struct{}

// Paragraph represents a com.linkedin.pemberly.text.Paragraph object.
type Paragraph struct{}

// Subscript represents a com.linkedin.pemberly.text.Subscript object.
type Subscript struct{}

// Superscript represents a com.linkedin.pemberly.text.Superscript object.
type Superscript struct{}

// Underline represents a com.linkedin.pemberly.text.Underline object.
type Underline struct{}
