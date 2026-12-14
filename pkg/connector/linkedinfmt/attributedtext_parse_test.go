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

package linkedinfmt_test

import (
	"context"
	"embed"
	"encoding/json"
	"io"
	"path"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-linkedin/pkg/connector/linkedinfmt"
	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

//go:embed attributedtext/*
var attributedtextFS embed.FS

var linkedinFmtParams = linkedinfmt.FormatParams{
	GetMXIDByURN: func(ctx context.Context, entityURN linkedingo.URN) (id.UserID, error) {
		return id.UserID(entityURN.ID()), nil
	},
}

func TestParse(t *testing.T) {
	entries, err := attributedtextFS.ReadDir("attributedtext")
	require.NoError(t, err)

	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), "_msg.json") {
			continue
		}
		t.Run(entry.Name(), func(t *testing.T) {
			f, err := attributedtextFS.Open(path.Join("attributedtext", entry.Name()))
			require.NoError(t, err)
			expectedMsgJSONFile, err := attributedtextFS.Open(path.Join("attributedtext", strings.TrimSuffix(entry.Name(), ".json")+"_msg.json"))
			require.NoError(t, err)
			expectedMsgJSON, err := io.ReadAll(expectedMsgJSONFile)
			require.NoError(t, err)

			var attributedText linkedingo.AttributedText
			err = json.NewDecoder(f).Decode(&attributedText)
			assert.NoError(t, err)

			content, err := linkedinfmt.Parse(context.TODO(), attributedText.Text, attributedText.Attributes, linkedinFmtParams)
			assert.NoError(t, err)

			marshalled, err := json.Marshal(content)
			assert.NoError(t, err)

			assert.JSONEq(t, string(expectedMsgJSON), string(marshalled))
		})
	}

}

// A feed post carried an attribute kind this bridge does not model. The
// old code logged "Unhandled attribute" but still inserted a nil-valued
// range, and Format panicked on it — crashing the whole bridge in a
// restart loop on the first live poll. Unknown kinds must be skipped,
// the text preserved, and the raw kind captured for diagnosis.
func TestParseUnknownAttributeKindDoesNotPanic(t *testing.T) {
	raw := []byte(`{
		"text": "Hello #jobs world",
		"attributes": [
			{"start": 6, "length": 5, "attributeKind": {"hashtag": {"urn": "urn:li:fsd_hashtag:(#jobs)"}}},
			{"start": 0, "length": 5, "attributeKind": {"bold": {}}}
		]
	}`)
	var at linkedingo.AttributedText
	require.NoError(t, json.Unmarshal(raw, &at))
	require.Len(t, at.Attributes, 2)
	assert.Equal(t, []string{"hashtag"}, at.Attributes[0].AttributeKind.RawKeys)

	msg, err := linkedinfmt.Parse(context.Background(), at.Text, at.Attributes, linkedinFmtParams)
	require.NoError(t, err)
	require.NotNil(t, msg)
	// Text is preserved; the known bold applies; the unknown range is
	// simply unformatted rather than fatal.
	assert.Contains(t, msg.Body, "#jobs")
	assert.Contains(t, msg.FormattedBody, "<strong>Hello</strong>")
}

// chronFeed posts carry voyager TextAttributes (no attributeKind):
// {"type":"HYPERLINK","link":…}, {"type":"PROFILE_MENTION","*miniProfile":…},
// {"type":"HASHTAG"}, {"type":"COMPANY_NAME"}, {"type":"BOLD"}. Before
// the translation these were all dropped silently. They must now format.
func TestParseFeedTextAttributes(t *testing.T) {
	raw := []byte(`{
		"text": "See Priya Rao on #jobs today",
		"attributes": [
			{"start": 4, "length": 9, "type": "PROFILE_MENTION", "*miniProfile": "urn:li:fs_miniProfile:ACoA123"},
			{"start": 19, "length": 5, "type": "HASHTAG", "*miniHashtag": "urn:li:fs_miniHashtag:(#jobs)"},
			{"start": 19, "length": 5, "type": "HYPERLINK", "link": "https://www.linkedin.com/feed/hashtag/jobs/"},
			{"start": 0, "length": 3, "type": "BOLD"}
		]
	}`)
	var at linkedingo.AttributedText
	require.NoError(t, json.Unmarshal(raw, &at))
	require.Len(t, at.Attributes, 4)
	// PROFILE_MENTION → entity mention of the miniProfile URN.
	require.NotNil(t, at.Attributes[0].AttributeKind.Entity)
	assert.Equal(t, "ACoA123", at.Attributes[0].AttributeKind.Entity.URN.ID())
	// HYPERLINK → hyperlink with the served URL.
	require.NotNil(t, at.Attributes[2].AttributeKind.Hyperlink)
	assert.Equal(t, "https://www.linkedin.com/feed/hashtag/jobs/", at.Attributes[2].AttributeKind.Hyperlink.URL)
	// BOLD → bold.
	assert.NotNil(t, at.Attributes[3].AttributeKind.Bold)
	// HASHTAG has no modelled kind (the sibling HYPERLINK carries the
	// link) but must be classified as decorative rather than unknown,
	// and its payload type must stay visible to diagnostics.
	assert.True(t, at.Attributes[1].AttributeKind.Ignorable)
	assert.Equal(t, []string{"textattr:HASHTAG"}, at.Attributes[1].AttributeKind.RawKeys)

	msg, err := linkedinfmt.Parse(context.Background(), at.Text, at.Attributes, linkedinFmtParams)
	require.NoError(t, err)
	require.NotNil(t, msg)
	assert.Contains(t, msg.Body, "Priya Rao")
	assert.Contains(t, msg.FormattedBody, "jobs")
}

func TestParseFeedMentionExactRange(t *testing.T) {
	// Feed TextAttribute PROFILE_MENTION ranges cover the name
	// exactly (no leading space). The formatter must not drop the
	// first letter via the native Pemberly start+1 convention.
	content, err := linkedinfmt.Parse(context.Background(), "Hey John ok", []linkedingo.Attribute{
		{Start: 4, Length: 4, AttributeKind: linkedingo.AttributeKind{
			Entity: &linkedingo.Entity{
				URN:        linkedingo.NewURN("urn:li:fs_miniProfile:ACoAAtest"),
				ExactRange: true,
			},
		}},
	}, linkedinFmtParams)
	require.NoError(t, err)
	require.Contains(t, content.FormattedBody, ">John<")
	require.NotContains(t, content.FormattedBody, ">ohn<")
}

func TestParseUnknownTextAttributeRawKeys(t *testing.T) {
	// Unknown TextAttribute types must be recorded as textattr:<TYPE>
	// raw keys so skip logs stay diagnosable (this is what made the
	// live kindless skips traceable to their payload type).
	var attr linkedingo.Attribute
	require.NoError(t, json.Unmarshal([]byte(`{"start":0,"length":1,"type":"SOME_NEW_THING"}`), &attr))
	assert.Contains(t, attr.AttributeKind.RawKeys, "textattr:SOME_NEW_THING")
}
