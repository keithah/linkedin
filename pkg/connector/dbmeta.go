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

package connector

import (
	"net/http"

	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/bridgev2/database"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

func (lc *LinkedInConnector) GetDBMetaTypes() database.MetaTypes {
	return database.MetaTypes{
		Reaction: nil,
		Portal: func() any {
			return &PortalMetadata{}
		},
		Message: func() any {
			return &MessageMetadata{}
		},
		Ghost: nil,
		UserLogin: func() any {
			return &UserLoginMetadata{}
		},
	}
}

type UserLoginMetadata struct {
	Cookies                 *linkedingo.StringCookieJar `json:"cookies,omitempty"`
	XLITrack                string                      `json:"x_li_track,omitempty"`
	XLIPageInstance         string                      `json:"x_li_page_instance,omitempty"`
	BrowserHeaders          http.Header                 `json:"browser_headers,omitempty"`
	ConversationsSyncToken  string                      `json:"conversations_sync_token,omitempty"`
	ConversationsSyncedUpTo jsontime.UnixMilli          `json:"conversations_paged_up_to,omitempty"`

	PartialSyncStart  jsontime.UnixMilli `json:"partial_sync_start,omitempty"`
	PartialSyncOldest jsontime.UnixMilli `json:"partial_sync_oldest,omitempty"`
}

func (m *UserLoginMetadata) CopyFrom(other any) {
	updated := other.(*UserLoginMetadata)
	m.Cookies = updated.Cookies
	m.XLITrack = updated.XLITrack
	m.XLIPageInstance = updated.XLIPageInstance
	m.BrowserHeaders = updated.BrowserHeaders
}

type PortalMetadata struct {
	DisabledFeatures []linkedingo.ConversationFeature `json:"disabled_features,omitempty"`
	Pending          bool                             `json:"pending,omitzero"`
	SentMessage      bool                             `json:"sent_message,omitzero"`

	// Feed is set only on feed portals (the home-feed mirror room).
	// See feed*.go. Kept separate from DM fields.
	Feed *FeedPortalMetadata `json:"feed,omitempty"`
}

// FeedVariables are the per-room feed filters, edited from the
// management room via `feed set ...`. Values are snapshotted under
// feedVarsLock before filtering (the poller runs on its own goroutine).
type FeedVariables struct {
	BlockedUsers     []string `json:"blocked_users,omitempty"`
	BlockedKeywords  []string `json:"blocked_keywords,omitempty"`
	PollIntervalSecs int      `json:"poll_interval_secs,omitempty"`
}

// FeedPortalMetadata is stored on the feed home portal: room variables
// plus poll state. Watermark is the newest delivered activity URN
// (numeric compare). Catch-up/retry state follows the same rules as
// the X/Meta feed forks: persists only in the delivery path, advances
// per accepted post, never backward.
type FeedPortalMetadata struct {
	Variables *FeedVariables `json:"variables,omitempty"`

	LastPostID       string `json:"last_post_id,omitempty"`
	LastBottomCursor string `json:"last_bottom_cursor,omitempty"`
	LastPolledMS     int64  `json:"last_polled_ms,omitempty"`

	PendingCursor     string `json:"pending_cursor,omitempty"`
	PendingStopBefore string `json:"pending_stop_before,omitempty"`
	PendingActive     bool   `json:"pending_active,omitempty"`
	// PendingFailures counts consecutive polls that failed at the saved
	// catch-up offset. A persistent error there would otherwise stall
	// the feed forever, because every poll resumes the same spot.
	PendingFailures int `json:"pending_failures,omitempty"`

	// Disabled is the persisted per-login `feed disable` switch. It must
	// survive a restart: keeping it only in memory meant a bridge restart
	// quietly resumed polling after the user turned the feed off.
	Disabled bool `json:"disabled,omitempty"`

	SeenAuthors []string `json:"seen_authors,omitempty"`

	RetryIDs         []string          `json:"retry_ids,omitempty"`
	RetryOrigins     map[string]string `json:"retry_origins,omitempty"`
	RetryGenerations map[string]uint64 `json:"retry_generations,omitempty"`

	LastError    string `json:"last_error,omitempty"`
	LastErrorRev uint64 `json:"-"`

	// BudgetDay/BudgetRequests persist the daily fetch counter so a
	// restart cannot silently reset the soft request cap.
	BudgetDay      string `json:"budget_day,omitempty"`
	BudgetRequests int    `json:"budget_requests,omitempty"`
}

type MessageMetadata struct {
	DirectMediaMeta *DirectMediaMeta `json:"direct_media_meta,omitempty"`
	EditHash        []byte           `json:"edit_hash,omitempty"`
}

type DirectMediaMeta struct {
	MimeType  string             `json:"mime_type"`
	URL       string             `json:"url"`
	ExpiresAt jsontime.UnixMilli `json:"expires_at,omitempty"`
}
