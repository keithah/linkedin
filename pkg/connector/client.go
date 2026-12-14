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
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-linkedin/pkg/connector/linkedinfmt"
	"go.mau.fi/mautrix-linkedin/pkg/connector/matrixfmt"
	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

type ConversationReadState struct {
	LastReadAt jsontime.UnixMilli
	Read       bool
}

type LinkedInClient struct {
	main      *LinkedInConnector
	userID    networkid.UserID
	userLogin *bridgev2.UserLogin
	client    *linkedingo.Client

	sessID                uuid.UUID
	syncConversationsLock sync.Mutex
	conversationStateLock sync.Mutex
	conversationLastRead  map[linkedingo.URN]jsontime.UnixMilli
	conversationReadState map[linkedingo.URN]ConversationReadState

	linkedinFmtParams linkedinfmt.FormatParams
	matrixParser      *matrixfmt.HTMLParser

	remoteProfileLock sync.Mutex
	blockSyncLock     sync.Mutex
	blockSyncTime     time.Time
	blockedUsers      atomic.Pointer[map[networkid.UserID]bool]

	ackedMessagesLock sync.Mutex
	ackedMessages     map[linkedingo.URN]time.Time

	// Feed home-timeline mirror (see feedpoll.go). All feed state is
	// guarded by feedVarsLock; saves hold the same lock.
	feedPollLock         sync.Mutex
	feedPollRunLock      sync.Mutex // one feedPollOnce at a time (TryLock)
	feedPollEpoch        uint64     // bumped by Disconnect; stale Connects abort
	feedUserDisabled     bool       // `feed disable` for this login
	feedResetting        bool       // a reset is deleting/recreating the room
	feedVarsLock         sync.Mutex
	feedPollCancel       context.CancelFunc
	feedPollDone         chan struct{}
	feedPollDisconnected bool

	feedAuthorCacheLock sync.Mutex
	feedAuthorCache     map[string]*linkedingo.FeedAuthor

	feedBudgetLock    sync.Mutex
	feedBudgetDay     string
	feedRequestsToday int
}

var (
	_ bridgev2.NetworkAPI = (*LinkedInClient)(nil)
	// _ bridgev2.ContactListingNetworkAPI        = (*LinkedInClient)(nil)
	// _ bridgev2.UserSearchingNetworkAPI         = (*LinkedInClient)(nil)
)

func NewLinkedInClient(ctx context.Context, lc *LinkedInConnector, login *bridgev2.UserLogin) *LinkedInClient {
	userID := networkid.UserID(login.ID)
	client := &LinkedInClient{
		main:                  lc,
		userID:                userID,
		userLogin:             login,
		conversationLastRead:  map[linkedingo.URN]jsontime.UnixMilli{},
		conversationReadState: map[linkedingo.URN]ConversationReadState{},
	}
	meta := login.Metadata.(*UserLoginMetadata)
	cookies := meta.Cookies
	if cookies == nil {
		zerolog.Ctx(ctx).Warn().Msg("No cookies found in login metadata, using empty cookie jar")
		cookies = linkedingo.NewEmptyStringCookieJar()
	}
	client.client = linkedingo.NewClient(
		ctx,
		linkedingo.NewURN(login.ID),
		cookies,
		meta.XLIPageInstance,
		meta.XLITrack,
		meta.ConversationsSyncToken,
		linkedingo.Handlers{
			Heartbeat: func(ctx context.Context) {
				if login.BridgeState.GetPrevUnsent().StateEvent != status.StateConnected {
					login.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
				}
			},
			ClientConnection: func(ctx context.Context, conn *linkedingo.ClientConnection) {
				login.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})

				if client.sessID != conn.SessID {
					zerolog.Ctx(ctx).Debug().
						Stringer("old_sess_id", client.sessID).
						Stringer("new_sess_id", conn.SessID).
						Msg("Session ID changed, resyncing conversations")
					go client.syncConversations(ctx)
					go client.syncBlockedUsers(ctx)
					client.sessID = conn.SessID
				} else {
					client.getConversationsBySyncToken(ctx)
				}
			},
			TransientDisconnect: client.onTransientDisconnect,
			BadCredentials:      client.onBadCredentials,
			DecoratedEvent:      client.onDecoratedEvent,
			ConversationsSyncToken: func(ctx context.Context, syncToken string) {
				meta.ConversationsSyncToken = syncToken
				err := login.Save(ctx)
				if err != nil {
					zerolog.Ctx(ctx).Error().Err(err).Msg("Failed to save sync token")
				}
			},
		},
	)
	client.client.SetBrowserHeaders(meta.BrowserHeaders)

	client.linkedinFmtParams = linkedinfmt.FormatParams{
		GetMXIDByURN: func(ctx context.Context, entityURN linkedingo.URN) (id.UserID, error) {
			ghost, err := lc.Bridge.GetGhostByID(ctx, networkid.UserID(entityURN.ID()))
			if err != nil {
				return "", err
			}
			// FIXME this should look for user logins by ID, not hardcode the current user
			if networkid.UserID(entityURN.ID()) == client.userID {
				return client.userLogin.UserMXID, nil
			}
			return ghost.Intent.GetMXID(), nil
		},
	}
	client.matrixParser = &matrixfmt.HTMLParser{
		GetGhostDetails: func(ctx context.Context, ui id.UserID) (networkid.UserID, string, bool) {
			if ui == client.userLogin.UserMXID {
				return client.userID, client.userLogin.RemoteName, true
			}
			if userID, ok := lc.Bridge.Matrix.ParseGhostMXID(ui); !ok {
				return "", "", false
			} else if ghost, err := lc.Bridge.DB.Ghost.GetByID(ctx, userID); err != nil {
				return "", "", false
			} else {
				return userID, ghost.Name, true
			}
		},
	}
	return client
}

func (l *LinkedInClient) Connect(ctx context.Context) {
	if !l.IsLoggedIn() {
		zerolog.Ctx(ctx).Warn().Msg("user is not logged in, sending bad credentials state")
		l.userLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      "linkedin-no-auth",
			Message:    "User does not have the necessary cookies",
		})
		return
	}

	l.userLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnecting})

	// Capture the disconnect epoch BEFORE any connection work: a
	// Disconnect that lands during getConversationsBySyncToken or the
	// realtime connect must win, and an epoch read after the work
	// would always match the one it just set.
	l.feedPollLock.Lock()
	epoch := l.feedPollEpoch
	l.feedPollLock.Unlock()

	l.getConversationsBySyncToken(ctx)
	if !l.IsLoggedIn() {
		return
	}
	if err := l.client.RealtimeConnect(ctx); err != nil {
		l.userLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      "linkedin-logged-out",
			Message:    "Failed to connect to the realtime stream",
			Info:       map[string]any{"go_error": err.Error()},
		})
		return
	}
	// Start the feed poller only after the underlying client exists
	// (poll immediately; a configured room sitting empty reads broken).
	if l.main.Bridge != nil {
		// Initialize the feed portal here, before the poller and any
		// command handler can run concurrently: meta.Feed must exist
		// and be assigned exactly once, so no reader ever races an
		// assignment.
		if l.main.feedEnabled() {
			// Adopt the persisted per-login switch BEFORE creating
			// anything: a login the user disabled must not have a feed
			// room created for it on the next restart. The lookup is
			// read-only, so a missing portal simply means "not disabled".
			if home, herr := l.existingFeedPortal(ctx); herr == nil && home != nil {
				if fm := feedMetaOf(home); fm != nil {
					l.feedVarsLock.Lock()
					persistedOff := fm.Disabled
					l.feedVarsLock.Unlock()
					if persistedOff {
						l.feedPollLock.Lock()
						l.feedUserDisabled = true
						l.feedPollLock.Unlock()
					}
				}
			}
			// The switch is per-login and may have been persisted
			// only on the For You room.
			if !l.feedUserStopped() {
				if fy, herr := l.existingFeedPortalKind(ctx, feedKindForYou); herr == nil && fy != nil {
					if fm := feedMetaOf(fy); fm != nil {
						l.feedVarsLock.Lock()
						persistedOff := fm.Disabled
						l.feedVarsLock.Unlock()
						if persistedOff {
							l.feedPollLock.Lock()
							l.feedUserDisabled = true
							l.feedPollLock.Unlock()
						}
					}
				}
			}
			if !l.feedUserStopped() {
				// Create the room if it is missing, but do not re-run
				// the full room sync on every reconnect: a reconnect is
				// not a reason to put a user who left the room back in.
				if _, perr := l.feedPortalForPoll(ctx); perr != nil {
					zerolog.Ctx(ctx).Warn().Err(perr).Msg("Failed to initialize feed portal on connect")
				}
			}
		}
		// A Disconnect that landed while we were connecting must win:
		// start (and clear the disconnected flag) only if no disconnect
		// happened since this Connect began.
		l.feedPollLock.Lock()
		stillConnected := l.feedPollEpoch == epoch
		if stillConnected {
			l.feedPollDisconnected = false
		}
		l.feedPollLock.Unlock()
		if !stillConnected {
			zerolog.Ctx(ctx).Debug().Msg("Feed poller not started: login disconnected during connect")
			return
		}
		l.startFeedPoller(l.main.Bridge.BackgroundCtx)
	}
}

func (l *LinkedInClient) Disconnect() {
	// Flip the flag and cancel UNDER feedPollLock: releasing the lock
	// first lets a finishing Connect observe a live context and clear
	// the flag after we set it, orphaning an untracked poller.
	l.feedPollLock.Lock()
	l.feedPollDisconnected = true
	l.feedPollEpoch++
	cancel := l.feedPollCancel
	done := l.feedPollDone
	if cancel != nil {
		cancel()
	}
	l.feedPollLock.Unlock()
	// Wait for the poll to stop outside the lock (the poll loop reads
	// feedPollLock only briefly, to check the disconnected flag), so a
	// disconnect does not return while a poll is still fetching and
	// saving.
	if done != nil {
		<-done
	}
	l.client.RealtimeDisconnect()
}

func (l *LinkedInClient) IsLoggedIn() bool {
	return l.client.IsLoggedIn()
}

func (l *LinkedInClient) IsThisUser(ctx context.Context, userID networkid.UserID) bool {
	return l.userID == userID
}

func (l *LinkedInClient) LogoutRemote(ctx context.Context) {
	l.Disconnect()
	if !l.IsLoggedIn() {
		return
	}
	if err := l.client.Logout(ctx); err != nil {
		zerolog.Ctx(ctx).Error().Err(err).Msg("error logging out of remote")
	}
}
