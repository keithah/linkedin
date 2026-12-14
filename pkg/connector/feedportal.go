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

// Feed portal integration for the LinkedIn connector.
//
// The home-feed mirror lives in its own portal-key namespace
// (`feed/home`) so it never collides with DM conversation IDs.
// Poll bookkeeping follows the X/Meta fork rules: watermark advances
// per accepted post (persisted immediately), catch-up state persists
// before delivery, retries survive scan completion, and every feed
// portal Save holds feedVarsLock.
package connector

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

// Two feed surfaces share one poller/budget but keep separate room
// state (watermark, catch-up, retries, filters):
//
//   - feed/home: "LinkedIn - Followers (Recent)" — q=chronFeed,
//     reverse-chronological. The portal id stays feed/home so the
//     first deployment's room migrates by rename, not by rebuild.
//   - feed/foryou: "LinkedIn - For You" — q=feed, algorithmic.
//     Order is NOT chronological: polls dedupe by message id (the
//     same post resurfaces across polls) and streaming order follows
//     page order, never activity ids.
const (
	feedPortalHomeID   = "feed/home"
	feedPortalForYouID = "feed/foryou"
	feedKindRecent     = "recent"
	feedKindForYou     = "foryou"
)

func isFeedPortalID(id networkid.PortalID) bool {
	return string(id) == feedPortalHomeID || string(id) == feedPortalForYouID
}

// feedKindOf returns the feed kind for a portal id ("recent" for the
// legacy home room, "foryou" for feed/foryou, "" otherwise).
func feedKindOf(id networkid.PortalID) string {
	switch string(id) {
	case feedPortalHomeID:
		return feedKindRecent
	case feedPortalForYouID:
		return feedKindForYou
	}
	return ""
}

// feedKinds lists both feeds in poll order: Recent first, so a
// budget-exhausted tick still makes chronological progress.
func feedKinds() []string { return []string{feedKindRecent, feedKindForYou} }

// feedClientKind maps a connector kind to the transport kind.
func feedClientKind(kind string) linkedingo.FeedKind {
	if kind == feedKindForYou {
		return linkedingo.FeedKindForYou
	}
	return linkedingo.FeedKindRecent
}

func isFeedPortal(portal *bridgev2.Portal) bool {
	return portal != nil && isFeedPortalID(portal.PortalKey.ID)
}

// errFeedReadOnly is returned by every write handler on feed portals.
var errFeedReadOnly = bridgev2.WrapErrorInStatus(fmt.Errorf(
	"this is a read-only LinkedIn feed room; open the post on LinkedIn to interact")).
	WithSendNotice(true).WithIsCertain(true)

func feedMetaOf(portal *bridgev2.Portal) *FeedPortalMetadata {
	if portal == nil {
		return nil
	}
	meta, _ := portal.Metadata.(*PortalMetadata)
	if meta == nil {
		return nil
	}
	return meta.Feed
}

func (l *LinkedInClient) feedPortalKey(kind string) networkid.PortalKey {
	id := feedPortalHomeID
	if kind == feedKindForYou {
		id = feedPortalForYouID
	}
	return networkid.PortalKey{
		ID:       networkid.PortalID(id),
		Receiver: l.userLogin.ID,
	}
}

// feedVariables returns a locked snapshot copy of the room variables.
func (l *LinkedInClient) feedVariables(portal *bridgev2.Portal) *FeedVariables {
	l.feedVarsLock.Lock()
	defer l.feedVarsLock.Unlock()
	if fm := feedMetaOf(portal); fm != nil && fm.Variables != nil {
		cp := *fm.Variables
		if fm.Variables.BlockedUsers != nil {
			cp.BlockedUsers = append([]string(nil), fm.Variables.BlockedUsers...)
		}
		if fm.Variables.BlockedKeywords != nil {
			cp.BlockedKeywords = append([]string(nil), fm.Variables.BlockedKeywords...)
		}
		return &cp
	}
	return &FeedVariables{}
}

func withFeedVarsLock(locker feedLocker, fn func()) {
	locker.Lock()
	defer locker.Unlock()
	fn()
}

type feedLocker interface {
	Lock()
	Unlock()
}

// seenAuthorCap bounds per-room seen-author tracking (most recent wins).
const seenAuthorCap = 512

// recordSeenAuthorLocked adds authorID under feedVarsLock (held by caller).
func recordSeenAuthorLocked(fm *FeedPortalMetadata, authorID string) {
	if fm == nil || authorID == "" {
		return
	}
	for i, id := range fm.SeenAuthors {
		if id == authorID {
			if i > 0 {
				copy(fm.SeenAuthors[1:i+1], fm.SeenAuthors[:i])
				fm.SeenAuthors[0] = authorID
			}
			return
		}
	}
	fm.SeenAuthors = append([]string{authorID}, fm.SeenAuthors...)
	if len(fm.SeenAuthors) > seenAuthorCap {
		fm.SeenAuthors = fm.SeenAuthors[:seenAuthorCap]
	}
}

// --- Retry + error state (all guarded by feedVarsLock) -----------------

func postIDInRetry(fm *FeedPortalMetadata, id string) bool {
	if fm == nil {
		return false
	}
	return slices.Contains(fm.RetryIDs, id)
}

func postIDInRetryLocked(locker feedLocker, fm *FeedPortalMetadata, id string) bool {
	if fm == nil {
		return false
	}
	locker.Lock()
	defer locker.Unlock()
	return postIDInRetry(fm, id)
}

func recordRetryOrigin(fm *FeedPortalMetadata, id, origin string) {
	if fm.RetryGenerations == nil {
		fm.RetryGenerations = map[string]uint64{}
	}
	fm.RetryGenerations[id]++
	if !postIDInRetry(fm, id) {
		fm.RetryIDs = append(fm.RetryIDs, id)
		slices.SortFunc(fm.RetryIDs, func(a, b string) int {
			return linkedingo.CompareFeedIDs(a, b)
		})
	}
	if origin != "" {
		if fm.RetryOrigins == nil {
			fm.RetryOrigins = map[string]string{}
		}
		fm.RetryOrigins[id] = origin
	}
}

func recordRetryLocked(locker feedLocker, fm *FeedPortalMetadata, id, origin string) bool {
	if fm == nil || id == "" {
		return false
	}
	locker.Lock()
	defer locker.Unlock()
	before := len(fm.RetryIDs)
	hadOrigin := fm.RetryOrigins != nil && fm.RetryOrigins[id] != ""
	recordRetryOrigin(fm, id, origin)
	return len(fm.RetryIDs) != before || (origin != "" && !hadOrigin)
}

func clearRetry(fm *FeedPortalMetadata, id string) bool {
	if fm == nil || !postIDInRetry(fm, id) {
		return false
	}
	fm.RetryIDs = slices.DeleteFunc(fm.RetryIDs, func(x string) bool { return x == id })
	delete(fm.RetryOrigins, id)
	delete(fm.RetryGenerations, id)
	return true
}

func clearRetryLocked(locker feedLocker, fm *FeedPortalMetadata, id string) bool {
	if fm == nil || id == "" {
		return false
	}
	locker.Lock()
	defer locker.Unlock()
	return clearRetry(fm, id)
}

func retryOriginLocked(locker feedLocker, fm *FeedPortalMetadata, id string) string {
	if fm == nil {
		return ""
	}
	locker.Lock()
	defer locker.Unlock()
	if fm.RetryOrigins == nil {
		return ""
	}
	return fm.RetryOrigins[id]
}

func lastErrorOf(locker feedLocker, fm *FeedPortalMetadata) string {
	if fm == nil {
		return ""
	}
	locker.Lock()
	defer locker.Unlock()
	return fm.LastError
}

func setLastError(locker feedLocker, fm *FeedPortalMetadata, msg string) {
	if fm == nil {
		return
	}
	locker.Lock()
	defer locker.Unlock()
	fm.LastError = msg
	fm.LastErrorRev++
}

func clearLastErrorLocked(locker feedLocker, fm *FeedPortalMetadata) bool {
	if fm == nil {
		return false
	}
	locker.Lock()
	defer locker.Unlock()
	if fm.LastError == "" {
		return false
	}
	fm.LastError = ""
	fm.LastErrorRev++
	return true
}

// --- Watermark (newest delivered activity URN, never backward) ---------

func watermarkOf(locker feedLocker, fm *FeedPortalMetadata) string {
	if fm == nil {
		return ""
	}
	locker.Lock()
	defer locker.Unlock()
	return fm.LastPostID
}

func commitWatermark(locker feedLocker, fm *FeedPortalMetadata, candidate string) bool {
	if fm == nil || candidate == "" {
		return false
	}
	// Only an id with a numeric activity core may become the
	// watermark. An unorderable id (a payload variant without an
	// activity URN) sorts unpredictably against real ids, and once
	// stored it blocks every post that compares below it.
	if linkedingo.FeedIDNumeric(candidate) == "" {
		zerolog.Ctx(context.Background()).Warn().
			Str("post_id", candidate).
			Msg("Not advancing the feed watermark to an id with no numeric activity core")
		return false
	}
	locker.Lock()
	defer locker.Unlock()
	if fm.LastPostID == "" || linkedingo.CompareFeedIDs(candidate, fm.LastPostID) > 0 {
		fm.LastPostID = candidate
		return true
	}
	return false
}

// deliverGuardBlocks mirrors the X-fork guard: head polls check the
// live watermark; resumed gaps check the ORIGINAL stop watermark —
// including when it is empty (capped first seed), where gap posts
// must flow even though the live watermark already advanced.
func deliverGuardBlocks(postID, live string, resumed bool, stopBefore string) bool {
	if resumed {
		if stopBefore == "" {
			return false
		}
		return linkedingo.CompareFeedIDs(postID, stopBefore) < 0
	}
	if live == "" {
		return false
	}
	return linkedingo.CompareFeedIDs(postID, live) <= 0
}

// --- Portal ensure / chat info -----------------------------------------

func (l *LinkedInClient) ensureFeedPortalKind(ctx context.Context, kind string) (*bridgev2.Portal, error) {
	portal, err := l.main.Bridge.GetPortalByKey(ctx, l.feedPortalKey(kind))
	if err != nil {
		return nil, fmt.Errorf("get/create feed portal: %w", err)
	}
	meta, _ := portal.Metadata.(*PortalMetadata)
	if meta == nil {
		return nil, fmt.Errorf("feed portal has no metadata")
	}
	// Initialize under the same lock every other feed reader uses:
	// two concurrent callers must not race to replace the object
	// after one of them has already stored filter rules in it.
	var saveErr error
	withFeedVarsLock(&l.feedVarsLock, func() {
		if meta.Feed == nil {
			meta.Feed = &FeedPortalMetadata{}
			saveErr = portal.Save(ctx)
		}
	})
	if saveErr != nil {
		return nil, fmt.Errorf("save feed portal metadata: %w", saveErr)
	}
	// Create the Matrix room synchronously on first sight: queued
	// events for a portal without an MXID are dropped by bridgev2.
	if portal.MXID == "" {
		if err := portal.CreateMatrixRoom(ctx, l.userLogin, l.feedChatInfo(portal)); err != nil {
			return nil, fmt.Errorf("create feed room: %w", err)
		}
	} else {
		// Repair rooms created before a fix: syncing ChatInfo joins
		// the login owner, pushes room features, and sets the avatar.
		portal.UpdateInfo(ctx, l.feedChatInfo(portal), l.userLogin, nil, time.Time{})
	}
	if portal.MXID != "" {
		if dp := l.userLogin.User.DoublePuppet(ctx); dp != nil {
			if err := dp.EnsureJoined(ctx, portal.MXID); err != nil {
				zerolog.Ctx(ctx).Warn().Err(err).Msg("Failed to ensure login owner joined feed room")
			}
		}
	}
	if portal.MXID != "" && !portal.InSpace {
		userPortal := &database.UserPortal{
			UserMXID: l.userLogin.UserMXID,
			LoginID:  l.userLogin.ID,
			Portal:   portal.PortalKey,
		}
		if aerr := l.userLogin.AddPortalToSpace(ctx, portal, userPortal); aerr != nil {
			zerolog.Ctx(ctx).Warn().Err(aerr).Msg("Failed to add feed portal to space")
		}
	}
	return portal, nil
}

// existingFeedPortal returns the feed home portal only if it already
// exists and has a room. Read-only commands (`feed status`, `feed set`)
// use this so asking about the feed cannot create a room.
func (l *LinkedInClient) existingFeedPortal(ctx context.Context) (*bridgev2.Portal, error) {
	return l.existingFeedPortalKind(ctx, feedKindRecent)
}

func (l *LinkedInClient) existingFeedPortalKind(ctx context.Context, kind string) (*bridgev2.Portal, error) {
	portal, err := l.main.Bridge.GetExistingPortalByKey(ctx, l.feedPortalKey(kind))
	if err != nil {
		return nil, fmt.Errorf("get existing feed portal: %w", err)
	}
	if portal == nil || portal.MXID == "" {
		return nil, nil
	}
	return portal, nil
}

// feedPortalForPoll returns the feed portal, creating the room only
// when it does not exist yet. Unlike ensureFeedPortal it does not
// re-run room-info sync, re-join the owner, or re-add the space entry
// on every poll: doing that drags a user who left the room straight
// back into it every few minutes.
func (l *LinkedInClient) feedPortalForPoll(ctx context.Context) (*bridgev2.Portal, error) {
	return l.feedPortalForPollKind(ctx, feedKindRecent)
}

func (l *LinkedInClient) feedPortalForPollKind(ctx context.Context, kind string) (*bridgev2.Portal, error) {
	portal, err := l.existingFeedPortalKind(ctx, kind)
	if err != nil {
		return nil, err
	}
	if portal != nil && feedMetaOf(portal) != nil {
		return portal, nil
	}
	return l.ensureFeedPortalKind(ctx, kind)
}

// feedChatInfo builds static room info for the feed home room.
func (l *LinkedInClient) feedChatInfo(portal *bridgev2.Portal) *bridgev2.ChatInfo {
	name := "LinkedIn - Followers (Recent)"
	topic := "LinkedIn followers feed, most recent first (chronFeed). Read-only feed room."
	if feedKindOf(portal.PortalKey.ID) == feedKindForYou {
		name = "LinkedIn - For You"
		topic = "LinkedIn algorithmic For You feed (ranked, not chronological). Read-only feed room."
	}
	roomType := database.RoomTypeDefault
	icon := &bridgev2.Avatar{MXC: networkIconMXC}

	members := &bridgev2.ChatMemberList{
		IsFull:    false,
		MemberMap: map[networkid.UserID]bridgev2.ChatMember{},
	}
	if l.userLogin != nil {
		members.MemberMap[l.userID] = bridgev2.ChatMember{
			EventSender: bridgev2.EventSender{IsFromMe: true},
			Membership:  event.MembershipJoin,
		}
	}
	fm := feedMetaOf(portal)
	var seen []string
	if fm != nil {
		withFeedVarsLock(&l.feedVarsLock, func() {
			seen = append([]string(nil), fm.SeenAuthors...)
		})
	}
	vars := l.feedVariables(portal)
	blocked := map[string]bool{}
	for _, id := range vars.BlockedUsers {
		blocked[id] = true
	}
	for _, authorID := range seen {
		if blocked[authorID] {
			continue
		}
		ui := l.feedAuthorUserInfo(authorID)
		if ui == nil {
			continue
		}
		members.MemberMap[networkid.UserID(authorID)] = bridgev2.ChatMember{
			EventSender: bridgev2.EventSender{
				Sender:      networkid.UserID(authorID),
				SenderLogin: networkid.UserLoginID(authorID),
				IsFromMe:    networkid.UserID(authorID) == l.userID,
			},
			UserInfo:   ui,
			Membership: event.MembershipJoin,
		}
	}
	members.TotalMemberCount = len(members.MemberMap)

	return &bridgev2.ChatInfo{
		Name:           &name,
		Avatar:         icon,
		Topic:          &topic,
		Type:           &roomType,
		CanBackfill:    true,
		MessageRequest: ptr.Ptr(false),
		Members:        members,
		UserLocal:      &bridgev2.UserLocalPortalInfo{},
	}
}

// feedAuthorUserInfo builds ghost UserInfo for a feed author from the
// connector's in-memory author cache (fed by every polled page).
func (l *LinkedInClient) feedAuthorUserInfo(authorID string) *bridgev2.UserInfo {
	l.feedAuthorCacheLock.Lock()
	defer l.feedAuthorCacheLock.Unlock()
	a := l.feedAuthorCache[authorID]
	if a == nil || a.Name == "" {
		return nil
	}
	ui := &bridgev2.UserInfo{
		Name: ptr.Ptr(l.main.Config.FormatDisplayname(DisplaynameParams{
			FirstName: firstToken(a.Name),
			LastName:  restAfterToken(a.Name),
		})),
		Identifiers: []string{fmt.Sprintf("linkedin:%s", authorID)},
	}
	if a.Avatar != nil && feedMediaHostAllowed(a.Avatar.GetLargestArtifactURL()) {
		// Same allowlist as post media: an avatar URL comes from a
		// payload, so it must not point the bridge at an internal host.
		ui.Avatar = l.getAvatar(a.Avatar)
	}
	return ui
}

func firstToken(s string) string {
	if i := strings.IndexByte(s, ' '); i >= 0 {
		return s[:i]
	}
	return s
}

func restAfterToken(s string) string {
	if i := strings.IndexByte(s, ' '); i >= 0 {
		return strings.TrimSpace(s[i+1:])
	}
	return ""
}

// cacheFeedAuthors merges every level's author into the connector
// cache so ghost profiles resolve from payload data. It walks the
// whole reshare chain: delivery attributes a post to the deepest
// author, so caching only the outer two levels would leave it unknown.
func (l *LinkedInClient) cacheFeedAuthors(posts []*linkedingo.FeedPost) {
	l.feedAuthorCacheLock.Lock()
	defer l.feedAuthorCacheLock.Unlock()
	if l.feedAuthorCache == nil {
		l.feedAuthorCache = map[string]*linkedingo.FeedAuthor{}
	}
	add := func(a *linkedingo.FeedAuthor) {
		if a == nil || a.ID == "" {
			return
		}
		existing := l.feedAuthorCache[a.ID]
		if existing == nil {
			cp := *a
			l.feedAuthorCache[a.ID] = &cp
			return
		}
		if existing.Name == "" && a.Name != "" {
			existing.Name = a.Name
		}
		if existing.Avatar == nil && a.Avatar != nil {
			existing.Avatar = a.Avatar
		}
		if existing.PublicIdentifier == "" {
			existing.PublicIdentifier = a.PublicIdentifier
			existing.ProfileURL = a.ProfileURL
		}
		if existing.Headline == "" {
			existing.Headline = a.Headline
		}
	}
	for _, p := range posts {
		if p == nil {
			continue
		}
		// Every level: delivery attributes the post to the deepest
		// author (EffectiveAuthor), so a two-level walk leaves the one
		// that is actually displayed uncached.
		for _, a := range feedPostAuthors(p) {
			add(a)
		}
		for _, c := range p.InlineComments {
			if c.Author != nil {
				add(c.Author)
			}
		}
	}
}

// cachedFeedAuthor returns a copy: the cache entry is mutated by
// later polls filling in a missing name or avatar, so handing out the
// pointer would race a converter reading it.
func (l *LinkedInClient) cachedFeedAuthor(id string) *linkedingo.FeedAuthor {
	l.feedAuthorCacheLock.Lock()
	defer l.feedAuthorCacheLock.Unlock()
	a := l.feedAuthorCache[id]
	if a == nil {
		return nil
	}
	cp := *a
	return &cp
}

// knownFeedAuthors returns the ids already in the author cache.
func (l *LinkedInClient) knownFeedAuthors() map[string]bool {
	l.feedAuthorCacheLock.Lock()
	defer l.feedAuthorCacheLock.Unlock()
	known := make(map[string]bool, len(l.feedAuthorCache))
	for id := range l.feedAuthorCache {
		known[id] = true
	}
	return known
}

// feedPostAuthors lists the authors a post displays: every level of
// the reshare chain.
func feedPostAuthors(p *linkedingo.FeedPost) []*linkedingo.FeedAuthor {
	var out []*linkedingo.FeedAuthor
	for node := p; node != nil; node = node.Reshare {
		if node.Author != nil {
			out = append(out, node.Author)
		}
	}
	return out
}

// primeFeedGhost writes name/avatar onto the author's ghost directly.
// UpdateName/UpdateAvatar only — never UpdateInfo with a nil avatar,
// which marks the ghost "avatar set" with no MXC forever.
func (l *LinkedInClient) primeFeedGhost(ctx context.Context, a *linkedingo.FeedAuthor) {
	if a == nil || a.ID == "" {
		return
	}
	ghost, err := l.main.Bridge.GetGhostByID(ctx, networkid.UserID(a.ID))
	if err != nil || ghost == nil {
		zerolog.Ctx(ctx).Debug().Err(err).Str("author_id", a.ID).Msg("Failed to get feed author ghost")
		return
	}
	name := l.main.Config.FormatDisplayname(DisplaynameParams{
		FirstName: firstToken(a.Name),
		LastName:  restAfterToken(a.Name),
	})
	if a.Name != "" {
		ghost.UpdateName(ctx, name)
	}
	if a.Avatar != nil {
		// Avatars come from post payloads, like media: only let
		// LinkedIn-hosted ones through, or a member could point the
		// bridge at an internal address.
		if u := a.Avatar.GetLargestArtifactURL(); feedMediaHostAllowed(u) {
			ghost.UpdateAvatar(ctx, l.getAvatar(a.Avatar))
		}
	}
}

// feedEventSender builds the EventSender for a (possibly reshared) post.
func (l *LinkedInClient) feedEventSender(post *linkedingo.FeedPost) bridgev2.EventSender {
	eff := post.EffectiveAuthor()
	authorID := ""
	if eff != nil {
		authorID = eff.ID
	}
	if authorID == "" && post.Author != nil {
		authorID = post.Author.ID
	}
	return bridgev2.EventSender{
		Sender:      networkid.UserID(authorID),
		SenderLogin: networkid.UserLoginID(authorID),
		IsFromMe:    authorID == string(l.userID),
	}
}

// feedRetryOrigin normalizes a poll cursor into a retry origin.
// fetchFeedPage treats "" as offset 0, but retry bookkeeping treats ""
// as "no origin", so without this a post that failed on the head page
// could never be re-fetched.
func feedRetryOrigin(origin string) string {
	if origin == "" {
		return "0"
	}
	return origin
}

// groupFeedRetriesByOrigin buckets pending retry IDs by their saved
// page origin, preserving first-seen origin order so the oldest origins
// are served first, and returns the IDs whose origin was already
// dropped (they can no longer be fetched).
func groupFeedRetriesByOrigin(ids []string, origins map[string]string) (order []string, byOrigin map[string][]string, noOrigin []string) {
	byOrigin = map[string][]string{}
	for _, id := range ids {
		origin := origins[id]
		if origin == "" {
			noOrigin = append(noOrigin, id)
			continue
		}
		if _, seen := byOrigin[origin]; !seen {
			order = append(order, origin)
		}
		byOrigin[origin] = append(byOrigin[origin], id)
	}
	return order, byOrigin, noOrigin
}

// checkpointFeedPending records the catch-up cursor before delivery and
// restores the previous values when the save fails, so the batch stays
// replayable instead of leaving an in-memory cursor pointing past
// posts that were never delivered.
func checkpointFeedPending(fm *FeedPortalMetadata, cursor, stop string, save func() error) error {
	if fm == nil {
		return nil
	}
	prevCursor, prevStop, prevActive, prevFailures := fm.PendingCursor, fm.PendingStopBefore, fm.PendingActive, fm.PendingFailures
	fm.PendingCursor = cursor
	fm.PendingStopBefore = stop
	fm.PendingActive = true
	// Progress was made at this offset: reset the consecutive-failure
	// count so only a stuck offset is eventually abandoned.
	fm.PendingFailures = 0
	if err := save(); err != nil {
		fm.PendingCursor, fm.PendingStopBefore, fm.PendingActive, fm.PendingFailures = prevCursor, prevStop, prevActive, prevFailures
		return err
	}
	return nil
}

// ageOriginlessFeedRetries counts one attempt for every pending retry
// whose saved origin was dropped (the post is no longer fetchable).
// Without this they are skipped forever: the retry pass cannot fetch
// them, so nothing else would ever advance their generation. Caller
// must hold feedVarsLock.
func ageOriginlessFeedRetries(fm *FeedPortalMetadata, ids []string) {
	for _, id := range ids {
		if fm.RetryGenerations == nil {
			fm.RetryGenerations = map[string]uint64{}
		}
		fm.RetryGenerations[id]++
		delete(fm.RetryOrigins, id)
	}
}

// feedUserStopped reports whether the feed must not touch LinkedIn for
// this login: the user disabled it, or a reset is rebuilding the room.
func (l *LinkedInClient) feedUserStopped() bool {
	l.feedPollLock.Lock()
	defer l.feedPollLock.Unlock()
	return l.feedUserDisabled || l.feedResetting
}

// bumpFeedRetryAttemptLocked counts one failed attempt for a post.
// dropOrigin clears the saved cursor, so the next poll does not spend a
// request re-fetching a page that can no longer contain the post; the
// entry then ages out through the originless path in
// retryFailedFeedPosts, which counts an attempt per poll so it can
// still be pruned.
func bumpFeedRetryAttemptLocked(locker feedLocker, fm *FeedPortalMetadata, id string, dropOrigin bool) {
	if fm == nil || id == "" {
		return
	}
	locker.Lock()
	defer locker.Unlock()
	if fm.RetryGenerations == nil {
		fm.RetryGenerations = map[string]uint64{}
	}
	fm.RetryGenerations[id]++
	if dropOrigin {
		delete(fm.RetryOrigins, id)
	}
}

// pruneFeedRetriesLocked drops retry entries that have exhausted their
// attempts, and trims the OLDEST entries past the list cap (RetryIDs
// is kept oldest-first by recordRetryOrigin) so a persistently failing
// post cannot grow portal metadata forever.
// Returns the dropped post IDs. Caller must hold feedVarsLock.
func pruneFeedRetriesLocked(fm *FeedPortalMetadata, maxAttempts, maxList int) []string {
	if fm == nil {
		return nil
	}
	var dropped []string
	keep := fm.RetryIDs[:0]
	for _, id := range fm.RetryIDs {
		if fm.RetryGenerations[id] >= uint64(maxAttempts) {
			dropped = append(dropped, id)
			delete(fm.RetryOrigins, id)
			delete(fm.RetryGenerations, id)
			continue
		}
		keep = append(keep, id)
	}
	fm.RetryIDs = keep
	if maxList > 0 && len(fm.RetryIDs) > maxList {
		excess := len(fm.RetryIDs) - maxList
		for _, id := range fm.RetryIDs[:excess] {
			dropped = append(dropped, id)
			delete(fm.RetryOrigins, id)
			delete(fm.RetryGenerations, id)
		}
		fm.RetryIDs = append([]string(nil), fm.RetryIDs[excess:]...)
	}
	return dropped
}

func (l *LinkedInClient) noteFeedError(ctx context.Context, portal *bridgev2.Portal, err error) {
	fm := feedMetaOf(portal)
	if fm == nil {
		return
	}
	setLastError(&l.feedVarsLock, fm, err.Error())
	withFeedVarsLock(&l.feedVarsLock, func() {
		if saveErr := portal.Save(ctx); saveErr != nil {
			zerolog.Ctx(ctx).Warn().Err(saveErr).Msg("Failed to save feed error state")
		}
	})
}

// sortFeedOldestFirst sorts posts ascending by activity id ONLY.
// Timestamps must not lead: a reshare takes its original's (older)
// time, so a timestamp-led sort can deliver a higher-id reshare
// before a lower-id original in the same batch, commit that higher
// id as the watermark, and the delivery guard then silently drops
// the lower-id post. Live payloads serve no timestamps anyway, so
// id order is the only honest ordering (ids are ms-snowflakes).
func sortFeedOldestFirst(posts []*linkedingo.FeedPost) {
	slices.SortFunc(posts, func(a, b *linkedingo.FeedPost) int {
		if a == nil || b == nil {
			return 0
		}
		return linkedingo.CompareFeedIDs(a.ID, b.ID)
	})
}
