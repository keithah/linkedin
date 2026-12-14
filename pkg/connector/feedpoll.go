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

// Feed polling and management commands for the LinkedIn connector.
//
// The poller is per-login: it fetches chronFeed pages and delivers
// new posts to the home room. Failures degrade to "feed paused +
// logged" and never touch DMs. LinkedIn restricts accounts around
// ~250 requests/day, so the poller carries a soft daily cap with
// headroom for scroll backfill.
//
// Bookkeeping (adapted from the X/Meta forks, see matrix-bridge-
// operations): catch-up state persists before delivery; the
// watermark advances per accepted post and is saved immediately;
// delivery failures record retry IDs that survive scan completion;
// every feed portal Save holds feedVarsLock.
package connector

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

const (
	// defaultFeedPollInterval is deliberately slower than the X fork's
	// 120s: LinkedIn restricts accounts around ~250 requests/day, and
	// the poller must fit a whole day under defaultDailyRequestCap.
	// Both feeds share the ticker and budget, so the default covers
	// two feeds: 1200s is ~72 ticks/day × 2 feeds ≈ 144 requests,
	// leaving headroom under the 200 cap for catch-up and backfill.
	defaultFeedPollInterval = 1200 * time.Second
	defaultDailyRequestCap  = 200
	// minPollIntervalSecs stops `feed set poll_interval 1`, which
	// would burn the daily cap (and LinkedIn's tolerance) in minutes.
	minPollIntervalSecs = 60
	// maxPollCatchupPages bounds one poll's catch-up fetches.
	maxPollCatchupPages = 3
	// feedFetchCount is the chronFeed page size requested per poll.
	feedFetchCount = "10"
	// feedFetchTimeout bounds one chronFeed request: LinkedIn
	// sometimes accepts a request and then stops sending the body,
	// which would otherwise wedge the poller (and its ticker) forever.
	feedFetchTimeout = 60 * time.Second
	// maxFeedRetryPerPoll bounds origin re-fetches per poll;
	// maxFeedRetryAttempts bounds how often one post is retried
	// before its retry entry is dropped, so metadata cannot grow
	// without limit.
	maxFeedRetryPerPoll  = 2
	maxFeedRetryAttempts = 5
	maxFeedRetryListSize = 32
)

func (lc *LinkedInConnector) feedEnabled() bool {
	return lc != nil && lc.Config.Feed.Enabled
}

const maxPollIntervalSecs = int(^uint64(0) >> 33)

func validPollIntervalSecs(secs int) bool {
	return secs >= minPollIntervalSecs && secs <= maxPollIntervalSecs
}

func (l *LinkedInClient) feedPollInterval(ctx context.Context) time.Duration {
	// The shared ticker polls BOTH kinds, so the effective cadence is
	// the smallest valid per-room interval (falling back to config).
	// Reading only the Recent room's vars meant a For You
	// `feed set poll_interval` was accepted and displayed but never
	// affected the loop. The DB lookups take the poller's context so
	// a disconnect can cancel a stuck lookup instead of waiting on
	// it (the caller then falls back to config below).
	if l != nil && l.main != nil && l.main.Bridge != nil {
		best := 0
		for _, kind := range feedKinds() {
			home, err := l.main.Bridge.GetExistingPortalByKey(ctx, l.feedPortalKey(kind))
			if err != nil || home == nil {
				continue
			}
			if v := l.feedVariables(home); v != nil && validPollIntervalSecs(v.PollIntervalSecs) {
				if best == 0 || v.PollIntervalSecs < best {
					best = v.PollIntervalSecs
				}
			}
		}
		if best != 0 {
			return time.Duration(best) * time.Second
		}
	}
	if l != nil && l.main != nil {
		secs := l.main.Config.Feed.PollIntervalSecs
		if validPollIntervalSecs(secs) {
			return time.Duration(secs) * time.Second
		}
		if secs != 0 {
			zerolog.Ctx(ctx).Warn().
				Int("poll_interval_secs", secs).
				Int("min_secs", minPollIntervalSecs).
				Msg("Config feed.poll_interval_secs is outside the allowed range; using the default")
		}
	}
	return defaultFeedPollInterval
}

func (l *LinkedInClient) feedDailyCap() int {
	if l != nil && l.main != nil && l.main.Config.Feed.DailyRequestCap > 0 {
		return l.main.Config.Feed.DailyRequestCap
	}
	return defaultDailyRequestCap
}

// reserveFeedRequest counts one feed request against today's budget.
// Returns false when the cap is reached (poll skips fetching).
func (l *LinkedInClient) reserveFeedRequest() bool {
	l.feedBudgetLock.Lock()
	defer l.feedBudgetLock.Unlock()
	day := time.Now().UTC().Format("2006-01-02")
	if l.feedBudgetDay != day {
		l.feedBudgetDay = day
		l.feedRequestsToday = 0
	}
	if l.feedRequestsToday >= l.feedDailyCap() {
		return false
	}
	l.feedRequestsToday++
	return true
}

func (l *LinkedInClient) feedRequestsUsed() (int, string) {
	l.feedBudgetLock.Lock()
	defer l.feedBudgetLock.Unlock()
	day := time.Now().UTC().Format("2006-01-02")
	used := l.feedRequestsToday
	if l.feedBudgetDay != day {
		used = 0
	}
	return used, day
}

// --- Poller lifecycle ----------------------------------------------------

func (l *LinkedInClient) startFeedPoller(ctx context.Context) bool {
	if l.main == nil || !l.main.feedEnabled() || l.client == nil {
		return false
	}
	// Adopt the persisted per-login switch before starting: a user who
	// ran `feed disable` must not have polling resume after a restart.
	// Disable persists to BOTH rooms, but a login may only have the
	// For You room — check both kinds, not just Recent.
	for _, kind := range feedKinds() {
		home, err := l.existingFeedPortalKind(ctx, kind)
		if err != nil || home == nil {
			continue
		}
		if fm := feedMetaOf(home); fm != nil {
			l.feedVarsLock.Lock()
			persistedOff := fm.Disabled
			l.feedVarsLock.Unlock()
			if persistedOff {
				l.feedPollLock.Lock()
				l.feedUserDisabled = true
				l.feedPollLock.Unlock()
				return false
			}
		}
	}
	pollCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	l.feedPollLock.Lock()
	if l.feedPollDisconnected || l.feedUserDisabled {
		l.feedPollLock.Unlock()
		cancel()
		return false
	}
	old := l.feedPollCancel
	oldDone := l.feedPollDone
	l.feedPollCancel = cancel
	l.feedPollDone = done
	l.feedPollLock.Unlock()
	if old != nil {
		old()
	}
	if oldDone != nil {
		<-oldDone
	}
	go func() {
		defer close(done)
		l.feedPollLoop(pollCtx)
	}()
	return true
}

func (l *LinkedInClient) stopFeedPoller() {
	l.feedPollLock.Lock()
	cancel := l.feedPollCancel
	done := l.feedPollDone
	l.feedPollLock.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	for {
		l.feedPollLock.Lock()
		curCancel, curDone := l.feedPollCancel, l.feedPollDone
		next := nextStopGeneration(done, curDone)
		if next == nil {
			if curDone == done && done != nil {
				l.feedPollDone = nil
				l.feedPollCancel = nil
			}
			l.feedPollLock.Unlock()
			break
		}
		l.feedPollLock.Unlock()
		if curCancel != nil {
			curCancel()
		}
		<-curDone
		done = curDone
	}
}

func nextStopGeneration(tracked, installed chan struct{}) chan struct{} {
	if installed == nil || installed == tracked {
		return nil
	}
	return installed
}

func (l *LinkedInClient) feedPollLoop(ctx context.Context) {
	l.feedPollOnce(ctx)
	interval := l.feedPollInterval(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			l.feedPollOnce(ctx)
			if next := l.feedPollInterval(ctx); next != interval {
				interval = next
				ticker.Reset(interval)
			}
		}
	}
}

// fetchFeedPageKind performs one fetch for the given feed kind and
// spends budget.
func (l *LinkedInClient) fetchFeedPageKind(ctx context.Context, kind, start string) (*linkedingo.FeedPage, error) {
	if l.client == nil || !l.client.IsLoggedIn() {
		return nil, fmt.Errorf("not logged in")
	}
	// Every fetch path (ticker, manual `feed home`, status, backfill,
	// retries) funnels through here, so the per-login disable switch
	// is enforced at the one choke point: a manual poll already in
	// flight cannot start another request after `feed disable`.
	if l.feedUserStopped() {
		return nil, errFeedDisabled
	}
	// Restore the shared counter from every portal BEFORE reserving:
	// poll, backfill, status and retries all pass through here, and a
	// restart that read only one portal's snapshot could spend past
	// the cap.
	l.adoptAllFeedBudgets(ctx)
	if !l.reserveFeedRequest() {
		return nil, errFeedBudgetExhausted
	}
	// Per-fetch deadline: the LinkedIn HTTP client has no overall
	// timeout, so a stalled body would pin the poller and its ticker.
	fetchCtx, cancel := context.WithTimeout(ctx, feedFetchTimeout)
	defer cancel()
	return l.client.GetFeedPageKind(fetchCtx, feedClientKind(kind), start, feedFetchCount)
}

var errFeedBudgetExhausted = fmt.Errorf("daily feed request budget exhausted")

var errFeedDisabled = fmt.Errorf("feed disabled for this login")

// adoptPersistedFeedBudget restores today's request count after a
// restart, so reconnecting cannot reset the soft daily cap.
func (l *LinkedInClient) adoptPersistedFeedBudget(fm *FeedPortalMetadata) {
	if fm == nil {
		return
	}
	l.feedVarsLock.Lock()
	pDay, pCount := fm.BudgetDay, fm.BudgetRequests
	l.feedVarsLock.Unlock()
	day := time.Now().UTC().Format("2006-01-02")
	if pDay != day {
		return
	}
	l.feedBudgetLock.Lock()
	defer l.feedBudgetLock.Unlock()
	if l.feedBudgetDay != day {
		l.feedBudgetDay = day
		l.feedRequestsToday = 0
	}
	if pCount > l.feedRequestsToday {
		l.feedRequestsToday = pCount
	}
}

// persistFeedBudget writes today's request count to the portal, so the
// count survives a bridge restart.
func (l *LinkedInClient) persistFeedBudget(ctx context.Context, portal *bridgev2.Portal, fm *FeedPortalMetadata) {
	if fm == nil {
		return
	}
	l.feedVarsLock.Lock()
	// Read, adopt and write under ONE hold. Releasing between them lets
	// two overlapping callers (a poll and a backfill page) each write a
	// snapshot that predates the other, so the persisted count can go
	// backwards and the day can spend past its cap after a restart.
	used, day := l.feedRequestsUsed()
	if fm.BudgetDay == day && fm.BudgetRequests > used {
		// The persisted value is newer than the in-memory snapshot:
		// raise the counter instead of dropping those spends.
		used = fm.BudgetRequests
		l.feedBudgetLock.Lock()
		if l.feedBudgetDay != day {
			l.feedBudgetDay = day
			l.feedRequestsToday = 0
		}
		if used > l.feedRequestsToday {
			l.feedRequestsToday = used
		}
		l.feedBudgetLock.Unlock()
	}
	changed := fm.BudgetDay != day || fm.BudgetRequests != used
	fm.BudgetDay = day
	fm.BudgetRequests = used
	if changed {
		// The poll context can be at its deadline by the time this runs
		// (it is deferred); the write must still land.
		if err := portal.Save(context.WithoutCancel(ctx)); err != nil {
			zerolog.Ctx(ctx).Debug().Err(err).Msg("Failed to persist feed budget")
		}
	}
	l.feedVarsLock.Unlock()
}

// feedPollPlan is the pure scheduling decision for one poll: what to
// resume from, where to stop, whether to deliver in seed mode, and
// whether an incomplete scan should persist a catch-up gap.
//
// The seed case is the subtle one: with no watermark there is nothing
// to stop at, so persisting a gap would make every later poll "resume"
// a gap with an empty stop — which can only ever end on the page cap,
// crawling the whole feed three pages at a time forever. A seed poll
// is therefore a bounded first batch: it delivers what it fetched, the
// watermark it sets bounds every later head poll, and scroll backfill
// serves older history.
func feedPollPlan(resumed bool, watermark, pendingStop string) (stopBefore string, seedMode, persistentGap bool) {
	if resumed {
		return pendingStop, false, true
	}
	if watermark == "" {
		return "", true, false
	}
	return watermark, false, true
}

// feedPollOnce polls both feeds once, Recent first. Each kind runs
// its own full poll state machine (watermark/catch-up/retries) over
// its own portal; the daily request budget is shared, so a
// budget-exhausted Recent poll leaves For You skipped for this tick.
// adoptAllFeedBudgets restores today's shared request count from every
// feed portal before anything reserves capacity. Each portal persists
// its own snapshot, so reading only one undercounts after a restart and
// lets the day spend past the cap; poll, backfill, retries and status
// all reserve against the same counter.
func (l *LinkedInClient) adoptAllFeedBudgets(ctx context.Context) {
	for _, kind := range feedKinds() {
		if p, err := l.existingFeedPortalKind(ctx, kind); err == nil && p != nil {
			l.adoptPersistedFeedBudget(feedMetaOf(p))
		}
	}
}

func (l *LinkedInClient) feedPollOnce(ctx context.Context) {
	for _, kind := range feedKinds() {
		l.feedPollOnceKind(ctx, kind)
	}
}

// feedPollOnceKind fetches due pages and delivers new posts for one
// feed kind.
func (l *LinkedInClient) feedPollOnceKind(ctx context.Context, kind string) {
	if kind == feedKindForYou {
		l.feedPollForYou(ctx)
		return
	}
	// Guard the nil-client trap: a dead session clears the client
	// path; polling with a nil client panics downstream. Bail
	// quietly (no error state) when there is no session.
	if l.client == nil || !l.client.IsLoggedIn() {
		return
	}
	// A manual poll (`feed home`) runs on the bridge-wide context, so
	// it must respect the disconnect flag itself or it would keep
	// fetching and delivering after the login went away.
	l.feedPollLock.Lock()
	disconnected := l.feedPollDisconnected
	l.feedPollLock.Unlock()
	if disconnected {
		return
	}
	// `feed disable` and an in-flight `feed reset` both mean "do not
	// touch LinkedIn for this login".
	if l.feedUserStopped() {
		return
	}
	// Room creation can itself trigger a backfill, which takes this
	// lock. Create or resolve the portal BEFORE acquiring it, or the
	// two paths deadlock on the same goroutine.
	portal, err := l.feedPortalForPollKind(ctx, kind)
	if err != nil {
		zerolog.Ctx(ctx).Error().Err(err).Msg("Failed to ensure feed home portal")
		return
	}
	fm := feedMetaOf(portal)
	if fm == nil {
		return
	}

	// One poll at a time. The ticker, `feed home`, and the retry pass
	// must never interleave: overlapping polls double-spend the daily
	// budget, race on the pending cursor, and re-convert the same
	// posts. A concurrent trigger is simply skipped, not queued.
	if !l.feedPollRunLock.TryLock() {
		return
	}
	defer l.feedPollRunLock.Unlock()

	log := zerolog.Ctx(ctx).With().Str("component", "feed_poll").Str("feed_kind", kind).Logger()
	ctx = log.WithContext(ctx)

	// Bound the whole poll, not just one post: per-post conversion and
	// delivery can each take minutes, and the run lock must not be held
	// for an unbounded stretch.
	pollCtx, cancelPoll := context.WithTimeout(ctx, feedPollMaxDuration)
	defer cancelPoll()
	ctx = pollCtx

	// Resume an interrupted catch-up gap; otherwise start at the head
	// and stop AT THE LIVE WATERMARK. Without that stop a head poll
	// can never reach stopCaughtUp, so every poll crawls one cap
	// further into the backlog and new posts at the head wait behind
	// the whole older feed.
	l.adoptPersistedFeedBudget(fm)
	// Persist the day's request count on every exit path, including
	// the early returns below, so a restart cannot undercount.
	defer l.persistFeedBudget(ctx, portal, fm)

	l.feedVarsLock.Lock()
	resumed := fm.PendingActive || fm.PendingCursor != "" || fm.PendingStopBefore != ""
	startCursor := fm.PendingCursor
	pendingStop := fm.PendingStopBefore
	watermark := fm.LastPostID
	l.feedVarsLock.Unlock()

	// Whether this is a seed is decided by the plan (no watermark), not
	// by the caller: a caller-supplied flag was accepted and ignored,
	// which read like a knob that did nothing.
	stopBefore, seed, persistentGap := feedPollPlan(resumed, watermark, pendingStop)
	log = log.With().Bool("seed", seed).Bool("resumed", resumed).Logger()
	ctx = log.WithContext(ctx)
	gapEnded := false

	res := l.collectFeedPagesKind(ctx, kind, startCursor, stopBefore, maxPollCatchupPages)
	if res.FetchErr != nil {
		if res.FetchErr == errFeedBudgetExhausted {
			// The budget ran out mid-scan: the pages already fetched
			// are still new posts. Dropping them would re-fetch the
			// same pages tomorrow and never make progress.
			if len(res.Posts) == 0 {
				// An all-promoted page can still have advanced the
				// scan cursor before the budget ran out; dropping
				// that progress re-fetches the same page every day.
				// Only a real catch-up gap is checkpointed, and it
				// keeps its original stop: a seed has no lower bound
				// to restore, and resuming without `stopBefore` would
				// let the next poll walk past the live watermark.
				if res.BottomCursor != "" && persistentGap {
					withFeedVarsLock(&l.feedVarsLock, func() {
						fm.PendingCursor = res.BottomCursor
						fm.PendingStopBefore = stopBefore
						fm.PendingActive = true
						_ = portal.Save(ctx)
					})
				}
				log.Info().Msg("Feed poll skipped: daily request budget exhausted")
				return
			}
			log.Info().Int("posts", len(res.Posts)).Msg("Feed budget exhausted mid-poll; delivering collected posts")
		} else {
			log.Err(res.FetchErr).Msg("Feed fetch failed; poll paused (DMs unaffected)")
			l.noteFeedError(ctx, portal, res.FetchErr)
			// A gap that keeps failing would be resumed forever, so
			// polling would never get back to the head. After a few
			// consecutive failures at the same offset, drop the gap and
			// let the next poll start from the head.
			// A cancelled poll is not evidence that this offset is
			// permanently broken. A per-request timeout (the 60s
			// fetch deadline expiring while the poll itself is
			// alive) IS: without counting it, a stalling offset is
			// retried forever and the poller never returns to the
			// head.
			if resumed && !errors.Is(res.FetchErr, context.Canceled) && !(errors.Is(res.FetchErr, context.DeadlineExceeded) && ctx.Err() != nil) {
				var cleared bool
				withFeedVarsLock(&l.feedVarsLock, func() {
					fm.PendingFailures++
					if fm.PendingFailures >= maxFeedGapFailures {
						fm.PendingCursor = ""
						fm.PendingStopBefore = ""
						fm.PendingActive = false
						fm.PendingFailures = 0
						cleared = true
					}
					_ = portal.Save(ctx)
				})
				if cleared {
					log.Warn().Msg("Feed catch-up failed repeatedly at the same offset; dropped the gap and returning to the head")
				}
			}
			// Deliver whatever was collected before the failure.
			if len(res.Posts) == 0 {
				return
			}
		}
	}

	known := l.knownFeedAuthors()
	l.cacheFeedAuthors(res.Posts)
	// Prime ghosts only for authors seen for the first time: each push
	// costs a ghost lookup plus name/avatar updates, and the cache
	// already holds everyone from earlier polls.
	for _, p := range res.Posts {
		if p == nil {
			continue
		}
		for _, a := range feedPostAuthors(p) {
			if a != nil && a.ID != "" && !known[a.ID] {
				l.primeFeedGhost(ctx, a)
			}
		}
		for _, c := range p.InlineComments {
			if c.Author != nil && c.Author.ID != "" && !known[c.Author.ID] {
				l.primeFeedGhost(ctx, c.Author)
			}
		}
	}

	// Persist catch-up/resume state BEFORE delivery when the scan did
	// not complete: a blocked or crashed delivery must resume from the
	// saved origin, not lose the gap. If the save fails, stop here —
	// delivering would advance the watermark with no durable
	// continuation for the interrupted scan. A bounded seed poll has no
	// gap to persist (see feedPollPlan).
	if !pollStopCompleted(res.Reason) && persistentGap {
		// A repeated offset means the same page came back at the same
		// position (whether on the first page or a later one). The
		// collector reports it as its own stop reason; the cursor
		// comparison catches a repeat it could not classify. Either
		// way, persisting that cursor would make every later poll
		// resume the same spot, so end the gap and fall back to a
		// normal head poll.
		if res.Reason == stopRepeatedCursor || (res.BottomCursor != "" && res.BottomCursor == startCursor) {
			log.Warn().Str("cursor", res.BottomCursor).Msg("Feed catch-up cursor did not advance; ending the gap")
			withFeedVarsLock(&l.feedVarsLock, func() {
				fm.PendingCursor = ""
				fm.PendingStopBefore = ""
				fm.PendingActive = false
				_ = portal.Save(ctx)
			})
			// The posts already collected came from the gap position,
			// which is OLDER than the watermark. Recomputing a head
			// poll with the watermark as the stop would make the
			// delivery guard skip every one of them, so deliver this
			// batch in seed mode (no position guard; the watermark
			// still advances monotonically per post) and let the next
			// poll start from the head.
			seed = true
			resumed = false
			stopBefore = ""
			persistentGap = false
			gapEnded = true
		}
	}
	if !pollStopCompleted(res.Reason) && persistentGap {
		var saveErr error
		withFeedVarsLock(&l.feedVarsLock, func() {
			// Checkpoint the position this scan STARTED from, not the
			// one it ended at: the batch below is not delivered yet, and
			// a crash mid-batch must re-fetch it rather than skip past
			// posts that are now older than the watermark. The advanced
			// cursor is saved after the batch is handled.
			saveErr = checkpointFeedPending(fm, startCursor, stopBefore, func() error {
				return portal.Save(ctx)
			})
		})
		if saveErr != nil {
			log.Error().Err(saveErr).Msg("Failed to save feed catch-up state; not delivering this batch")
			return
		}
	}

	// Deliver oldest-first. The watermark advances per accepted
	// post inside deliverFeedPostBatch.
	for _, post := range res.Posts {
		if post == nil {
			continue
		}
		filtered := l.filterFeedPosts([]*linkedingo.FeedPost{post}, portal)
		l.deliverFeedPostBatch(ctx, portal, post, filtered, seed, resumed, stopBefore, res.originForPost(post))
	}

	// Scan finished: clear pending state only on completion.
	if pollStopCompleted(res.Reason) && resumed {
		withFeedVarsLock(&l.feedVarsLock, func() {
			fm.PendingCursor = ""
			fm.PendingStopBefore = ""
			fm.PendingActive = false
			_ = portal.Save(ctx)
		})
	} else if !pollStopCompleted(res.Reason) && persistentGap && !gapEnded {
		// The batch above has been handled (delivered, filtered, or
		// recorded for retry); only now may the catch-up cursor move
		// past it. A capped HEAD poll also records the bottom cursor
		// for scroll continuity in the same save.
		withFeedVarsLock(&l.feedVarsLock, func() {
			_ = checkpointFeedPending(fm, res.BottomCursor, stopBefore, func() error {
				return portal.Save(ctx)
			})
			if !resumed {
				fm.LastBottomCursor = res.BottomCursor
				_ = portal.Save(ctx)
			}
		})
	} else if !resumed && !gapEnded {
		// Head poll (or a bounded seed): record the bottom cursor for
		// scroll continuity. A capped head poll still has somewhere to
		// resume from on the next scan. skip when a stuck gap just
		// ended: that cursor is the one that failed to advance, and
		// storing it would anchor scroll backfill on a dead offset.
		withFeedVarsLock(&l.feedVarsLock, func() {
			fm.LastBottomCursor = res.BottomCursor
			_ = portal.Save(ctx)
		})
	}
	// Every poll that reached delivery counts as polled, including a
	// resumed catch-up poll that is still working through a gap: a
	// gap can span many polls, and `feed status` must not report a
	// stale time for the whole of it. Folded into one save with the
	// error clear below to keep a poll's metadata writes down to one
	// (two on a head poll, which also records the bottom cursor).
	// Clearing the error takes the lock itself, so it must run outside
	// the save block below (the lock is not reentrant).
	if res.FetchErr == nil {
		clearLastErrorLocked(&l.feedVarsLock, fm)
	}
	withFeedVarsLock(&l.feedVarsLock, func() {
		fm.LastPolledMS = time.Now().UnixMilli()
		_ = portal.Save(ctx)
	})

	// Retry posts whose conversion or queueing failed earlier. Doing
	// this by saved origin (not by hoping they reappear in a later
	// scan) is what makes the retry bookkeeping real.
	// The poll has a deadline. Running the retry pass after it expired
	// would only burn retry attempts on requests that cannot complete.
	if ctx.Err() == nil {
		l.retryFailedFeedPosts(ctx, portal, fm)
	}
}

// feedPollForYou polls the algorithmic feed: ONE head page per tick,
// delivered in page (rank) order. There is deliberately no
// watermark/catch-up here: the algo feed is not id-ordered, the same
// post resurfaces across polls, and "caught up" is meaningless.
// Dedupe is by message id — bridgev2 rejects a re-queued post id, so
// resurfaced posts are dropped without a second copy. Streaming
// order follows page order: the rank LinkedIn chose, not post time.
func (l *LinkedInClient) feedPollForYou(ctx context.Context) {
	if l.client == nil || !l.client.IsLoggedIn() {
		return
	}
	l.feedPollLock.Lock()
	disconnected := l.feedPollDisconnected
	l.feedPollLock.Unlock()
	if disconnected || l.feedUserStopped() {
		return
	}
	portal, err := l.feedPortalForPollKind(ctx, feedKindForYou)
	if err != nil {
		zerolog.Ctx(ctx).Error().Err(err).Msg("Failed to ensure For You portal")
		return
	}
	fm := feedMetaOf(portal)
	if fm == nil {
		return
	}
	if !l.feedPollRunLock.TryLock() {
		return
	}
	defer l.feedPollRunLock.Unlock()

	log := zerolog.Ctx(ctx).With().Str("component", "feed_poll").Str("feed_kind", feedKindForYou).Logger()
	ctx = log.WithContext(ctx)
	pollCtx, cancelPoll := context.WithTimeout(ctx, feedPollMaxDuration)
	defer cancelPoll()
	ctx = pollCtx

	l.adoptPersistedFeedBudget(fm)
	defer l.persistFeedBudget(ctx, portal, fm)

	page, err := l.fetchFeedPageKind(ctx, feedKindForYou, "")
	if err != nil {
		if err == errFeedBudgetExhausted {
			log.Info().Msg("For You poll skipped: daily request budget exhausted")
			return
		}
		log.Err(err).Msg("For You fetch failed; poll paused (DMs unaffected)")
		l.noteFeedError(ctx, portal, err)
		return
	}
	if page == nil || len(page.Posts) == 0 {
		withFeedVarsLock(&l.feedVarsLock, func() {
			fm.LastPolledMS = time.Now().UnixMilli()
			_ = portal.Save(ctx)
		})
		return
	}

	known := l.knownFeedAuthors()
	l.cacheFeedAuthors(page.Posts)
	for _, p := range page.Posts {
		if p == nil {
			continue
		}
		for _, a := range feedPostAuthors(p) {
			if a != nil && a.ID != "" && !known[a.ID] {
				l.primeFeedGhost(ctx, a)
			}
		}
		for _, c := range p.InlineComments {
			if c.Author != nil && c.Author.ID != "" && !known[c.Author.ID] {
				l.primeFeedGhost(ctx, c.Author)
			}
		}
	}

	// Page order = rank order. Deliver as-is; do NOT sort by id.
	for _, post := range page.Posts {
		if post == nil {
			continue
		}
		filtered := l.filterFeedPosts([]*linkedingo.FeedPost{post}, portal)
		if len(filtered) == 0 {
			continue
		}
		// Seed mode: no watermark guard. Dedup is bridgev2's
		// message-id check inside QueueRemoteEvent; a resurfaced
		// post is rejected there and recorded as a retry (harmless:
		// the retry pass re-queues, is rejected again, and ages out).
		l.deliverFeedPostBatch(ctx, portal, post, filtered, true, false, "", "0")
	}

	clearLastErrorLocked(&l.feedVarsLock, fm)
	withFeedVarsLock(&l.feedVarsLock, func() {
		fm.LastPolledMS = time.Now().UnixMilli()
		_ = portal.Save(ctx)
	})
	if ctx.Err() == nil {
		l.retryFailedFeedPosts(ctx, portal, fm)
	}
}

// retryFailedFeedPosts re-fetches the saved origin page of failed
// posts, bounded per poll and per post, and prunes entries that have
// exhausted their attempts so feed metadata cannot grow forever.
func (l *LinkedInClient) retryFailedFeedPosts(ctx context.Context, portal *bridgev2.Portal, fm *FeedPortalMetadata) {
	if fm == nil {
		return
	}
	l.feedVarsLock.Lock()
	ids := append([]string(nil), fm.RetryIDs...)
	origins := make(map[string]string, len(fm.RetryOrigins))
	for k, v := range fm.RetryOrigins {
		origins[k] = v
	}
	l.feedVarsLock.Unlock()
	if len(ids) == 0 {
		return
	}
	log := zerolog.Ctx(ctx).With().Str("component", "feed_retry").Logger()
	// Group pending IDs by origin so one fetched page serves every
	// failed post that shares it, within the per-poll fetch cap.
	originOrder, byOrigin, noOrigin := groupFeedRetriesByOrigin(ids, origins)
	// Entries whose origin was dropped can no longer be fetched. Count
	// one attempt per poll so they age out through the same pruning as
	// a post that never reappears, instead of living in metadata
	// forever. The helper mutates metadata maps, so it runs under the
	// same lock as every other feed-metadata writer.
	withFeedVarsLock(&l.feedVarsLock, func() {
		ageOriginlessFeedRetries(fm, noOrigin)
	})
	fetches := 0
	for _, origin := range originOrder {
		if fetches >= maxFeedRetryPerPoll {
			break
		}
		fetches++
		wanted := byOrigin[origin]
		page, err := l.fetchFeedPageKind(ctx, feedKindOf(portal.PortalKey.ID), origin)
		if err != nil {
			if err == errFeedBudgetExhausted {
				return
			}
			// Count the attempt for every post this page owed: a
			// permanently failing offset (a 4xx for a stale cursor)
			// must age out rather than spend a request every poll.
			// The origin is kept, so a transient error can recover.
			for _, id := range wanted {
				bumpFeedRetryAttemptLocked(&l.feedVarsLock, fm, id, false)
			}
			log.Debug().Err(err).Str("origin", origin).Msg("Retry page fetch failed")
			continue
		}
		if page == nil {
			continue
		}
		// Refreshing author data costs nothing extra here.
		l.cacheFeedAuthors(page.Posts)
		found := map[string]bool{}
		for _, post := range page.Posts {
			if post == nil {
				continue
			}
			for _, id := range wanted {
				if post.ID != id {
					continue
				}
				found[id] = true
				filtered := l.filterFeedPosts([]*linkedingo.FeedPost{post}, portal)
				l.deliverFeedPostBatch(ctx, portal, post, filtered, false, false, "", origin)
				break
			}
		}
		for _, id := range wanted {
			if found[id] {
				continue
			}
			// Offsets shift as new posts arrive, so the post may have
			// moved off this page. Count the attempt and drop the
			// origin rather than spending a request on it every poll.
			bumpFeedRetryAttemptLocked(&l.feedVarsLock, fm, id, true)
		}
	}
	// Prune posts that have failed too often to keep retrying.
	var dropped []string
	withFeedVarsLock(&l.feedVarsLock, func() {
		dropped = pruneFeedRetriesLocked(fm, maxFeedRetryAttempts, maxFeedRetryListSize)
		if len(dropped) > 0 {
			_ = portal.Save(ctx)
		}
	})
	if len(dropped) > 0 {
		log.Warn().Strs("post_ids", dropped).Msg("Dropped feed posts after repeated delivery failures")
	}
}

// --- Collection ----------------------------------------------------------

type pollStopReason int

const (
	stopCaughtUp pollStopReason = iota
	stopExhausted
	stopCapMore
	stopError
	stopRepeatedCursor
)

func pollStopCompleted(reason pollStopReason) bool {
	return reason == stopCaughtUp || reason == stopExhausted
}

type feedCollectResult struct {
	Posts        []*linkedingo.FeedPost
	BottomCursor string
	OriginCursor string
	PageOrigins  map[string]string
	Reason       pollStopReason
	FetchErr     error
}

func (r feedCollectResult) originForPost(post *linkedingo.FeedPost) string {
	if post == nil {
		return r.OriginCursor
	}
	if r.PageOrigins != nil {
		if origin, ok := r.PageOrigins[post.ID]; ok {
			return origin
		}
	}
	return r.OriginCursor
}

func (l *LinkedInClient) collectFeedPagesKind(ctx context.Context, kind, startCursor, stopBefore string, maxPages int) feedCollectResult {
	fetch := func(fctx context.Context, start string) (*linkedingo.FeedPage, error) {
		return l.fetchFeedPageKind(fctx, kind, start)
	}
	return collectFeedPagesWith(ctx, fetch, startCursor, stopBefore, maxPages)
}

// collectFeedPagesWith is the fetch-injectable form, so the scan's
// stop/resume behaviour is testable without a network or a bridge.
func collectFeedPagesWith(ctx context.Context, fetch func(context.Context, string) (*linkedingo.FeedPage, error), startCursor, stopBefore string, maxPages int) feedCollectResult {
	if maxPages <= 0 {
		maxPages = 1
	}
	var posts []*linkedingo.FeedPost
	bottom := ""
	cursor := startCursor
	origin := cursor
	pageOrigins := map[string]string{}
	seenIDs := map[string]bool{}

	for i := 0; i < maxPages; i++ {
		page, err := fetch(ctx, cursor)
		if err != nil {
			sortFeedOldestFirst(posts)
			return feedCollectResult{
				Posts: posts, BottomCursor: bottom, OriginCursor: origin,
				PageOrigins: pageOrigins, Reason: stopError, FetchErr: err,
			}
		}
		if page == nil || len(page.Posts) == 0 {
			sortFeedOldestFirst(posts)
			if page != nil && page.RawCount == 0 && page.NextStart == "" {
				return feedCollectResult{
					Posts: posts, BottomCursor: bottom, OriginCursor: origin,
					PageOrigins: pageOrigins, Reason: stopExhausted,
				}
			}
			// Empty deliverable page with an advancing next start:
			// follow it unless this was the last allowed page.
			if page == nil || page.NextStart == "" || page.NextStart == cursor {
				return feedCollectResult{
					Posts: posts, BottomCursor: bottom, OriginCursor: origin,
					PageOrigins: pageOrigins, Reason: stopExhausted,
				}
			}
			if i == maxPages-1 {
				return feedCollectResult{
					Posts: posts, BottomCursor: page.NextStart, OriginCursor: origin,
					PageOrigins: pageOrigins, Reason: stopCapMore,
				}
			}
			bottom = page.NextStart
			cursor = page.NextStart
			continue
		}
		for _, post := range page.Posts {
			if post != nil && post.ID != "" {
				if !seenIDs[post.ID] {
					seenIDs[post.ID] = true
					// Record the origin only for the copy we keep:
					// overwriting it with a later page's cursor while
					// keeping the first copy makes the retry fetch a
					// page that does not contain the post.
					pageOrigins[post.ID] = cursor
					posts = append(posts, post)
				}
			}
		}
		if page.NextStart != "" {
			bottom = page.NextStart
		}
		// Caught up when this page reaches the stop watermark.
		if stopBefore != "" && pageCoversStop(page.Posts, stopBefore) {
			sortFeedOldestFirst(posts)
			return feedCollectResult{
				Posts: posts, BottomCursor: bottom, OriginCursor: origin,
				PageOrigins: pageOrigins, Reason: stopCaughtUp,
			}
		}
		if page.NextStart == "" {
			sortFeedOldestFirst(posts)
			return feedCollectResult{
				Posts: posts, BottomCursor: bottom, OriginCursor: origin,
				PageOrigins: pageOrigins, Reason: stopExhausted,
			}
		}
		if page.NextStart == cursor {
			sortFeedOldestFirst(posts)
			return feedCollectResult{
				Posts: posts, BottomCursor: bottom, OriginCursor: origin,
				PageOrigins: pageOrigins, Reason: stopRepeatedCursor,
			}
		}
		if i == maxPages-1 {
			sortFeedOldestFirst(posts)
			return feedCollectResult{
				Posts: posts, BottomCursor: bottom, OriginCursor: origin,
				PageOrigins: pageOrigins, Reason: stopCapMore,
			}
		}
		cursor = page.NextStart
	}
	sortFeedOldestFirst(posts)
	return feedCollectResult{
		Posts: posts, BottomCursor: bottom, OriginCursor: origin,
		PageOrigins: pageOrigins, Reason: stopCapMore,
	}
}

func pageCoversStop(posts []*linkedingo.FeedPost, stopBefore string) bool {
	if stopBefore == "" {
		return false
	}
	for _, p := range posts {
		if p != nil && linkedingo.CompareFeedIDs(p.ID, stopBefore) <= 0 {
			return true
		}
	}
	return false
}

// --- Filtering -----------------------------------------------------------

// filterFeedPosts returns the posts that pass this room's variables.
// Blocked users match on the EFFECTIVE author (the displayed author
// for reshares); keywords match outer and original text alike.
func (l *LinkedInClient) filterFeedPosts(posts []*linkedingo.FeedPost, portal *bridgev2.Portal) []*linkedingo.FeedPost {
	vars := l.feedVariables(portal)
	if vars == nil || (len(vars.BlockedUsers) == 0 && len(vars.BlockedKeywords) == 0) {
		return posts
	}
	blocked := map[string]bool{}
	for _, id := range vars.BlockedUsers {
		blocked[id] = true
	}
	var out []*linkedingo.FeedPost
	for _, p := range posts {
		if p == nil {
			continue
		}
		// Check every author in the reshare chain, not just the outer
		// and the deepest: an intermediate reposter is still someone
		// whose content the reader sees.
		blockedAuthor := false
		for node := p; node != nil; node = node.Reshare {
			if node.Author != nil && blocked[node.Author.ID] {
				blockedAuthor = true
				break
			}
		}
		if blockedAuthor {
			continue
		}
		blockedByKeyword := false
		for _, kw := range vars.BlockedKeywords {
			if kw == "" {
				continue
			}
			lkw := strings.ToLower(kw)
			for node := p; node != nil; node = node.Reshare {
				if strings.Contains(strings.ToLower(node.Text), lkw) {
					blockedByKeyword = true
					break
				}
			}
			if blockedByKeyword {
				break
			}
		}
		if blockedByKeyword {
			continue
		}
		out = append(out, p)
	}
	return out
}

// --- Delivery ------------------------------------------------------------

func (l *LinkedInClient) deliverFeedPostBatch(ctx context.Context, portal *bridgev2.Portal, post *linkedingo.FeedPost, filtered []*linkedingo.FeedPost, seed, resumed bool, stopBefore string, retryOrigin ...string) bool {
	origin := feedRetryOrigin("")
	if len(retryOrigin) > 0 {
		origin = feedRetryOrigin(retryOrigin[0])
	}
	fm := feedMetaOf(portal)
	isRetry := postIDInRetryLocked(&l.feedVarsLock, fm, post.ID)
	if len(filtered) == 0 {
		if isRetry && clearRetryLocked(&l.feedVarsLock, fm, post.ID) {
			withFeedVarsLock(&l.feedVarsLock, func() { _ = portal.Save(ctx) })
		}
		// A filtered post is handled, not pending: advance the
		// watermark past it. Without this a seed page whose posts are
		// all filtered leaves the watermark empty, so every later poll
		// is another unbounded seed. For You ranks by relevance, not
		// id order, so its "watermark" is display-only: committing the
		// max id seen would mislabel it as the latest delivered post.
		if feedKindOf(portal.PortalKey.ID) != feedKindForYou && commitWatermark(&l.feedVarsLock, fm, post.ID) {
			withFeedVarsLock(&l.feedVarsLock, func() { _ = portal.Save(ctx) })
		}
		return true
	}
	live := watermarkOf(&l.feedVarsLock, fm)
	// The watermark guard is for out-of-order new posts, not for a
	// resumed gap: gap posts are older than the watermark by
	// definition. Re-delivery is deduped by message ID, so a gap batch
	// can always be delivered again safely, and a checkpoint written
	// before delivery cannot strand posts. The STOP boundary still
	// applies to resumed batches, though: a boundary page can carry
	// posts below the original stop, and delivering those as live
	// posts would inject history the scan never meant to cover.
	if fm != nil && !seed && !isRetry {
		if resumed {
			if stopBefore != "" && linkedingo.CompareFeedIDs(post.ID, stopBefore) < 0 {
				return true
			}
		} else if deliverGuardBlocks(post.ID, live, resumed, stopBefore) {
			return true
		}
	}

	kind := feedKindOf(portal.PortalKey.ID)
	msgID := feedPostMessageID(kind, post.ID)

	// A post already stored in this room needs no conversion: For You
	// re-serves its head page every poll, so without this every poll
	// re-downloads and re-uploads that page's media and bridgev2 then
	// drops the duplicate event. Inline comments are separate message
	// ids, so any not yet delivered are still queued. A partially
	// stored post (or one whose media fell back to a link) is not
	// "complete" and takes the normal path. Bookkeeping still happens:
	// a stored post must clear its retry entry and advance the Recent
	// watermark, or the scan parks behind it forever.
	if fm != nil && !isRetry && l.feedPostStoredComplete(ctx, portal, post) {
		cleared := clearRetryLocked(&l.feedVarsLock, fm, post.ID)
		advanced := false
		if kind != feedKindForYou {
			advanced = commitWatermark(&l.feedVarsLock, fm, post.ID)
		}
		if cleared || advanced {
			withFeedVarsLock(&l.feedVarsLock, func() { _ = portal.Save(ctx) })
		}
		l.deliverFeedInlineComments(ctx, portal, post)
		return true
	}

	convCtx, cancel := context.WithTimeout(ctx, feedConvertTimeoutFor(len(post.EffectivePost().Media)))
	defer cancel()
	converted, err := l.convertFeedPost(convCtx, portal, post)
	if err != nil {
		zerolog.Ctx(ctx).Error().Err(err).Str("post_id", post.ID).Msg("Failed to convert feed post; recording for retry next poll")
		l.recordFeedConversionFailure(ctx, portal, post.ID, origin)
		return false
	}
	res := l.userLogin.QueueRemoteEvent(&simplevent.PreConvertedMessage{
		EventMeta: simplevent.EventMeta{
			Type:      bridgev2.RemoteEventMessage,
			PortalKey: portal.PortalKey,
			Sender:    l.feedEventSender(post),
			Timestamp: feedPostTimestamp(post),
		},
		Data: converted,
		ID:   msgID,
	})
	if !res.Success {
		zerolog.Ctx(ctx).Error().Str("post_id", post.ID).Msg("Feed post queue rejected by bridgev2; not advancing watermark, will retry next poll")
		l.recordFeedConversionFailure(ctx, portal, post.ID, origin)
		return false
	}
	// Success is also true for a QUEUED event, which bridgev2 reports
	// when it hands the event to the portal's buffered channel —
	// before the Matrix send happens. Advancing the watermark on that
	// would silently drop the post if the send fails or the bridge
	// restarts in between, so confirm the event was actually stored.
	// (Without a message DB there is nothing to verify against, which
	// only happens in harnesses without a bridge; accept the queue.)
	if res.Queued && l.main != nil && l.main.Bridge != nil && l.main.Bridge.DB != nil &&
		!l.awaitFeedDelivery(ctx, string(msgID), len(converted.Parts), feedDeliveryWaitFor(converted.Parts)) {
		zerolog.Ctx(ctx).Warn().Str("post_id", post.ID).Msg("Feed post queued but never stored; recording for retry")
		l.recordFeedConversionFailure(ctx, portal, post.ID, origin)
		return false
	}
	if fm != nil {
		cleared := clearRetryLocked(&l.feedVarsLock, fm, post.ID)
		// For You is ranked: recording the max activity id as a
		// watermark would mislabel it. Status displays it as the
		// highest-ranked id seen only for Recent.
		advanced := false
		if kind != feedKindForYou {
			advanced = commitWatermark(&l.feedVarsLock, fm, post.ID)
		}
		if eff := post.EffectiveAuthor(); eff != nil && eff.ID != "" {
			withFeedVarsLock(&l.feedVarsLock, func() { recordSeenAuthorLocked(fm, eff.ID) })
		}
		if cleared || advanced {
			withFeedVarsLock(&l.feedVarsLock, func() { _ = portal.Save(ctx) })
		}
	}
	l.deliverFeedInlineComments(ctx, portal, post)
	return true
}

// deliverFeedInlineComments queues the post's inline highlighted
// comments as threaded replies under the post. Best-effort: the post
// has already been delivered (and stored, per awaitFeedDelivery) when
// this runs, so a comment failure must never fail the post. Each
// comment is queued independently; a queue rejection is logged, not
// retried — the comments ride the next poll's page only if LinkedIn
// re-ships them, and the post itself is never re-delivered for a
// missing comment (message-id dedupe would drop it anyway).
func (l *LinkedInClient) deliverFeedInlineComments(ctx context.Context, portal *bridgev2.Portal, post *linkedingo.FeedPost) {
	if post == nil || len(post.InlineComments) == 0 || l.userLogin == nil {
		return
	}
	root := feedPostMessageID(feedKindOf(portal.PortalKey.ID), post.ID)
	for _, c := range post.InlineComments {
		if c.ID == "" || c.Text == "" {
			continue
		}
		converted, err := l.convertFeedComment(ctx, c)
		if err != nil {
			zerolog.Ctx(ctx).Debug().Err(err).Str("comment_id", c.ID).Str("post_id", post.ID).Msg("Failed to convert feed comment; skipping")
			continue
		}
		converted.ThreadRoot = &root
		ts := c.Timestamp
		if ts.IsZero() {
			ts = feedPostTimestamp(post)
		}
		res := l.userLogin.QueueRemoteEvent(&simplevent.PreConvertedMessage{
			EventMeta: simplevent.EventMeta{
				Type:      bridgev2.RemoteEventMessage,
				PortalKey: portal.PortalKey,
				Sender:    feedCommentSender(c),
				Timestamp: ts,
			},
			Data: converted,
			ID:   feedCommentMessageID(string(feedPostMessageID(feedKindOf(portal.PortalKey.ID), post.ID)), c.ID),
		})
		if !res.Success {
			zerolog.Ctx(ctx).Warn().Str("comment_id", c.ID).Str("post_id", post.ID).Msg("Feed comment queue rejected; skipping")
		}
	}
}

// feedDeliveryWait bounds how long a queued post waits for bridgev2 to
// store its Matrix event before it counts as undelivered. It is short
// on purpose: the poll holds feedPollRunLock while waiting, so a batch
// of posts must not stall for long; a send still in flight after this
// window is recorded for retry, and the retry either delivers it or is
// deduped by message ID once the original lands.
const feedDeliveryWait = 2 * time.Second

// feedMediaDeliveryWait is the confirmation window for multi-part
// posts: they upload media and send several Matrix events, which takes
// tens of seconds, so the text window would mark them failed and force
// a re-upload.
const feedMediaDeliveryWait = 45 * time.Second

// feedBackfillConvertBudget bounds conversion inside one backfill page.
// A scroll must not hold the one-poll-at-a-time lock for the sum of up to
// ten per-post conversion caps; anything it cannot finish is recorded for
// the retry pass.
const feedBackfillConvertBudget = 10 * time.Minute

// feedPollMaxDuration bounds one whole poll, so the one-poll-at-a-time
// lock cannot be held for an unbounded stretch by a batch of slow
// conversions. Work left over is picked up by the next poll (the
// watermark only advances for delivered posts).
const feedPollMaxDuration = 15 * time.Minute

// maxFeedGapFailures is how many consecutive polls may fail at the same
// saved catch-up offset before the gap is abandoned and polling returns
// to the head. A persistent 4xx at an old offset would otherwise stall
// the feed forever.
const maxFeedGapFailures = 3

// feedPostDelivered reports whether bridgev2 has stored the Matrix
// events for this post. A queued event has no row until the send
// completes, and a multi-part post can be stored partially, so every
// expected part must exist with an MXID before the post counts as
// delivered.
func (l *LinkedInClient) feedPostDelivered(ctx context.Context, postID string, wantParts int) bool {
	if l.main == nil || l.main.Bridge == nil || l.main.Bridge.DB == nil || l.userLogin == nil {
		return false
	}
	parts, err := l.main.Bridge.DB.Message.GetAllPartsByID(ctx, l.userLogin.ID, networkid.MessageID(postID))
	if err != nil || len(parts) == 0 {
		return false
	}
	if wantParts > 0 && len(parts) < wantParts {
		return false
	}
	for _, part := range parts {
		if part.MXID == "" {
			return false
		}
	}
	return true
}

// feedDeliveryWaitFor picks the confirmation window: text posts store
// almost immediately, while a media post uploads and sends several
// events and can take tens of seconds. Using the short window for media
// would report a healthy send as undelivered and re-upload it.
func feedDeliveryWaitFor(parts []*bridgev2.ConvertedMessagePart) time.Duration {
	if len(parts) > 1 {
		return feedMediaDeliveryWait
	}
	return feedDeliveryWait
}

// feedPostStoredComplete reports whether this post's Matrix message is
// fully stored in the portal's room: every part has an event id, and a
// post that carries media has at least one stored media part. Used to
// skip re-converting a post the room already holds (For You re-serves
// the same ranked page every poll).
func (l *LinkedInClient) feedPostStoredComplete(ctx context.Context, portal *bridgev2.Portal, post *linkedingo.FeedPost) bool {
	if l.main == nil || l.main.Bridge == nil || l.main.Bridge.DB == nil || l.userLogin == nil || post == nil || portal == nil {
		return false
	}
	msgID := feedPostMessageID(feedKindOf(portal.PortalKey.ID), post.ID)
	parts, err := l.main.Bridge.DB.Message.GetAllPartsByID(ctx, l.userLogin.ID, msgID)
	if err != nil || len(parts) == 0 {
		return false
	}
	hasMediaPart := false
	for _, part := range parts {
		if part.MXID == "" {
			return false
		}
		if strings.HasPrefix(string(part.PartID), "media-") {
			hasMediaPart = true
		}
	}
	if len(post.EffectivePost().Media) > 0 && !hasMediaPart {
		// Text stored but media never landed (or fell back to a link
		// line): treat as incomplete so it is retried rather than
		// frozen in a half state.
		return false
	}
	return true
}

// awaitFeedDelivery waits (bounded by wait) for a queued post's parts
// to be stored.
func (l *LinkedInClient) awaitFeedDelivery(ctx context.Context, postID string, wantParts int, wait time.Duration) bool {
	deadline := time.Now().Add(wait)
	for {
		if l.feedPostDelivered(ctx, postID, wantParts) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func feedPostTimestamp(post *linkedingo.FeedPost) time.Time {
	if post == nil {
		return time.Time{}
	}
	if !post.Timestamp.IsZero() {
		return post.Timestamp
	}
	if post.Reshare != nil {
		return post.Reshare.Timestamp
	}
	return time.Time{}
}

func (l *LinkedInClient) recordFeedConversionFailure(ctx context.Context, portal *bridgev2.Portal, postID string, origins ...string) {
	fm := feedMetaOf(portal)
	if fm == nil {
		return
	}
	origin := ""
	if len(origins) > 0 {
		origin = origins[0]
	}
	recordRetryLocked(&l.feedVarsLock, fm, postID, origin)
	withFeedVarsLock(&l.feedVarsLock, func() { _ = portal.Save(ctx) })
}

// --- Backfill (scroll-up on the home room) --------------------------------

func (l *LinkedInClient) feedFetchMessages(ctx context.Context, fetchParams bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	log := zerolog.Ctx(ctx).With().Str("method", "feed_fetch_messages").Logger()
	ctx = log.WithContext(ctx)

	portal, err := l.main.Bridge.GetPortalByKey(ctx, fetchParams.Portal.PortalKey)
	if err != nil {
		return nil, err
	}
	fm := feedMetaOf(portal)
	if fm == nil {
		return &bridgev2.FetchMessagesResponse{HasMore: false, Forward: fetchParams.Forward}, nil
	}
	if l.feedUserStopped() {
		// Paused, not exhausted: return the cursor unchanged with
		// HasMore set, so bridgev2 keeps the task pending instead of
		// marking history complete. (An empty cursor with HasMore:false
		// is what ends a task for good.)
		return &bridgev2.FetchMessagesResponse{
			HasMore: true,
			Forward: fetchParams.Forward,
			Cursor:  fetchParams.Cursor,
		}, nil
	}

	cursor := string(fetchParams.Cursor)
	if cursor == "" && !fetchParams.Forward {
		// Backward seed: prefer the saved bottom cursor; the live
		// poller's head cursors must not reset an established
		// backward continuation (handled by bridgev2's durable task
		// cursor once set).
		l.feedVarsLock.Lock()
		cursor = fm.LastBottomCursor
		l.feedVarsLock.Unlock()
	}
	// A cursorless FORWARD fetch stays at the head (start "0" below):
	// "newer than the anchor" lives at the head, while LastBottomCursor
	// points at the next older page, which would return only posts the
	// anchor check then discards — after spending a request.

	// Backfill spends the same daily budget and reads the same cursor
	// state as a poll, so it takes the one-at-a-time lock BEFORE the
	// request, not after: acquiring it later leaves the fetch and the
	// budget spend racing a poll. Waiting here is bounded by one
	// poll's delivery pass, and backfill is a background scroll task.
	l.feedPollRunLock.Lock()
	defer l.feedPollRunLock.Unlock()

	// Bound the WHOLE page, not just its HTTP fetch. Backfill holds
	// the run lock for conversion too, and one page of media-heavy
	// posts at the per-post cap must not starve polling or a reset
	// for hours. Posts left unconverted are recorded for retry.
	fetchCtx, cancelFetch := context.WithTimeout(ctx, feedFetchTimeout+feedBackfillConvertBudget)
	defer cancelFetch()
	ctx = fetchCtx

	start := cursor
	if start == "" {
		start = "0"
	}
	// `feed disable` may have landed while this page was waiting on the
	// run lock; re-check immediately before spending a request.
	if l.feedUserStopped() {
		return &bridgev2.FetchMessagesResponse{
			HasMore: true,
			Forward: fetchParams.Forward,
			Cursor:  fetchParams.Cursor,
		}, nil
	}
	page, err := l.fetchFeedPageKind(ctx, feedKindOf(portal.PortalKey.ID), start)
	// The request was spent even if the response was an error.
	l.persistFeedBudget(ctx, portal, fm)
	if err != nil {
		l.noteFeedError(ctx, portal, err)
		return nil, err
	}
	if page == nil || len(page.Posts) == 0 {
		// An all-promoted page is empty after filtering but still has
		// a next offset. Hand the cursor back instead of ending the
		// room's scrollable history at an ad page. hasMore is derived
		// from NextStart BEFORE the empty-page return, so a page whose
		// updates were all dropped cannot look like exhaustion.
		// A page can be empty after filtering (all promoted) or carry
		// no resolvable refs while still knowing its next offset.
		if page != nil && page.NextStart != "" && page.NextStart != start {
			return &bridgev2.FetchMessagesResponse{
				Forward: fetchParams.Forward,
				HasMore: true,
				Cursor:  networkid.PaginationCursor(page.NextStart),
			}, nil
		}
		return &bridgev2.FetchMessagesResponse{HasMore: false, Forward: fetchParams.Forward}, nil
	}

	l.cacheFeedAuthors(page.Posts)
	for _, p := range page.Posts {
		if p != nil {
			if a := p.EffectiveAuthor(); a != nil {
				l.primeFeedGhost(ctx, a)
			}
			for _, c := range p.InlineComments {
				if c.Author != nil {
					l.primeFeedGhost(ctx, c.Author)
				}
			}
		}
	}

	posts := page.Posts
	// Recent backfill returns oldest-first (stream order). For You is
	// ranked: keep page order so scroll-up walks the rank LinkedIn
	// chose, not activity-id order.
	if feedKindOf(portal.PortalKey.ID) != feedKindForYou {
		sortFeedOldestFirst(posts)
	}
	filtered := l.filterFeedPosts(posts, portal)

	// AnchorMessage.ID is kind-scoped now (recent:…/foryou:…);
	// comparisons below use the bare activity id posts carry.
	var stopAt time.Time
	anchorID := ""
	if fetchParams.AnchorMessage != nil {
		stopAt = fetchParams.AnchorMessage.Timestamp
		anchorID = string(fetchParams.AnchorMessage.ID)
		if i := strings.Index(anchorID, ":urn:li:"); i >= 0 {
			anchorID = anchorID[i+1:]
		}
	}

	// A non-advancing NextStart must not be offered as a cursor:
	// bridgev2 would re-request the same page forever, spending the
	// daily budget and producing no new posts.
	hasMore := page.NextStart != "" && page.NextStart != start
	nextCursor := page.NextStart
	if !hasMore {
		nextCursor = ""
	}
	resp := bridgev2.FetchMessagesResponse{
		Forward:  fetchParams.Forward,
		HasMore:  hasMore,
		Cursor:   networkid.PaginationCursor(nextCursor),
		MarkRead: fetchParams.Forward,
	}
	for _, post := range filtered {
		if !stopAt.IsZero() {
			ts := feedPostTimestamp(post)
			if fetchParams.Forward {
				if ts.Before(stopAt) {
					continue
				}
				// Equal timestamps are common (ids sharing a
				// millisecond): break the tie by activity id so
				// the anchor itself is excluded but neighbours
				// on the right side of it are not.
				if ts.Equal(stopAt) && (anchorID == "" || linkedingo.CompareFeedIDs(post.ID, anchorID) <= 0) {
					continue
				}
			} else {
				if ts.After(stopAt) {
					continue
				}
				if ts.Equal(stopAt) && (anchorID == "" || linkedingo.CompareFeedIDs(post.ID, anchorID) >= 0) {
					continue
				}
			}
		}
		postCtx, cancel := context.WithTimeout(ctx, feedConvertTimeoutFor(len(post.EffectivePost().Media)))
		converted, cerr := l.convertFeedPost(postCtx, portal, post)
		cancel()
		if cerr != nil {
			zerolog.Ctx(ctx).Error().Err(cerr).Str("post_id", post.ID).Msg("Failed to convert feed post for backfill")
			// Record it for the poller's retry pass. Without this the
			// post is dropped for good: the scroll cursor has already
			// moved past it.
			l.recordFeedConversionFailure(ctx, portal, post.ID, feedRetryOrigin(start))
			continue
		}
		ts := feedPostTimestamp(post)
		bkind := feedKindOf(portal.PortalKey.ID)
		resp.Messages = append(resp.Messages, &bridgev2.BackfillMessage{
			ConvertedMessage: converted,
			Sender:           l.feedEventSender(post),
			ID:               feedPostMessageID(bkind, post.ID),
			Timestamp:        ts,
			StreamOrder:      ts.UnixMilli(),
		})
		rootID := feedPostMessageID(bkind, post.ID)
		for _, c := range post.InlineComments {
			if c.ID == "" || c.Text == "" {
				continue
			}
			cconv, cerr := l.convertFeedComment(ctx, c)
			if cerr != nil {
				zerolog.Ctx(ctx).Debug().Err(cerr).Str("comment_id", c.ID).Str("post_id", post.ID).Msg("Failed to convert feed comment for backfill; skipping")
				continue
			}
			cconv.ThreadRoot = &rootID
			cts := c.Timestamp
			if cts.IsZero() {
				cts = ts
			}
			resp.Messages = append(resp.Messages, &bridgev2.BackfillMessage{
				ConvertedMessage: cconv,
				Sender:           feedCommentSender(c),
				ID:               feedCommentMessageID(string(feedPostMessageID(bkind, post.ID)), c.ID),
				Timestamp:        cts,
				StreamOrder:      cts.UnixMilli(),
			})
		}
	}

	// Persist bottom cursor only on forward-completion via callback.
	resp.CompleteCallback = func() {
		withFeedVarsLock(&l.feedVarsLock, func() {
			// Backward fetches (or a forward fetch initializing an
			// empty seed) may write the seed; explicit request
			// cursors stay authoritative. Forward head cursors
			// never overwrite an established backward seed.
			if !fetchParams.Forward {
				fm.LastBottomCursor = nextCursor
			} else if fm.LastBottomCursor == "" {
				fm.LastBottomCursor = nextCursor
			}
			fm.LastPolledMS = time.Now().UnixMilli()
			_ = portal.Save(ctx)
		})
	}
	return &resp, nil
}

// --- Management commands ---------------------------------------------------

func (lc *LinkedInConnector) registerFeedCommands() {
	processor, ok := lc.Bridge.Commands.(*commands.Processor)
	if !ok {
		return
	}
	processor.AddHandlers(cmdFeed)
}

var cmdFeed = &commands.FullHandler{
	Func:    fnFeed,
	Name:    "feed",
	Aliases: []string{"feeds"},
	Help: commands.HelpMeta{
		Section:     commands.HelpSectionGeneral,
		Description: "Manage the LinkedIn feed rooms (Followers/Recent + For You). Subcommands: `feed` (status), `feed home`, `feed enable`, `feed disable`, `feed reset`, `feed set <key> <value>`, `feed vars`. Prefix with `recent` or `foryou` to target one room.",
		Args:        "[status|home|enable|disable|reset|set|vars] ...",
	},
	RequiresLogin: true,
}

// feedClient resolves the login a feed command acts on. Inside a feed
// room it must be the login that RECEIVES that room, not the user's
// default login: `feed reset` run in login B's room has to rebuild B's
// room, not rebuild A's and orphan B's.
func feedClient(ce *commands.Event) (*LinkedInClient, bool) {
	var login *bridgev2.UserLogin
	if ce.Portal != nil && ce.Portal.Receiver != "" {
		for _, candidate := range ce.User.GetUserLogins() {
			if candidate.ID == ce.Portal.Receiver {
				login = candidate
				break
			}
		}
	}
	if login == nil {
		login = ce.User.GetDefaultLogin()
	}
	if login == nil {
		ce.Reply("No LinkedIn login found.")
		return nil, false
	}
	client, ok := login.Client.(*LinkedInClient)
	if !ok {
		ce.Reply("That login is not a LinkedIn login.")
		return nil, false
	}
	return client, true
}

func fnFeed(ce *commands.Event) {
	l, ok := feedClient(ce)
	if !ok {
		return
	}
	sub := ""
	rest := ce.Args
	if len(ce.Args) > 0 {
		sub = strings.ToLower(ce.Args[0])
	}
	// Optional feed selector: `feed recent …` / `feed foryou …`
	// (also `feed home recent|foryou`). Default is the Recent room.
	kind := feedKindRecent
	if ce.Portal != nil && isFeedPortal(ce.Portal) {
		kind = feedKindOf(ce.Portal.PortalKey.ID)
	}
	shiftSub := func() {
		if len(rest) > 1 {
			sub = strings.ToLower(rest[1])
			rest = rest[1:]
		} else {
			sub = ""
			rest = rest[:1]
		}
	}
	if sub == feedKindForYou {
		kind = feedKindForYou
		shiftSub()
	} else if sub == feedKindRecent {
		kind = feedKindRecent
		shiftSub()
	}
	switch sub {
	case "", "status":
		replyFeedStatus(ce, l, kind)
	case "home":
		// `feed home` creates both rooms; `feed home foryou` just one.
		subKind := kind
		if len(rest) > 1 && feedKindOf(networkid.PortalID(rest[1])) == "" {
			switch strings.ToLower(rest[1]) {
			case feedKindForYou:
				subKind = feedKindForYou
			case feedKindRecent:
				subKind = feedKindRecent
			}
		}
		replyFeedHome(ce, l, subKind, len(rest) > 1 || kind != feedKindRecent)
	case "enable":
		replyFeedEnable(ce, l)
	case "disable":
		// Persist the user's intent, not just stopping the ticker: the
		// other feed entry points must stop calling LinkedIn too, and a
		// bridge restart must not silently resume polling.
		l.feedPollLock.Lock()
		l.feedUserDisabled = true
		l.feedPollLock.Unlock()
		persisted := false
		// Persist to whichever rooms exist (either kind suffices: the
		// switch is per-login and adoption reads both).
		for _, k := range feedKinds() {
			room, herr := l.existingFeedPortalKind(ce.Ctx, k)
			if herr != nil || room == nil {
				continue
			}
			if fm := feedMetaOf(room); fm != nil {
				withFeedVarsLock(&l.feedVarsLock, func() {
					fm.Disabled = true
					if room.Save(ce.Ctx) == nil {
						persisted = true
					}
				})
			}
		}
		l.stopFeedPoller()
		if persisted {
			ce.Reply("Feed disabled for this login (persisted): polling stopped and no further LinkedIn requests are made for the feed until `feed enable`.")
		} else {
			// No feed room exists yet, so there was nothing to persist
			// to; do not claim otherwise.
			ce.Reply("Feed disabled for this login for this session: polling stopped and no further LinkedIn requests are made for the feed until `feed enable`. No feed room exists yet, so the setting could not be persisted and will be lost on restart.")
		}
	case "reset":
		replyFeedReset(ce, l)
	case "set":
		replyFeedSet(ce, l, kind, rest)
	case "vars":
		replyFeedVars(ce, l, kind)
	default:
		ce.Reply("Usage: `feed [recent|foryou] [status|home|enable|disable|reset|set <key> <value>|vars]`")
	}
}

func replyFeedStatus(ce *commands.Event, l *LinkedInClient, kind string) {
	// A status query must not create anything: use the existing portal
	// and tell the user how to create it if it is missing.
	home, err := l.existingFeedPortalKind(ce.Ctx, kind)
	if err != nil {
		ce.Reply("Feed home portal unavailable: %v", err)
		return
	}
	if home == nil {
		ce.Reply("No%s feed room yet. Run `feed home` to create it.", map[string]string{feedKindForYou: " For You", feedKindRecent: ""}[kind])
		return
	}
	fm := feedMetaOf(home)
	used, day := l.feedRequestsUsed()
	var b strings.Builder
	b.WriteString("**LinkedIn feed status**\n\n")
	b.WriteString(fmt.Sprintf("* Feed room (%s): `%s`\n", kind, home.PortalKey.ID))
	if home.MXID != "" {
		b.WriteString(fmt.Sprintf("* Room: `%s`\n", home.MXID))
	}
	if fm != nil {
		if kind == feedKindForYou {
			// Ranked feed: there is no watermark to show. Any stored
			// value is legacy from when delivery committed one.
			b.WriteString("* Last post: (ranked feed — no watermark; dedupe by message id)\n")
		} else {
			b.WriteString(fmt.Sprintf("* Last post: `%s`\n", emptyDash(watermarkOf(&l.feedVarsLock, fm))))
		}
		if le := lastErrorOf(&l.feedVarsLock, fm); le != "" {
			b.WriteString(fmt.Sprintf("* Last error: %s\n", le))
		}
		// LastPolledMS is written by the poller and by backfill's
		// completion callback, so it is read under the same lock.
		l.feedVarsLock.Lock()
		lastPolled := fm.LastPolledMS
		l.feedVarsLock.Unlock()
		if lastPolled != 0 {
			b.WriteString(fmt.Sprintf("* Last polled: %s\n", time.UnixMilli(lastPolled).Format(time.RFC3339)))
		}
	}
	b.WriteString(fmt.Sprintf("* Requests today (%s): %d / %d cap\n", day, used, l.feedDailyCap()))
	// Live page mix from one counted fetch of the SELECTED kind: the
	// same daily budget and the same logged-in guard as a poll, or
	// repeated `feed status` would spend LinkedIn's restriction
	// allowance uncounted and can reach a nil client after the session
	// dies. Skipped entirely when the feed is disabled, and the spend
	// is persisted so a restart cannot undercount it.
	if l.main.feedEnabled() && !l.feedUserStopped() && l.client != nil && l.client.IsLoggedIn() && l.reserveFeedRequest() {
		fetchCtx, cancel := context.WithTimeout(ce.Ctx, feedFetchTimeout)
		var page *linkedingo.FeedPage
		var ferr error
		if kind == feedKindForYou {
			page, ferr = l.client.GetFeedPageKindIncludingAds(fetchCtx, linkedingo.FeedKindForYou, "0", feedFetchCount)
		} else {
			page, ferr = l.client.GetFeedPageIncludingAds(fetchCtx, "0", feedFetchCount)
		}
		cancel()
		l.persistFeedBudget(ce.Ctx, home, fm)
		if ferr == nil && page != nil {
			promoted := 0
			for _, p := range page.Posts {
				if p != nil && p.Promoted {
					promoted++
				}
			}
			b.WriteString(fmt.Sprintf("* Last page: %d posts (%d promoted, dropped in the room)\n", len(page.Posts), promoted))
		}
	}
	ce.Reply(b.String())
}

func replyFeedHome(ce *commands.Event, l *LinkedInClient, kind string, specificRoom bool) {
	if !l.main.feedEnabled() {
		ce.Reply("The feed is disabled in the bridge configuration (`feed.enabled: false`), so no feed room can be created. Enable it and restart the bridge.")
		return
	}
	if l.feedUserStopped() {
		ce.Reply("The feed is disabled for this login (`feed disable`), so the room is not being created. Run `feed enable` first.")
		return
	}
	kinds := feedKinds()
	if specificRoom {
		kinds = []string{kind}
	}
	var lines []string
	for _, k := range kinds {
		portal, err := l.ensureFeedPortalKind(ce.Ctx, k)
		if err != nil {
			ce.Reply("Failed to create %s feed room: %v", feedRoomLabel(k), err)
			return
		}
		room := portal.MXID
		if room == "" {
			room = "(room pending)"
		}
		last := ""
		if k == feedKindForYou {
			last = "(ranked feed — no watermark)"
		} else if fm := feedMetaOf(portal); fm != nil {
			last = emptyDash(watermarkOf(&l.feedVarsLock, fm))
		}
		lines = append(lines, fmt.Sprintf("* %s: %s (last post %s)", feedRoomLabel(k), room, last))
	}
	ce.Reply(strings.Join(lines, "\n"))
	// A non-seed poll: seed mode is decided inside feedPollOnce from
	// the watermark, and TryLock skips this trigger rather than
	// running a second poll alongside the ticker.
	go l.feedPollOnce(l.main.Bridge.BackgroundCtx)
}

// feedRoomLabel names a feed room for command replies.
func feedRoomLabel(kind string) string {
	if kind == feedKindForYou {
		return "LinkedIn - For You"
	}
	return "LinkedIn - Followers (Recent)"
}

func replyFeedEnable(ce *commands.Event, l *LinkedInClient) {
	if !l.main.feedEnabled() {
		ce.Reply("The feed is disabled in the bridge configuration (`feed.enabled: false`), so polling cannot start. Enable it in the config and restart the bridge.")
		return
	}
	// Clear the persisted switch in every room that exists, and do not
	// report success unless all of those writes landed: a room whose
	// save failed would re-disable the login on the next restart even
	// though the other room saved.
	var saveErrs []string
	for _, k := range feedKinds() {
		room, herr := l.existingFeedPortalKind(ce.Ctx, k)
		if herr != nil || room == nil {
			continue
		}
		fm := feedMetaOf(room)
		if fm == nil {
			continue
		}
		var saveErr error
		withFeedVarsLock(&l.feedVarsLock, func() {
			fm.Disabled = false
			saveErr = room.Save(ce.Ctx)
		})
		if saveErr != nil {
			saveErrs = append(saveErrs, fmt.Sprintf("%s: %v", feedRoomLabel(k), saveErr))
		}
	}
	if len(saveErrs) > 0 {
		// Stay stopped: the persisted flag is still set somewhere and
		// restarting now would just be undone by the next reconnect.
		ce.Reply("Could not enable the feed: saving the enable flag failed (%s). Run `feed enable` again once the bridge database is healthy.", strings.Join(saveErrs, "; "))
		return
	}
	l.feedPollLock.Lock()
	l.feedUserDisabled = false
	l.feedPollLock.Unlock()
	started := l.startFeedPoller(l.main.Bridge.BackgroundCtx)
	l.feedPollLock.Lock()
	disconnected := l.feedPollDisconnected
	l.feedPollLock.Unlock()
	if !started {
		if disconnected {
			ce.Reply("Feed poller rejected: this login is currently disconnected. Reconnect (the poller starts on connect), then use `feed enable` if needed.")
			return
		}
		ce.Reply("Feed poller was not started (no live LinkedIn client yet). Reconnect and try again.")
		return
	}
	ce.Reply("Feed poller started. The **LinkedIn - Followers (Recent)** and **LinkedIn - For You** rooms will appear shortly.")
}

func replyFeedReset(ce *commands.Event, l *LinkedInClient) {
	if ce.Portal == nil {
		ce.Reply("Run this inside the feed room you want to rebuild")
		return
	}
	if !isFeedPortal(ce.Portal) {
		ce.Reply("This is not a feed room — run this inside a feed room")
		return
	}
	// Only ever reset this login's own room.
	if ce.Portal.Receiver != l.userLogin.ID {
		ce.Reply("This feed room belongs to a different LinkedIn login; run the command as that login.")
		return
	}
	mxid := ce.Portal.MXID
	dp := l.userLogin.User.DoublePuppet(ce.Ctx)
	if mxid != "" && dp == nil {
		// Without a double puppet the bridge cannot remove the old
		// room, so a reset would leave an orphaned room bridged to
		// nothing while a new one appears. Refuse rather than
		// half-do it.
		ce.Reply("Cannot rebuild the feed room: this login has no double puppet to delete the old room. Enable double puppeting, or leave the room manually and run `feed home`.")
		return
	}
	ce.Reply("Deleting this room and rebuilding it from the feed. This takes a minute or two.")
	// Stop the poller instead of holding the run lock: room creation
	// can trigger a backfill, which takes that same lock on this
	// goroutine and would deadlock. With the loop stopped, nothing can
	// queue into the room while it is deleted.
	//
	// Only restart what was running: a user who ran `feed disable`
	// must not have polling silently turned back on by a room rebuild.
	l.feedPollLock.Lock()
	wasPolling := l.feedPollCancel != nil && !l.feedPollDisconnected
	// Mark a reset in flight so any out-of-loop poll (a manual `feed
	// home`) refuses to run while the room is torn down.
	l.feedResetting = true
	l.feedPollLock.Unlock()
	l.stopFeedPoller()
	// One cleanup for every exit path: clear the in-flight marker FIRST
	// (a start while it is set is refused by the immediate poll), then
	// restart polling only if it was running before the reset.
	defer func() {
		l.feedPollLock.Lock()
		l.feedResetting = false
		l.feedPollLock.Unlock()
		if wasPolling {
			l.startFeedPoller(l.main.Bridge.BackgroundCtx)
		}
	}()
	// Keep the room's own filter rules, cadence, and the daily budget
	// across the rebuild: the portal row is recreated from empty, and
	// silently dropping the user's blocked lists would be a data loss
	// they never asked for.
	savedVars := l.feedVariables(ce.Portal)
	l.feedVarsLock.Lock()
	savedBudgetDay, savedBudget := "", 0
	savedDisabled := false
	if fm := feedMetaOf(ce.Portal); fm != nil {
		savedBudgetDay, savedBudget = fm.BudgetDay, fm.BudgetRequests
		// A rebuild must not turn a feed the user disabled back on.
		savedDisabled = fm.Disabled
	}
	l.feedVarsLock.Unlock()
	if mxid != "" {
		if err := dp.DeleteRoom(ce.Ctx, mxid, false); err != nil {
			ce.Reply(fmt.Sprintf("Failed to delete the old feed room: %v", err))
			return
		}
	}
	if err := ce.Portal.Delete(ce.Ctx); err != nil {
		ce.Reply(fmt.Sprintf("Failed to delete the feed portal: %v", err))
		return
	}
	rebuilt, err := l.ensureFeedPortalKind(ce.Ctx, feedKindOf(ce.Portal.PortalKey.ID))
	if err != nil {
		ce.Log.Warn().Err(err).Msg("Failed to recreate feed portal after reset")
		ce.Reply(fmt.Sprintf("The old room was deleted, but the new feed room could not be created: %v. Try `feed home` to retry.", err))
		return
	}
	nfm := feedMetaOf(rebuilt)
	if nfm == nil {
		ce.Reply("The old room was deleted and the portal rebuilt, but its feed settings could not be restored. Try `feed reset` again, or `feed home` to recreate the room.")
		return
	}
	// Decide under the lock, reply outside it: sending a Matrix message
	// while holding the feed vars lock would stall every other feed
	// operation behind a homeserver round trip.
	var saveErr error
	withFeedVarsLock(&l.feedVarsLock, func() {
		nfm.Variables = savedVars
		nfm.Disabled = savedDisabled
		// A backfill that ran just before the reset may have persisted
		// a NEWER budget count. Restoring the pre-reset value
		// unconditionally would lower it, so keep the larger figure for
		// the same day.
		if nfm.BudgetDay == savedBudgetDay && nfm.BudgetRequests > savedBudget {
			savedBudget = nfm.BudgetRequests
		}
		nfm.BudgetDay = savedBudgetDay
		nfm.BudgetRequests = savedBudget
		saveErr = rebuilt.Save(ce.Ctx)
	})
	if saveErr != nil {
		// The old portal is already deleted; do not claim the settings
		// survived. The snapshot above is the only copy until a
		// successful save — say so plainly.
		ce.Reply(fmt.Sprintf("Feed room rebuilt, but its saved filter rules and poll settings could NOT be written back (%v). They are still held in memory for this session and will be persisted on the next feed save; blocked lists may otherwise reset. Run `feed vars` to check.", saveErr))
		return
	}
	ce.Reply("Feed room rebuilt. Filter rules and poll settings were kept.")
}

func replyFeedSet(ce *commands.Event, l *LinkedInClient, kind string, rest []string) {
	// rest is the shifted arg slice starting at "set" (the kind prefix,
	// if any, was already consumed by fnFeed), so key/value are
	// rest[1]/rest[2:]. Reading ce.Args here broke
	// `feed recent set …` (key became "set").
	if len(rest) < 3 {
		ce.Reply("Usage: `feed set <blocked_users|blocked_keywords|poll_interval> <value>` (run it in the feed room whose vars you want; vars are per-room)")
		return
	}
	key := strings.ToLower(rest[1])
	value := strings.TrimSpace(strings.Join(rest[2:], " "))
	home, err := l.existingFeedPortalKind(ce.Ctx, kind)
	if err != nil {
		ce.Reply("Feed home portal unavailable: %v", err)
		return
	}
	if home == nil {
		ce.Reply("No feed room yet. Run `feed home` first, then `feed set`.")
		return
	}
	fm := feedMetaOf(home)
	if fm == nil {
		ce.Reply("Feed home portal has no metadata")
		return
	}
	var reply string
	withFeedVarsLock(&l.feedVarsLock, func() {
		if fm.Variables == nil {
			fm.Variables = &FeedVariables{}
		}
		switch key {
		case "blocked_users":
			fm.Variables.BlockedUsers = parseFeedList(value)
			reply = fmt.Sprintf("blocked_users set (%d entries)", len(fm.Variables.BlockedUsers))
		case "blocked_keywords":
			fm.Variables.BlockedKeywords = parseFeedList(value)
			reply = fmt.Sprintf("blocked_keywords set (%d entries)", len(fm.Variables.BlockedKeywords))
		case "poll_interval":
			secs, aerr := strconv.Atoi(value)
			if aerr != nil || !validPollIntervalSecs(secs) {
				reply = fmt.Sprintf("poll_interval must be a whole number of seconds from %d to %d (LinkedIn restricts accounts that poll faster)", minPollIntervalSecs, maxPollIntervalSecs)
				return
			}
			fm.Variables.PollIntervalSecs = secs
			reply = fmt.Sprintf("poll_interval set to %ds (takes effect next cycle)", secs)
		default:
			reply = "Unknown key. Supported: blocked_users, blocked_keywords, poll_interval"
			return
		}
		if serr := home.Save(ce.Ctx); serr != nil {
			reply = fmt.Sprintf("Failed to save: %v", serr)
		}
	})
	ce.Reply(reply)
}

func replyFeedVars(ce *commands.Event, l *LinkedInClient, kind string) {
	home, err := l.main.Bridge.GetExistingPortalByKey(ce.Ctx, l.feedPortalKey(kind))
	if err != nil || home == nil {
		ce.Reply("No %s feed room yet. Run `feed home` first.", feedRoomLabel(kind))
		return
	}
	v := l.feedVariables(home)
	var b strings.Builder
	b.WriteString(fmt.Sprintf("**LinkedIn feed variables** (%s room)\n\n", kind))
	b.WriteString(fmt.Sprintf("* blocked_users: %s\n", emptyList(v.BlockedUsers)))
	b.WriteString(fmt.Sprintf("* blocked_keywords: %s\n", emptyList(v.BlockedKeywords)))
	if v.PollIntervalSecs != 0 {
		b.WriteString(fmt.Sprintf("* poll_interval: %ds\n", v.PollIntervalSecs))
	} else {
		b.WriteString(fmt.Sprintf("* poll_interval: default (%s)\n", l.feedPollInterval(ce.Ctx).String()))
	}
	ce.Reply(b.String())
}

func parseFeedList(value string) []string {
	value = strings.TrimSpace(value)
	if value == "" || strings.EqualFold(value, "none") || strings.EqualFold(value, "clear") {
		return nil
	}
	parts := strings.FieldsFunc(value, func(r rune) bool {
		return r == ',' || r == ';'
	})
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func emptyDash(s string) string {
	if s == "" {
		return "(none yet)"
	}
	return s
}

func emptyList(list []string) string {
	if len(list) == 0 {
		return "(empty)"
	}
	return strings.Join(list, ", ")
}
