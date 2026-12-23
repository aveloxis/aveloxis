# Platform Abstraction Layer

The `internal/platform` package is the HTTP client, rate limiting, and API abstraction layer that enables Aveloxis to collect from GitHub and GitLab through a single interface, with parity wherever the forge APIs allow (the gaps are listed below).

---

## Interface hierarchy

```
platform.Client
  |-- Platform()           -> model.Platform
  |-- ParseRepoURL()       -> owner, repo
  |-- RepoCollector
  |     |-- FetchRepoInfo
  |     |-- FetchCloneStats
  |     |-- FetchTraffic
  |-- IssueCollector
  |     |-- ListIssues
  |     |-- ListIssueLabels
  |     |-- ListIssueAssignees
  |-- PullRequestCollector
  |     |-- ListPullRequests
  |     |-- ListPRLabels, ListPRAssignees, ListPRReviewers
  |     |-- ListPRReviews, ListPRCommits, ListPRFiles
  |     |-- (optional) PRApprovalLister: ListPRApprovals, GitLab only
  |     |-- FetchPRMeta
  |-- EventCollector
  |     |-- ListRepoEvents
  |-- MessageCollector
  |     |-- ListIssueComments
  |     |-- ListPRComments
  |     |-- ListReviewComments
  |-- ReleaseCollector
  |     |-- ListReleases
  |-- ContributorCollector
        |-- ListContributors
        |-- EnrichContributor
```

All list methods return `iter.Seq2[T, error]` (Go 1.23 iterators) for memory-efficient streaming pagination. Callers consume results with `for item, err := range client.ListIssues(...)`.

---

## HTTP client (`HTTPClient`)

Shared by both GitHub and GitLab implementations. Features:

- **Platform-aware authentication**: `AuthStyle` parameter controls the auth header format. GitHub uses `Authorization: token <key>` (PATs). GitLab uses `PRIVATE-TOKEN: <key>`. Set at construction via `NewHTTPClient(..., AuthGitHub)` or `NewHTTPClient(..., AuthGitLab)`.
- **Connection pooling**: HTTP/2 enabled, 20 idle connections per host for high-throughput collection.
- **Automatic retries**: Up to 10 retries with exponential backoff for transient errors (502/503/504). A listing that opts into the page-size step-down (see Pagination) stops after two 502/504 answers to the same page that each came back only after the forge's request budget, and asks for fewer items instead; a fast 502/504 keeps the full retry budget.
- **Rate limit awareness**: Reads `X-RateLimit-*` (GitHub) and `RateLimit-*` (GitLab) headers, waits for reset when exhausted.
- **Secondary rate limit handling**: Respects `Retry-After` headers from GitHub's secondary rate limits.
- **Conditional requests (ETags)**: for paginated listings (`Get` via `paginate`), the client caches ETags and sends `If-None-Match` on subsequent requests; a 304 means "nothing new since last time" and ends pagination cleanly, and GitHub does not count 304s against the rate limit. Single-object reads (`GetJSON` — one PR, one issue, one user, one project) are **always ETag-free** (v0.28.17): a body-decoding reader cannot use a 304, and before the change a repeat read of the same URL in one process either errored (`not modified (304)`) or silently returned empty children — the GitLab MR batch and every REST child waterfall were affected. A job that fetched listing pages and then failed forgets its repo's cached ETags (`ForgetRepoETags`, v0.28.18) so the retry re-reads every page; the paginator rebases GitHub's `/repositories/{id}/…` Link-header continuations onto the listing's `/repos/{owner}/{repo}/` namespace so page 2 onward is forgotten with page 1.
- **Bad credential detection**: 401 responses permanently invalidate the API key.
- **Explicit redirect handling (v0.16.10+)**: Go's default redirect follower is disabled (`CheckRedirect: http.ErrUseLastResponse`). The switch handles 301, 302, 307, 308 directly by reading the `Location` header and re-issuing against the new URL, capped at `maxRedirectHops = 5` per call. Each hop logs `following redirect from=... to=... status=... hop=N`. Centralizing the logic means there is only one place to reason about auth-header preservation, hop caps, and cross-host edge cases. Since v0.29.12 a request that carries a pool key never leaves the client base URL's scheme and host (port included, no userinfo): `HTTPClient.Get` checks the final URL before every attempt — whatever built it — and `GraphQLAt` checks its explicit endpoint, both before a key is leased. A redirect is checked before it is followed (and before the permanent-redirect hook runs), and a pagination `Link` continuation is resolved against the request, checked, and made relative to the base URL's path (a GitLab `/api/v4` continuation is no longer doubled). Every refusal logs at ERROR and returns `ErrOffHostRefused` (classified `ClassSkip`). A refusal after page 1 of a listing — a refused continuation, or a redirect refused on a later page — is wrapped in `ErrListingTruncated`, which `ClassifyError` checks first and classifies `ClassFatal`, so the endpoint fails and the window is re-listed rather than skipped with `last_collected` advancing. A URL that does not parse is not an off-host refusal: it fails at request construction as before, and an unparseable `Location` is `ErrGone`. A relative `Location` is resolved against the requested URL (RFC 3986), not appended to the base.
- **`ErrGone` sentinel (v0.16.10+)**: Distinct from `ErrNotFound`. Returned for (a) 410 Gone responses, (b) 3xx responses with an empty/missing `Location` header (observed when GitHub cannot determine the redirect target, body `{"url":""}`), (c) redirect chains exceeding `maxRedirectHops`, and (d) since v0.29.58 a permanent redirect from an issue-, pull-request- or merge-request-numbered path into a **different repository with a different number** — the shape of a transferred issue (`/repos/A/B/issues/118` → `/repos/A/C/issues/7614`). The resource has left the repository being collected, so the redirect is not followed (following it staged the target repository's issue, labels and assignees under the source repository) and the permanent-redirect hook does not fire (one run logged 1,419 of these as "possible repo rename"). A redirect that changes only the repository segment and keeps the number is a rename and is still followed. Since v0.29.58 a 451 Unavailable For Legal Reasons (GitHub's DMCA block) is also `ErrGone`, wrapped together with `ErrLegallyBlocked` so the reason survives; it is never retried (before, it took the generic ten-attempt backoff on every endpoint), and `platform.IsRepoGoneStatus` (404, 410, 451) is the one rule prelim, the gone recheck, `reconcile-repos` and `mark-gone-repos` share for "this repository is not available". GitLab's `/projects/{id}/issues/{iid}` and `/merge_requests/{iid}` paths follow the same rule; GitLab does not redirect a moved issue today (it reports `moved_to_id` on the original), so the rule is parity for a future change on their side. Callers use `errors.Is(err, ErrGone)` to treat these as "skip this resource" without failing the job. The staged collector's `isOptionalEndpointSkip` delegates to `ClassifyError(err) == ClassSkip`, which covers `ErrNotFound`, `ErrForbidden`, `ErrGone`, `ErrOffHostRefused` and the other skip sentinels.
- **Per-item comment endpoints (v0.16.12+)**: `MessageCollector` has three per-item methods alongside the repo-wide since-filtered listings: `ListCommentsForIssue(owner, repo, issueNumber)`, `ListCommentsForPR(owner, repo, prNumber)`, `ListReviewCommentsForPR(owner, repo, prNumber)`. GitHub implementations target `/repos/{o}/{r}/issues/{n}/comments` (tagged as IssueRef or PRRef by the caller's context) and `/repos/{o}/{r}/pulls/{n}/comments`. GitLab implementations target `/projects/:id/issues/:iid/notes`, `/projects/:id/merge_requests/:iid/notes`, and `/projects/:id/merge_requests/:iid/discussions` (filtered to notes carrying a `position`). These power gap fill and open-item refresh, which need comments on historical or prior-cycle-missed items that would otherwise fall outside any repo-wide since window.

---

## Key pool (`KeyPool`)

Manages every API token for one platform, and hands them to every collector.

### Key pool contract

These rules are the contract; tests enforce each one.

1. **One shared budget.** Rate-limit budget is a single resource shared by
   every collector in a process: staged collection, commit resolution,
   enrichment, search resolution, breadth, org scans, distribution, and the
   tokens lent to scorecard subprocesses. All of them lease a platform's keys
   from that platform's one `KeyPool` (one for GitHub, one for GitLab)
   through `Acquire`, the only in-process path to a key; scorecard
   subprocesses borrow through `LendTokens`, which is accounted.
2. **A refusal benches the key for everyone.** When GitHub refuses a key
   (HTTP 403 or 429 with `X-RateLimit-Remaining: 0` and no `Retry-After`), the
   pool benches that key for that budget (`core`, `graphql` or `search`) until
   the second after the refusal's `X-RateLimit-Reset` (0.30.4; until then the
   bench ended at the reset itself). GitHub names the reset as a whole second
   and refuses the window through that second, so a key leased in that second
   was refused once more. If the reset is missing, or its second has already
   begun, the bench lasts a five-minute probe window. No later response header
   can lift a bench early. The pool keeps no balance for `search` (30 requests a
   minute per user); a search refusal benches the key for search only.
3. **The collector goes back for another key.** On a refusal, the REST and
   GraphQL clients return to `Acquire` straight away and get a different key.
   The rotation does not use up one of the request's retries. Rotations are
   capped at the number of keys, so a request can pass through every key
   before refusals start using up its retries. The exception is a GraphQL
   caller that opts into fast-fail (`WithGraphQLFastFail`, used where batch
   subdivision is the retry): its rotations spend its short retry budget.
   When a REST refusal names a budget the pool did not bench for that request
   (a resource other than `core`, `graphql` or `search`, or a budget that does
   not match the request, such as a `search` refusal on a non-search path),
   there is no key to rotate away from, so the client waits until that
   refusal's reset second has passed instead of re-sending at once (or, when
   the refusal names no reset that is still ahead, for a backoff that grows
   with each retry).
4. **Wait only when nothing has budget.** For a foreground caller, `Acquire`
   blocks for budget only when no key has any. It then wakes at the earliest
   bench end, rest end or window reset. When only the in-flight ceilings are
   full, it waits for a request slot to free. A fast-fail GraphQL caller gets
   `ErrGraphQLBudgetExhausted` instead of waiting, and a background GraphQL
   sweep also waits while the pool is at the foreground reserve line.
   Keys refused for `core` or `graphql`, quarantined or resting are not lent to
   scorecard either.
5. **A dead key is sidelined; an incident sidelines nothing** (0.29.146).
   Three 401s in a row quarantine a key (1 minute, doubling to 30); a 401
   that arrives while the key is already resting counts for nothing. A key
   that comes back from 5 rests still refused, with no success of its own
   between them, is sidelined until the process restarts, but only when most of
   the pool's other keys worked cleanly (a success and no 401) during each
   of those rests: that is what shows the forge's authentication was
   sound. When the other keys were refused too the rest does not count, so
   a forge rejecting valid tokens sidelines no key, and a pool's only or
   last working key is never sidelined. Log lines about a key carry
   `key=`, the `worker_oauth` row or config file entry it came from, and
   the five-minute summary names the sidelined keys. A token listed more
   than once is one key of the pool (`duplicate API keys ignored`, WARN).

Other behaviour:

- **Selection**: among eligible keys, fewest in-flight requests first, then the most remaining budget.
- **Per-key and pool-wide in-flight ceilings** for the GitHub pool (`collection.github_max_inflight_per_key`, `collection.github_max_inflight`), and a foreground reserve that background GraphQL sweeps cannot spend into (`collection.github_budget_foreground_reserve_pct`). The GitLab pool takes the pool-wide ceiling and its own per-key ceiling, which is the buffer (15), not GitHub's 4 (0.29.338; see "GitLab's limits" below).
- **Configurable buffer**: stops using a key when `remaining` drops to `buffer` (default 15).
- **Resource-aware**: `core` and `graphql` balances are tracked separately; `search` is refusal-only (rule 2). Other resources are not tracked.
- **Secondary limits** (`Retry-After`): the key rests in the pool for the `Retry-After`, and the refused request waits it out before retrying. GitHub warns that continuing while secondary-limited can get an integration banned, and tokens owned by the same GitHub account share limits. A 403 whose body says it is a rate limit but that carries no `Retry-After` and no exhausted-budget headers rests the key for GitHub's documented 60-second floor; the body is read before the key is handed back, so no other request can lease it in between (v0.29.69). The REST client and the GraphQL client both do this, and the request is retried on another key; before, a GraphQL 403 of this shape failed as a permission error. The rule is GitHub's: a GitLab 403 never rests a key this way. The unauthenticated-IP form of that body rests nothing: it means a request went out without its key.
- **GitLab's limits** (0.29.338): gitlab.com allows each user 100 requests a minute and 5,000 an hour, in force since 2026-10-19. Every REST endpoint and GraphQL spend the one per-minute counter, and a refused request is counted too. The pool paces both limits. It does not guarantee that gitlab.com never refuses: the cases in which it still can are listed last, and a refusal is obeyed. What was measured on gitlab.com on 2026-12-17, and what the pool does with it:
  - The per-minute counter lasts 60 seconds from the **first request** of its window, not to the clock minute. Its servers name two reset times for one window: about 95 of 100 answers name the next clock minute in `RateLimit-Reset`, and about 5 name the real end, up to a minute later. All carry the `RateLimit-Remaining` that was true when they were counted, and answers can arrive out of order.
  - So for GitLab's headers, different resets are one window. While the tracked reset has not passed, any answer that names a reset may lower the key's balance and none may raise it, and the latest reset named that has not itself passed is the one the pool waits for. The cost is waiting, in two forms. A key that reaches the buffer after its window has crossed a clock minute waits for the following clock minute, which can be later than the counter's real end; a collector that takes about a minute to spend a window therefore gets a window about every two minutes, and one that takes 30 to 50 seconds pays such a wait every few windows, because each window starts one to four seconds later in the minute than the last until it crosses (at 50 seconds: cycles of about 62, 62, 62 and then 110 seconds). A collector that spends a window in a few seconds loses nothing. And an answer from a window that has ended, arriving after the key was read afresh, lowers the new window's balance and can hold the key until its reset, up to about a minute. For GitHub a different reset is still a different window (rule 2's refusal handling covers an earlier one).
  - When the tracked reset of a GitLab key has passed, the pool does not assume the key is full: the reset it tracked may be the clock minute, before the counter's end. One request goes out on the key and the others wait for its answer, which carries the true balance in its headers. If a request from before the reset is still unanswered, no new one goes out, and that request's answer is the reading. An answer without rate-limit headers ends the wait all the same, and the key is then used as full (gitlab.com sends the headers on a 304 too, and counts it: checked 2026-12-17). If the counter had not ended, the key waits for the reset that answer names, which can cost up to one further minute.
  - No more requests than the buffer are in flight on one GitLab key. A key is leased only while its tracked balance is above the buffer, and the tracked balance is ahead of the true one by at most the unanswered requests on that key. The ceiling applies to any GitLab instance and has no configuration key; on a self-hosted instance with higher limits, one key carries 15 requests at once where it carried up to `collection.github_max_inflight`.
  - **The hour.** No header carries the hourly limit, so the pool counts the leases it gives on each GitLab key over the last 60 minutes and stops leasing the key at `collection.gitlab_max_requests_per_hour` less the buffer (5,000 − 15 by default on gitlab.com; on another GitLab server there is no count unless the key is set), until enough of the oldest are an hour old. The count is over every 60-minute span, not over a window with a start: whether gitlab.com's hour is a clock hour, runs from a first request or slides was not measured, and a sender under the limit in every 60-minute span is under it in each of those. A lease is counted when given, answered or not. A negative value of the key turns the count off; a value of the buffer plus one or less leaves one lease an hour and is warned about at start. The count is kept for each key, so two tokens of one GitLab user, which gitlab.com counts together, are each counted against the whole limit. While a caller's wait is for a key's hourly count, the log says `API keys are held by the hourly request cap, waiting for the oldest requests to be an hour old` with the time waited for; it is logged again when that time has moved by a minute or more from the last one logged for the pool, so the small steps of requests ageing out one by one are not each logged. A wait for the minute's reset keeps its own line.
  - A 429 is read and obeyed: the key rests for the `Retry-After`, the request waits it out and is sent again. Its log line (`rate limited`, `graphql 429 rate limited`) carries `limiter`, `limit`, `remaining`, `observed`, `reset` and `retry_after` as sent. A 429 with no `Retry-After` and a remaining count of 0 is handled as an exhausted key (rule 2) and logs `rate limit exhausted` (REST, with its status and reset) or `graphql rate limit exhausted` (with its status and, when the response names one, its reset) instead. Since 0.30.4 these lines also carry what the pool tracked for the key just before the refusal (`tracked_remaining`, `tracked_reset`, `tracked_reset_delta_seconds`). A `Retry-After` from a server that names the clock minute can be too early; the retry is then refused once more and waits again.
  - **When gitlab.com can still refuse.** Both counts are this process's own reading: (a) after a start, a key has no answer yet and no hourly count, so the first requests go out together, up to the per-key ceiling, into whatever the previous process left; (b) a request gitlab.com counted that then fails in transport is not counted against the minute by the pool; (c) an answer that arrives after the tracked reset has passed is taken as the key's new balance, although it may have been counted long before, and one without rate-limit headers leaves the key used as full; (d) anything else using the same token, or another token of the same GitLab user, is invisible until an answer shows it, and is never in the hourly count. Each costs at most as many refused requests as the per-key ceiling (15) at a time, and one more each if a `Retry-After` was too early; all are obeyed.
- **`Retry-After` is not bounded** (0.29.334): the key's rest and the caller's wait last as long as the host asks. The largest wait each host has asked for since the process started is logged as `Retry-After high-water mark`: the first at INFO, each larger one at WARN.
- **A null node is not a row** (0.29.334): GitHub answers a connection node it will not show as `null`; such a node is dropped when the response is decoded, and a query whose `repository` is null is one failed request, not an empty result: the issue listing's first page and the pull request listing fall back to REST, and a later page of the issue listing or a pull request batch fails its job.
- **Not shared across processes**: `aveloxis web` org scans, one-shot CLI commands and scorecard subprocesses spend the same tokens outside `serve`'s pool. `serve` sees that spend in the next response on a key that names the window the pool tracks for it or a later one, and at the latest in the first refusal (rule 2). For GitHub, a response that names an earlier reset than the tracked one does not update the balance; the `key pool reset agreement` line counts it as `earlier`, split into `earlier_near` and `earlier_far`.
- **Observability**: the 5-minute `key pool summary` log line reports tracked balances plus `refused_core_now`, `refused_graphql_now`, `refused_search_now` and `refusals_lifetime` (one per refused response).

---

## GraphQL transport (the GitHub default)

The sub-interface tables above describe the REST methods — which remain first-class (GitLab composes them; they are also the `"rest"` escape hatch). But since v0.26.0 the DEFAULT GitHub transport is GraphQL: `ListIssuesAndPRs` enumerates issues + PRs in cursor-paginated GraphQL queries, and `FetchPRBatch` fetches 10–25 PRs with ALL their children (labels, assignees, reviewers, reviews, commits, files, comments) in one aliased query, with automatic batch subdivision on transient failures and a per-PR REST rescue at size 1. Both are `platform.Client` methods; GitLab implements them as REST composition.

### GraphQL errors that arrive with HTTP 200

GitHub reports several conditions in the response body of a 200, so no
status-code arm ever sees them. Each has its own class, because the recovery
differs:

| Body | Class | What the client does |
|---|---|---|
| `RATE_LIMITED` (any spelling) | rate limit | benches the key's GraphQL budget and rotates to another key |
| `RESOURCE_LIMITS_EXCEEDED` | transient, `ErrResourceLimits` | the caller halves the batch — the one condition where a smaller query provably helps |
| `Something went wrong while executing your query …` (no type) | transient, `ErrGraphQLExecutionTimeout` | retried with backoff like a 5xx; an exhausted budget leaves a transient error, so batching callers subdivide (v0.29.56) |
| `NOT_FOUND` / `FORBIDDEN` per path | skip | the other aliases' data is kept; the missing node is absent, never zero. In the pull request batch this holds for an error on the alias itself; an error below a null alias (`["repository","pr3","commits"]`) is a lost pull request, fetched again in a smaller batch and then through REST (0.30.3) |
| a body that ends inside a JSON value | transient | read again on a fresh request like an empty body; an exhausted read budget leaves a transient error (`ErrTransient`), so batching callers subdivide. A body that is complete but malformed fails at decode, and a cut-off body carrying a `RESOURCE_LIMITS_EXCEEDED` errors entry is GitHub's answer, not a stream abort: it is not re-read, and it is classified like the complete `RESOURCE_LIMITS_EXCEEDED` answer above (transient, `ErrResourceLimits`), so the PR batch and the contributor-history sweep both subdivide on it (v0.29.69) |

The execution timeout is GitHub's answer for a query its resolver could not
finish. It used to classify fatal, so nothing retried or subdivided it: on
2026-09-17 it failed all seven contributor-activity ticks and the sweep wrote
nothing for three days. It is intermittent — a probe re-ran the batch that had
failed every tick and all 100 queries succeeded — which is why a plain retry is
the first response.

## Pagination

Both GitHub and GitLab use 100-item pages. The pagination engine is shared, with platform-specific next-page resolution:

| Platform | Primary method | Fallback |
|---|---|---|
| GitHub | `Link` header `rel="next"` | -- |
| GitLab | `X-Next-Page` header | `Link` header `rel="next"` |

The pagination functions (`PaginateGitHub`, `PaginateGitLab`) are generic and work with any JSON-decodable type.

**How a listing ends.** A page with no next link ends it, and so do a 304 (an incremental listing with nothing new), a 204 and GitHub's pagination cap (a 422 "Only the first 1000 …"). A skip-class answer on the FIRST page (404, 403, 410, 409, 451) is the forge saying the repository has no such list, and the caller skips it. On the second or a later page the same answer means the listing is incomplete, and since 0.30.3 it is `ErrListingTruncated` (classified fatal: the job fails and the window is listed again), as an off-host continuation has been since 0.29.12. Two exceptions: a 403 on a later page ends the listing as a skip with a WARN whose error names the key, because every page leases its own key and a key the forge refuses answers 403 where the others can read; and a list of ONE item's children (an issue's notes, a merge request's commits) whose later page says the item is gone (404, 410 or 451, a transfer to another repository, or a redirect that cannot be followed) means that item went away (`platform.ItemGoneMidListing`): the GitLab note walks, a GitLab merge request's commits and files in the batch, and the message heal skip it; the open-item refresh and the gap fill (both forges) count it in their end-of-pass WARN and keep the stored rows.

### Page-size step-down (v0.29.72)

A forge answers each request within a fixed time budget (GitHub's is about 10 seconds), and a page costs the sum of its items. Old review comments are expensive for GitHub to render: on the largest repositories a page of 100 from `/repos/{o}/{r}/pulls/comments` returns 502 after about 10 seconds on every attempt, while the same items at 50 or 25 per page return in 3–8 seconds. Retrying the same URL cannot succeed.

A listing opts in with `platform.WithPageSizeStepDown(ctx, budget)`, naming the forge's request budget (`platform.GitHubRequestBudget`, GitHub's documented 10 seconds). Under it:

- `Get` times each request. A 502/504 counts against the page only when it arrived after at least the budget: a page over budget fails only when the forge's timer runs out, while a hard outage or a gateway blip answers fast. (A degraded forge whose backends hang also answers slowly; the step-up and the floor fallback below bound what that costs.) After two such answers to the same page `Get` returns `ErrPageTooSlow`; one is retried, because a single slow 502 can be a passing gateway error. A fast 502/504, a 500 and a 503 keep the full retry budget at the page's own size.
- `paginate` requests the **same item offset** at the next size on the ladder 100 → 50 → 25 → 5 → 1. Each size divides the one before it, so the walk resumes on exactly the item that failed, with no gap and no duplicate. GitLab continuations are built at the new size. The step logs `listing page exceeded the forge's time budget — stepping the page size down` with the old and new size and the item offset.
- **Stepping back up.** After a step-down the walk probes the next larger size at the first offset that size divides (`listing walk is stepping the page size back up`, INFO). A probe that is still over budget steps down again and doubles the number of successful pages the walk waits before probing that size again; a probe that succeeds resets that size's wait. The wait is kept per size, so a probe that succeeds to one size does not erase what the walk learned about the size above it. An incident that has passed is climbed out of at once; for each size, a region where it really is over budget costs a number of failed probes that grows with the logarithm of the region's length, even when the region's density varies. Only the probes are logarithmic: each stretch too dense for the current size still costs one step-down (two over-budget answers) when the walk reaches it. A probe is optional, since the size the walk came from was serving: a probe whose body cannot be read (cut off on every read retry) is a failed probe like an over-budget one, and the walk goes back to the smaller size at the same offset (`listing walk's larger-page probe's body could not be read`, WARN); with no probe in flight an unreadable body still ends the listing, as before. A step to a smaller page gives it a fresh body-read budget (`maxPageReadRetries`), since it is a smaller request; the floor's fallback does not, because there the size cannot change and a reset would let one page be re-fetched without bound. The step-down WARN says whether it was a failed probe (`step_up_probe`) and the next wait (`next_probe_after_pages`).
- **The floor.** At per_page=1 a page still over budget gets the ordinary retry budget (`… at the smallest page size — retrying it with the ordinary retry budget`, WARN), so a long incident does not fail the walk sooner than before the step-down existed. If that is exhausted too it is a real failure: it logs at ERROR and returns `ErrPageTooSlow` wrapped with `ErrTransient`, which classifies like any exhausted retry. A page whose path carries no usable `per_page` cannot be stepped and logs `… its path has no page size to step down` instead. The step-down WARN carries the error, so the status (502 or 504) is in the log, and every `server error, retrying with backoff` WARN carries `elapsed`, how long the answer took, so the 10-second boundary can be checked against production.

The GitHub review-comment listings opt in: the repo-wide `/pulls/comments` and the per-PR `/pulls/{n}/comments`. The mechanism lives in the shared engine and works for GitLab listings too, but no GitLab listing opts in, because no GitLab endpoint has shown the failure.

---

## URL parsing (`RepoURL`)

Parses repository URLs and identifies the platform:

- `https://github.com/owner/repo` -> GitHub, owner="owner", repo="repo"
- `https://gitlab.com/group/subgroup/project` -> GitLab, owner="group/subgroup", repo="project"
- Self-hosted instances detected by hostname hints or "gitlab" substring in hostname.

The `APIURL()` method returns the correct API base URL, including GitHub Enterprise (`/api/v3`) and GitLab (`/api/v4`).

---

## Adding a new platform

To add support for a new forge (e.g., Gitea):

1. Create `internal/platform/gitea/` with `types.go` (raw API types) and `client.go`.
2. Implement `platform.Client` -- all 7 sub-interfaces.
3. Add the platform to `model.Platform` constants.
4. Add URL detection in `repourl.go`'s `detectPlatform()`.
5. Wire into `cmd/aveloxis/main.go` client creation.

The `HTTPClient`, `KeyPool`, and pagination engine are reusable across all platforms.

---

## Design notes

- **GitLab API differences**: GitLab lacks bulk endpoints for notes (comments) and requires iterating parent entities. The GitLab client iterates issues/MRs and fetches their notes individually. This is slower but unavoidable given the API design.
- **GitHub events endpoint**: GitHub's `/repos/{owner}/{repo}/issues/events` returns events for both issues and PRs. `ListRepoEvents` walks it ONCE and yields a tagged union (`RepoEvent.Issue` or `RepoEvent.PR`). The pre-v0.26.3 design walked the endpoint twice (issues, then PRs) and the second pass got a 304 from the first pass's ETag on any quiet repo — silently dropping the entire PR-event history; the single pass makes that impossible.
- **GitLab metadata counts**: issue counts come from `/issues_statistics`; merge-request counts from the `X-Total` header of one-row `/merge_requests?state=…` probes. GitLab omits `X-Total` on any listing above 10,000 records, so above that the client counts through GitLab GraphQL (`mergeRequests(state:) { count }`, one query for all three states). A probe that fails outright marks the count UNKNOWN (never a fabricated 0) and the store carries the prior snapshot's counts forward; disabled features are a definitive zero and are not probed (v0.28.18).
- **GitLab review comments**: GitLab uses "discussions" with positioned notes instead of GitHub's explicit review comments. The `ListReviewComments` method maps positioned discussion notes to the `ReviewComment` model.

## GitHub vs GitLab data gaps

All `platform.Client` interface methods are implemented for both platforms. The following data discrepancies exist, most of them due to GitLab API limitations and some because a GitLab source is not collected yet (the row says which):

| Data | GitHub | GitLab | Impact |
|---|---|---|---|
| Issue and pull request events | `/issues/events`: every timeline event | The project events feed, read once: opened, closed, merged (the feed names it `accepted`) and approved. No label, assignee or milestone events (GitLab keeps those as per-item resource events, which are not collected yet); a reopen is named `opened`. About 10,000 feed entries per listing | `issue_events` and `pull_request_events` hold fewer kinds for GitLab, and only the most recent events of a very active project after its first collection (a WARN says when the limit was reached) |
| Reviews and approvals | Reviews, in `pull_request_reviews` | No review object: `ListPRReviews` yields nothing. Approvals come from `/merge_requests/:iid/approvals` through the optional `PRApprovalLister` interface | `pull_request_reviews` is empty for GitLab; `pull_request_approvals` holds one row per approver, counted as an approving review by the contribution and retention queries and the 8Knot views |
| Community profile files | GraphQL file detection (CHANGELOG, CONTRIBUTING, CODE_OF_CONDUCT, SECURITY) | `/repository/tree` file detection | Full parity |
| Watcher count | `watchers.totalCount` via GraphQL | No public API | `repo_info.watcher_count` is 0 for GitLab |
| Clone stats | `/traffic/clones` | Daily HTTP clone and pull counts for the last 30 days through `GET /projects/:id/statistics` (at least the Reporter role), no unique counts | `repo_clones.unique_clones` is NULL for GitLab |
| Traffic (views, top paths and referrers, 14-day and weekly uniques) | `/traffic/views` (daily and weekly), `/traffic/clones?per=week`, `/traffic/popular/paths`, `/traffic/popular/referrers` (push access, or "Administration" read for a fine-grained token) | No API for page views, popular paths, referrers or unique visitors and cloners | `FetchTraffic` returns nil without a request; `repo_views`, `repo_traffic_paths`, `repo_traffic_referrers`, `repo_traffic_windows` and `repo_traffic_weeks` empty for GitLab |
| GraphQL node IDs | Available on all entities | Not applicable (uses numeric IDs) | `pr_src_node_id` empty for GitLab; `pr_src_repo_id` always populated |
| Contributor identity URLs | 10+ per-user URL fields (followers, gists, starred, etc.) | Not available | `gh_*_url` columns empty for GitLab contributors |
| Contributor type | `User`, `Bot`, `Organization` | Not distinguished | `cntrb_type` not populated for GitLab |
| Contributor breadth | `/users/{login}/events` endpoint | No equivalent | `contributor_repo` only populated for GitHub contributors |
