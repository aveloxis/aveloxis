<!--
SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
SPDX-License-Identifier: MIT
-->

# Following one issue through Aveloxis

This chapter follows a single GitHub issue from the forge to the database. It names the function and the table at each step, so you can open the code beside it. The last sections say where GitLab differs and explain the three ids you will meet on the way.

The example: repository `octo/widgets` has issue **#7**. The issue has one comment, one label (`bug`) and one assignee. The repository is already tracked, and `aveloxis serve` is running with the default configuration.

For the design behind the steps, read [`staged-pipeline.md`](../architecture/staged-pipeline.md). This page is the same pipeline seen from one row.

## The path in one picture

```
collection_queue row        scheduler: DequeueNext, runJob, determineSince
        |
GitHub GraphQL listing      github.Client.ListIssuesAndPRs
        |
aveloxis_ops.staging        StagedCollector.collectIssues, StagingWriter.Stage
        |
aveloxis_data tables        Processor.ProcessRepo, UpsertIssue and the child upserts
        |
collection_queue row        buildOutcome, CompleteJob
```

## 1. Scheduling: the queue row and the window

Every tracked repository has one row in `aveloxis_ops.collection_queue`, keyed by `repo_id`. `EnqueueRepo` (`internal/db/queue.go`) creates it with `status = 'queued'` and `due_at = NOW()`.

A worker claims a row in `DequeueNext` (`internal/db/queue.go`). It is one `UPDATE` over a `SELECT ... FOR UPDATE SKIP LOCKED` that picks a row with `status = 'queued'` and `due_at <= NOW()`, ordered by `priority, due_at`. The claim sets `status = 'collecting'`, `locked_by` and `locked_at`, and returns `last_collected` and `force_full_collect` with the row.

`Scheduler.runJob` (`internal/scheduler/scheduler.go`) then runs the job. It records its own start time first, starts a heartbeat that refreshes `locked_at` every 30 seconds, loads the repository, and runs the prelim phase (redirects, gone repositories).

`determineSince` decides the window:

- `collection.force_full` in the configuration, or `force_full_collect` on the queue row: the zero time. That means a full collection.
- Otherwise `last_collected` from the queue row, unchanged.
- A row with no `last_collected`: the zero time.

`last_collected` is the **start time of the last successful job**, floored to the whole second. It is not the time that job finished. Anything updated while a job runs is listed again by the next job. The upserts are idempotent, so the overlap costs nothing and no update falls between two windows.

## 2. Listing: how issue #7 is read

`Scheduler.collectAndProcess` builds a `StagedCollector` and calls `CollectRepo` (`internal/collector/staged.go`). `CollectRepo` first deletes unprocessed staging rows left by an interrupted run (`PurgeStagedForRepo`), then stages and processes repository metadata and releases, then contributors, then issues, pull requests, events and messages.

`collection.listing_mode` defaults to `graphql` (`internal/config/config.go`). In that mode `preEnumerateIfGraphQL` calls `ListIssuesAndPRs` once. On GitHub (`internal/platform/github/graphql_listing.go`) the issue half is `listIssuesGraphQL`. It pages the `repository.issues` connection 100 at a time, newest update first, with the server-side filter `filterBy: {since: $since}`. Each issue node carries its first 100 comments, labels and assignees. An issue with more than 100 of one kind is followed up by `paginateIssueComments`, `paginateIssueLabels` or `paginateIssueAssignees`.

So for issue #7 one GraphQL page delivers the issue, its comment, its label and its assignee. With `collection.issue_child_mode` at its default (`graphql`) no per-issue REST request is made.

With `listing_mode` set to `rest`, `collectIssues` uses `ListIssues` (`internal/platform/github/client.go`): `GET /repos/{owner}/{repo}/issues?state=all&sort=updated&direction=desc`, plus `&since=` when the window is not zero. Pull requests in that answer are skipped. Labels and assignees then come from `ListIssueLabels` and `ListIssueAssignees`, one request each per issue, and comments from the repository-wide `ListIssueComments`.

What happens when the GraphQL listing fails:

- It fails before returning anything: a warning is logged and the REST listings run instead.
- It fails part-way: the items already listed are staged, and the error is appended to the job's `result.Errors`. The job fails, `last_collected` does not move, and the next job lists the same window again.

Events are not in the listing. `collectEvents` reads them from the repository-wide feed with `ListRepoEvents` (`GET /repos/{owner}/{repo}/issues/events` on GitHub), one pass for issues and pull requests together.

A repository whose metadata reports 10,000 commits or more (`LargeRepoCommitThreshold`) runs issues, pull requests and events in parallel (`collectParallel`). The steps are the same.

## 3. Staging: the envelope and the staging row

Nothing is written to the data tables during listing. `collectIssues` wraps each issue in an envelope and stages it:

```go
type stagedIssue struct {
	Issue     model.Issue           `json:"issue"`
	Labels    []model.IssueLabel    `json:"labels,omitempty"`
	Assignees []model.IssueAssignee `json:"assignees,omitempty"`
}
```

`StagingWriter.Stage` (`internal/db/staging.go`) marshals the envelope to JSON and queues an `INSERT` into `aveloxis_ops.staging`. The table's columns are:

| Column | Value for issue #7 |
|---|---|
| `staging_id` | bigserial primary key |
| `repo_id` | the repository's row id |
| `platform_id` | 1 (GitHub) |
| `entity_type` | `issue` (the constant `EntityIssue`) |
| `payload` | the envelope, as JSONB |
| `created_at` | insert time |
| `processed` | `FALSE` |

The writer sends its batch every 500 rows (`stagingFlushSize`), and `CollectRepo` calls `Flush` once more at the end. The issue rows of a small repository are therefore written by the final flush alone.

The comment is staged separately. `stageInlineIssueComments` stages it as entity type `message`, a `platform.MessageWithRef` whose `IssueRef.PlatformIssueNumber` is 7. Events are staged as `issue_event`. The envelope is already a normalized form of the forge's answer, not the raw response.

## 4. Processing: from staging to the data tables

When `CollectRepo` returns without an error, `collectAndProcess` runs `Processor.ProcessRepo` (`internal/collector/staged.go`). It drains staging one entity type at a time, in dependency order: repository info, clone statistics, traffic, releases, contributors, issues, pull requests, issue events, pull request events, messages, review comments. Each type is read 500 rows at a time (`processBatchSize`) by `ProcessStaged` (`internal/db/staging.go`), which marks a batch `processed = TRUE` only after its handler returns without an error.

For issue #7, `processStagedIssue` does this:

1. **Resolve the author.** `resolveUser` passes the issue's `ReporterRef` to `ContributorResolver.Resolve` (`internal/db/contributors.go`), which looks the user up by platform and platform user id, creates the contributor when needed, and returns its `cntrb_id`. The result goes into `reporter_id`. A resolution error is logged and leaves the column NULL; it does not fail the row.
2. **Upsert the issue.** `UpsertIssue` (`internal/db/postgres.go`) inserts into `aveloxis_data.issues` with `ON CONFLICT (repo_id, platform_issue_id) DO UPDATE` and returns `issue_id`, the row id. Every child below is written under that row id.
3. **Labels.** `UpsertIssueLabels` writes `aveloxis_data.issue_labels` with `ON CONFLICT (issue_id, label_text)`, then deletes the issue's labels that are not in the delivered set. That is how a label removed on the forge disappears here. The processor calls it only for a non-empty set, so a failed child listing never deletes.
4. **Assignees.** Each assignee is resolved to a contributor first. `UpsertIssueAssignees` writes `aveloxis_data.issue_assignees` with `ON CONFLICT (issue_id, platform_assignee_id)` and removes assignees that are no longer listed.

Later in the same `ProcessRepo` call:

5. **Events.** `processStagedIssueEvent` finds the parent with `FindIssueDBID(repo_id, 7)`, resolves the actor, and calls `UpsertIssueEvent`: `aveloxis_data.issue_events`, `ON CONFLICT (repo_id, platform_event_id)`.
6. **The comment.** `processStagedMessage` resolves the comment's author, finds the parent with `FindIssueDBID`, and calls `UpsertMessageBatch`. In one transaction it upserts the text into `aveloxis_data.messages` with `ON CONFLICT (platform_msg_id, platform_id, msg_kind)` (a conversation comment is `msg_kind` 1, `MsgKindComment`), then links it in `aveloxis_data.issue_message_ref` with `ON CONFLICT (issue_id, msg_id) DO NOTHING`.

After the loop, `DeriveIssueClosedByFromEvents` fills `issues.closed_by_id` from the latest `closed` event, because GitHub's listings do not carry who closed an issue.

Three outcomes of the parent lookup are kept apart:

- The parent is found: the child is written.
- The lookup answers and finds no such issue: the child is skipped and counted. The closing log line of `ProcessRepo` reports the count as `absent_parents`.
- The lookup itself fails: the row is a failed row (`errParentLookup`). It is logged and counted. It is never read as "no parent".

A staged row that cannot be written is logged with its `staging_id` and counted (`Processor.FailedRows`). A child write that fails under a parent that was written is counted too (`Processor.FailedChildWrites`). Neither stops the rest of the batch.

## 5. Completion: when `last_collected` moves

Back in `runJob`, two more steps touch issues before the git phases: the open-item refresh and the gap fill (section 6). Then the facade, analysis, commit resolution, SBOM and vulnerability phases run.

`buildOutcome` (`internal/scheduler/scheduler.go`) decides success:

- An error from collection or processing, or any entry in `result.Errors` (a listing that stopped part-way, a failed flush), makes the job unsuccessful.
- So does a gap-fill error.
- So does a job that gathered nothing at all, unless the repository is proven empty.
- Failed rows and failed child writes do not fail the job. Their counts are recorded in `last_error` and the job is still successful.

`CompleteJob` (`internal/db/queue.go`) then updates the queue row: `status = 'queued'`, the lock cleared, `due_at` moved forward by the recollect interval (`collection.days_until_recollect`, default 1), the counts and `last_error` written.

`last_collected` is written only when the job succeeded **and** the caller passed a start time. `runJob` passes its start time on success and the zero time on failure. `failJob` and `skipJob` always pass the zero time. So:

| Job ended as | `last_collected` | Next window |
|---|---|---|
| success | this job's start, floored to the second | incremental from there |
| failure | unchanged | the same window again |
| skipped by prelim | unchanged | the same window again |
| interrupted by shutdown | nothing recorded; the lock is released | the same window again |

A successful job also clears `force_full_collect`. A failed job sets it only where holding the window is not enough: a pull request batch error in a full collection or in gap fill (`prBatchErrorNeedsFullWalk` has the reasoning), and a GitLab repository on a host that is not the configured instance. The next job then collects in full.

## 6. The next cycle

**Incremental window.** The next job passes `last_collected` as `since`. Issue #7 is listed again only if it was updated at or after that time. If it was, it is staged and upserted again: the same `issues` row is updated in place, and its labels and assignees are reconciled to the new sets.

**Open-item refresh.** After each successful API collection, `OpenItemRefresher.RefreshOpenItems` (`internal/collector/refresh_open.go`) reads the numbers of all issues stored as open (`GetOpenIssueNumbers`) and fetches each one again with `FetchIssueByNumber`, with its labels, assignees and comments. It stages them in the same envelope and runs the same `Processor`. If issue #7 is still open it is refreshed every cycle, whatever the window says.

**Gap fill.** `GapFiller.AssessAndFillGaps` (`internal/collector/gap_fill.go`) compares the number of stored issues with the count in the repository's metadata. When more than 5% are missing (`GapThreshold`), it lists the forge's issue numbers, computes the missing ones, and fetches those plus two already-stored neighbours on each side of every gap (`GapEdgeCount`). They go through staging and the `Processor` like everything else.

## 7. Where GitLab differs

- **The number is the IID.** GitLab's `iid` is the per-project number shown in the UI. The client stores it in `Issue.Number`, so it lands in `issue_number`. GitLab's global `id` goes to `platform_issue_id`.
- **The unified listing is REST.** `gitlab.Client.ListIssuesAndPRs` (`internal/platform/gitlab/listing.go`) composes the REST iterators `ListIssues` and `ListPullRequests`. The window is `updated_after`. It delivers no inline comments, labels or assignees.
- **Labels and assignees are read per issue.** `collectIssues` falls back to `ListIssueLabels` and `ListIssueAssignees`, which each fetch the single issue. A GitLab label arrives as a name only, so `platform_label_id` stays 0.
- **Comments are notes.** `collectMessages` runs `ListIssueComments`, which walks the updated issues and reads each one's notes, then `ListPRComments` for merge requests. System notes are skipped.
- **Events come from the project activity feed.** It carries opened, closed, merged, approved and similar entries. Label, assignee and milestone changes are not in it and are not collected as events.
- **States are normalized.** GitLab's `opened` is stored as `open`.

Everything after staging (the envelope, `ProcessRepo`, the upserts, completion) is the same code for both forges.

## Three ids, and which one you are holding

Most first bugs in this code come from mixing up three numbers that all look like "the issue id".

| | Number | Forge id | Row id |
|---|---|---|---|
| What it is | shown in the forge UI; unique inside one repository | the platform's own numeric id for the object | Aveloxis's bigserial primary key |
| GitHub source | `number` | `databaseId` (GraphQL), `id` (REST) | none |
| GitLab source | `iid` | `id` | none |
| `issues` | `issue_number` | `platform_issue_id` | `issue_id` |
| `pull_requests` | `pr_number` | `platform_pr_id` | `pull_request_id` |
| `messages` | none | `platform_msg_id` (with `platform_id` and `msg_kind`) | `msg_id` |
| `pull_request_reviews` | none | `platform_review_id` | `pr_review_id` |
| `review_comments` | none | `platform_src_id` | `review_comment_id` |

Rules that follow from the table:

- **Child tables reference the row id.** `issue_labels.issue_id`, `issue_events.issue_id` and `issue_message_ref.issue_id` hold `issues.issue_id`, never the number. The same holds for `pull_request_id` and `pr_review_id`.
- **You get a row id by lookup.** `FindIssueDBID(repoID, issueNumber)` and `FindPRDBID(repoID, prNumber)` take the **number**. `FindReviewDBID(repoID, platformReviewID)` takes the **forge id**, because a review has no number.
- **The upsert key is the forge id.** An issue is matched on `(repo_id, platform_issue_id)`, a pull request on `(repo_id, platform_pr_id)`.

The classic mistakes:

- **Joining a number to a forge id.** `issue_number = platform_issue_id` compares two different things and matches nothing, or the wrong row.
- **Joining on the number without `repo_id`.** Every repository has an issue #7.
- **Trusting a Go field name.** `model.IssueEvent.PlatformIssueID` and `model.PullRequestEvent.PlatformPRID` hold the **number**, and the processor passes them to `FindIssueDBID` and `FindPRDBID`. `model.Issue.PlatformID` is the forge id. Read the field comment before using one.
- **Reading `platform_id` as an object id.** On `messages`, `issue_events` and `pull_request_reviews`, `platform_id` says which forge the row came from (1 is GitHub, 2 is GitLab).
- **Treating a message's forge id as unique.** GitHub numbers issue comments, review comments and reviews in separate sequences, so `platform_msg_id` is unique only together with `platform_id` and `msg_kind`.
- **Passing a row id to the forge.** `FetchIssueByNumber` wants the number. A row id means nothing outside this database.

To see all three for one issue:

```sql
-- repo_id 1 and issue number 7 are examples
SELECT i.issue_id, i.issue_number, i.platform_issue_id,
       m.msg_id, m.platform_msg_id, m.msg_kind
FROM aveloxis_data.issues i
LEFT JOIN aveloxis_data.issue_message_ref r ON r.issue_id = i.issue_id
LEFT JOIN aveloxis_data.messages m ON m.msg_id = r.msg_id
WHERE i.repo_id = 1 AND i.issue_number = 7;
```

### Contributor ids

People have a fourth kind of id. `cntrb_id` is a UUID, and when the forge's numeric user id is known it is computed from the platform and that user id (`PlatformUUID` in `internal/db/github_uuid.go`). The same user therefore gets the same `cntrb_id` in every collection and every database. Columns such as `issues.reporter_id`, `issue_assignees.cntrb_id` and `messages.cntrb_id` hold it. The full contract is in [`contributor-resolution.md`](../architecture/contributor-resolution.md).
