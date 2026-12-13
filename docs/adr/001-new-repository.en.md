# ADR-001: Working repository = new repository `bluesky-stream-platform`

[한국어](001-new-repository.md) · English

- Status: Accepted (2026-12-13)

## Decision
- Work happens in the new repository `bluesky-stream-platform`.
- The old `yelp-streaming-pipeline` code is not modified. Only a one-line "follow-up project" link is added at the top of its README.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| Upgrade the Yelp repository | Commit history and stars carry over | The data source (static Yelp data → live Jetstream), storage (S3/BigQuery → PostgreSQL) and runtime all change; a mixed history is hard to explain to reviewers and interviewers |
| New repository | Starts with this project's rules, ADRs and CI from day one; both projects can be shown side by side | Chosen |

## Rationale
1. gh-archive-lakehouse also started fresh without touching its v1 repository (its ADR-019), and that made review and explanation easier.
2. The Yelp project's limitation ("close to a manual batch") should stay visible so this project's improvements show up by comparison.

## Costs
- History and stars do not carry over. The link in the Yelp README connects them.

## Conditions for revisiting
- None. If only the name needs to change, use GitHub's rename (redirects are kept).
