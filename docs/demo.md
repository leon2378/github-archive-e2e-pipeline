# Which repository gained the most stars?

This 45-second walkthrough follows a week of public GitHub activity from the hourly archive files to the top of the leaderboard. The charts use production results from 12 December 2026. All explanations appear on screen, so you can watch without sound.

[Download the 720p MP4](https://github.com/leon2378/github-archive-e2e-pipeline/raw/refs/heads/main/docs/github-activity-insights.mp4) · [Read the walkthrough](#walkthrough) · [Open the full dashboard PDF](dashboard-production.pdf) · [Back to the project](../README.md)

![Captioned walkthrough of GitHub Activity Insights showing the two complete weeks, the weekly ranking, the leading repository's daily stars and AI topic coverage. The text below gives the results.](images/github-activity-insights.gif)

## Walkthrough

| Time | What the dashboard shows |
|---|---|
| 00:00 | Which repository received the most stars from 5 to 11 December 2026? The activity chart gives context across the last 30 complete days. |
| 00:05 | [Hourly GH Archive files](../ingestion/gharchive.py) flow through Lakeflow and dbt into the dashboard. The [worker](../resources/gharchive_daily.job.yml) refreshes activity every six hours and rebuilds rankings daily. |
| 00:12 | The pipeline checked [all 336 hours](images/production-backfill.png) in the two seven-day windows. Both weeks were complete, so the comparison could go ahead. |
| 00:18 | [stablyai/orca](https://github.com/stablyai/orca) led the [weekly ranking](images/production-ranking.png) with 182 stars. The leaderboard uses forks to break ties. |
| 00:25 | The [repository drill-down](images/production-repo.png) shows 158 stars in the previous week. The increase of 24 stars works out to 15.2%. |
| 00:33 | The 11 repositories labelled **AI and machine learning** gained 303 more stars than the week before. The [topic comparison](images/production-topics.png) covers only the 26 repositories with a saved label. |
| 00:40 | The [09:00 UTC worker](images/production-health.png) completed in 5 minutes and 35 seconds. Deployment checks verified all 29 datasets across ten published pages. |

The weekly figures count star events in the archive. A repository's lifetime star total on GitHub can differ. The [operating guide](operations.md) explains how to read the other pages and check the classification queue.
