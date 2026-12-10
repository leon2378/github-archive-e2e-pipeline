{{ config(materialized='metric_view', tags=['dashboard_release']) }}

version: 1.1
source: "{{ ref('fct_repo_daily_activity') }}"
comment: GitHub activity by UTC date and stable repository ID.
dimensions:
  - name: event_date
    expr: source.event_date
  - name: repository_id
    expr: source.repo_id
measures:
  - name: total_events
    expr: SUM(source.total_events)
  - name: active_repos
    expr: COUNT(DISTINCT source.repo_id)
  - name: stars
    expr: SUM(source.stars)
    comment: Watch events recorded during the selected period.
  - name: prs_opened
    expr: SUM(source.pull_requests_opened)
  - name: prs_merged
    expr: SUM(source.pull_requests_merged)
  - name: releases
    expr: SUM(source.releases)
  - name: bot_share_pct
    expr: ROUND(100.0 * TRY_DIVIDE(SUM(source.bot_events), SUM(source.total_events)), 1)
