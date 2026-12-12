{{ config(materialized='view', tags=['dashboard_release']) }}

-- Short factual summaries of pinned public READMEs. No topic predictions belong here.
-- Verify both the repository ID and canonical name before adding a new revision.
select * from values
    (1306128367L, 'andrewyng/openworker', '0c3de6c0a1be7ff2ca84f753e2286074bd1ff189',
     'Desktop assistant for research, writing and code review with an SDK for building AI agents.'),
    (1484365786L, 'MiniMax-AI/MFlashKV', 'bb41d635687cb3e2e5ae3ab09d13bcba4e5e1ae8',
     'Library for direct reads and writes between accelerator kernels and NVMe storage queues.'),
    (1465096154L, 'onekb/OpenUU', '071426bf692d856df6d3a58b9c14827086526403',
     'Remote desktop software that shows a single application on another computer as a local window.')
as sources(repo_id, full_name, revision, summary)
