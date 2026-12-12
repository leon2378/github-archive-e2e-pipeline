# Reviewing repository topics

[Dashboard guide](operations.md#evaluating-the-classifier) · [Reference set](../src/models/intermediate/int_topic_reference.sql) · [Evaluation view](../src/models/marts/rpt_topic_evaluation.sql)

The benchmark contains 26 selected examples across nine topics. It measures agreement
on those inputs. Review the entire set, including matches, to avoid selecting only hard cases.
Keep owner-reviewed results separate from provisional results.

## Review the evidence first

Run this in the production gold schema. The query hides the reference, rationale and model
answer. An input is available only if its repository ID and full fingerprint still match.

```sql
select repo_id, input_hash, review_input
from workspace.gharchive_gold.rpt_topic_evaluation
where evidence_status = 'Available'
order by repo_id
```

Write down the main user task and a proposed topic. Use the [taxonomy](../dbt_project.yml)
to decide what the project primarily delivers. A programming language or an AI tag alone
does not settle the choice.

| Ambiguous case | What to look for |
|---|---|
| Agent for a software workflow | Distinguish guidance for writing software from a reusable runtime for agents. |
| Agent workspace | Look for an agent architecture or memory system. A plugin that mainly edits source code serves a different task. |
| Design system | Check whether the deliverable is a user interface, a collection of examples or a development tool. |
| Desktop utility | A process monitor observes the operating system. A personal task list serves an end user. |
| Virtualization | Check for a virtual machine or runtime. The operating system in a screenshot can also be a UI target. |

If the description leaves two plausible answers, leave the case provisional. A person can
record a confirmed label, short reason and `Owner reviewed` status in the reference file.
Keep the original fingerprint. If a project leaves the ranking or its metadata changes,
the saved verdict remains valid for the old input. The view withholds the new text.

## Inspect disagreement patterns

After independent review, group errors by the direction of the disagreement.

```sql
select review_group, expected_topic, predicted_topic, count(*) as cases
from workspace.gharchive_gold.rpt_topic_evaluation
where verdict = 'Mismatch'
group by review_group, expected_topic, predicted_topic
order by cases desc, review_group, expected_topic, predicted_topic
```

Inspect invalid predictions and unscored references separately. Neither contributes to the
agreement denominator. A set selected because its predictions disagreed cannot estimate
overall accuracy. Use fresh examples for an independent check after a taxonomy change.
Changing the taxonomy also changes the input fingerprint and can refill the inference queue.
