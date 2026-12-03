/*
  Guardrail on the pipeline's own quality.

  Historically the TLC feed rejects well under 5% of rows. A month that crosses
  that line means either the publisher changed something or our validity rules
  have drifted out of date; in both cases a human should look before the marts
  are trusted. Failing the build is the point — a warning in a log would be read
  a week later, if at all.
*/

select
    partition_month,
    source_rows,
    rejected_rows,
    rejection_rate
from {{ ref('agg_data_quality_by_month') }}
where rejection_rate > 0.05
