-- Every repository must have exactly one current version.
select repo_id, count_if(is_current) as current_versions
from {{ ref('dim_repo') }}
group by repo_id
having count_if(is_current) <> 1
