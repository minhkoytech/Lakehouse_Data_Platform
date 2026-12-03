-- Versions of one repository must follow each other in time: a version must end after it
-- starts, and only the current version may be open-ended.
select repo_id, version_number, valid_from, valid_to, is_current
from {{ ref('dim_repo') }}
where valid_to <= valid_from
    or (valid_to is null) <> is_current
