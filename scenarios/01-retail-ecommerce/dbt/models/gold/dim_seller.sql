select
    md5(s.seller_id) as seller_key,
    s.seller_id,
    s.zip_prefix,
    s.city,
    s.state,
    coalesce(r.region, 'Unknown') as region
from {{ ref('silver_sellers') }} as s
left join {{ ref('state_region') }} as r on r.state = s.state
