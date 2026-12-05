select
    md5(s.seller_id) as seller_key,
    s.seller_id,
    s.zip_prefix,
    s.city,
    s.state,
    coalesce(r.region, 'Unknown') as region,
    z.lat,
    z.lng
from {{ ref('silver_sellers') }} as s
left join {{ ref('state_region') }} as r on r.state = s.state
left join {{ ref('silver_zip_codes') }} as z on z.zip_prefix = s.zip_prefix
