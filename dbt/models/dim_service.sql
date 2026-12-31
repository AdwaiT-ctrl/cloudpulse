select distinct md5(ProviderName || ':' || ServiceName) as service_key,
       ProviderName as provider, ServiceName as service
from {{ ref('silver_charges') }}
