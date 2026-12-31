{{ config(materialized='table', contract={'enforced': false}) }}
select kafka_offset, event_id, rejection, try_cast(try(decode(raw)) as json) as payload
from read_parquet('{{ env_var("PULSE_WORK", "/state") }}/bronze.parquet')
