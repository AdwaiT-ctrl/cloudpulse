# Input contract and recovery

The generator uses UTC, seed 42, 42 days beginning 5 January 2026, and a typed subset of [FOCUS 1.0](https://focus.finops.org/docs/specification/v1-0/). Prices are illustrative USD rates. The only charge category is usage, so the nonnegative-cost rule deliberately excludes credits and refunds. A production billing export with those categories needs a different policy.

| Input | Meaning |
| --- | --- |
| ProviderName, RegionId, ServiceName, ResourceId | Simulated resource identity |
| ChargePeriodStart, ChargePeriodEnd | One hourly interval, inclusive start and exclusive end |
| ConsumedQuantity, ConsumedUnit | Pod-hours for compute or GiB-hours for storage |
| PricingCategory, x_Pricing | Standard on-demand, Committed reserved or Dynamic spot |
| ListCost, BilledCost, EffectiveCost, BillingCurrency | Dollar amounts rounded to six decimals. Discounts are applied hourly without upfront commitment fees. |
| Tags | Optional ownership keys in a required object. Missing keys create a chargeback exception. An array is invalid. |
| x_Replicas, x_Attached | Observed Kubernetes replicas and volume attachment state |
| x_Arrival, x_Producer, x_EventId, x_BudgetUSD | Logical delivery time, source, billing identity and monthly allocation |

Three compute rate cards use 0.68, 0.71 and 0.64 dollars per pod-hour. Weekday traffic increases after 06:00 UTC. Reservations pay 64% of list, and the spot rate varies with a bounded sinusoid and seeded noise. Storage uses a 730-hour month. One recorded cost center changes both team and budget at the start of week five.

## Delivery boundaries

The single-partition producer orders by simulated arrival time and waits for all acknowledgements before atomically publishing a half-open offset range. A failed producer leaves the previous range usable. No consumer group checkpoint can skip an uncommitted landing. Interleaved offsets, holes and expired ranges fail the batch. Run `make seed` again to create a fresh range if Redpanda retention removes earlier offsets.

The reader explicitly seeks to the recorded start offset. Every message, including invalid bytes, goes to Bronze. Rejection details use field names and validation codes. Invalid messages also go to a separate quarantine object. A manifest follows MinIO readback verification. Only checked bytes reach the local transformation cache. Re-reading a range replaces the same keys. Re-seeding creates a new range with the same logical charge identities.

The single local writer lock covers CLI mutations. This does not support concurrent producers, multi-partition consumer rebalancing or distributed transactions. Keep the broker and MinIO network private.
