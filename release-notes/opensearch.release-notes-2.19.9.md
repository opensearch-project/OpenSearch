## Version 2.19.9 Release Notes

Compatible with OpenSearch and OpenSearch Dashboards version 2.19.9

### Features
* Add `RestoreListenerPlugin` interface, called after a snapshot restore finishes, allowing plugins to react to restored indices ([#23295](https://github.com/opensearch-project/OpenSearch/pull/23295))

### Bug Fixes
* Cap `serial_diff` and `moving_avg` pipeline aggregation allocations to the actual bucket count and count predicted buckets against `search.max_buckets` ([#23721](https://github.com/opensearch-project/OpenSearch/pull/23721))
* Disable index-point pruning in the custom geo-distance sort comparator to avoid querying point values with a null field name ([#23802](https://github.com/opensearch-project/OpenSearch/pull/23802))
* Prevent slow-log request/document source containing `{}` from being misinterpreted as a log4j pattern placeholder ([#23766](https://github.com/opensearch-project/OpenSearch/pull/23766))
