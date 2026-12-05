As of the 3.6 release [the CHANGELOG is no longer used][1] to generate release notes.

[Use this PR search][2] to browse unreleased changes.

## Unreleased

### Fixed

* Fix traced cancellable search requests on keep-alive connections being tracked as separate HTTP channels ([#23728](https://github.com/opensearch-project/OpenSearch/issues/23728))

[1]: https://github.com/opensearch-project/OpenSearch/issues/21071
[2]: https://github.com/opensearch-project/OpenSearch/pulls?q=sort%3Amerged-desc+is%3Apr+-label%3Askip-changelog+is%3Amerged+base%3Amain+
