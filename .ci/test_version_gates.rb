# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to this file be
# licensed under the Apache-2.0 license or a compatible open source license.

require 'minitest/autorun'
require_relative 'check_version_gates'

class VersionGatesTest < Minitest::Test
  # The skip and assertion from OpenSearch PR #23591.
  SOURCE = <<~YAML
    ---
    "query_string wildcard query matches":
      - skip:
          version: " - 3.9.99"
          reason: "query_string did not use the wildcard field query before 3.10"
      - match: { hits.total.value: 1 }
  YAML

  def test_new_skip_after_version_bump
    added = VersionGates.added_lines("@@ -202,0 +1,6 @@\n")
    assert_equal [[4, 'skip.version " - 3.9.99": use upper bound 3.10.99']],
                 VersionGates.stale_skips(SOURCE, added, [3, 10, 1])
    assert_empty VersionGates.stale_skips(SOURCE, added, [3, 9, 0])
  end

  def test_existing_skip_when_only_assertion_changes
    changed = VersionGates.added_lines("@@ -6 +6 @@\n")
    assert_empty VersionGates.stale_skips(SOURCE, changed, [3, 10, 1])
  end

  def test_corrected_skip
    assert_empty VersionGates.stale_skips(SOURCE.sub('3.9.99', '3.10.99'), [4], [3, 10, 1])
  end

  def test_skip_allowance_requires_a_reason
    allowed = SOURCE.sub('3.9.99"', '3.9.99" # version-gate: allow - historical regression')
    assert_empty VersionGates.stale_skips(allowed, [4], [3, 10, 1])
    assert_equal 1, VersionGates.stale_skips(allowed.sub(' - historical regression', ''), [4], [3, 10, 1]).size
  end

  def test_bounded_skip_and_union
    bounded = SOURCE.sub(' - 3.9.99', '2.0.0 - 3.9.99')
    assert_equal 1, VersionGates.stale_skips(bounded, [4], [3, 10, 1]).size
    union = SOURCE.sub(' - 3.9.99', ' - 2.9.99, 3.0.0 - 3.10.99')
    assert_empty VersionGates.stale_skips(union, [4], [3, 10, 1])
  end

  def test_java_comparisons_constants_and_explicit_exceptions
    source = <<~JAVA
      // version.before(Version.V_3_10_0)
      String example = "version.after(Version.V_3_10_0)";
      private static final Version INTRODUCED = Version.V_3_10_0;
      if (version.onOrAfter(
          Version.V_3_10_0)) {}
      if (version.before(Version.V_3_10_0)) {} // version-gate: allow - legacy reader
      if (version.onOrBefore(Version.V_3_11_0)) {}
      /* if (version.before(Version.V_3_10_0)) {} */
      if (version.after(Version.V_3_10_0)) {}
    JAVA
    released = ['3.10.0']
    findings = VersionGates.stale_java(source, 1..9, released, '3.11.0')
    assert_equal [3, 5, 9], findings.map(&:first)
    assert_includes findings.first.last, 'use Version.V_3_11_0'
    assert_empty VersionGates.stale_java(source, [1, 2, 6, 7, 8], released, '3.11.0')
    assert_equal [5], VersionGates.stale_java(source, [4], released, '3.11.0').map(&:first)
  end
end
