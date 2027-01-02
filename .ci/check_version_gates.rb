# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to this file be
# licensed under the Apache-2.0 license or a compatible open source license.

require 'open3'
require 'psych'
require 'set'

module VersionGates
  module_function

  def git(*args)
    output, status = Open3.capture2('git', *args)
    raise "git #{args.first} failed" unless status.success?
    output
  end

  def added_lines(patch)
    lines = Set.new
    patch.scan(/^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@/) do |start, count|
      (count || '1').to_i.times { |i| lines << start.to_i + i }
    end
    lines
  end

  def entries(node)
    return [] unless node.is_a?(Psych::Nodes::Mapping)
    node.children.each_slice(2)
  end

  # Walk test steps so that a "version" in a request body is never treated as a skip.
  def each_skip_version(source)
    Psych.parse_stream(source).children.each do |doc|
      entries(doc.root).each do |_, steps|
        next unless steps.is_a?(Psych::Nodes::Sequence)
        steps.children.each do |step|
          entries(step).each do |key, skip|
            next unless key.value == 'skip'
            entries(skip).each do |name, version|
              yield name, version if name.value == 'version' && version.is_a?(Psych::Nodes::Scalar)
            end
          end
        end
      end
    end
  end

  # Earlier ranges can describe historical gaps. Open-ended skips have no upper bound to advance.
  def skip_upper_bound(value)
    bounds = value.split(',').map do |part|
      range = /\A\s*(?:\d+\.\d+\.\d+)?\s*-\s*(\d+\.\d+\.\d+)\s*\z/.match(part)
      return unless range
      range[1].split('.').map(&:to_i)
    end
    bounds.max
  end

  def stale_skips(source, changed, released)
    minimum = released.first(2) + [99]
    lines = source.lines
    findings = []
    each_skip_version(source) do |key, value|
      line = value.start_line + 1
      next unless (key.start_line + 1..value.end_line + 1).any? { |n| changed.include?(n) }
      next if lines[line - 1].match?(/#\s*version-gate: allow\s+-\s+\S/)
      upper = skip_upper_bound(value.value)
      if upper && (upper <=> minimum).negative?
        findings << [line, "skip.version #{value.value.inspect}: use upper bound #{minimum.join('.')}"]
      end
    end
    findings
  end

  # Mask Java literals and comments while retaining line numbers for diff matching.
  JAVA_NON_CODE = %r{//[^\n]*|/\*.*?\*/|"""(?:\\.|(?!""").)*"""|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'}m
  JAVA_GATE = /
    (?:\b(?:before|after|onOrAfter|onOrBefore)\s*\(\s*
      |\b(?:static\s+final|final\s+static)\s+Version\s+\w+\s*=\s*)
    Version\s*\.\s*(V_\d+_\d+_\d+)\b
  /x

  def stale_java(source, changed, released, current)
    allowed = Set.new
    line = 1
    code = source.dup
    code.gsub!(JAVA_NON_CODE) do |token|
      match = Regexp.last_match
      if token.match?(%r{\A//\s*version-gate: allow\s+-\s+\S})
        allowed << source[0...match.begin(0)].count("\n") + 1
      end
      token.gsub(/[^\n]/, ' ')
    end
    offset = 0
    findings = []
    code.scan(JAVA_GATE) do
      match = Regexp.last_match
      line += code[offset...match.begin(0)].count("\n")
      last = line + match[0].count("\n")
      offset = match.end(0)
      span = line..last
      if span.any? { |n| changed.include?(n) } && span.none? { |n| allowed.include?(n) }
        version = match[1].delete_prefix('V_').tr('_', '.')
        findings << [last, "Version.#{match[1]} has shipped; use Version.V_#{current.tr('.', '_')}"] if released.include?(version)
      end
      line = last
    end
    findings
  end

  def check(base, head)
    versions = Psych.safe_load(git('show', "#{base}:.ci/bwcVersions")).fetch('BWC_VERSION')
    released = versions.map { |v| v.split('.').map(&:to_i) }.max
    current = git('show', "#{base}:buildSrc/version.properties")[/^opensearch\s*=\s*(\d+\.\d+\.\d+)$/, 1]
    raise 'Missing OpenSearch development version' unless current
    files = git('diff', '--name-only', '-z', '--diff-filter=AMR', base, head).split("\0")
    files.flat_map do |file|
      next [] unless file.end_with?('.java') || file.match?(%r{/rest-api-spec/test/.*\.ya?ml\z})
      patch = git('diff', '--follow', '--unified=0', base, head, '--', file)
      changed = added_lines(patch)
      next [] if changed.empty?
      source = git('show', "#{head}:#{file}")
      findings = if file.end_with?('.java')
                   stale_java(source, changed, versions, current)
                 else
                   stale_skips(source, changed, released)
                 end
      findings.map { |line, message| "#{file}:#{line}: #{message}" }
    end
  end
end

if __FILE__ == $PROGRAM_NAME
  abort 'Usage: ruby .ci/check_version_gates.rb BASE HEAD' unless ARGV.size == 2
  findings = VersionGates.check(*ARGV)
  puts findings
  exit(findings.empty? ? 0 : 1)
end
