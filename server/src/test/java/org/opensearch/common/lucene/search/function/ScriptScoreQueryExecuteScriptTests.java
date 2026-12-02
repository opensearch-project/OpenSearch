/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.common.lucene.search.function;

import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.script.ScoreScript;
import org.opensearch.script.ScriptException;
import org.opensearch.search.query.QueryPhase;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Collections;

/**
 * Unit tests for {@link ScriptScoreQuery#executeScript}. A script engine such as Painless wraps every exception thrown
 * while a script runs in a {@link ScriptException}. The helper must unwrap a wrapped search timeout or task
 * cancellation so core handles it (partial results / cancelled task), while leaving every other script error alone.
 */
public class ScriptScoreQueryExecuteScriptTests extends OpenSearchTestCase {

    private static ScoreScript scoreScriptThrowing(RuntimeException toThrow) {
        return new ScoreScript(Collections.emptyMap(), null, null, null) {
            @Override
            public double execute(ExplanationHolder explanation) {
                throw toThrow;
            }
        };
    }

    private static ScriptException wrap(Throwable cause) {
        return new ScriptException("runtime error while executing script", cause, Collections.emptyList(), "source", "painless");
    }

    public void testNormalExecutionReturnsScore() {
        ScoreScript script = new ScoreScript(Collections.emptyMap(), null, null, null) {
            @Override
            public double execute(ExplanationHolder explanation) {
                return 3.5;
            }
        };
        assertEquals(3.5, ScriptScoreQuery.executeScript(script, new ScoreScript.ExplanationHolder()), 0.0);
    }

    public void testTimeoutWrappedInScriptExceptionIsUnwrapped() {
        QueryPhase.TimeExceededException timeout = new QueryPhase.TimeExceededException();
        ScoreScript script = scoreScriptThrowing(wrap(timeout));
        QueryPhase.TimeExceededException thrown = expectThrows(
            QueryPhase.TimeExceededException.class,
            () -> ScriptScoreQuery.executeScript(script, new ScoreScript.ExplanationHolder())
        );
        assertSame("the original TimeExceededException must be rethrown, not the ScriptException wrapper", timeout, thrown);
    }

    public void testTaskCancelledWrappedInScriptExceptionIsUnwrapped() {
        TaskCancelledException cancelled = new TaskCancelledException("cancelled task with reason: test");
        ScoreScript script = scoreScriptThrowing(wrap(cancelled));
        TaskCancelledException thrown = expectThrows(
            TaskCancelledException.class,
            () -> ScriptScoreQuery.executeScript(script, new ScoreScript.ExplanationHolder())
        );
        assertSame("the original TaskCancelledException must be rethrown, not the ScriptException wrapper", cancelled, thrown);
    }

    public void testOtherScriptExceptionIsRethrownUnchanged() {
        ScriptException other = wrap(new IllegalStateException("some scripting bug"));
        ScoreScript script = scoreScriptThrowing(other);
        ScriptException thrown = expectThrows(
            ScriptException.class,
            () -> ScriptScoreQuery.executeScript(script, new ScoreScript.ExplanationHolder())
        );
        assertSame("a non-timeout/cancel script error must be rethrown unchanged", other, thrown);
    }

    public void testNonScriptExceptionIsRethrownUnchanged() {
        // A RuntimeException that is not a ScriptException (and so not a Painless wrap) must pass straight through.
        IllegalArgumentException direct = new IllegalArgumentException("not a script exception");
        ScoreScript script = scoreScriptThrowing(direct);
        IllegalArgumentException thrown = expectThrows(
            IllegalArgumentException.class,
            () -> ScriptScoreQuery.executeScript(script, new ScoreScript.ExplanationHolder())
        );
        assertSame(direct, thrown);
    }
}
