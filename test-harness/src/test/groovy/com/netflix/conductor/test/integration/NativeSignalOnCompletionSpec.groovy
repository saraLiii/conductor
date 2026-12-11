/*
 * Copyright 2026 Conductor Authors.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.netflix.conductor.test.integration

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.ResponseEntity
import org.springframework.test.context.TestPropertySource

import com.netflix.conductor.common.metadata.tasks.Task
import com.netflix.conductor.common.metadata.tasks.TaskResult
import com.netflix.conductor.common.metadata.workflow.WorkflowDef
import com.netflix.conductor.common.metadata.workflow.WorkflowTask
import com.netflix.conductor.common.model.WorkflowMessage
import com.netflix.conductor.common.run.Workflow
import com.netflix.conductor.core.config.ConductorProperties
import com.netflix.conductor.core.execution.NativeContinuationService
import com.netflix.conductor.core.sync.Lock
import com.netflix.conductor.dao.WorkflowMessageQueueDAO
import com.netflix.conductor.rest.controllers.WorkflowMessageQueueResource
import com.netflix.conductor.service.ExecutionLockService
import com.netflix.conductor.service.WorkflowService
import com.netflix.conductor.test.base.AbstractSpecification

/**
 * A message the endpoint acknowledges while a native execution is completing. Plays the worker by
 * hand, as {@link NativeWorkflowSpec} does.
 */
@TestPropertySource(properties = ["conductor.workflow-message-queue.enabled=true", "conductor.app.lock-time-to-try=500ms"])
class NativeSignalOnCompletionSpec extends AbstractSpecification {

    static final String NAME = 'native_signals'
    static final String CODE_TYPE = 'native_signals.v1.code'
    static final String PLAIN = 'plain_signals'

    @Autowired
    WorkflowMessageQueueDAO messageQueue

    @Autowired
    NativeContinuationService nativeContinuationService

    @Autowired
    WorkflowMessageQueueResource messageResource

    @Autowired
    ExecutionLockService executionLockService

    @Autowired
    WorkflowService workflowService

    @Autowired
    Lock lock

    def setup() {
        def def_ = new WorkflowDef(name: NAME, version: 1, schemaVersion: 2, ownerEmail: 'test@harness.com',
                tasks: [])
        def_.metadata.native = [sdk: 'test-harness', protocol: 2, codeType: CODE_TYPE,
                                continuationTimeoutSeconds: 60, handlers: true]
        def plain = new WorkflowDef(name: PLAIN, version: 1, schemaVersion: 2, ownerEmail: 'test@harness.com',
                tasks: [new WorkflowTask(name: 'integration_task_1', taskReferenceName: 't1', type: 'SIMPLE')])
        metadataService.updateWorkflowDef([def_, plain])
    }

    def cleanup() {
        nativeContinuationService.setWorkflowMessageQueueDAO(messageQueue)
    }

    def "a message pushed while the completing decide holds the lock is refused for a retry, not acknowledged"() {
        given: 'a native execution whose code is about to return'
        def workflowId = startWorkflow(NAME, 1, 'signal-window', [:], null)
        def bootstrap = workflowExecutionService.poll(CODE_TYPE, 'worker-a')

        and: 'a message pushed right after the server checks for pending messages'
        ResponseEntity<String> pushed = null
        nativeContinuationService.setWorkflowMessageQueueDAO(new PushAfterFirstSize(messageQueue, {
            pushed = CompletableFuture.supplyAsync { messageResource.pushMessage(workflowId, [n: 1]) }
                    .get(30, TimeUnit.SECONDS)
        }))

        when: 'the code returns'
        complete(bootstrap, completion(bootstrap, [], [:], true, [answer: 42]))

        then: 'the push waited for the lock and was refused with a status the client retries'
        pushed.statusCode.value() == 503

        and: 'the execution completed, and a retry is refused'
        workflowExecutionService.getExecutionStatus(workflowId, false).status == Workflow.WorkflowStatus.COMPLETED
        messageResource.pushMessage(workflowId, [n: 1]).statusCode.value() == 409
    }

    def "a message pushed after the code returned is refused while a trailing task still runs"() {
        given: 'a native execution whose code returned and left a task running'
        def workflowId = startWorkflow(NAME, 1, 'signal-trailing', [:], null)
        def bootstrap = workflowExecutionService.poll(CODE_TYPE, 'worker-a')
        complete(bootstrap, completion(bootstrap, [simple('integration_task_1')], [:], true, [answer: 42]))
        assert workflowExecutionService.getExecutionStatus(workflowId, false).status == Workflow.WorkflowStatus.RUNNING

        when: 'a message is pushed'
        def pushed = messageResource.pushMessage(workflowId, [n: 1])

        then: 'it is refused, and nothing is queued'
        pushed.statusCode.value() == 409
        messageQueue.size(workflowId) == 0

        when: 'the trailing task completes'
        workflowTestUtil.pollAndCompleteTask('integration_task_1', 'task1.worker', [result: 'ok'])

        then: 'the execution completes with what the code returned'
        with(workflowExecutionService.getExecutionStatus(workflowId, false)) {
            status == Workflow.WorkflowStatus.COMPLETED
            output == [answer: 42]
        }
    }

    def "a message pushed before the code returns is accepted and holds the completion for the handlers"() {
        given: 'a native execution whose code has not returned'
        def workflowId = startWorkflow(NAME, 1, 'signal-before', [:], null)
        def bootstrap = workflowExecutionService.poll(CODE_TYPE, 'worker-a')

        when: 'a message is pushed'
        def pushed = messageResource.pushMessage(workflowId, [n: 1])

        then: 'it is acknowledged'
        pushed.statusCode.value() == 200

        when: 'the code returns'
        complete(bootstrap, completion(bootstrap, [], [:], true, [answer: 42]))

        then: 'the execution waits for the handler lane'
        workflowExecutionService.getExecutionStatus(workflowId, false).status == Workflow.WorkflowStatus.RUNNING
        messageQueue.size(workflowId) == 1
    }

    def "a push to a workflow that is not native does not wait for its lock"() {
        given: 'a running workflow that is not native, whose lock another thread holds'
        def workflowId = startWorkflow(PLAIN, 1, 'plain-push', [:], null)
        def held = new CountDownLatch(1)
        def release = new CountDownLatch(1)
        def holder = Thread.start {
            executionLockService.acquireLock(workflowId)
            held.countDown()
            release.await(30, TimeUnit.SECONDS)
            executionLockService.releaseLock(workflowId)
        }
        held.await(30, TimeUnit.SECONDS)

        when: 'a message is pushed'
        def pushed = messageResource.pushMessage(workflowId, [n: 1])
        release.countDown()
        holder.join()

        then: 'it is acknowledged and queued'
        pushed.statusCode.value() == 200
        messageQueue.size(workflowId) == 1
    }

    def "with the execution lock disabled, a native push that lands after the execution completed is refused"() {
        given: 'a native execution whose code is about to return'
        def workflowId = startWorkflow(NAME, 1, 'signal-no-lock', [:], null)
        def bootstrap = workflowExecutionService.poll(CODE_TYPE, 'worker-a')

        and: 'an endpoint with the lock disabled, whose push lands just after the code returns'
        def properties = new ConductorProperties(workflowExecutionLockEnabled: false)
        def resource = new WorkflowMessageQueueResource(workflowService,
                new CompleteBeforePush(messageQueue, {
                    complete(bootstrap, completion(bootstrap, [], [:], true, [answer: 42]))
                }),
                workflowExecutor, new ExecutionLockService(properties, lock))

        when: 'a message is pushed'
        def pushed = resource.pushMessage(workflowId, [n: 1])

        then: 'the execution completed first, so the push is refused and nothing is left queued'
        workflowExecutionService.getExecutionStatus(workflowId, false).status == Workflow.WorkflowStatus.COMPLETED
        pushed.statusCode.value() == 409
        messageQueue.size(workflowId) == 0
    }

    // ------------------------------------------------------------------ the SDK, in miniature

    private void complete(Task task, Map<String, Object> output) {
        def result = new TaskResult(task)
        result.status = TaskResult.Status.COMPLETED
        result.workerId = 'worker-a'
        result.outputData = output
        workflowExecutionService.updateTask(result)
    }

    private static Map<String, Object> completion(Task task, List<WorkflowTask> fragment, Map<String, Object> variables,
                                                  boolean done, Map<String, Object> result) {
        [protocol  : 2, n: task.workflowTask.metadata.continuation as int, retryCount: task.continuation.retryCount,
         fragment  : fragment, done: done, variables: variables, result: result] as Map<String, Object>
    }

    private static WorkflowTask simple(String name) {
        def task = new WorkflowTask(name: name, taskReferenceName: name, type: 'SIMPLE')
        task.optional = true
        task.metadata.lane = 'main'
        return task
    }

    /** Runs a hook before the first push, as a completion landing just before it. */
    static class CompleteBeforePush implements WorkflowMessageQueueDAO {
        @Delegate
        final WorkflowMessageQueueDAO delegate
        final Closure hook
        boolean fired

        CompleteBeforePush(WorkflowMessageQueueDAO delegate, Closure hook) {
            this.delegate = delegate
            this.hook = hook
        }

        void push(String workflowId, WorkflowMessage message) {
            if (!fired) {
                fired = true
                hook.call()
            }
            delegate.push(workflowId, message)
        }
    }

    /** Runs a hook once, right after the first size check returns, as a push landing in that gap. */
    static class PushAfterFirstSize implements WorkflowMessageQueueDAO {
        final WorkflowMessageQueueDAO delegate
        final Closure hook
        boolean fired

        PushAfterFirstSize(WorkflowMessageQueueDAO delegate, Closure hook) {
            this.delegate = delegate
            this.hook = hook
        }

        void push(String workflowId, WorkflowMessage message) { delegate.push(workflowId, message) }

        List<WorkflowMessage> pop(String workflowId, int maxCount) { delegate.pop(workflowId, maxCount) }

        long size(String workflowId) {
            long size = delegate.size(workflowId)
            if (!fired) {
                fired = true
                hook.call()
            }
            return size
        }

        void delete(String workflowId) { delegate.delete(workflowId) }

        List<WorkflowMessage> claim(String workflowId, int maxCount, String claimant, long ordinal) {
            delegate.claim(workflowId, maxCount, claimant, ordinal)
        }
    }
}
