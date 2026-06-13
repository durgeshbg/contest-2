import type { StepState, StepStatus, Workflow } from "../types/workflow";
import { getWorkflow, setWorkflow } from "./workflow-store";
import { getReadySteps } from "./dag";
import { stepQueue } from "../queue/step-queue";
import { resultQueue } from "../queue/result-queue";
import { podManager } from "../pod-manager/pod-manager";

/**
 * TODO: Implement this class.
 *
 * The orchestrator is the brain of the system. It ties together
 * the DAG resolver, step queue, result queue, and pod manager.
 *
 * submitWorkflow(workflow):
 *   1. Store workflow in workflow-store with all steps as PENDING
 *   2. Run getReadySteps() to find immediately runnable steps
 *   3. Push each ready step into the step queue
 *   4. Mark those steps as QUEUED in workflow-store
 *
 * IMPORTANT: Store the workflow state before enqueueing the first ready step.
 * Result events can come back quickly, and the result handler must be able
 * to find the workflow in workflow-store.
 *
 * start():
 *   - Begin consuming from the result queue
 *   - Begin draining the step queue (send steps to pod manager)
 *   - For Section 1: sequential is fine
 *   - For Section 2: run parallel dispatch
 *
 * On StepResult received (from result queue consumer):
 *   1. Update the step's status in workflow-store
 *   2. If COMPLETED: run getReadySteps() again, enqueue newly unblocked steps
 *   3. Check if all steps done → update workflow status to "completed" or "failed"
 *
 * INVARIANT: Backend is the ONLY place that writes stepStatus.
 * Pod manager only pushes events. Orchestrator reads events and updates state.
 */
export class Orchestrator {
  async submitWorkflow(workflow: Workflow): Promise<void> {
    setWorkflow(workflow.workflowId, {
      workflowId: workflow.workflowId,
      status: "pending",
      stepState: workflow.steps.reduce((temp: Record<string, StepState>, s) => {
        temp[s.id] = {
          status: "PENDING",
          stepId: s.id,
          podId: null,
        };
        return temp;
      }, {}),
      steps: workflow.steps,
    });

    const storedWorkflow = getWorkflow(workflow.workflowId);

    const steps = storedWorkflow ? storedWorkflow.steps : [];
    const stepStatus: Record<string, StepStatus> = {};
    steps.forEach((step) => {
      stepStatus[step.id] =
        storedWorkflow?.stepState[step.id].status || "PENDING";
    });

    const readySteps = getReadySteps(steps, stepStatus);

    if (readySteps.length === 0 && storedWorkflow?.status)
      storedWorkflow.status = "completed";

    readySteps.forEach((step) => {
      stepQueue.enqueue({
        workflowId: workflow.workflowId,
        stepId: step.id,
        command: step.command,
        enqueuedAt: Date.now(),
      });
      const stepState = storedWorkflow?.stepState[step.id];
      if (stepState) {
        stepState.status = "QUEUED";
      }
    });
  }

  async start(): Promise<void> {
    resultQueue.consume(async (result) => {
      const workflow = getWorkflow(result.workflowId);
      const stepState = workflow?.stepState[result.stepId];
      if (result.error || result.exitCode !== 0) {
        if (stepState) {
          stepState.status = "FAILED";
        }
      }
      if (!result.error && result.stdout && result.exitCode === 0) {
        if (stepState) {
          stepState.status = "COMPLETED";
        }
      }

      const steps = workflow ? workflow.steps : [];
      const stepStatus: Record<string, StepStatus> = {};
      steps.forEach((step) => {
        stepStatus[step.id] = workflow?.stepState[step.id].status || "PENDING";
      });

      const readySteps = getReadySteps(steps, stepStatus);

      if (readySteps.length === 0 && workflow?.status)
        workflow.status = "completed";

      readySteps.forEach((step) => {
        stepQueue.enqueue({
          workflowId: result.workflowId,
          stepId: step.id,
          command: step.command,
          enqueuedAt: Date.now(),
        });
      });
    });
  }
}

export const orchestrator = new Orchestrator();
