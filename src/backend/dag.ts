import type { WorkflowStep, StepStatus } from "../types/workflow";

export function getReadySteps(
  steps: WorkflowStep[],
  stepStatus: Record<string, StepStatus>,
): WorkflowStep[] {
  const readySteps: WorkflowStep[] = [];
  const visited = new Set<string>();

  function dfs(step: WorkflowStep) {
    if (visited.has(step.id)) {
      return;
    }
    visited.add(step.id);

    if (!step.dependsOn?.length) {
      readySteps.push(step);
      return;
    }

    const allDependenciesCompleted = step.dependsOn.every(
      (depId) => stepStatus[depId] === "COMPLETED",
    );

    if (allDependenciesCompleted) {
      readySteps.push(step);
    } else {
      step.dependsOn.forEach((depId) => {
        const depStep = steps.find((s) => s.id === depId);
        if (depStep) {
          dfs(depStep);
        }
      });
    }
  }

  steps.forEach((step) => dfs(step));

  return readySteps;
}
