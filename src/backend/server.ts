import express from "express";
import { podPool } from "../k8s/pod-pool";
import { getReadySteps } from "./dag";
import { getAllWorkflows, getWorkflow } from "./workflow-store";
import { StepState, StepStatus } from "../types/workflow";
import { orchestrator } from "./orchestrator";

const app = express();
app.use(express.json());

// POST /workflow
// Students implement: store workflow, find ready steps, enqueue them
app.post("/workflow", async (req, res) => {
  const workflow = req.body;

  // TODO: students implement this in orchestrator.ts
  // Call orchestrator.submitWorkflow(workflow)
  orchestrator.submitWorkflow(workflow);
  res.json({
    workflowId: workflow.workflowId,
    status: "accepted",
  });
});

app.get("/workflow/:id", (req, res) => {
  const workflowId = req.params.id;
  const workflow = getWorkflow(workflowId);
  return res.json({
    workflowId,
    status: workflow?.status,
    steps: workflow?.steps.map((s) => ({
      id: s.id,
      status: workflow.stepState[s.id].status,
      podId: workflow.stepState[s.id].podId,
    })),
  });
});

// GET /pods  — already implemented, useful for debugging
app.get("/pods", async (_req, res) => {
  const status = podPool.getPoolStatus();
  res.json(status);
});

export { app };
