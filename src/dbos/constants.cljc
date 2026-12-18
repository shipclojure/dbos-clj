(ns dbos.constants
  "Constants for DBOS workflow statuses and related status sets.

  Pure data (no interop), so this namespace is `.cljc` and frontend-safe:
  a ClojureScript UI can share the same status strings/sets as the backend.
  See: dev.dbos.transact.workflow.WorkflowState")

;; Workflow Status Constants
;; --------------------------

(def status-pending
  "Workflow has been started and is currently executing."
  "PENDING")

(def status-enqueued
  "Workflow has been queued but not yet started execution."
  "ENQUEUED")

(def status-delayed
  "Workflow has been enqueued with a delay and is not yet eligible to be dequeued."
  "DELAYED")

(def status-success
  "Workflow completed successfully."
  "SUCCESS")

(def status-error
  "Workflow encountered an error during execution."
  "ERROR")

(def status-cancelled
  "Workflow was cancelled before completion."
  "CANCELLED")

(def status-max-recovery-attempts-exceeded
  "Workflow exceeded the maximum number of recovery attempts after errors."
  "MAX_RECOVERY_ATTEMPTS_EXCEEDED")

;; Status Sets
;; -----------

(def in-progress-statuses
  "Set of statuses indicating workflow is still running, queued or delayed."
  #{status-pending status-enqueued status-delayed})

(def error-statuses
  "Set of statuses indicating workflow failed or was terminated."
  #{status-error status-cancelled status-max-recovery-attempts-exceeded})

(def terminal-statuses
  "Set of statuses indicating workflow has finished (successfully or not)."
  #{status-success status-error status-cancelled status-max-recovery-attempts-exceeded})

(def all-statuses
  "Set of all possible DBOS workflow statuses."
  #{status-pending
    status-enqueued
    status-delayed
    status-success
    status-error
    status-cancelled
    status-max-recovery-attempts-exceeded})
