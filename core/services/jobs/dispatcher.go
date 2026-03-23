package jobs

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/mudler/LocalAI/core/services/advisorylock"
	"github.com/mudler/LocalAI/core/services/messaging"
	"github.com/mudler/xlog"
	"github.com/nats-io/nats.go"
	"gorm.io/gorm"
)

// JobEvent is the NATS message payload for job distribution.
type JobEvent struct {
	JobID  string `json:"job_id"`
	TaskID string `json:"task_id"`
	UserID string `json:"user_id"`
}

// ProgressEvent is the NATS message payload for progress updates.
type ProgressEvent struct {
	JobID   string `json:"job_id"`
	Status  string `json:"status,omitempty"`
	Message string `json:"message,omitempty"`
	Error   string `json:"error,omitempty"`
}

// CancelEvent is the NATS message payload for job cancellation.
type CancelEvent struct {
	JobID string `json:"job_id"`
}

// WorkerFunc is the function signature for processing a job.
// It receives the job record, task record, and a context that will be cancelled
// if the job is cancelled via NATS.
type WorkerFunc func(ctx context.Context, job *JobRecord, task *TaskRecord) error

// Dispatcher distributes jobs across instances via NATS queue groups
// and coordinates cron execution via PostgreSQL advisory locks.
type Dispatcher struct {
	store      *JobStore
	nats       *messaging.Client
	db         *gorm.DB
	instanceID string

	// Worker function (set by the application)
	workerFn WorkerFunc

	// Cancel registry (notetaker pattern)
	cancelRegistry sync.Map // jobID -> context.CancelFunc

	// NATS subscriptions
	jobSub    *nats.Subscription
	cancelSub *nats.Subscription

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
}

// NewDispatcher creates a new distributed job Dispatcher.
func NewDispatcher(store *JobStore, nc *messaging.Client, db *gorm.DB, instanceID string) *Dispatcher {
	return &Dispatcher{
		store:      store,
		nats:       nc,
		db:         db,
		instanceID: instanceID,
	}
}

// SetWorkerFunc sets the function that processes jobs.
func (d *Dispatcher) SetWorkerFunc(fn WorkerFunc) {
	d.workerFn = fn
}

// Start begins listening for jobs via NATS and starts the cron leader loop.
func (d *Dispatcher) Start(ctx context.Context) error {
	d.ctx, d.cancel = context.WithCancel(ctx)

	// Subscribe to job queue (load-balanced across workers)
	var err error
	d.jobSub, err = d.nats.QueueSubscribe(messaging.SubjectJobsNew, messaging.QueueWorkers, func(data []byte) {
		var evt JobEvent
		if json.Unmarshal(data, &evt) != nil {
			xlog.Error("Failed to unmarshal job event")
			return
		}
		go d.processJob(evt)
	})
	if err != nil {
		return fmt.Errorf("subscribing to job queue: %w", err)
	}

	// Subscribe to cancel events (broadcast to all — each instance checks its registry)
	d.cancelSub, err = d.nats.Subscribe("jobs.*.cancel", func(data []byte) {
		var evt CancelEvent
		if json.Unmarshal(data, &evt) != nil {
			return
		}
		if fn, ok := d.cancelRegistry.LoadAndDelete(evt.JobID); ok {
			fn.(context.CancelFunc)()
			xlog.Info("Cancelled job via NATS", "jobID", evt.JobID)
		}
	})
	if err != nil {
		return fmt.Errorf("subscribing to cancel events: %w", err)
	}

	// Start cron leader loop
	go d.cronLeaderLoop()

	xlog.Info("Job dispatcher started", "instance", d.instanceID)
	return nil
}

// Stop cleans up subscriptions and cancels running jobs.
func (d *Dispatcher) Stop() {
	if d.cancel != nil {
		d.cancel()
	}
	if d.jobSub != nil {
		d.jobSub.Unsubscribe()
	}
	if d.cancelSub != nil {
		d.cancelSub.Unsubscribe()
	}
}

// Enqueue publishes a job to the NATS queue for distributed processing.
func (d *Dispatcher) Enqueue(jobID, taskID, userID string) error {
	return d.nats.Publish(messaging.SubjectJobsNew, JobEvent{
		JobID:  jobID,
		TaskID: taskID,
		UserID: userID,
	})
}

// Cancel publishes a cancel event to NATS (broadcast to all instances).
func (d *Dispatcher) Cancel(jobID string) error {
	return d.nats.Publish(messaging.SubjectJobCancel(jobID), CancelEvent{
		JobID: jobID,
	})
}

// PublishProgress publishes a progress event for SSE bridging.
func (d *Dispatcher) PublishProgress(jobID, status, message string) error {
	return d.nats.Publish(messaging.SubjectJobProgress(jobID), ProgressEvent{
		JobID:   jobID,
		Status:  status,
		Message: message,
	})
}

// SubscribeProgress subscribes to progress events for a specific job (for SSE bridging).
func (d *Dispatcher) SubscribeProgress(jobID string, handler func(ProgressEvent)) (*nats.Subscription, error) {
	return d.nats.Subscribe(messaging.SubjectJobProgress(jobID), func(data []byte) {
		var evt ProgressEvent
		if json.Unmarshal(data, &evt) == nil {
			handler(evt)
		}
	})
}

// processJob is called by the NATS queue subscriber to execute a job.
func (d *Dispatcher) processJob(evt JobEvent) {
	if d.workerFn == nil {
		xlog.Error("No worker function set for job dispatcher")
		d.store.UpdateJobStatus(evt.JobID, "failed", "", "no worker function configured")
		return
	}

	// Load job and task from DB
	job, err := d.store.GetJob(evt.JobID)
	if err != nil {
		xlog.Error("Failed to load job", "jobID", evt.JobID, "error", err)
		return
	}

	task, err := d.store.GetTask(job.TaskID)
	if err != nil {
		xlog.Error("Failed to load task for job", "jobID", evt.JobID, "taskID", job.TaskID, "error", err)
		d.store.UpdateJobStatus(evt.JobID, "failed", "", "task not found")
		return
	}

	// Create cancellable context
	ctx, cancelFn := context.WithCancel(d.ctx)
	d.cancelRegistry.Store(evt.JobID, cancelFn)
	defer func() {
		d.cancelRegistry.Delete(evt.JobID)
		cancelFn()
	}()

	// Check if already cancelled before starting
	select {
	case <-ctx.Done():
		d.store.UpdateJobStatus(evt.JobID, "cancelled", "", "")
		return
	default:
	}

	// Mark as running
	job.FrontendID = d.instanceID
	d.store.UpdateJobStatus(evt.JobID, "running", "", "")
	d.PublishProgress(evt.JobID, "running", "Job started")

	// Execute
	err = d.workerFn(ctx, job, task)

	if ctx.Err() == context.Canceled {
		d.store.UpdateJobStatus(evt.JobID, "cancelled", "", "")
		d.PublishProgress(evt.JobID, "cancelled", "Job cancelled")
		return
	}

	if err != nil {
		d.store.UpdateJobStatus(evt.JobID, "failed", "", err.Error())
		d.PublishProgress(evt.JobID, "failed", err.Error())
		return
	}

	// Reload to get result set by workerFn
	updated, _ := d.store.GetJob(evt.JobID)
	status := "completed"
	if updated != nil {
		status = updated.Status
	}
	d.PublishProgress(evt.JobID, status, "Job completed")
}

// cronLeaderLoop runs every 15 seconds. Only one instance wins the advisory lock
// and runs due cron tasks. Other instances skip. (notetaker pattern)
func (d *Dispatcher) cronLeaderLoop() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-d.ctx.Done():
			return
		case <-ticker.C:
			if !advisorylock.TryLock(d.db, messaging.AdvisoryLockCronScheduler) {
				continue
			}
			d.runDueCronTasks()
			advisorylock.Unlock(d.db, messaging.AdvisoryLockCronScheduler)
		}
	}
}

// runDueCronTasks checks all cron tasks and enqueues any that are due.
func (d *Dispatcher) runDueCronTasks() {
	tasks, err := d.store.ListCronTasks()
	if err != nil {
		xlog.Error("Failed to list cron tasks", "error", err)
		return
	}

	for _, task := range tasks {
		if task.Cron == "" || !task.Enabled {
			continue
		}

		if !d.isCronDue(task) {
			continue
		}

		// Create and enqueue a job for this cron task
		var params map[string]string
		UnmarshalJSON(task.CronParametersJSON, &params)

		job := &JobRecord{
			TaskID:         task.ID,
			UserID:         task.UserID,
			Status:         "pending",
			ParametersJSON: task.CronParametersJSON,
			TriggeredBy:    "cron",
		}
		if err := d.store.CreateJob(job); err != nil {
			xlog.Error("Failed to create cron job", "taskID", task.ID, "error", err)
			continue
		}

		if err := d.Enqueue(job.ID, task.ID, task.UserID); err != nil {
			xlog.Error("Failed to enqueue cron job", "jobID", job.ID, "error", err)
		} else {
			xlog.Info("Cron job enqueued", "taskID", task.ID, "jobID", job.ID)
		}
	}
}

// isCronDue checks if a cron task should run now.
// Simple implementation: check if no job ran in the last interval.
func (d *Dispatcher) isCronDue(task TaskRecord) bool {
	// Find the most recent job for this task triggered by cron
	var lastJob JobRecord
	err := d.db.Where("task_id = ? AND triggered_by = ?", task.ID, "cron").
		Order("created_at DESC").First(&lastJob).Error
	if err != nil {
		// No previous job — it's due
		return true
	}

	// Parse cron to determine interval (simplified: use 15s minimum)
	// A full cron parser would be better, but for MVP just check
	// if enough time has passed since the last run
	elapsed := time.Since(lastJob.CreatedAt)

	// Minimum interval: don't run more than once per minute
	return elapsed > 1*time.Minute
}
