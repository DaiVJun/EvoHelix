package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	maxStepRetries = 2 // 1 initial run + 2 retries = 3 executions per logical step.

	taskColumns = `
		t.task_id, t.job_id, t.case_id,
		(SELECT config_version FROM eval_jobs j WHERE j.job_id = t.job_id),
		coalesce(t.worker_id, ''), t.attempt_id, t.current_step, t.retries,
		t.case_json, t.step_context_json`

	// Fencing Token CAS guard: rejects zombie workers whose attempt or lease expired.
	ownerGuard = `
		task_id = $1 AND attempt_id = $2 AND current_step = $3
		AND worker_id = $4 AND status = 'RUNNING' AND lease_expire_at > clock_timestamp()`
)

// Store executes strong-consistency task transitions in PostgreSQL.
type Store struct {
	DB      *pgxpool.Pool
	Metrics *StoreMetrics
}

type StoreMetrics struct {
	fencingRejected *prometheus.CounterVec
	leaseReclaimed  *prometheus.CounterVec
}

func NewStoreMetrics() *StoreMetrics {
	return &StoreMetrics{
		fencingRejected: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "evohelix_scheduler_fencing_rejected_total", Help: "Task transitions rejected by fencing."}, []string{"op"}),
		leaseReclaimed:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "evohelix_scheduler_lease_reclaimed_total", Help: "Task leases reclaimed after expiry."}, []string{"reason"}),
	}
}

func (m *StoreMetrics) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(m.fencingRejected, m.leaseReclaimed)
}

func scanTask(row pgx.Row) (*Task, error) {
	var t Task
	err := row.Scan(
		&t.ID, &t.JobID, &t.CaseID, &t.ConfigVersion,
		&t.Worker, &t.Attempt, &t.Step, &t.Retries,
		&t.Case, &t.State,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// Claim dynamically steals one PENDING task, increments its Fencing Token (attempt_id),
// and grants a 30-second execution lease.
func (s Store) Claim(ctx context.Context, workerID string) (*Task, error) {
	const query = `
		WITH next AS (
			SELECT task_id FROM eval_tasks
			WHERE status = 'PENDING'
			ORDER BY task_id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE eval_tasks t
		SET worker_id       = $1,
		    status          = 'RUNNING',
		    attempt_id      = attempt_id + 1,
		    first_started   = coalesce(first_started, now()),
		    lease_expire_at = now() + interval '30 seconds'
		FROM next
		WHERE t.task_id = next.task_id
		RETURNING ` + taskColumns
	return scanTask(s.DB.QueryRow(ctx, query, workerID))
}

// Advance commits a completed step and renews the 30-second task lease via Fencing Token CAS.
func (s Store) Advance(ctx context.Context, task Task, state State) (bool, error) {
	const query = `
		UPDATE eval_tasks
		SET current_step      = current_step + 1,
		    retries           = 0,
		    step_context_json = $5,
		    lease_expire_at   = now() + interval '30 seconds'
		WHERE ` + ownerGuard
	cmd, err := s.DB.Exec(ctx, query, task.ID, task.Attempt, task.Step, task.Worker, state)
	if err == nil && cmd.RowsAffected() == 0 && s.Metrics != nil {
		s.Metrics.fencingRejected.WithLabelValues("advance").Inc()
	}
	return cmd.RowsAffected() == 1, err
}

// Wait transitions a RUNNING task to WAITING_LLM and persists the outbox request
// atomically in PostgreSQL so a crash before Kafka publication cannot drop the call.
func (s Store) Wait(ctx context.Context, task Task, req Request) (bool, error) {
	const query = `
		UPDATE eval_tasks
		SET status          = 'WAITING_LLM',
		    worker_id       = NULL,
		    wait_id         = $5,
		    wait_request    = $6,
		    wait_deadline   = $7,
		    published       = false,
		    lease_expire_at = least(now() + interval '30 seconds', $7)
		WHERE ` + ownerGuard
	cmd, err := s.DB.Exec(ctx, query, task.ID, task.Attempt, task.Step, task.Worker, req.ID, req, req.Deadline)
	if err == nil && cmd.RowsAffected() == 0 && s.Metrics != nil {
		s.Metrics.fencingRejected.WithLabelValues("wait").Inc()
	}
	return cmd.RowsAffected() == 1, err
}

// PendingOutbox fetches unpublished WAITING_LLM requests whose deadlines have not passed.
func (s Store) PendingOutbox(ctx context.Context, limit int) ([]Request, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT wait_request
		FROM eval_tasks
		WHERE status = 'WAITING_LLM' AND NOT published AND wait_deadline > now()
		ORDER BY wait_deadline
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Request
	for rows.Next() {
		var req Request
		if err := rows.Scan(&req); err != nil {
			return nil, err
		}
		out = append(out, req)
	}
	return out, rows.Err()
}

// MarkPublished acknowledges that req has been durably produced to Kafka.
func (s Store) MarkPublished(ctx context.Context, req Request) error {
	_, err := s.DB.Exec(ctx, `
		UPDATE eval_tasks
		SET published = true
		WHERE task_id = $1 AND attempt_id = $2 AND current_step = $3
		  AND wait_id = $4 AND status = 'WAITING_LLM'`,
		req.TaskID, req.Attempt, req.Step, req.ID)
	return err
}

// Resume matches a reply against (task_id, attempt_id, current_step, wait_id)
// under a row lock and hands execution to workerID. Stale/duplicate replies return (nil, nil).
func (s Store) Resume(ctx context.Context, reply Reply, workerID string) (*Task, error) {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	task, err := scanTask(tx.QueryRow(ctx, `
		SELECT `+taskColumns+`
		FROM eval_tasks t
		WHERE task_id = $1 AND attempt_id = $2 AND current_step = $3
		  AND wait_id = $4 AND status = 'WAITING_LLM' AND wait_deadline > clock_timestamp()
		FOR UPDATE`, reply.TaskID, reply.Attempt, reply.Step, reply.ID))
	if err != nil || task == nil {
		if err == nil && s.Metrics != nil {
			s.Metrics.fencingRejected.WithLabelValues("resume").Inc()
		}
		return nil, err
	}

	failReason := reply.Error
	if failReason == "" {
		if reply.Kind == "judge" {
			var parsed struct {
				Score *float64 `json:"score"`
			}
			if json.Unmarshal([]byte(reply.Output), &parsed) != nil || parsed.Score == nil || math.IsNaN(*parsed.Score) || *parsed.Score < 0 || *parsed.Score > 1 {
				failReason = "invalid judge score"
			} else {
				task.State.JudgeScore = parsed.Score
				task.State.JudgeTokens += reply.Usage.TotalTokens
			}
		} else {
			task.State.Output = reply.Output
			task.State.AgentTokens += reply.Usage.TotalTokens
			task.State.History = append(task.State.History, model.Message{Role: "assistant", Content: reply.Output})
		}
	}

	if failReason != "" {
		if err := retryLocked(ctx, tx, *task, failReason); err != nil {
			return nil, err
		}
		return nil, tx.Commit(ctx)
	}

	task.Worker = workerID
	task.Step++
	task.Retries = 0
	_, err = tx.Exec(ctx, `
		UPDATE eval_tasks
		SET worker_id         = $2,
		    current_step      = $3,
		    step_context_json = $4,
		    retries           = 0,
		    status            = 'RUNNING',
		    lease_expire_at   = now() + interval '30 seconds',
		    wait_id           = NULL,
		    wait_request      = NULL,
		    wait_deadline     = NULL,
		    published         = false
		WHERE task_id = $1`, task.ID, workerID, task.Step, task.State)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return task, nil
}

func finishLocked(ctx context.Context, tx pgx.Tx, task Task, passed, judgeRequired bool, execErr string) error {
	status := TaskSucceeded
	if execErr != "" {
		status = TaskFailed
		passed = false
	}
	if _, err := tx.Exec(ctx, `
		UPDATE eval_tasks
		SET status = $2, worker_id = NULL, wait_request = NULL, wait_id = NULL, wait_deadline = NULL, lease_expire_at = NULL
		WHERE task_id = $1`, task.ID, status); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO eval_results (
			job_id, case_id, attempt_id, passed,
			tool_call_count, tool_error_count, latency_ms, token_usage,
			judge_required, judge_score, judge_tokens, execution_error, sources
		)
		SELECT job_id, case_id, attempt_id, $2,
		       $3, $4, greatest(0, (extract(epoch FROM clock_timestamp() - first_started) * 1000)::bigint), $5,
		       $6, $7, $8, $9, coalesce($10::jsonb, '{}'::jsonb)
		FROM eval_tasks
		WHERE task_id = $1
		ON CONFLICT (job_id, case_id) DO UPDATE
		SET attempt_id       = excluded.attempt_id,
		    passed           = excluded.passed,
		    tool_call_count  = excluded.tool_call_count,
		    tool_error_count = excluded.tool_error_count,
		    latency_ms       = excluded.latency_ms,
		    token_usage      = excluded.token_usage,
		    judge_required   = excluded.judge_required,
		    judge_score      = excluded.judge_score,
		    judge_tokens     = excluded.judge_tokens,
		    execution_error  = excluded.execution_error,
		    sources          = excluded.sources`,
		task.ID, passed,
		task.State.ToolCalls, task.State.ToolErrors, task.State.AgentTokens,
		judgeRequired, task.State.JudgeScore, task.State.JudgeTokens, execErr, task.State.Sources)
	return err
}

// Finish atomically marks a task terminal and upserts its unique eval_results row via CAS.
func (s Store) Finish(ctx context.Context, task Task, passed, judgeRequired bool, execErr string) (bool, error) {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	locked, err := scanTask(tx.QueryRow(ctx, `SELECT `+taskColumns+` FROM eval_tasks t WHERE `+ownerGuard+` FOR UPDATE`,
		task.ID, task.Attempt, task.Step, task.Worker))
	if err != nil || locked == nil {
		if err == nil && s.Metrics != nil {
			s.Metrics.fencingRejected.WithLabelValues("finish").Inc()
		}
		return false, err
	}
	if err := finishLocked(ctx, tx, *locked, passed, judgeRequired, execErr); err != nil {
		return false, err
	}
	err = tx.Commit(ctx)
	return err == nil, err
}

func retryLocked(ctx context.Context, tx pgx.Tx, task Task, reason string) error {
	if task.Retries >= maxStepRetries {
		return finishLocked(ctx, tx, task, false, task.Case.Oracle.Rubric != "", reason)
	}
	_, err := tx.Exec(ctx, `
		UPDATE eval_tasks
		SET status          = 'PENDING',
		    worker_id       = NULL,
		    attempt_id      = attempt_id + 1,
		    retries         = retries + 1,
		    lease_expire_at = NULL,
		    wait_request    = NULL,
		    wait_id         = NULL,
		    wait_deadline   = NULL,
		    published       = false
		WHERE task_id = $1`, task.ID)
	return err
}

// Retry reschedules a task owned by task.Worker or transitions it to FAILED after max retries.
func (s Store) Retry(ctx context.Context, task Task, reason string) error {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	locked, err := scanTask(tx.QueryRow(ctx, `SELECT `+taskColumns+` FROM eval_tasks t WHERE `+ownerGuard+` FOR UPDATE`,
		task.ID, task.Attempt, task.Step, task.Worker))
	if err != nil || locked == nil {
		if err == nil && s.Metrics != nil {
			s.Metrics.fencingRejected.WithLabelValues("retry").Inc()
		}
		return err
	}
	if err := retryLocked(ctx, tx, *locked, reason); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Release gracefully hands back all RUNNING tasks owned by workerID on shutdown.
func (s Store) Release(ctx context.Context, workerID string) error {
	_, err := s.DB.Exec(ctx, `
		UPDATE eval_tasks
		SET status = 'PENDING', worker_id = NULL, attempt_id = attempt_id + 1, lease_expire_at = NULL
		WHERE status = 'RUNNING' AND worker_id = $1`, workerID)
	return err
}

// RecoverExpired extends valid WAITING_LLM leases and re-queues expired RUNNING/WAITING_LLM tasks.
func (s Store) RecoverExpired(ctx context.Context) error {
	return s.recover(ctx, "")
}

// RecoverDeadWorker immediately reclaims all RUNNING tasks held by a dead worker.
func (s Store) RecoverDeadWorker(ctx context.Context, workerID string) error {
	return s.recover(ctx, workerID)
}

func (s Store) recover(ctx context.Context, deadWorker string) error {
	condition := `t.status IN ('RUNNING', 'WAITING_LLM') AND t.lease_expire_at <= now()`
	reason := "step lease expired"
	var args []any
	if deadWorker != "" {
		condition = `t.status = 'RUNNING' AND t.worker_id = $1`
		args = []any{deadWorker}
		reason = "worker registration expired"
	}

	for {
		tx, err := s.DB.Begin(ctx)
		if err != nil {
			return err
		}
		stepErr := func() error {
			defer tx.Rollback(ctx)
			row := tx.QueryRow(ctx, `
				SELECT `+taskColumns+`, t.status
				FROM eval_tasks t
				WHERE `+condition+`
				LIMIT 1
				FOR UPDATE SKIP LOCKED`, args...)
			var task Task
			var status string
			if err := row.Scan(
				&task.ID, &task.JobID, &task.CaseID, &task.ConfigVersion,
				&task.Worker, &task.Attempt, &task.Step, &task.Retries,
				&task.Case, &task.State, &status,
			); err != nil {
				return err
			}
			if status == TaskWaitingLLM {
				cmd, err := tx.Exec(ctx, `
					UPDATE eval_tasks
					SET lease_expire_at = least(now() + interval '30 seconds', wait_deadline)
					WHERE task_id = $1 AND wait_deadline > now()`, task.ID)
				if err != nil {
					return err
				}
				if cmd.RowsAffected() == 1 {
					return tx.Commit(ctx)
				}
				reason = "model reply deadline exceeded"
			}
			if err := retryLocked(ctx, tx, task, reason); err != nil {
				return err
			}
			if err := tx.Commit(ctx); err != nil {
				return err
			}
			if s.Metrics != nil {
				label := "step_timeout"
				if deadWorker != "" {
					label = "dead_worker"
				} else if status == TaskWaitingLLM {
					label = "wait_timeout"
				}
				s.Metrics.leaseReclaimed.WithLabelValues(label).Inc()
			}
			return nil
		}()
		if errors.Is(stepErr, pgx.ErrNoRows) {
			return nil
		}
		if stepErr != nil {
			return fmt.Errorf("recover tasks (%s): %w", deadWorker, stepErr)
		}
	}
}
