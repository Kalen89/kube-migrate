package workload

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/progress"
)

type displayedError struct{ cause error }

func (e *displayedError) Error() string { return e.cause.Error() }
func (e *displayedError) Unwrap() error { return e.cause }

// ErrorReported identifies an error whose complete failure has reached the console.
// Joined errors are intentionally not traversed: another branch may be unreported.
func ErrorReported(err error) bool {
	for err != nil {
		if _, ok := err.(*displayedError); ok {
			return true
		}
		wrapped, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = wrapped.Unwrap()
	}
	return false
}

func validateProgressMode(mode string) error {
	switch mode {
	case "auto", "plain", "tty":
		return nil
	default:
		return fmt.Errorf("--progress 必须是 auto、plain 或 tty，实际为 %q", mode)
	}
}

type operationOutput struct {
	reporter     *progress.Reporter
	log          io.Closer
	action       string
	path         string
	run          string
	closed       bool
	executable   string
	commandGroup string
}

func newOperationOutput(reporter *progress.Reporter, log io.Closer, action, path string) *operationOutput {
	return &operationOutput{reporter: reporter, log: log, action: action, path: path, run: rand.Text()}
}

func (o *operationOutput) fields() map[string]string {
	return map[string]string{"action": o.action, "state": o.path, "log": o.path + ".log", "report": o.path + ".report.json", "run": o.run}
}

func (o *operationOutput) start(state *nodemigrate.State, options nodemigrate.Options) error {
	fields := o.fields()
	fields["source"], fields["target"] = options.Source, options.Target
	fields["limit"] = bandwidthText(options.RsyncBandwidthLimit)
	if state != nil {
		addStateFields(fields, state)
	}
	o.reporter.Emit(progress.Event{Time: time.Now().UTC(), Level: progress.Info, Kind: "operation-start", Message: "操作开始", Fields: fields})
	return o.reporter.Sync()
}

func (o *operationOutput) plan(state *nodemigrate.State) {
	fields := o.fields()
	addStateFields(fields, state)
	total, volumes := stateCounts(state)
	message := fmt.Sprintf("计划范围：%s → %s；%d 个实例，%d 个 PVC；%s；在线预同步限速 %s，停写复制不限速；校验 %s；HTTP 覆盖：%s", state.Source.Name, state.Target.Name, total, volumes, namespaceScope(state.Options), bandwidthText(state.Options.RsyncBandwidthLimit), verificationText(state), httpCoverage(state))
	o.reporter.Emit(progress.Event{Time: time.Now().UTC(), Level: progress.Info, Kind: "plan-summary", Message: message, Fields: fields})
}

func (o *operationOutput) complete(state *nodemigrate.State) {
	fields := o.fields()
	addStateFields(fields, state)
	message := "操作完成"
	if o.action == "plan" {
		message += "；计划已保存"
	} else if state.Phase == "validated" {
		message += "；整批迁移验证通过"
	}
	o.reporter.Emit(progress.Event{Time: time.Now().UTC(), Level: progress.Info, Kind: "operation-complete", Message: message, Fields: fields})
}

func (o *operationOutput) finish(resultErr error) error {
	if o.closed {
		return resultErr
	}
	reported := resultErr != nil
	if resultErr != nil {
		fields := o.fields()
		message := "操作失败"
		if saved, err := nodemigrate.LoadState(o.path); err == nil {
			fields["phase"], fields["updated"] = saved.Phase, saved.UpdatedAt.UTC().Format(time.RFC3339)
			fields["executable"], fields["commandGroup"] = o.executable, o.commandGroup
			message += "；已保存检查点阶段=" + saved.Phase + "，处理原因后使用原状态文件 resume"
		} else {
			fields["checkpoint"] = "unavailable"
			message += "；无法读取可用检查点，请先检查日志与状态文件"
		}
		o.reporter.Emit(progress.Event{Time: time.Now().UTC(), Level: progress.Error, Kind: "operation-failed", Message: message, Fields: fields, Err: resultErr})
	}
	closeErr := o.close()
	resultErr = errors.Join(resultErr, closeErr)
	if reported && closeErr == nil {
		return &displayedError{cause: resultErr}
	}
	return resultErr
}

func (o *operationOutput) close() error {
	if o.closed {
		return nil
	}
	o.closed = true
	return errors.Join(o.reporter.Close(), o.log.Close())
}

func addStateFields(fields map[string]string, state *nodemigrate.State) {
	total, volumes := stateCounts(state)
	completed, _ := completedCounts(state)
	fields["source"], fields["target"] = state.Source.Name, state.Target.Name
	fields["phase"] = state.Phase
	fields["total"], fields["volumes"] = strconv.Itoa(total), strconv.Itoa(volumes)
	fields["completed"] = strconv.Itoa(completed)
	fields["limit"] = bandwidthText(state.Options.RsyncBandwidthLimit)
}
