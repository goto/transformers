package client

import (
	"context"
	e "errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/aliyun/aliyun-odps-go-sdk/odps"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/options"
	"github.com/pkg/errors"
)

type odpsClient struct {
	logger *slog.Logger
	client *odps.Odps

	priority               int
	logViewRetentionInDays int
	isDryRun               bool
	retry                  func(f func() error) error
}

// NewODPSClient creates a new odpsClient instance
func NewODPSClient(logger *slog.Logger, client *odps.Odps) *odpsClient {
	return &odpsClient{
		logger:                 logger,
		client:                 client,
		logViewRetentionInDays: 2,
		retry: func(f func() error) error {
			return retry(logger, 3, 1000, f)
		},
	}
}

// ExecSQL executes the given query in syncronous mode (blocking)
// with capability to do graceful shutdown by terminating task instance
// when context is cancelled.
func (c *odpsClient) ExecSQL(ctx context.Context, query string, additionalHints map[string]string) error {
	if c.isDryRun {
		c.logger.Info("[DRY-RUN] running query in dry-run mode with EXPLAIN.")
	}

	hints := addHints(additionalHints, query)

	taskIns, err := c.execSQLWithHintsAndPriority(query, hints)
	if err != nil {
		return errors.WithStack(err)
	}

	// generate log view
	url, err := c.generateLogView(taskIns)
	if err != nil {
		err = e.Join(err, c.terminate(taskIns))
		return errors.WithStack(err)
	}
	c.logger.Info(fmt.Sprintf("taskId: %s, log view: %s , hints: (%s)", taskIns.Id(), url, getHintsString(hints)))

	// wait execution success
	select {
	case <-ctx.Done():
		cause := cancelCause(ctx)
		c.logger.Info(fmt.Sprintf("context canceled: %s", cause))
		err := errors.Wrapf(cause, "context canceled while waiting for task instance %s", taskIns.Id())
		if termErr := c.terminate(taskIns); termErr != nil {
			err = e.Join(err, termErr)
		}
		return errors.WithStack(err)
	case err := <-c.wait(taskIns):
		if err != nil {
			c.logger.Error(fmt.Sprintf("task instance %s failed: %s", taskIns.Id(), err))
			err = e.Join(err, c.terminate(taskIns)) // terminate task instance on failure
			return errors.WithStack(err)
		}
		return nil
	}
}

// SetLogViewRetentionInDays sets the log view retention in days
func (c *odpsClient) SetLogViewRetentionInDays(days int) {
	c.logViewRetentionInDays = days
}

// SetDryRun sets the dry run mode of the odps client
func (c *odpsClient) SetDryRun(dryRun bool) {
	c.isDryRun = dryRun
}

// SetDefaultProject sets the default project of the odps client
func (c *odpsClient) SetDefaultProject(project string) {
	c.client.SetDefaultProjectName(project)
}

// SetRetry sets the retry configuration for the odps client
func (c *odpsClient) SetRetry(max int, backoffMs int) {
	c.retry = func(f func() error) error {
		return retry(c.logger, max, int64(backoffMs), f)
	}
}

// SetPriority sets the priority for the odps client
func (c *odpsClient) SetPriority(priority int) {
	c.priority = priority
}

// GetPartitionNames returns the partition names of the given table
// by querying the table schema.
func (c *odpsClient) GetPartitionNames(_ context.Context, tableID string) ([]string, error) {
	table, err := getTable(c.client, tableID)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var partitionNames []string
	for _, partition := range table.Schema().PartitionColumns {
		partitionNames = append(partitionNames, partition.Name)
	}

	return partitionNames, nil
}

// GetOrderedColumns returns the ordered column names of the given table
// by querying the table schema.
func (c *odpsClient) GetOrderedColumns(tableID string) ([]string, error) {
	table, err := getTable(c.client, tableID)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var columnNames []string
	for _, column := range table.Schema().Columns {
		columnNames = append(columnNames, sanitizeColumnName(column.Name))
	}

	return columnNames, nil
}

// execSQLWithHintsAndPriority executes the given query with hints and priority
// ref: https://github.com/aliyun/aliyun-odps-go-sdk/blob/4d1188c6ac989acc9cacc9b3e2ed0f3901a3b3ef/odps/odps.go#L131
func (c *odpsClient) execSQLWithHintsAndPriority(query string, hints map[string]string) (*odps.Instance, error) {
	if c.client.DefaultProjectName() == "" {
		err := errors.New("default project is not set")
		return nil, errors.WithStack(err)
	}
	option := options.NewSQLTaskOptions()
	option.Hints = hints
	option.InstanceOption = options.NewCreateInstanceOptions()
	option.InstanceOption.Priority = c.priority // add priority to instance option
	taskIns, err := c.client.ExecSQlWithOption(query, option)
	return taskIns, errors.WithStack(err)
}

// generateLogView generates the log view for the given task instance
func (c *odpsClient) generateLogView(taskIns *odps.Instance) (string, error) {
	u, err := c.client.LogView().GenerateLogView(taskIns, c.logViewRetentionInDays*24)
	if err != nil {
		return "", errors.WithStack(err)
	}

	// change query parameter h to http://service.id-all.maxcompute.aliyun-inc.com
	parsedURL, err := url.Parse(u)
	if err != nil {
		return "", errors.WithStack(err)
	}
	q := parsedURL.Query()
	q.Set("h", "http://service.id-all.maxcompute.aliyun-inc.com/api")

	// reconstruct the URL with the new query parameter
	parsedURL.RawQuery = q.Encode()
	u = parsedURL.String()

	return u, nil
}

// wait waits for the task instance to finish on a separate goroutine
func (c *odpsClient) wait(taskIns *odps.Instance) <-chan error {
	// buffered so the goroutine never blocks on send if the caller
	// has already returned via the ctx.Done() branch of the select
	errChan := make(chan error, 1)
	// wait for task instance to finish
	c.logger.Info(fmt.Sprintf("waiting for task instance %s to finish...", taskIns.Id()))
	go func(errChan chan<- error) {
		defer close(errChan)
		err := c.retry(taskIns.WaitForSuccess)
		if err != nil {
			err := errors.Wrap(err, fmt.Sprintf("task instance %s failed", taskIns.Id()))
			errChan <- errors.WithStack(err)
			return
		}
		if err := taskIns.Load(); err != nil {
			c.logger.Warn(fmt.Sprintf("failed to load task instance %s: %s", taskIns.Id(), err))
			return
		}
		c.logger.Info(fmt.Sprintf("task instance %s finished with status: %s", taskIns.Id(), taskIns.Status()))
		sum, err := taskIns.GetTaskSummary(taskIns.TaskNameCommitted())
		if err != nil {
			c.logger.Warn(fmt.Sprintf("failed to get task summary: %s", err))
		} else {
			c.logger.Info(fmt.Sprintf("task summary: %s", sum.Summary))
		}
	}(errChan)
	return errChan
}

func (c *odpsClient) terminate(instance *odps.Instance) error {
	if instance == nil {
		return nil
	}
	if err := c.retry(instance.Load); err != nil {
		return errors.WithStack(err)
	}
	if instance.Status() == odps.InstanceTerminated { // instance is terminated, no need to terminate again
		return nil
	}
	c.logger.Info(fmt.Sprintf("trying to terminate instance %s", instance.Id()))
	if err := c.retry(instance.Terminate); err != nil {
		return errors.WithStack(err)
	}
	c.logger.Info(fmt.Sprintf("success terminating instance %s", instance.Id()))
	return nil
}

func addHints(additionalHints map[string]string, query string) map[string]string {
	hints := make(map[string]string)
	multisql := strings.Contains(query, ";")
	if multisql {
		hints["odps.sql.submit.mode"] = "script"
	}
	for k, v := range additionalHints {
		if _, ok := hints[k]; ok && v == "" {
			delete(hints, k) // remove empty hints
			continue
		}
		hints[k] = v
	}

	return hints
}

// getTable returns the table with the given tableID
func getTable(client *odps.Odps, tableID string) (*odps.Table, error) {
	// save current project and schema
	currProject := client.DefaultProjectName()
	currSchema := client.CurrentSchemaName()
	defer func() {
		// restore current project and schema
		client.SetDefaultProjectName(currProject)
		client.SetCurrentSchemaName(currSchema)
	}()

	splittedTableID := strings.Split(tableID, ".")
	if len(splittedTableID) != 3 {
		return nil, errors.Errorf("invalid tableID (tableID should be in format project.schema.table): %s", tableID)
	}
	project, schema, name := splittedTableID[0], splittedTableID[1], splittedTableID[2]

	// set project and schema to the table
	client.SetDefaultProjectName(project)
	client.SetCurrentSchemaName(schema)

	// get table
	table := client.Tables().Get(name)
	if err := table.Load(); err != nil {
		return nil, errors.WithStack(err)
	}
	return table, nil
}

func retry(l *slog.Logger, retryMax int, retryBackoffMs int64, f func() error) error {
	var err error
	sleepTime := int64(1)

	for i := range retryMax {
		err = f()
		if err == nil {
			return nil
		}

		l.Warn(fmt.Sprintf("retry: %d, error: %v", i, err))
		sleepTime *= 1 << i
		time.Sleep(time.Duration(sleepTime*retryBackoffMs) * time.Millisecond)
	}

	return err
}

// cancelCause returns the reason the given context was cancelled. It falls
// back to ctx.Err() when no explicit cause was set. It returns nil only when
// the context is not done yet.
func cancelCause(ctx context.Context) error {
	cause := context.Cause(ctx)
	if cause == nil {
		cause = ctx.Err() // context.Canceled or context.DeadlineExceeded
	}
	return cause
}

func getHintsString(hints map[string]string) string {
	if hints == nil {
		return ""
	}
	var hintsStr []string
	for k, v := range hints {
		hintsStr = append(hintsStr, fmt.Sprintf("%s: %s", k, v))
	}
	return strings.Join(hintsStr, ", ")
}
