package tidbprocesslist

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ptrUint64(v uint64) *uint64 {
	return &v
}

func ptrInt64(v int64) *int64 {
	return &v
}

func ptrString(v string) *string {
	return &v
}

func TestNewStat(t *testing.T) {
	p := &TiDBProcessListPlugin{}
	stat := p.newStat()

	for k := range knownStates {
		assert.Contains(t, stat, k, "stat should contain %s", k)
		assert.EqualValues(t, 0, stat[k], "%s should be initialized to 0", k)
	}
	for k := range knownCommands {
		assert.Contains(t, stat, k, "stat should contain %s", k)
		assert.EqualValues(t, 0, stat[k], "%s should be initialized to 0", k)
	}

	assert.EqualValues(t, 0, stat["Time_0_1s"])
	assert.EqualValues(t, 0, stat["Time_1_10s"])
	assert.EqualValues(t, 0, stat["Time_10_60s"])
	assert.EqualValues(t, 0, stat["Time_over_60s"])
	assert.EqualValues(t, 0, stat["TotalMem"])
	assert.EqualValues(t, 0, stat["TotalDisk"])
	assert.EqualValues(t, 0, stat["TotalTiDBCPU"])
	assert.EqualValues(t, 0, stat["TotalTiKVCPU"])
	assert.EqualValues(t, 0, stat["TotalRowsAffected"])

	for _, g := range stmtGroups {
		assert.EqualValues(t, 0, stat["AvgLatency_"+g])
		assert.EqualValues(t, 0, stat["MaxLatency_"+g])
		assert.EqualValues(t, 0, stat["ExecCount_"+g])
	}
}

func TestCountState(t *testing.T) {
	p := &TiDBProcessListPlugin{}
	stat := p.newStat()

	p.countState(ptrString("autocommit"), stat)
	p.countState(ptrString("in transaction"), stat)
	p.countState(ptrString("Committing"), stat)
	p.countState(ptrString("locked"), stat)
	p.countState(ptrString("Waiting for table lock"), stat)
	p.countState(ptrString("unknown state"), stat)
	p.countState(nil, stat)

	assert.EqualValues(t, 1, stat["State_autocommit"])
	assert.EqualValues(t, 1, stat["State_in_transaction"])
	assert.EqualValues(t, 1, stat["State_committing"])
	assert.EqualValues(t, 1, stat["State_locked"])
	assert.EqualValues(t, 1, stat["State_waiting_for_lock"])
	assert.EqualValues(t, 2, stat["State_other"])
}

func TestCountCommand(t *testing.T) {
	p := &TiDBProcessListPlugin{}
	stat := p.newStat()

	p.countCommand("Query", stat)
	p.countCommand("Sleep", stat)
	p.countCommand("Execute", stat)
	p.countCommand("Unknown", stat)

	assert.EqualValues(t, 1, stat["Command_Query"])
	assert.EqualValues(t, 1, stat["Command_Sleep"])
	assert.EqualValues(t, 1, stat["Command_Execute"])
	assert.EqualValues(t, 1, stat["Command_Other"])
}

func TestCountTime(t *testing.T) {
	p := &TiDBProcessListPlugin{}
	stat := p.newStat()

	p.countTime(0, stat)
	p.countTime(1, stat)
	p.countTime(9, stat)
	p.countTime(10, stat)
	p.countTime(59, stat)
	p.countTime(60, stat)

	assert.EqualValues(t, 1, stat["Time_0_1s"])
	assert.EqualValues(t, 2, stat["Time_1_10s"])
	assert.EqualValues(t, 2, stat["Time_10_60s"])
	assert.EqualValues(t, 1, stat["Time_over_60s"])
}

func TestAggregateRow(t *testing.T) {
	p := &TiDBProcessListPlugin{}
	stat := p.newStat()

	p.aggregateRow(processRow{
		Command:      "Query",
		State:        ptrString("autocommit"),
		Time:         5,
		Mem:          ptrUint64(1024),
		Disk:         ptrUint64(256),
		TiDBCPU:      ptrInt64(100),
		TiKVCPU:      ptrInt64(200),
		RowsAffected: ptrUint64(10),
	}, stat)

	assert.EqualValues(t, 1, stat["State_autocommit"])
	assert.EqualValues(t, 1, stat["Command_Query"])
	assert.EqualValues(t, 1, stat["Time_1_10s"])
	assert.EqualValues(t, 1024, stat["TotalMem"])
	assert.EqualValues(t, 256, stat["TotalDisk"])
	assert.EqualValues(t, 100, stat["TotalTiDBCPU"])
	assert.EqualValues(t, 200, stat["TotalTiKVCPU"])
	assert.EqualValues(t, 10, stat["TotalRowsAffected"])
}

func TestAggregateRowMultiple(t *testing.T) {
	p := &TiDBProcessListPlugin{}
	stat := p.newStat()

	rows := []processRow{
		{Command: "Query", State: ptrString("autocommit"), Time: 0, Mem: ptrUint64(100)},
		{Command: "Sleep", State: ptrString("in transaction"), Time: 5, Mem: ptrUint64(200)},
		{Command: "Query", State: ptrString("unknown"), Time: 15, Mem: ptrUint64(300)},
		{Command: "Execute", State: nil, Time: 120, Mem: ptrUint64(400)},
	}

	for _, r := range rows {
		p.aggregateRow(r, stat)
	}

	assert.EqualValues(t, 1, stat["State_autocommit"])
	assert.EqualValues(t, 1, stat["State_in_transaction"])
	assert.EqualValues(t, 2, stat["State_other"])

	assert.EqualValues(t, 2, stat["Command_Query"])
	assert.EqualValues(t, 1, stat["Command_Sleep"])
	assert.EqualValues(t, 1, stat["Command_Execute"])

	assert.EqualValues(t, 1, stat["Time_0_1s"])
	assert.EqualValues(t, 1, stat["Time_1_10s"])
	assert.EqualValues(t, 1, stat["Time_10_60s"])
	assert.EqualValues(t, 1, stat["Time_over_60s"])

	assert.EqualValues(t, 1000, stat["TotalMem"])
}

func TestAggregateRowNullPointers(t *testing.T) {
	p := &TiDBProcessListPlugin{}
	stat := p.newStat()

	p.aggregateRow(processRow{
		Command:      "Query",
		State:        nil,
		Time:         0,
		Mem:          nil,
		Disk:         nil,
		TiDBCPU:      nil,
		TiKVCPU:      nil,
		RowsAffected: nil,
	}, stat)

	assert.EqualValues(t, 1, stat["State_other"])
	assert.EqualValues(t, 0, stat["TotalMem"])
	assert.EqualValues(t, 0, stat["TotalDisk"])
	assert.EqualValues(t, 0, stat["TotalTiDBCPU"])
	assert.EqualValues(t, 0, stat["TotalTiKVCPU"])
	assert.EqualValues(t, 0, stat["TotalRowsAffected"])
}

func TestFetchClusterProcesslistNumericTypes(t *testing.T) {
	for _, tt := range []struct {
		name  string
		value driver.Value
		want  float64
	}{
		{name: "null", value: nil, want: 0},
		{name: "zero", value: int64(0), want: 0},
		{name: "max int64", value: int64(math.MaxInt64), want: float64(math.MaxInt64)},
		{name: "above max int64", value: uint64(1) << 63, want: float64(uint64(1) << 63)},
		{name: "max uint64", value: uint64(math.MaxUint64), want: float64(math.MaxUint64)},
		{name: "max uint64 text", value: []byte("18446744073709551615"), want: float64(math.MaxUint64)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db := newQueryTestDB(t,
				[]string{"INSTANCE", "COMMAND", "STATE", "TIME", "MEM", "DISK", "TIDB_CPU", "TIKV_CPU", "ROWS_AFFECTED"},
				[][]driver.Value{
					{"tidb:10080", "Query", "autocommit", int64(math.MaxInt32), tt.value, tt.value,
						int64(math.MaxInt64), int64(-1), tt.value},
					{"tidb:10080", "Sleep", nil, int64(0), nil, nil, nil, nil, nil},
				},
			)

			p := &TiDBProcessListPlugin{}
			stat, err := p.fetchClusterProcesslist(db)
			require.NoError(t, err)
			assert.Equal(t, tt.want, stat["TotalRowsAffected"])
			assert.Equal(t, tt.want, stat["TotalMem"])
			assert.Equal(t, tt.want, stat["TotalDisk"])
			assert.Equal(t, float64(math.MaxInt64), stat["TotalTiDBCPU"])
			assert.Equal(t, float64(-1), stat["TotalTiKVCPU"])
			assert.EqualValues(t, 1, stat["Command_Query"])
			assert.EqualValues(t, 1, stat["Command_Sleep"])
			assert.EqualValues(t, 1, stat["State_autocommit"])
			assert.EqualValues(t, 1, stat["State_other"])
			assert.EqualValues(t, 1, stat["Time_over_60s"])
			assert.EqualValues(t, 1, stat["Time_0_1s"])
		})
	}
}

func TestFetchStatementsSummaryNumericTypes(t *testing.T) {
	for _, tt := range []struct {
		name  string
		rows  [][]driver.Value
		avg   float64
		max   float64
		count float64
	}{
		{
			name: "weighted average across statement types",
			rows: [][]driver.Value{
				{"Select", int64(100), int64(200), int64(10)},
				{"PointGet", int64(200), int64(300), int64(5)},
			},
			avg: 2000.0 / 15, max: 300, count: 15,
		},
		{
			name: "product exceeds uint64",
			rows: [][]driver.Value{
				{"Select", int64(1_000_000_000_000), int64(2_000_000_000_000), int64(100_000_000)},
			},
			avg: 1_000_000_000_000, max: 2_000_000_000_000, count: 100_000_000,
		},
		{
			name: "max uint64 and execution count sum exceeds uint64",
			rows: [][]driver.Value{
				{"Select", uint64(math.MaxUint64), uint64(math.MaxUint64), uint64(math.MaxUint64)},
				{"PointGet", uint64(math.MaxUint64), uint64(math.MaxUint64), uint64(math.MaxUint64)},
			},
			avg: float64(math.MaxUint64), max: float64(math.MaxUint64), count: 2 * float64(math.MaxUint64),
		},
		{
			name: "max uint64 text",
			rows: [][]driver.Value{
				{"Select", []byte("18446744073709551615"), []byte("18446744073709551615"), []byte("18446744073709551615")},
			},
			avg: float64(math.MaxUint64), max: float64(math.MaxUint64), count: float64(math.MaxUint64),
		},
		{
			name: "zero executions",
			rows: [][]driver.Value{
				{"Select", int64(0), int64(0), int64(0)},
			},
		},
		{name: "empty summary"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db := newQueryTestDB(t, []string{"STMT_TYPE", "AVG_LATENCY", "MAX_LATENCY", "EXEC_COUNT"}, tt.rows)
			p := &TiDBProcessListPlugin{}
			stat := p.newStat()

			require.NoError(t, p.fetchStatementsSummary(db, stat))
			assert.Equal(t, tt.avg, stat["AvgLatency_Select"])
			assert.Equal(t, tt.max, stat["MaxLatency_Select"])
			assert.Equal(t, tt.count, stat["ExecCount_Select"])
			assert.EqualValues(t, 0, stat["AvgLatency_Insert"])
			assert.EqualValues(t, 0, stat["MaxLatency_Insert"])
			assert.EqualValues(t, 0, stat["ExecCount_Insert"])
		})
	}
}

func TestStmtTypeToGroup(t *testing.T) {
	assert.Equal(t, "Select", stmtTypeToGroup("Select"))
	assert.Equal(t, "Select", stmtTypeToGroup("PointGet"))
	assert.Equal(t, "Insert", stmtTypeToGroup("Insert"))
	assert.Equal(t, "Insert", stmtTypeToGroup("Replace"))
	assert.Equal(t, "Update", stmtTypeToGroup("Update"))
	assert.Equal(t, "Delete", stmtTypeToGroup("Delete"))
	assert.Equal(t, "DDL", stmtTypeToGroup("CreateTable"))
	assert.Equal(t, "DDL", stmtTypeToGroup("DropIndex"))
	assert.Equal(t, "Transaction", stmtTypeToGroup("Commit"))
	assert.Equal(t, "Transaction", stmtTypeToGroup("Begin"))
	assert.Equal(t, "Other", stmtTypeToGroup("ExplainSQL"))
	assert.Equal(t, "Other", stmtTypeToGroup("Show"))
	assert.Equal(t, "Other", stmtTypeToGroup("UnknownType"))
}

func TestAccumulateStmtSummaryByGroup(t *testing.T) {
	groups := make(map[string]*stmtSummaryAccumulator)
	for _, g := range stmtGroups {
		groups[g] = &stmtSummaryAccumulator{}
	}

	// Simulate accumulating rows for different stmt types
	rows := []struct {
		stmtType string
		avg      uint64
		max      uint64
		count    uint64
	}{
		{"Select", 100, 200, 10},
		{"Select", 200, 150, 5},
		{"Insert", 50, 300, 20},
		{"Update", 1000, 5000, 2},
		{"Delete", 500, 1000, 3},
		{"CreateTable", 100, 200, 1},
		{"Commit", 10, 20, 100},
		{"ExplainSQL", 50, 100, 5},
	}

	for _, r := range rows {
		group := stmtTypeToGroup(r.stmtType)
		acc := groups[group]
		acc.weightedSum += float64(r.avg) * float64(r.count)
		acc.totalExecCount += float64(r.count)
		if r.max > acc.maxLatency {
			acc.maxLatency = r.max
		}
	}

	// Select: (100*10 + 200*5) / (10+5) = 2000/15 = 133.33, max = max(200,150) = 200
	assert.InDelta(t, 2000.0/15.0, float64(groups["Select"].weightedSum)/float64(groups["Select"].totalExecCount), 0.01)
	assert.EqualValues(t, 200, groups["Select"].maxLatency)
	assert.EqualValues(t, 15, groups["Select"].totalExecCount)

	// Insert: (50*20) / 20 = 50, max = 300
	assert.EqualValues(t, 50, float64(groups["Insert"].weightedSum)/float64(groups["Insert"].totalExecCount))
	assert.EqualValues(t, 300, groups["Insert"].maxLatency)
	assert.EqualValues(t, 20, groups["Insert"].totalExecCount)

	// Update: (1000*2) / 2 = 1000, max = 5000
	assert.EqualValues(t, 1000, float64(groups["Update"].weightedSum)/float64(groups["Update"].totalExecCount))
	assert.EqualValues(t, 5000, groups["Update"].maxLatency)

	// DDL (CreateTable): (100*1) / 1 = 100, max = 200
	assert.EqualValues(t, 100, float64(groups["DDL"].weightedSum)/float64(groups["DDL"].totalExecCount))
	assert.EqualValues(t, 200, groups["DDL"].maxLatency)

	// Transaction (Commit): (10*100) / 100 = 10, max = 20
	assert.EqualValues(t, 10, float64(groups["Transaction"].weightedSum)/float64(groups["Transaction"].totalExecCount))
	assert.EqualValues(t, 20, groups["Transaction"].maxLatency)

	// Other (ExplainSQL): (50*5) / 5 = 50, max = 100
	assert.EqualValues(t, 50, float64(groups["Other"].weightedSum)/float64(groups["Other"].totalExecCount))
	assert.EqualValues(t, 100, groups["Other"].maxLatency)
}

func TestGraphDefinition(t *testing.T) {
	p := &TiDBProcessListPlugin{prefix: "tidb.processlist"}
	graphs := p.GraphDefinition()

	assert.Contains(t, graphs, "tidb.processlist.state")
	assert.Contains(t, graphs, "tidb.processlist.command")
	assert.Contains(t, graphs, "tidb.processlist.time")
	assert.Contains(t, graphs, "tidb.processlist.resources")
	assert.Contains(t, graphs, "tidb.processlist.cpu")
	assert.Contains(t, graphs, "tidb.processlist.rows")
	assert.Contains(t, graphs, "tidb.processlist.latency_by_stmt")
	assert.Contains(t, graphs, "tidb.processlist.max_latency_by_stmt")
	assert.Contains(t, graphs, "tidb.processlist.exec_count_by_stmt")

	latencyGraph := graphs["tidb.processlist.latency_by_stmt"]
	assert.Equal(t, len(stmtGroups), len(latencyGraph.Metrics))
	assert.Equal(t, "float", latencyGraph.Unit)

	countGraph := graphs["tidb.processlist.exec_count_by_stmt"]
	assert.Equal(t, len(stmtGroups), len(countGraph.Metrics))
	assert.True(t, countGraph.Metrics[0].Diff)
}

func TestMetricKeyPrefixDefault(t *testing.T) {
	p := &TiDBProcessListPlugin{}
	assert.Equal(t, "tidb.processlist", p.MetricKeyPrefix())
}

func TestMetricKeyPrefixCustom(t *testing.T) {
	p := &TiDBProcessListPlugin{prefix: "custom"}
	assert.Equal(t, "custom", p.MetricKeyPrefix())
}

type queryTestDriver struct {
	columns []string
	values  [][]driver.Value
}

func newQueryTestDB(t *testing.T, columns []string, values [][]driver.Value) *sql.DB {
	t.Helper()
	db := sql.OpenDB(&queryTestDriver{columns: columns, values: values})
	t.Cleanup(func() { assert.NoError(t, db.Close()) })
	return db
}

func (d *queryTestDriver) Open(string) (driver.Conn, error) {
	return &queryTestConn{data: d}, nil
}

func (d *queryTestDriver) Connect(context.Context) (driver.Conn, error) {
	return d.Open("")
}

func (d *queryTestDriver) Driver() driver.Driver { return d }

type queryTestConn struct {
	data *queryTestDriver
}

func (c *queryTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare is not supported")
}

func (c *queryTestConn) Close() error { return nil }

func (c *queryTestConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions are not supported")
}

func (c *queryTestConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &queryTestRows{data: c.data}, nil
}

type queryTestRows struct {
	data *queryTestDriver
	next int
}

func (r *queryTestRows) Columns() []string { return r.data.columns }

func (r *queryTestRows) Close() error { return nil }

func (r *queryTestRows) Next(dest []driver.Value) error {
	if r.next == len(r.data.values) {
		return io.EOF
	}
	copy(dest, r.data.values[r.next])
	r.next++
	return nil
}
