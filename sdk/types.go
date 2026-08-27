package sdk

import "time"

type SessionQuery struct {
	Project, Machine, Agent, DateFrom, DateTo, Timezone, Cursor string
	IncludeOneShot, IncludeAutomated, IncludeChildren           bool
	Limit                                                       int
}
type SessionPage struct {
	Sessions   []Session `json:"sessions"`
	NextCursor string    `json:"next_cursor,omitempty"`
	Total      int       `json:"total"`
}
type Session struct {
	ID, Project, Machine, Agent                   string
	FirstMessage, DisplayName, StartedAt, EndedAt *string
	MessageCount, UserMessageCount                int
	Cwd, GitBranch, CreatedAt                     string
}
type MessageQuery struct {
	From      *int
	Limit     int
	Direction string
	Roles     []string
}
type MessagePage struct {
	Messages                  []Message
	Count                     int
	FirstOrdinal, LastOrdinal *int
}
type Message struct {
	Ordinal                         int
	Role, Content, Timestamp, Model string
	ToolCalls                       []ToolCall
}
type ToolCall struct{ ToolName, Category, SkillName string }
type SkillUsageQuery struct{ From, To, Machine, Project, Agent, Model, Timezone, Granularity string }
type SkillUsageReport struct {
	TotalSkillCalls, DistinctSkills int
	BySkill                         []SkillUsage
}
type SkillUsage struct {
	SkillName               string
	CallCount, SessionCount int
	LastUsedAt              string
}
type SyncResult struct {
	TotalSessions, Synced, Skipped, Failed, Tombstoned int
	Aborted                                            bool
	Warnings                                           []string
}

// SyncProgress is the stable SDK representation of an in-flight archive sync.
// Totals are phase-local and may remain zero while discovery is still finding
// work; consumers should only render determinate progress when a total is
// positive.
type SyncProgress struct {
	Phase           string    `json:"phase"`
	Detail          string    `json:"detail,omitempty"`
	Hint            string    `json:"hint,omitempty"`
	Resync          bool      `json:"resync,omitempty"`
	StartedAt       time.Time `json:"started_at,omitzero"`
	UpdatedAt       time.Time `json:"updated_at,omitzero"`
	Stalled         bool      `json:"stalled,omitempty"`
	CurrentProject  string    `json:"current_project,omitempty"`
	ProjectsTotal   int       `json:"projects_total"`
	ProjectsDone    int       `json:"projects_done"`
	SessionsTotal   int       `json:"sessions_total"`
	SessionsDone    int       `json:"sessions_done"`
	MessagesIndexed int       `json:"messages_indexed"`
	BytesDone       int64     `json:"bytes_done,omitempty"`
	BytesTotal      int64     `json:"bytes_total,omitempty"`
}
