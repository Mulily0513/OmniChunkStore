package main

import (
	"context"
	"fmt"
	"time"

	"github.com/charmbracelet/bubbles/spinner"
	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"

	msg "monitor/transport/protocol/generated"
)

const dashboardRefreshInterval = 3 * time.Second

type dashboardModel struct {
	client  *monitorClient
	spinner spinner.Model
	table   table.Model
	status  *msg.GetClusterStatusResponse
	pools   []*msg.Poolinfo
	err     error
	loading bool
	updated time.Time
	width   int
	height  int
}

type dashboardLoadedMsg struct {
	status  *msg.GetClusterStatusResponse
	pools   []*msg.Poolinfo
	err     error
	updated time.Time
}

type dashboardTickMsg time.Time

func newDashboardModel(client *monitorClient) dashboardModel {
	columns := []table.Column{
		{Title: "ID", Width: 6},
		{Title: "POOL", Width: 24},
		{Title: "PGs", Width: 8},
		{Title: "REPLICAS", Width: 10},
		{Title: "DOMAIN", Width: 16},
	}
	t := table.New(
		table.WithColumns(columns),
		table.WithFocused(false),
		table.WithHeight(8),
	)
	styles := table.DefaultStyles()
	styles.Header = styles.Header.
		BorderStyle(lipgloss.NormalBorder()).
		BorderBottom(true).
		BorderForeground(lipgloss.Color("626262"))
	styles.Selected = styles.Selected.Foreground(lipgloss.Color("86EFAC"))
	t.SetStyles(styles)

	s := spinner.New()
	s.Spinner = spinner.Dot
	return dashboardModel{
		client:  client,
		spinner: s,
		table:   t,
		loading: true,
		width:   80,
		height:  24,
	}
}

func runDashboard(ctx context.Context, client *monitorClient) error {
	_, err := tea.NewProgram(newDashboardModel(client), tea.WithAltScreen(), tea.WithContext(ctx)).Run()
	return err
}

func (m dashboardModel) Init() tea.Cmd {
	return tea.Batch(m.spinner.Tick, loadDashboard(m.client), dashboardTick())
}

func (m dashboardModel) Update(message tea.Msg) (tea.Model, tea.Cmd) {
	switch message := message.(type) {
	case tea.KeyMsg:
		switch message.String() {
		case "q", "ctrl+c":
			return m, tea.Quit
		case "r":
			m.loading = true
			m.err = nil
			return m, tea.Batch(loadDashboard(m.client), m.spinner.Tick)
		}
	case tea.WindowSizeMsg:
		m.width = message.Width
		m.height = message.Height
		height := message.Height - 11
		if height < 3 {
			height = 3
		}
		m.table.SetHeight(height)
	case spinner.TickMsg:
		var command tea.Cmd
		m.spinner, command = m.spinner.Update(message)
		return m, command
	case dashboardLoadedMsg:
		m.status = message.status
		m.pools = message.pools
		m.err = message.err
		m.updated = message.updated
		m.loading = false
		m.table.SetRows(poolTableRows(m.pools))
	case dashboardTickMsg:
		return m, tea.Batch(loadDashboard(m.client), dashboardTick())
	}
	return m, nil
}

func loadDashboard(client *monitorClient) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), client.requestTimeout)
		defer cancel()

		status, err := client.status(ctx)
		if err != nil {
			return dashboardLoadedMsg{err: err, updated: time.Now()}
		}
		pools, err := client.listPools(ctx)
		if err != nil {
			return dashboardLoadedMsg{status: status, err: err, updated: time.Now()}
		}
		return dashboardLoadedMsg{status: status, pools: pools.GetPi(), updated: time.Now()}
	}
}

func dashboardTick() tea.Cmd {
	return tea.Tick(dashboardRefreshInterval, func(t time.Time) tea.Msg {
		return dashboardTickMsg(t)
	})
}

func poolTableRows(pools []*msg.Poolinfo) []table.Row {
	rows := make([]table.Row, 0, len(pools))
	for _, pool := range pools {
		rows = append(rows, table.Row{
			fmt.Sprintf("%d", pool.GetPoolid()),
			pool.GetName(),
			fmt.Sprintf("%d", pool.GetPgcount()),
			fmt.Sprintf("%d", pool.GetPgsize()),
			pool.GetFailuredomain(),
		})
	}
	return rows
}

func (m dashboardModel) View() string {
	title := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("86EFAC")).Render("OmniStore dashboard")
	content := title + "\n"

	if m.status == nil {
		content += "\n" + m.spinner.View() + " connecting to Monitor...\n"
	} else {
		health := "HEALTH_OK"
		if m.status.GetUpOsdNum() != m.status.GetOsdNum() || m.status.GetInOsdNum() != m.status.GetOsdNum() {
			health = "HEALTH_WARN"
		}
		if m.status.GetOsdNum() == 0 || m.status.GetUpOsdNum() == 0 {
			health = "HEALTH_ERR"
		}
		content += fmt.Sprintf("\n%s   OSD %d/%d up   %d in   Pools %d   PGs %d   Objects %d\n",
			health, m.status.GetUpOsdNum(), m.status.GetOsdNum(), m.status.GetInOsdNum(),
			m.status.GetPoolNum(), m.status.GetPgNum(), m.status.GetObjectNum())
	}

	if m.err != nil {
		content += "\n" + cliBadStyle.Render("error: "+m.err.Error()) + "\n"
	}
	content += "\n" + cliHeaderStyle.Render("Pools") + "\n" + m.table.View() + "\n"
	if !m.updated.IsZero() {
		content += fmt.Sprintf("updated %s   ", m.updated.Format("15:04:05"))
	}
	if m.loading {
		content += m.spinner.View() + " refreshing   "
	}
	content += "r refresh • q quit"

	return lipgloss.NewStyle().Padding(1, 2).Render(content)
}
