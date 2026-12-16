// Command tui is the MangaHub terminal client, built with tview.
//
// Threading rule: tview widgets may only be touched from the UI goroutine. Event handlers
// already run there; every network goroutine (TCP, UDP, WebSocket, HTTP) hands its result to
// the UI through t.ui(...), which is app.QueueUpdateDraw. Never call t.ui from the UI goroutine
// itself: QueueUpdateDraw waits for the update to run, so it would deadlock.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gdamore/tcell/v2"
	"github.com/gorilla/websocket"
	"github.com/rivo/tview"
)

var chatRooms = []string{"general", "one-piece", "naruto", "off-topic"}

var helps = map[string]string{
	"login":         "Tab: next field | Enter: press button | Ctrl-C: quit",
	"browser":       "Enter (search box): search | Tab: search/list | Enter or a: add to library | r: release new chapter (admin) | Esc: screen menu (or F1-F5)",
	"library":       "Up/Down: select | Enter: update chapter | r: release new chapter (admin) | Esc: screen menu (or F1-F5)",
	"discussion":    "Enter (room list): join room | Enter (message box): send | Tab: rooms/message | Esc: screen menu (or F1-F5)",
	"notifications": "s: subscribe/unsubscribe to UDP alerts | c: clear | Esc: screen menu (or F1-F5)",
	"status":        "Esc: screen menu (1 Browser, 2 Library, 3 Discussion, 4 Notifications, 5 Status/Help) | F1-F5 also work | Ctrl-C quit",
}

const helpText = `
[::b]Keys[::-]
   Esc opens a screen menu (press 1-5 or use the arrow keys and Enter). F1-F5 do the same where
  the terminal passes them through (the VS Code terminal does not).
  1/F1 Manga Browser   2/F2 My Library   3/F3 Discussion   4/F4 Notifications   5/F5 this screen
  Ctrl-C quits.

  Browser:       Enter in the search box searches; Tab moves between search box and list;
                 Enter or a adds the selected manga to your library;
                 r triggers a new-chapter release (only the user "admin" is allowed).
  Library:       Enter opens the Update Chapter form; r triggers a release.
  Discussion:    pick a room and press Enter; type a message and press Enter to send.
  Notifications: s toggles the UDP subscription; c clears the list.

[::b]What each connection does[::-]
  HTTP         login, search, library, progress (JSON over REST)
  gRPC catalog backend -> catalog service (reported by the backend's /api/health)
  TCP          live progress sync between your own sessions
  UDP          best-effort new-chapter alerts (can be lost)
  WebSocket    live chat in the selected room
`

type manga struct {
	ID            string   `json:"id"`
	Title         string   `json:"title"`
	Author        string   `json:"author"`
	Genres        []string `json:"genres"`
	Status        string   `json:"status"`
	TotalChapters int      `json:"total_chapters"`
	Description   string   `json:"description"`
}

type libItem struct {
	MangaID        string `json:"manga_id"`
	Title          string `json:"title"`
	Status         string `json:"status"`
	CurrentChapter int    `json:"current_chapter"`
	TotalChapters  int    `json:"total_chapters"`
	Version        int    `json:"version"`
}

type stat struct {
	text string
	ok   bool
}

type tui struct {
	app    *tview.Application
	pages  *tview.Pages
	footer *tview.TextView
	focus  map[string]tview.Primitive // widget that gets the focus on each screen

	httpBase, tcpAddr, udpAddr string
	session                    string // identifies this TUI instance to the backend
	http                       *http.Client

	loginUser, loginPass *tview.InputField
	search               *tview.InputField
	mangaList            *tview.List
	details              *tview.TextView
	libTable             *tview.Table
	roomList             *tview.List
	chatLog              *tview.TextView
	chatInput            *tview.InputField
	notes                *tview.TextView
	statusView           *tview.TextView

	// Only touched on the UI goroutine.
	token, username string
	current         string
	flashMsg        string
	results         []manga
	lib             []libItem
	st              map[string]stat
	room            string
	subscribed      bool

	// Shared with network goroutines.
	wsMu   sync.Mutex
	ws     *websocket.Conn
	wsGen  int
	udp    *net.UDPConn
	udpAck atomic.Bool
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	host := getenv("SERVER_HOST", "localhost")
	t := &tui{
		app:      tview.NewApplication(),
		pages:    tview.NewPages(),
		focus:    map[string]tview.Primitive{},
		st:       map[string]stat{},
		httpBase: "http://" + net.JoinHostPort(host, getenv("HTTP_PORT", "8080")),
		tcpAddr:  net.JoinHostPort(host, getenv("TCP_PORT", "9090")),
		udpAddr:  net.JoinHostPort(host, getenv("UDP_PORT", "9091")),
		session:  fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano()),
		http:     &http.Client{Timeout: 5 * time.Second},
	}
	t.footer = tview.NewTextView().SetDynamicColors(true)
	t.pages.AddPage("login", t.loginScreen(), true, true)
	t.pages.AddPage("browser", t.browserScreen(), true, false)
	t.pages.AddPage("library", t.libraryScreen(), true, false)
	t.pages.AddPage("discussion", t.discussionScreen(), true, false)
	t.pages.AddPage("notifications", t.notificationsScreen(), true, false)
	t.pages.AddPage("status", t.statusScreen(), true, false)
	t.app.SetInputCapture(t.globalKeys)
	t.show("login")
	go t.healthLoop()

	root := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(t.pages, 0, 1, true).
		AddItem(t.footer, 2, 0, false)
	if err := t.app.SetRoot(root, true).Run(); err != nil {
		panic(err)
	}
}

// ---------- plumbing ----------

// ui runs f on the UI goroutine. Use it from every network goroutine.
func (t *tui) ui(f func()) { t.app.QueueUpdateDraw(f) }

// info and fail set the message line. They must be called on the UI goroutine.
func (t *tui) info(msg string) { t.flashMsg = "[green]" + tview.Escape(msg); t.renderFooter() }
func (t *tui) fail(msg string) { t.flashMsg = "[red]" + tview.Escape(msg); t.renderFooter() }

func (t *tui) renderFooter() {
	t.footer.SetText(t.flashMsg + "[-]\n[gray]" + tview.Escape(helps[t.current]))
}

func (t *tui) show(name string) {
	t.pages.RemovePage("overlay") // close any dialog
	t.current = name
	t.pages.SwitchToPage(name)
	if f := t.focus[name]; f != nil {
		t.app.SetFocus(f)
	}
	t.renderFooter()
	switch name {
	case "library":
		go t.loadLibrary()
	case "discussion":
		if t.room == "" {
			t.joinRoom("general")
		}
	case "status":
		t.renderStatus()
	}
}

func (t *tui) overlay(p tview.Primitive) {
	t.pages.AddPage("overlay", p, true, true)
	t.app.SetFocus(p)
}

func (t *tui) globalKeys(ev *tcell.EventKey) *tcell.EventKey {
	if t.token == "" { // not logged in yet
		return ev
	}
	screens := map[tcell.Key]string{tcell.KeyF1: "browser", tcell.KeyF2: "library",
		tcell.KeyF3: "discussion", tcell.KeyF4: "notifications", tcell.KeyF5: "status"}
	if name, ok := screens[ev.Key()]; ok {
		t.show(name)
		return nil
	}

	// Esc opens the screen menu. Some terminals (e.g. the VS Code terminal) keep F1/F3/F5 for
	// themselves, but Esc always reaches the program. Dialogs keep Esc for "cancel".
	if ev.Key() == tcell.KeyEscape && !t.pages.HasPage("overlay") {
		t.openMenu()
		return nil
	}
	return ev
}

func (t *tui) openMenu() {
	names := []string{"browser", "library", "discussion", "notifications", "status"}
	labels := []string{"Manga Browser", "My Library", "Discussion", "Notifications", "Connection Status / Help"}
	menu := tview.NewList().ShowSecondaryText(false)
	for i, label := range labels {
		name := names[i]
		menu.AddItem(label, "", rune('1'+i), func() { t.show(name) })
	}
	menu.SetDoneFunc(func() { t.show(t.current) }) // Esc closes the menu
	menu.SetBorder(true).SetTitle(" Go to (1-5, Enter, Esc closes) ")
	t.overlay(center(menu, 40, 9))
}

func center(p tview.Primitive, w, h int) tview.Primitive {
	col := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(nil, 0, 1, false).AddItem(p, h, 0, true).AddItem(nil, 0, 1, false)
	return tview.NewFlex().AddItem(nil, 0, 1, false).AddItem(col, w, 0, true).AddItem(nil, 0, 1, false)
}

// call performs one JSON request against the backend. Non-2xx answers become errors
// carrying the server's {"error": "..."} message.
func (t *tui) call(method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, t.httpBase+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Session-ID", t.session) // lets the backend skip this session when pushing TCP events
	if t.token != "" {
		req.Header.Set("Authorization", "Bearer "+t.token)
	}
	resp, err := t.http.Do(req)
	if err != nil {
		return fmt.Errorf("backend unreachable: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		var e struct {
			Error string `json:"error"`
		}
		json.NewDecoder(resp.Body).Decode(&e)
		if e.Error == "" {
			e.Error = resp.Status
		}
		return errors.New(e.Error)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

// ---------- 1. Login / Register ----------

func (t *tui) loginScreen() tview.Primitive {
	t.loginUser = tview.NewInputField().SetLabel("Username ").SetFieldWidth(24)
	t.loginPass = tview.NewInputField().SetLabel("Password ").SetFieldWidth(24).SetMaskCharacter('*')
	t.loginPass.SetDoneFunc(func(k tcell.Key) {
		if k == tcell.KeyEnter {
			t.authenticate(false)
		}
	})
	form := tview.NewForm().AddFormItem(t.loginUser).AddFormItem(t.loginPass).
		AddButton("Login", func() { t.authenticate(false) }).
		AddButton("Register", func() { t.authenticate(true) }).
		AddButton("Quit", func() { t.app.Stop() })
	form.SetBorder(true).SetTitle(" MangaHub - Login / Register ")
	t.focus["login"] = form
	return center(form, 50, 11)
}

func (t *tui) authenticate(register bool) {
	creds := map[string]string{"username": strings.TrimSpace(t.loginUser.GetText()), "password": t.loginPass.GetText()}
	t.info("contacting server...")
	go func() {
		var err error
		if register {
			err = t.call("POST", "/api/auth/register", creds, nil)
		}
		var out struct {
			Token    string `json:"token"`
			Username string `json:"username"`
		}
		if err == nil {
			err = t.call("POST", "/api/auth/login", creds, &out)
		}
		t.ui(func() {
			if err != nil {
				t.fail(err.Error())
				return
			}
			t.token, t.username = out.Token, out.Username
			t.info("logged in as " + t.username)
			go t.tcpLoop()
			t.startUDP()
			go t.loadLibrary()
			t.show("browser")
			t.runSearch("")
		})
	}()
}

// ---------- 2. Manga Browser / Details / Add to Library ----------

func (t *tui) browserScreen() tview.Primitive {
	t.search = tview.NewInputField().SetLabel("Search: ")
	t.mangaList = tview.NewList().ShowSecondaryText(true)
	t.mangaList.SetBorder(true).SetTitle(" Manga ")
	t.details = tview.NewTextView().SetDynamicColors(true).SetWrap(true).SetWordWrap(true)
	t.details.SetBorder(true).SetTitle(" Details ")

	t.search.SetDoneFunc(func(k tcell.Key) {
		if k == tcell.KeyEnter {
			t.runSearch(t.search.GetText())
		}
	})
	t.search.SetInputCapture(func(ev *tcell.EventKey) *tcell.EventKey {
		if ev.Key() == tcell.KeyTab || ev.Key() == tcell.KeyDown {
			t.app.SetFocus(t.mangaList)
			return nil
		}
		return ev
	})
	t.mangaList.SetChangedFunc(func(i int, _, _ string, _ rune) { t.showDetails(i) })
	t.mangaList.SetSelectedFunc(func(i int, _, _ string, _ rune) { t.askAddToLibrary(i) })
	t.mangaList.SetInputCapture(func(ev *tcell.EventKey) *tcell.EventKey {
		switch {
		case ev.Key() == tcell.KeyTab:
			t.app.SetFocus(t.search)
			return nil
		case ev.Key() == tcell.KeyRune && ev.Rune() == 'a':
			t.askAddToLibrary(t.mangaList.GetCurrentItem())
			return nil
		case ev.Key() == tcell.KeyRune && ev.Rune() == 'r':
			if i := t.mangaList.GetCurrentItem(); i >= 0 && i < len(t.results) {
				t.release(t.results[i].ID)
			}
			return nil
		}
		return ev
	})

	left := tview.NewFlex().SetDirection(tview.FlexRow).AddItem(t.search, 1, 0, false).AddItem(t.mangaList, 0, 1, true)
	t.focus["browser"] = t.mangaList
	return tview.NewFlex().AddItem(left, 0, 2, true).AddItem(t.details, 0, 3, false)
}

func (t *tui) runSearch(q string) {
	t.info("searching...")
	go func() {
		var out struct {
			Manga []manga `json:"manga"`
		}
		err := t.call("GET", "/api/manga?q="+url.QueryEscape(q), nil, &out)
		t.ui(func() {
			if err != nil {
				t.fail(err.Error())
				t.details.SetText("[red]" + tview.Escape(err.Error()))
				return
			}
			t.results = out.Manga
			t.mangaList.Clear()
			for _, m := range out.Manga {
				t.mangaList.AddItem(m.Title, "  "+m.Author+" | "+strings.Join(m.Genres, ", "), 0, nil)
			}
			if len(out.Manga) == 0 {
				t.details.SetText("No manga found.")
				t.info("no results")
				return
			}
			t.info(fmt.Sprintf("%d result(s)", len(out.Manga)))
			t.showDetails(0)
		})
	}()
}

// showDetails shows the cached record at once, then refreshes it from GET /api/manga/:id.
func (t *tui) showDetails(i int) {
	if i < 0 || i >= len(t.results) {
		return
	}
	t.renderManga(t.results[i])
	id := t.results[i].ID
	go func() {
		var fresh manga
		err := t.call("GET", "/api/manga/"+url.PathEscape(id), nil, &fresh)
		t.ui(func() {
			if err != nil {
				t.fail(err.Error())
				return
			}
			if cur := t.mangaList.GetCurrentItem(); cur < len(t.results) && t.results[cur].ID == id {
				t.results[cur] = fresh
				t.renderManga(fresh)
			}
		})
	}()
}

func (t *tui) renderManga(m manga) {
	t.details.SetText(fmt.Sprintf("[::b]%s[::-]\n\nAuthor:   %s\nGenres:   %s\nStatus:   %s\nChapters: %d\n\n%s",
		tview.Escape(m.Title), tview.Escape(m.Author), tview.Escape(strings.Join(m.Genres, ", ")),
		m.Status, m.TotalChapters, tview.Escape(m.Description)))
}

func (t *tui) askAddToLibrary(i int) {
	if i < 0 || i >= len(t.results) {
		return
	}
	m := t.results[i]
	modal := tview.NewModal().
		SetText("Add \"" + m.Title + "\" to your library as:").
		AddButtons([]string{"plan-to-read", "reading", "completed", "Cancel"}).
		SetDoneFunc(func(_ int, label string) {
			t.show(t.current)
			if label == "Cancel" || label == "" { // "" = Esc pressed
				return
			}
			go func() {
				err := t.call("POST", "/api/library", map[string]string{"manga_id": m.ID, "status": label}, nil)
				t.ui(func() {
					if err != nil {
						t.fail(err.Error())
						return
					}
					t.info("added " + m.Title + " (" + label + ")")
					go t.loadLibrary()
				})
			}()
		})
	t.overlay(modal)
}

// release asks the backend to publish a new chapter: backend -> gRPC UpdateChapters -> UDP alert.
func (t *tui) release(mangaID string) {
	go func() {
		var out manga
		err := t.call("POST", "/api/admin/manga/"+url.PathEscape(mangaID)+"/release", nil, &out)
		t.ui(func() {
			if err != nil {
				t.fail(err.Error())
				return
			}
			t.info(fmt.Sprintf("released chapter %d of %s (UDP alert sent)", out.TotalChapters, out.Title))
		})
	}()
}

// ---------- 3. My Library / 4. Update Chapter ----------

func (t *tui) libraryScreen() tview.Primitive {
	t.libTable = tview.NewTable().SetSelectable(true, false).SetFixed(1, 0)
	t.libTable.SetBorder(true).SetTitle(" My Library ")
	t.libTable.SetSelectedFunc(func(row, _ int) { t.updateForm(row - 1) })
	t.libTable.SetInputCapture(func(ev *tcell.EventKey) *tcell.EventKey {
		if ev.Key() == tcell.KeyRune && ev.Rune() == 'r' {
			row, _ := t.libTable.GetSelection()
			if i := row - 1; i >= 0 && i < len(t.lib) {
				t.release(t.lib[i].MangaID)
			}
			return nil
		}
		return ev
	})
	t.renderLibrary()
	t.focus["library"] = t.libTable
	return t.libTable
}

func (t *tui) loadLibrary() {
	var out struct {
		Library []libItem `json:"library"`
	}
	err := t.call("GET", "/api/library", nil, &out)
	t.ui(func() {
		if err != nil {
			t.fail(err.Error())
			return
		}
		t.lib = out.Library
		t.renderLibrary()
	})
}

func (t *tui) renderLibrary() {
	row, _ := t.libTable.GetSelection()
	t.libTable.Clear()
	for c, h := range []string{"Title", "Status", "Chapter", "Version"} {
		t.libTable.SetCell(0, c, tview.NewTableCell(h).SetTextColor(tcell.ColorYellow).SetSelectable(false).SetExpansion(1))
	}
	if len(t.lib) == 0 {
		t.libTable.SetCell(1, 0, tview.NewTableCell("(empty) add manga from the Browser, F1").SetSelectable(false))
	}
	for i, it := range t.lib {
		cells := []string{it.Title, it.Status, fmt.Sprintf("%d / %d", it.CurrentChapter, it.TotalChapters), strconv.Itoa(it.Version)}
		for c, txt := range cells {
			t.libTable.SetCell(i+1, c, tview.NewTableCell(txt).SetExpansion(1))
		}
	}
	if row < 1 {
		row = 1
	}
	t.libTable.Select(row, 0)
}

// applyProgress updates one library row. Older versions are ignored, so a late event cannot
// overwrite newer data. It returns false if the manga is not in the local list.
func (t *tui) applyProgress(id string, chapter int, status string, version int) bool {
	for i := range t.lib {
		if t.lib[i].MangaID == id {
			if version > t.lib[i].Version {
				t.lib[i].CurrentChapter, t.lib[i].Status, t.lib[i].Version = chapter, status, version
				t.renderLibrary()
			}
			return true
		}
	}
	return false
}

func (t *tui) updateForm(i int) {
	if i < 0 || i >= len(t.lib) {
		return
	}
	it := t.lib[i]
	chapter := tview.NewInputField().SetLabel("Current chapter ").SetText(strconv.Itoa(it.CurrentChapter)).
		SetFieldWidth(8).SetAcceptanceFunc(tview.InputFieldInteger)
	statuses := []string{"plan-to-read", "reading", "completed"}
	dd := tview.NewDropDown().SetLabel("Status ").SetOptions(statuses, nil)
	for j, s := range statuses {
		if s == it.Status {
			dd.SetCurrentOption(j)
		}
	}
	form := tview.NewForm().AddFormItem(chapter).AddFormItem(dd)
	form.AddButton("Save", func() {
		n, err := strconv.Atoi(chapter.GetText())
		if err != nil {
			t.fail("chapter must be a number")
			return
		}
		_, status := dd.GetCurrentOption()
		t.show(t.current)
		go t.saveProgress(it, n, status)
	})
	form.AddButton("Cancel", func() { t.show(t.current) })
	form.SetCancelFunc(func() { t.show(t.current) })
	form.SetBorder(true).SetTitle(fmt.Sprintf(" Update %s (0-%d) ", it.Title, it.TotalChapters))
	t.overlay(center(form, 56, 11))
}

func (t *tui) saveProgress(it libItem, chapter int, status string) {
	var out libItem
	err := t.call("PUT", "/api/library/"+url.PathEscape(it.MangaID)+"/progress",
		map[string]any{"current_chapter": chapter, "status": status}, &out)
	t.ui(func() {
		if err != nil {
			t.fail(err.Error()) // e.g. "current_chapter must be between 0 and 1150"
			return
		}
		t.applyProgress(out.MangaID, out.CurrentChapter, out.Status, out.Version)
		t.info(fmt.Sprintf("%s: chapter %d saved (version %d)", it.Title, out.CurrentChapter, out.Version))
	})
}

// ---------- TCP: live progress from my other sessions ----------

func (t *tui) tcpLoop() {
	for {
		conn, err := net.DialTimeout("tcp", t.tcpAddr, 3*time.Second)
		if err == nil {
			t.readTCP(conn)
			conn.Close()
		}
		t.setStatus("TCP", "disconnected, retrying", false)
		time.Sleep(2 * time.Second)
	}
}

func (t *tui) readTCP(conn net.Conn) {
	auth, _ := json.Marshal(map[string]string{"type": "auth", "token": t.token, "session": t.session})
	conn.Write(append(auth, '\n')) // one JSON object per line
	sc := bufio.NewScanner(conn)
	for sc.Scan() {
		var m struct {
			Type    string `json:"type"`
			MangaID string `json:"manga_id"`
			Chapter int    `json:"chapter"`
			Status  string `json:"status"`
			Version int    `json:"version"`
		}
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			continue
		}
		switch m.Type {
		case "auth_ok":
			t.setStatus("TCP", "connected to "+t.tcpAddr, true)
		case "progress_updated":
			t.ui(func() {
				if !t.applyProgress(m.MangaID, m.Chapter, m.Status, m.Version) {
					go t.loadLibrary() // a manga added elsewhere
				}
				t.info(fmt.Sprintf("live update from another session: %s is now at chapter %d", m.MangaID, m.Chapter))
			})
		case "error":
			return
		}
	}
}

// ---------- UDP: new-chapter alerts ----------

func (t *tui) startUDP() {
	addr, err := net.ResolveUDPAddr("udp", t.udpAddr)
	if err == nil {
		t.udp, err = net.DialUDP("udp", nil, addr)
	}
	if err != nil {
		t.setStatusNow("UDP", "error: "+err.Error(), false)
		return
	}
	go t.udpRead(t.udp)
	t.udpRequest("subscribe")
}

// udpRequest sends subscribe/unsubscribe from the socket we also listen on. UDP can lose
// datagrams, so it retries up to 3 times until the server's acknowledgement arrives.
func (t *tui) udpRequest(kind string) {
	t.udpAck.Store(false)
	msg, _ := json.Marshal(map[string]string{"type": kind, "token": t.token})
	go func() {
		for i := 0; i < 3 && !t.udpAck.Load(); i++ {
			t.udp.Write(msg)
			time.Sleep(time.Second)
		}
		if !t.udpAck.Load() {
			t.setStatus("UDP", "no reply from server (UDP is best-effort)", false)
		}
	}()
}

func (t *tui) udpRead(conn *net.UDPConn) {
	buf := make([]byte, 2048)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			time.Sleep(500 * time.Millisecond) // e.g. "connection refused" while the server is down
			continue
		}
		var m struct {
			Type    string `json:"type"`
			MangaID string `json:"manga_id"`
			Title   string `json:"title"`
			Chapter int    `json:"chapter"`
		}
		if json.Unmarshal(buf[:n], &m) != nil {
			continue
		}
		switch m.Type {
		case "subscribed":
			t.udpAck.Store(true)
			t.ui(func() { t.subscribed = true })
			t.setStatus("UDP", "subscribed (server "+t.udpAddr+")", true)
		case "unsubscribed":
			t.udpAck.Store(true)
			t.ui(func() { t.subscribed = false })
			t.setStatus("UDP", "not subscribed", false)
		case "new_chapter":
			t.ui(func() {
				fmt.Fprintf(t.notes, "[yellow]%s[-]  [::b]NEW CHAPTER[::-]  %s - chapter %d\n",
					time.Now().Format("15:04:05"), tview.Escape(m.Title), m.Chapter)
				t.notes.ScrollToEnd()
				for i := range t.lib {
					if t.lib[i].MangaID == m.MangaID && t.lib[i].TotalChapters < m.Chapter {
						t.lib[i].TotalChapters = m.Chapter
						t.renderLibrary()
					}
				}
				t.info(fmt.Sprintf("new chapter: %s #%d (see F4)", m.Title, m.Chapter))
			})
		}
	}
}

func (t *tui) notificationsScreen() tview.Primitive {
	t.notes = tview.NewTextView().SetDynamicColors(true).SetScrollable(true)
	t.notes.SetBorder(true).SetTitle(" Notifications (UDP new_chapter) ")
	t.notes.SetInputCapture(func(ev *tcell.EventKey) *tcell.EventKey {
		switch {
		case ev.Key() == tcell.KeyRune && ev.Rune() == 's' && t.udp != nil:
			if t.subscribed {
				t.udpRequest("unsubscribe")
			} else {
				t.udpRequest("subscribe")
			}
			return nil
		case ev.Key() == tcell.KeyRune && ev.Rune() == 'c':
			t.notes.Clear()
			return nil
		}
		return ev
	})
	t.focus["notifications"] = t.notes
	return t.notes
}

// ---------- 5. Discussion (WebSocket) ----------

func (t *tui) discussionScreen() tview.Primitive {
	t.roomList = tview.NewList().ShowSecondaryText(false)
	for _, r := range chatRooms {
		t.roomList.AddItem(r, "", 0, nil)
	}
	t.roomList.SetBorder(true).SetTitle(" Rooms ")
	t.chatLog = tview.NewTextView().SetDynamicColors(true).SetScrollable(true)
	t.chatLog.SetBorder(true).SetTitle(" Chat ")
	t.chatInput = tview.NewInputField().SetLabel("> ")

	t.roomList.SetSelectedFunc(func(_ int, name, _ string, _ rune) {
		t.joinRoom(name)
		t.app.SetFocus(t.chatInput)
	})
	t.roomList.SetInputCapture(func(ev *tcell.EventKey) *tcell.EventKey {
		if ev.Key() == tcell.KeyTab {
			t.app.SetFocus(t.chatInput)
			return nil
		}
		return ev
	})
	t.chatInput.SetInputCapture(func(ev *tcell.EventKey) *tcell.EventKey {
		if ev.Key() == tcell.KeyTab {
			t.app.SetFocus(t.roomList)
			return nil
		}
		return ev
	})
	t.chatInput.SetDoneFunc(func(k tcell.Key) {
		if k == tcell.KeyEnter {
			t.sendChat()
		}
	})

	right := tview.NewFlex().SetDirection(tview.FlexRow).AddItem(t.chatLog, 0, 1, false).AddItem(t.chatInput, 1, 0, true)
	t.focus["discussion"] = t.chatInput
	return tview.NewFlex().AddItem(t.roomList, 20, 0, false).AddItem(right, 0, 1, true)
}

func (t *tui) sendChat() {
	text := strings.TrimSpace(t.chatInput.GetText())
	if text == "" {
		return
	}
	t.wsMu.Lock()
	c := t.ws
	t.wsMu.Unlock()
	if c == nil {
		t.fail("not connected to a room")
		return
	}
	c.SetWriteDeadline(time.Now().Add(3 * time.Second)) // only the UI goroutine writes
	if err := c.WriteJSON(map[string]string{"type": "chat", "room": t.room, "text": text}); err != nil {
		t.fail("send failed: " + err.Error())
		return
	}
	t.chatInput.SetText("")
}

// chatLine appends a (colour-tagged) line to the chat; safe to call from any goroutine.
func (t *tui) chatLine(format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	t.ui(func() {
		fmt.Fprintln(t.chatLog, text)
		t.chatLog.ScrollToEnd()
	})
}

// joinRoom closes the current WebSocket (if any) and connects to the room.
func (t *tui) joinRoom(room string) {
	t.room = room
	t.chatLog.Clear()
	t.chatLog.SetTitle(" Chat - #" + room + " ")
	t.wsMu.Lock()
	t.wsGen++
	gen := t.wsGen
	if t.ws != nil {
		t.ws.Close()
		t.ws = nil
	}
	t.wsMu.Unlock()
	t.setStatusNow("WebSocket", "connecting to #"+room, false)
	go t.wsConnect(room, gen)
}

func (t *tui) wsConnect(room string, gen int) {
	u := "ws" + strings.TrimPrefix(t.httpBase, "http") + "/ws?room=" + url.QueryEscape(room)
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	conn, _, err := dialer.Dial(u, http.Header{"Authorization": {"Bearer " + t.token}})
	if err != nil {
		t.setStatus("WebSocket", "cannot connect: "+err.Error(), false)
		t.chatLine("[red]cannot join #%s", room)
		return
	}
	t.wsMu.Lock()
	if gen != t.wsGen { // the user already switched to another room
		t.wsMu.Unlock()
		conn.Close()
		return
	}
	t.ws = conn
	t.wsMu.Unlock()
	t.setStatus("WebSocket", "connected, room #"+room, true)
	t.chatLine("[gray]joined #%s", room)

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			break
		}
		var m struct {
			Type string `json:"type"`
			From string `json:"from"`
			Text string `json:"text"`
			Time string `json:"time"`
		}
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		if m.Type == "error" {
			t.chatLine("[red]%s", tview.Escape(m.Text))
		} else {
			t.chatLine("[gray]%s[-] [green]%s[-]: %s", m.Time, tview.Escape(m.From), tview.Escape(m.Text))
		}
	}
	t.wsMu.Lock()
	current := t.ws == conn
	if current {
		t.ws = nil
	}
	t.wsMu.Unlock()
	if current { // not closed by us switching rooms
		t.setStatus("WebSocket", "disconnected", false)
		t.chatLine("[red]disconnected from server")
	}
}

// ---------- 7. Connection Status / Help ----------

func (t *tui) statusScreen() tview.Primitive {
	t.statusView = tview.NewTextView().SetDynamicColors(true).SetScrollable(true)
	t.statusView.SetBorder(true).SetTitle(" Connection Status / Help ")
	t.focus["status"] = t.statusView
	return t.statusView
}

// setStatus is for network goroutines. setStatusNow is for code already on the UI goroutine
// (calling t.ui from the UI goroutine would deadlock: QueueUpdateDraw waits for the update to run).
func (t *tui) setStatus(name, text string, ok bool) {
	t.ui(func() { t.setStatusNow(name, text, ok) })
}

func (t *tui) setStatusNow(name, text string, ok bool) {
	t.st[name] = stat{text, ok}
	t.renderStatus()
}

func (t *tui) renderStatus() {
	t.statusView.Clear()
	fmt.Fprintf(t.statusView, "[::b]Connections[::-]  user: %s\n\n", tview.Escape(t.username))
	for _, name := range []string{"HTTP", "gRPC catalog", "TCP", "UDP", "WebSocket"} {
		s, found := t.st[name]
		if !found {
			s = stat{"-", false}
		}
		color := "red"
		if s.ok {
			color = "green"
		}
		fmt.Fprintf(t.statusView, "  %-13s [%s]%s[-]\n", name, color, tview.Escape(s.text))
	}
	fmt.Fprint(t.statusView, helpText)
}

// healthLoop polls GET /api/health; it needs no login, so it runs from startup.
func (t *tui) healthLoop() {
	client := &http.Client{Timeout: 3 * time.Second}
	for {
		var h struct {
			Catalog string `json:"catalog"`
		}
		resp, err := client.Get(t.httpBase + "/api/health")
		if err == nil {
			json.NewDecoder(resp.Body).Decode(&h)
			resp.Body.Close()
		}
		if err != nil {
			t.setStatus("HTTP", "backend unreachable at "+t.httpBase, false)
			t.setStatus("gRPC catalog", "unknown", false)
		} else {
			t.setStatus("HTTP", "connected to "+t.httpBase, true)
			t.setStatus("gRPC catalog", "backend reports: "+h.Catalog, h.Catalog == "up")
		}
		time.Sleep(3 * time.Second)
	}
}
