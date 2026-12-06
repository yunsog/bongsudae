// SPDX-License-Identifier: Apache-2.0

// TCP 스트림 (0.5.0, 설정 [stream]) : Kafka 를 쓰지 않는 소비자에게 TCP 로 Kafka 와 같은 openbmp TSV 줄을 보냄
//
// 줄 = "<토픽>\t<Kafka 와 같은 줄>" (토픽 = kafka.prefix + ".unicast_prefix" | ".peer" | ".router"),
// 스트림 자체 줄 = "stream\t<무엇>\t..." (hello, snapshot_end, keepalive, error)
//
// 연결 하나의 순서 :
//  1. 소비자가 (선택) 3 초 안에 첫 줄 "views=in-post,loc-rib" (경로 줄을 받을 보기, 없으면 모두)
//  2. "stream\thello\t<판>\tviews=..."
//  3. 스냅숏 : 라우터마다 router init 줄 -> peer 마다 peer up 줄 + 그 peer 의 경로 add 줄 (seq 0, 라우팅 테이블에서 만듦)
//  4. "stream\tsnapshot_end\t<스냅숏 줄 수>"
//  5. 실시간 줄 (Kafka 로 가는 줄 그대로. del 줄만 칸 16 origin_as 에 지운 경로의 origin)
//
// 빠지거나 겹치는 줄이 없게 (순서 맞추기) :
//   - 스냅숏은 peer 하나씩 : 그 라우터 잠금 (r.mu 읽기) 안에서 경로를 복사하고 그 peer 를 "끝" 으로 표시
//   - 실시간 줄은 라우터 처리 goroutine 이 r.mu 쓰기 잠금 안에서 (tap) "끝" 인 peer 의 것만 넣음
//     -> 복사 전 바뀐 것은 복사에, 복사 뒤 바뀐 것은 실시간 줄에
//   - 보내기 goroutine 은 peer 하나의 스냅숏을 다 쓴 뒤에 쌓인 실시간 줄을 씀 (그 peer 의 실시간 줄이 스냅숏보다 앞서지 않음)
//
// 느린 소비자 : 실시간 줄은 소비자마다 버퍼 (stream.buffer MB). 차면 그 연결만 끊음 = 라우터 읽기는 기다리지 않음.
// 스냅숏은 소비자가 읽는 만큼만 만듦 (메모리 = peer 하나의 경로 복사분)
//
// 잠금 순서 : c.mu -> r.mu -> s.mu (s.mu 는 늘 마지막, 잡은 채로 다른 잠금을 잡지 않음)
package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	streamMaxSubs   = 4                // 동시 소비자 상한
	streamHelloWait = 3 * time.Second  // 첫 줄 (views=) 을 기다리는 시간
	streamWriteWait = 60 * time.Second // 쓰기 하나가 이만큼 막히면 끊음 (스냅숏 중 소비자가 멈춤)
	streamKeepalive = 30 * time.Second // 보낼 줄이 없을 때 keepalive 줄 간격
	streamChunk     = 4096             // 스냅숏 경로 줄을 이만큼씩 만들어 씀
	streamParkWait  = 5 * time.Second  // 판 올리기 : 실시간 소비자의 버퍼를 다 쓰는 시간 (넘으면 그 소비자는 넘기지 않음)
)

// streamAllow : 접속 허용 대역 (설정 stream.allow, reload 로 바꿈). nil = 모두
var streamAllow atomic.Pointer[[]netip.Prefix]

// streamH : 지금 스트림 (없으면 nil). /api/stats, /metrics 가 읽음
var streamH *streamHub

// streamHub : listener 하나와 소비자들
type streamHub struct {
	c      *collector
	ln     net.Listener
	listen string
	prefix string // 토픽 이름 앞부분 (kafka.prefix)
	bufMax int    // 소비자마다 실시간 줄 버퍼 (바이트)

	subs     atomic.Pointer[[]*streamSub] // 바꿀 때는 새 목록 (tap 이 잠금 없이 읽음)
	mu       sync.Mutex                   // subs 바꾸기, closed
	accepted atomic.Int64
	closed   map[string]int64 // 끊은 이유 -> 수 (시작 뒤)
}

// streamSub : 소비자 연결 하나
type streamSub struct {
	hub      *streamHub
	conn     net.Conn
	addr     string
	since    time.Time
	views    [nViews]bool
	viewText string

	mu         sync.Mutex
	q          []streamChunkQ // 쌓인 실시간 줄
	qBytes     int
	gone       bool
	allDone    bool            // 스냅숏 끝 : 모든 줄을 넣음
	routerDone map[string]bool // 스냅숏을 시작한 라우터 (주소)
	peerDone   map[string]bool // 스냅숏을 끝낸 peer (peer hash)

	wake     chan struct{}   // 실시간 줄이 들어옴 (1 칸)
	done     chan struct{}   // 끊김
	park     chan chan error // 판 올리기 : 버퍼를 다 쓰고 멈춤 (답 = 쓰기 결과)
	resume   chan struct{}   // 판 올리기 실패 : 멈춘 소비자가 다시 씀
	live     atomic.Bool     // snapshot_end 를 보냄
	snapRows atomic.Int64
	liveRows atomic.Int64
}

// streamChunkQ : 실시간 메시지 하나의 줄들 (여러 소비자가 같은 바이트를 나눠 씀 : 읽기만)
type streamChunkQ struct {
	b    []byte
	rows int
}

// streamScratch : 라우터 처리 goroutine 이 메시지 하나를 처리하는 동안 tap 에 넘길 것 (r.mu 안)
type streamScratch struct {
	view     int      // 이 Route Monitoring 의 보기
	peer     string   // 이 Route Monitoring 의 peer hash
	ok       bool     // dels 를 채움 (소비자가 있을 때만)
	delFirst uint64   // 이 UPDATE 의 첫 del 줄 seq (updateMsgs 가 씀)
	dels     []string // del 줄 차례대로 (v4 뒤 v6) 지운 경로의 origin_as 글자 ("" = 라우팅 테이블에 없음)
}

// ---- 시작 / 끝 ----

// startStream : listener 를 열고 (ln 이 있으면 판 올리기로 이어 받은 것) 받기 시작
func startStream(ctx context.Context, addr string, ln net.Listener, c *collector, prefix string, bufMB int) (*streamHub, error) {
	if ln == nil {
		var err error
		if ln, err = net.Listen("tcp", addr); err != nil {
			return nil, fmt.Errorf("stream listen : %w", err)
		}
	}
	h := &streamHub{c: c, ln: ln, listen: addr, prefix: prefix, bufMax: bufMB << 20, closed: map[string]int64{}}
	h.subs.Store(&[]*streamSub{})
	c.stream = h
	streamH = h
	upg.mu.Lock()
	upg.streamLn = ln // 판 올리기가 새 판에 넘김
	upg.mu.Unlock()
	go func() { // 끝낼 때 listener 와 소비자를 닫음
		<-ctx.Done()
		ln.Close()
		h.closeAll("shutdown")
	}()
	go h.serve()
	log.Printf("stream listen %s allow %v buffer %d MB", addr, allowText(streamAllow.Load()), bufMB)
	return h, nil
}

// allowText : 기록용 허용 대역 글자
func allowText(p *[]netip.Prefix) string {
	if p == nil || *p == nil {
		return "all"
	}
	return fmt.Sprint(*p)
}

// serve : 연결 받기 (listener 가 닫히면 끝)
func (h *streamHub) serve() {
	for {
		conn, err := h.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			log.Printf("stream accept : %v", err)
			time.Sleep(time.Second)
			continue
		}
		go h.accept(conn)
	}
}

// allowed : 주소가 stream.allow 안인지
func streamAllowed(remote string) bool {
	list := streamAllow.Load()
	if list == nil || *list == nil {
		return true
	}
	ap, err := netip.ParseAddrPort(remote)
	if err != nil {
		return false
	}
	a := ap.Addr().Unmap()
	for _, p := range *list {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// accept : 새 연결 하나 : 허용 / 수 확인 -> 첫 줄 (views=) -> 보내기 goroutine
func (h *streamHub) accept(conn net.Conn) {
	addr := conn.RemoteAddr().String()
	if !streamAllowed(addr) {
		h.count("allow")
		log.Printf("stream %s : not in stream.allow, closed", addr)
		conn.Close()
		return
	}
	if len(*h.subs.Load()) >= streamMaxSubs {
		h.count("busy")
		fmt.Fprintf(conn, "stream\terror\ttoo many consumers (max %d)\n", streamMaxSubs)
		conn.Close()
		return
	}
	views, text, rd, err := readViews(conn)
	if err != nil {
		h.count("hello")
		fmt.Fprintf(conn, "stream\terror\t%s\n", clean(err.Error()))
		conn.Close()
		return
	}
	s := newStreamSub(h, conn, addr, time.Now(), views, text)
	if !h.add(s) {
		h.count("busy")
		conn.Close()
		return
	}
	h.accepted.Add(1)
	log.Printf("stream %s : connected, views=%s", addr, text)
	go s.readUntilClose(rd)
	s.run(s.send)
}

func newStreamSub(h *streamHub, conn net.Conn, addr string, since time.Time, views [nViews]bool, text string) *streamSub {
	return &streamSub{hub: h, conn: conn, addr: addr, since: since, views: views, viewText: text,
		routerDone: map[string]bool{}, peerDone: map[string]bool{}, wake: make(chan struct{}, 1), done: make(chan struct{}),
		park: make(chan chan error), resume: make(chan struct{})}
}

// readViews : 첫 줄 "views=a,b" (streamHelloWait 안에 없으면 모든 보기). 돌려주는 rd = 남은 읽기 (끊김을 알려고 계속 읽음)
func readViews(conn net.Conn) ([nViews]bool, string, *bufio.Reader, error) {
	var v [nViews]bool
	rd := bufio.NewReaderSize(conn, 512)
	conn.SetReadDeadline(time.Now().Add(streamHelloWait))
	line, err := rd.ReadString('\n')
	conn.SetReadDeadline(time.Time{})
	line = strings.TrimSpace(line)
	if err != nil && line == "" { // 시간 안에 아무것도 안 보냄 : 모두
		for i := range v {
			v[i] = true
		}
		return v, "all", rd, nil
	}
	text, ok := strings.CutPrefix(line, "views=")
	if !ok {
		return v, "", nil, fmt.Errorf("first line must be views=<%s,...> or nothing", strings.Join(viewNames[:], "|"))
	}
	v, err = parseViewList(text)
	if err != nil {
		return v, "", nil, err
	}
	return v, text, rd, nil
}

// parseViewList : "all" 또는 "in-pre,loc-rib" -> 보기 표 (첫 줄, 판 올리기로 이어 받은 소비자)
func parseViewList(text string) ([nViews]bool, error) {
	var v [nViews]bool
	if text == "all" {
		for i := range v {
			v[i] = true
		}
		return v, nil
	}
	for _, s := range strings.Split(text, ",") {
		i, err := parseView(strings.TrimSpace(s))
		if err != nil || i < 0 {
			return v, fmt.Errorf("views : %q unknown (%s or all)", s, strings.Join(viewNames[:], ", "))
		}
		v[i] = true
	}
	return v, nil
}

// readUntilClose : 소비자가 보내는 것은 버리고, 끊으면 연결을 닫음 (끊김을 쓰기 전에 앎)
func (s *streamSub) readUntilClose(rd *bufio.Reader) {
	var b [512]byte
	for {
		if _, err := rd.Read(b[:]); err != nil {
			s.close("consumer")
			return
		}
	}
}

// add / remove : 소비자 목록 (새 목록으로 바꿈)
func (h *streamHub) add(s *streamSub) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	old := *h.subs.Load()
	if len(old) >= streamMaxSubs {
		return false
	}
	n := append(append([]*streamSub{}, old...), s)
	h.subs.Store(&n)
	return true
}

func (h *streamHub) remove(s *streamSub, why string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed[why]++
	var n []*streamSub
	for _, x := range *h.subs.Load() {
		if x != s {
			n = append(n, x)
		}
	}
	h.subs.Store(&n)
}

// count : 받지 않은 연결의 이유 (allow, busy, hello)
func (h *streamHub) count(why string) {
	h.mu.Lock()
	h.closed[why]++
	h.mu.Unlock()
}

// closeAll : 모든 소비자를 끊음 (끝낼 때)
func (h *streamHub) closeAll(why string) {
	for _, s := range *h.subs.Load() {
		s.close(why)
	}
}

// reallowIf : 스트림이 있으면 reallow
func (h *streamHub) reallowIf() {
	if h != nil {
		h.reallow()
	}
}

// reallow : reload 로 stream.allow 가 바뀜 -> 밖이 된 소비자를 끊음
func (h *streamHub) reallow() {
	for _, s := range *h.subs.Load() {
		if !streamAllowed(s.addr) {
			s.close("allow")
		}
	}
}

// close : 연결 하나를 끊음 (여러 번 불러도 한 번만). why = 통계 이유 (slow, write, consumer, allow, shutdown)
func (s *streamSub) close(why string) {
	s.mu.Lock()
	if s.gone {
		s.mu.Unlock()
		return
	}
	s.gone, s.q, s.qBytes = true, nil, 0
	s.mu.Unlock()
	close(s.done)
	s.conn.Close()
	s.hub.remove(s, why)
	log.Printf("stream %s : closed (%s), snapshot rows %d, live rows %d", s.addr, why, s.snapRows.Load(), s.liveRows.Load())
}

// ---- 실시간 줄 (라우터 처리 goroutine, r.mu 쓰기 잠금 안) ----

// active : 소비자가 있음 (없으면 tap / del origin 찾기를 하지 않음)
func (h *streamHub) active() bool {
	return h != nil && len(*h.subs.Load()) > 0
}

// prepDel : UPDATE 를 라우팅 테이블에 넣기 전에 del 경로의 origin 을 찾아 둠 (넣은 뒤에는 이미 지워짐)
func (st *streamScratch) prepDel(c *collector, p *peer, v int, u *update) {
	st.ok = true
	if len(u.v4Del)+len(u.v6Del) == 0 {
		return
	}
	rv := p.views[v]
	for _, x := range u.v4Del {
		o := ""
		if rv != nil && c.on.v4 && !c.noRIB {
			o = originOf(&rv.rib4, k4(x.addr, x.length), x.pathID, p.addPathV4)
		}
		st.dels = append(st.dels, o)
	}
	for _, x := range u.v6Del {
		o := ""
		if rv != nil && c.on.v6 && !c.noRIB {
			o = originOf(&rv.rib6, k6(x.addr, x.length), x.pathID, p.addPathV6)
		}
		st.dels = append(st.dels, o)
	}
}

// originOf : 라우팅 테이블의 경로 하나의 origin_as 글자 (없으면 "")
func originOf[K ribKey](t *ribTable[K], k K, id uint32, addPath bool) string {
	if !addPath {
		if rt, ok := t.get(k); ok {
			return routeOrigin(rt.a.Value())
		}
		return ""
	}
	for _, x := range t.lookup(k) {
		if x.id == id {
			return routeOrigin(x.rt.a.Value())
		}
	}
	return ""
}

// routeOrigin : origin_as 칸 (originText 와 같은 규칙)
func routeOrigin(a pathAttr) string {
	if a.originSet != "" {
		return a.originSet
	}
	return u32(a.originAS)
}

// tap : 메시지 하나를 처리한 뒤 나온 Kafka 메시지들 -> 받을 소비자의 버퍼로. 줄은 처음 필요할 때 한 번 만듦
func (h *streamHub) tap(r *router, msgs []outMsg) {
	if !h.active() || len(msgs) == 0 {
		return
	}
	subs := *h.subs.Load()
	for i := range msgs {
		m := &msgs[i]
		var q streamChunkQ
		for _, s := range subs {
			if !s.wants(r, m) {
				continue
			}
			if q.b == nil {
				q = streamChunkQ{b: h.lines(r, m), rows: m.rows}
			}
			s.push(q)
		}
	}
}

// wants : 이 소비자가 메시지 m 을 받는가 (스냅숏이 이미 덮은 peer / 라우터만)
func (s *streamSub) wants(r *router, m *outMsg) bool {
	switch m.kind {
	case kindPrefix:
		return s.views[r.st.view] && s.doneFor(r.ip, r.st.peer, false)
	case kindPeer:
		return s.doneFor(r.ip, m.key, rowAction(m.value) == "up")
	case kindRouter:
		return s.doneFor(r.ip, "", false)
	}
	return false // 경로 종류 토픽 (l3vpn 등) 은 보내지 않음
}

// doneFor : 라우터 rip / peer 의 스냅숏이 끝났는가. 스냅숏을 시작한 라우터에 새로 up 한 peer 는 여기서 "끝" (스냅숏이 다시 보지 않음)
func (s *streamSub) doneFor(rip, peer string, up bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.gone:
		return false
	case s.allDone:
		return true
	case !s.routerDone[rip]:
		return false
	case peer == "" || s.peerDone[peer]:
		return true
	case up:
		s.peerDone[peer] = true
		return true
	}
	return false
}

// rowAction : openbmp 메시지의 첫 줄 action (머리 다음)
func rowAction(v []byte) string {
	if i := bytes.Index(v, []byte("\n\n")); i >= 0 {
		v = v[i+2:]
	}
	if j := bytes.IndexByte(v, '\t'); j >= 0 {
		return string(v[:j])
	}
	return ""
}

// lines : Kafka 메시지 -> 스트림 줄 (머리를 떼고 줄마다 앞에 토픽, unicast_prefix del 줄은 origin_as 를 채움)
func (h *streamHub) lines(r *router, m *outMsg) []byte {
	body := m.value
	if i := bytes.Index(body, []byte("\n\n")); i >= 0 {
		body = body[i+2:]
	}
	topic := h.prefix + "." + m.kind
	out := make([]byte, 0, len(body)+(len(topic)+12)*m.rows)
	for len(body) > 0 {
		line := body
		if j := bytes.IndexByte(body, '\n'); j >= 0 {
			line, body = body[:j], body[j+1:]
		} else {
			body = nil
		}
		if len(line) == 0 {
			continue
		}
		out = append(append(out, topic...), '\t')
		if m.kind == kindPrefix && r.st.ok && bytes.HasPrefix(line, []byte("del\t")) {
			out = r.st.appendDel(out, line)
		} else {
			out = append(out, line...)
		}
		out = append(out, '\n')
	}
	return out
}

// appendDel : del 줄의 칸 16 (origin_as, del 줄에서는 빈칸) 에 지운 경로의 origin 을 넣어 b 뒤에
func (st *streamScratch) appendDel(b, line []byte) []byte {
	o := st.delOrigin(line)
	if o == "" {
		return append(b, line...)
	}
	n := 0
	for i, ch := range line {
		if ch != '\t' {
			continue
		}
		if n++; n == 16 { // 16 번째 탭 뒤 = 칸 16
			b = append(b, line[:i+1]...)
			b = append(b, o...)
			return append(b, line[i+1:]...)
		}
	}
	return append(b, line...)
}

// delOrigin : del 줄의 seq (칸 1) -> 그 줄의 origin (prepDel 이 찾은 것)
func (st *streamScratch) delOrigin(line []byte) string {
	f := line[4:] // "del\t" 뒤
	j := bytes.IndexByte(f, '\t')
	if j < 0 {
		return ""
	}
	seq, err := strconv.ParseUint(string(f[:j]), 10, 64)
	if err != nil || seq < st.delFirst || seq-st.delFirst >= uint64(len(st.dels)) {
		return ""
	}
	return st.dels[seq-st.delFirst]
}

// push : 실시간 줄을 버퍼에. 버퍼가 차면 이 소비자만 끊음 (라우터 처리는 기다리지 않음)
func (s *streamSub) push(q streamChunkQ) {
	s.mu.Lock()
	if s.gone {
		s.mu.Unlock()
		return
	}
	if s.qBytes+len(q.b) > s.hub.bufMax {
		s.mu.Unlock()
		go s.close("slow") // close 는 hub.mu 를 잡음 : 라우터 goroutine 을 붙잡지 않게 따로
		return
	}
	s.q = append(s.q, q)
	s.qBytes += len(q.b)
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// take : 쌓인 실시간 줄을 모두 꺼냄
func (s *streamSub) take() []streamChunkQ {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := s.q
	s.q, s.qBytes = nil, 0
	return q
}

// ---- 보내기 goroutine ----

// deadlineWriter : 쓰기마다 시간 제한 (소비자가 읽지 않으면 streamWriteWait 뒤 실패)
type deadlineWriter struct{ c net.Conn }

func (d deadlineWriter) Write(b []byte) (int, error) {
	d.c.SetWriteDeadline(time.Now().Add(streamWriteWait))
	return d.c.Write(b)
}

// run : 보내기 (새 연결 = send : hello -> 스냅숏 -> snapshot_end -> 실시간, 이어 받은 연결 = liveLoop). 쓰기가 실패하면 끊음
func (s *streamSub) run(body func(*bufio.Writer) error) {
	w := bufio.NewWriterSize(deadlineWriter{s.conn}, 256<<10)
	err := body(w)
	select {
	case <-s.done: // 이미 끊김 (이유는 close 가 셈)
	default:
		log.Printf("stream %s : write : %v", s.addr, err)
		s.close("write")
	}
}

func (s *streamSub) send(w *bufio.Writer) error {
	fmt.Fprintf(w, "stream\thello\t%s\tviews=%s\n", release, s.viewText)
	if err := w.Flush(); err != nil {
		return err
	}
	for ribLoading.Load() { // 판 올리기 뒤 라우팅 테이블을 읽는 중 : 다 읽은 뒤 스냅숏
		select {
		case <-s.done:
			return errStreamClosed
		case <-time.After(time.Second):
		}
	}
	if err := s.snapshot(w); err != nil {
		return err
	}
	fmt.Fprintf(w, "stream\tsnapshot_end\t%d\n", s.snapRows.Load())
	s.live.Store(true)
	log.Printf("stream %s : snapshot done, %d rows in %s", s.addr, s.snapRows.Load(), time.Since(s.since).Round(time.Second))
	return s.liveLoop(w)
}

var errStreamClosed = errors.New("closed")

// liveLoop : 실시간 줄을 씀 (없으면 keepalive)
func (s *streamSub) liveLoop(w *bufio.Writer) error {
	t := time.NewTicker(streamKeepalive)
	defer t.Stop()
	for {
		if err := w.Flush(); err != nil {
			return err
		}
		select {
		case <-s.done:
			return errStreamClosed
		case <-s.wake:
			if err := s.drain(w); err != nil {
				return err
			}
		case now := <-t.C:
			fmt.Fprintf(w, "stream\tkeepalive\t%s\n", now.UTC().Format("2006-01-02 15:04:05"))
		case reply := <-s.park: // 판 올리기 (라우터는 멈춤 = 더 쌓이지 않음) : 쌓인 줄을 다 쓰고 멈춤
			err := s.drain(w)
			if err == nil {
				err = w.Flush()
			}
			reply <- err
			if err != nil {
				return err
			}
			select { // 성공하면 exec 로 이 프로세스가 끝나 여기서 멈춘 채로. 실패하면 resume
			case <-s.resume:
				t.Reset(streamKeepalive)
			case <-s.done:
				return errStreamClosed
			}
		}
	}
}

// drain : 쌓인 실시간 줄을 씀
func (s *streamSub) drain(w *bufio.Writer) error {
	for _, q := range s.take() {
		if _, err := w.Write(q.b); err != nil {
			return err
		}
		s.liveRows.Add(int64(q.rows))
	}
	return nil
}

// ---- 스냅숏 ----

// snapshot : 라우터를 하나씩 (끝난 라우터는 다시 보지 않음, 그 사이 새로 생긴 라우터도 봄)
func (s *streamSub) snapshot(w *bufio.Writer) error {
	for {
		r := s.nextRouter()
		if r == nil {
			return nil
		}
		if err := s.snapRouter(r, w); err != nil {
			return err
		}
	}
}

// nextRouter : 아직 안 본 라우터 하나. 없으면 allDone (c.mu 읽기 잠금 안 : 그 사이 새 라우터가 생기지 않음)
func (s *streamSub) nextRouter() *router {
	c := s.hub.c
	c.mu.RLock()
	defer c.mu.RUnlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	for ip, r := range c.routers {
		if !s.routerDone[ip] {
			return r
		}
	}
	s.allDone = true
	return nil
}

// snapRouter : router init 줄 다음 peer 하나씩
func (s *streamSub) snapRouter(r *router, w *bufio.Writer) error {
	if err := s.write(w, s.routerHead(r), 1); err != nil {
		return err
	}
	for {
		sp := s.nextPeer(r)
		if sp == nil {
			return nil
		}
		if err := s.writePeer(w, sp); err != nil {
			return err
		}
		if err := s.drain(w); err != nil { // 이 peer 를 다 쓴 뒤에 쌓인 실시간 줄
			return err
		}
		if err := w.Flush(); err != nil {
			return err
		}
	}
}

// write : 스냅숏 줄들
func (s *streamSub) write(w *bufio.Writer, b []byte, rows int) error {
	if len(b) == 0 {
		return nil
	}
	_, err := w.Write(b)
	s.snapRows.Add(int64(rows))
	return err
}

// routerHead : 라우터를 "시작" 으로 표시하고 router init 줄 (BMP 세션이 끊겨 있으면 줄 없음)
func (s *streamSub) routerHead(r *router) []byte {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s.mu.Lock()
	s.routerDone[r.ip] = true
	s.mu.Unlock()
	if !r.up {
		return nil
	}
	f := []string{"init", "0", r.sysName, r.hash, r.ip, r.sysDescr, "0", "", "", "", tsString(0, 0, r.since), ""}
	return s.hub.topicLine(kindRouter, f)
}

// topicLine : 토픽 + 칸들 한 줄
func (h *streamHub) topicLine(kind string, f []string) []byte {
	b := append([]byte(h.prefix+"."+kind), '\t')
	return append(joinTab(b, false, f...), '\n')
}

// snapRoute : 복사한 경로 하나
type snapRoute struct {
	pfx  prefix
	rt   route
	view uint8
}

// snapPeer : 복사한 peer 하나 (r.mu 밖에서 줄로 만듦)
type snapPeer struct {
	head   []byte // peer up 줄
	base   rowPeer
	flags  uint8
	routes []snapRoute
}

// nextPeer : 아직 안 본 peer 하나를 "끝" 으로 표시하고 경로를 복사 (r.mu 읽기 잠금 : 라우터 처리는 그동안만 기다림).
// down 인 peer 는 표시만 (줄 없음). 없으면 nil
func (s *streamSub) nextPeer(r *router) *snapPeer {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for key, p := range r.peers {
		s.mu.Lock()
		done := s.peerDone[key]
		s.peerDone[key] = true
		s.mu.Unlock()
		if done {
			continue
		}
		if !p.up {
			return &snapPeer{}
		}
		return s.copyPeer(r, p)
	}
	return nil
}

// copyPeer : peer up 줄과 고른 보기의 경로 (r.mu 안)
func (s *streamSub) copyPeer(r *router, p *peer) *snapPeer {
	sp := &snapPeer{head: s.hub.topicLine(kindPeer, peerSnapFields(r, p)), flags: p.flags,
		base: rowPeer{routerHash: r.hash, routerIP: r.ip, peerHash: p.key, peerIP: p.ipStr, peerAS: p.as}}
	n := 0
	for v, rv := range p.views {
		if rv != nil && s.views[v] {
			n += rv.rib4.paths() + rv.rib6.paths()
		}
	}
	sp.routes = make([]snapRoute, 0, n)
	for v, rv := range p.views {
		if rv == nil || !s.views[v] {
			continue
		}
		for k, x := range rv.rib4.all() {
			sp.routes = append(sp.routes, snapRoute{prefixOf(k.prefix(), x.id), x.rt, uint8(v)})
		}
		for k, x := range rv.rib6.all() {
			sp.routes = append(sp.routes, snapRoute{prefixOf(k.prefix(), x.id), x.rt, uint8(v)})
		}
	}
	return sp
}

func prefixOf(p netip.Prefix, id uint32) prefix {
	return prefix{addr: p.Addr(), length: p.Bits(), pathID: id}
}

// peerSnapFields : peer 상태로 만든 peer up 줄 (31 칸, router_peer.go 의 peerUpMsg 와 같은 자리).
// 상태에 없는 것은 빈칸 : local_asn (12), local_bgp_id (15)
func peerSnapFields(r *router, p *peer) []string {
	f := make([]string, 31)
	f[0], f[1], f[2], f[3] = "up", "0", p.key, r.hash
	f[5], f[6] = p.bgpID, r.ip
	f[7], f[8], f[9], f[10] = tsString(0, 0, p.since), u32(p.as), p.ipStr, p.rd
	f[11], f[13], f[14] = u32(uint32(p.rmtPort)), p.localIP, u32(uint32(p.localPort))
	f[16], f[17], f[18] = p.infoData, p.sentCaps, p.recvCaps
	f[19], f[20] = u32(uint32(p.holdRecv)), u32(uint32(p.holdSent))
	f[25] = b01(p.typ == 1)
	f[26] = b01(p.flags&flagL == 0)
	f[27] = b01(p.ip.Is4())
	f[28] = b01(p.typ == peerTypeLocRIB)
	f[29] = b01(p.typ == peerTypeLocRIB && p.flags&0x80 != 0)
	f[30] = p.tableName
	return f
}

// writePeer : peer up 줄 + 경로 줄 (streamChunk 개씩 만들어 씀 : 소비자가 느리면 여기서 기다림)
func (s *streamSub) writePeer(w *bufio.Writer, sp *snapPeer) error {
	if err := s.write(w, sp.head, 1); err != nil {
		return err
	}
	var e rowEnc
	var b []byte
	topic := s.hub.prefix + "." + kindPrefix + "\t"
	for i := 0; i < len(sp.routes); i += streamChunk {
		b = b[:0]
		end := min(i+streamChunk, len(sp.routes))
		for _, x := range sp.routes[i:end] {
			b = append(b, topic...)
			b = snapRow(&e, b, &sp.base, sp.flags, &x)
		}
		if err := s.write(w, b, end-i); err != nil {
			return err
		}
	}
	return nil
}

// snapRow : 라우팅 테이블 경로 하나 -> add 줄 (seq 0, 시각 = 마지막 add 시각)
func snapRow(e *rowEnc, b []byte, base *rowPeer, flags uint8, x *snapRoute) []byte {
	rp := *base
	rp.ts = tsString(x.rt.t, 0, time.Now())
	rp.prePolicy, rp.adjRibIn = viewFlags(int(x.view), flags)
	a := attrsOf(x.rt.a.Value())
	e.reset(false, false, &rp, &a)
	return e.row(b, 0, x.pfx, x.pfx.addr.Is4())
}

// viewFlags : 보기 -> 줄의 isPrePolicy, isAdjRibIn (peerInfo 와 같은 규칙)
func viewFlags(v int, flags uint8) (pre, adjIn bool) {
	switch v {
	case viewInPre:
		return true, true
	case viewInPost:
		return false, true
	case viewOutPre:
		return true, false
	case viewOutPost:
		return false, false
	}
	return flags&flagL == 0, false // Loc-RIB
}

// attrsOf : 라우팅 테이블 속성 -> 줄 속성 (attrOf 의 반대 : 잘라 낸 앞 / 뒤 공백을 되돌림)
func attrsOf(pa pathAttr) attrs {
	a := attrs{origin: pa.origin, originAS: pa.originAS, originSet: pa.originSet, nextHop: pa.nextHop, mpNextHop: pa.nextHop,
		med: pa.med, localPref: pa.localPref, aggregator: pa.aggregator, community: pa.community, extComm: pa.extComm,
		originatorID: pa.originatorID, largeComm: pa.largeComm}
	if pa.asPath != "" {
		a.asPath = " " + pa.asPath
	}
	if pa.clusterList != "" {
		a.clusterList = pa.clusterList + " "
	}
	a.asCount = pathCount(pa.asPath)
	return a
}

// pathCount : AS_PATH 글자 -> 경로 길이 (segLen 과 같은 규칙 : AS 하나 1, AS_SET {..} 1, CONFED ( .. ) / [ .. ] 0)
func pathCount(s string) int {
	n, confed := 0, false
	for _, f := range strings.Fields(s) {
		switch {
		case confed:
			confed = !strings.HasSuffix(f, ")")
		case strings.HasPrefix(f, "("):
			confed = !strings.HasSuffix(f, ")")
		case strings.HasPrefix(f, "["):
		default:
			n++
		}
	}
	return n
}

// ---- 통계 (/api/stats, /metrics) ----

type streamJSON struct {
	Listen    string           `json:"listen"`
	Accepted  int64            `json:"accepted_total"`
	Closed    map[string]int64 `json:"closed_total"` // 이유 -> 수 : slow, write, consumer, allow, busy, hello, shutdown
	Consumers []streamSubJSON  `json:"consumers"`
}

type streamSubJSON struct {
	Addr         string `json:"addr"`
	Since        string `json:"since"`
	Views        string `json:"views"`
	Phase        string `json:"phase"` // snapshot | live
	SnapshotRows int64  `json:"snapshot_rows"`
	LiveRows     int64  `json:"live_rows"`
	QueuedBytes  int    `json:"queued_bytes"`
}

func (h *streamHub) statsInfo() *streamJSON {
	if h == nil {
		return nil
	}
	j := &streamJSON{Listen: h.listen, Accepted: h.accepted.Load(), Closed: map[string]int64{}, Consumers: []streamSubJSON{}}
	h.mu.Lock()
	for k, v := range h.closed {
		j.Closed[k] = v
	}
	h.mu.Unlock()
	for _, s := range *h.subs.Load() {
		x := streamSubJSON{Addr: s.addr, Since: tstr(s.since), Views: s.viewText, Phase: "snapshot",
			SnapshotRows: s.snapRows.Load(), LiveRows: s.liveRows.Load()}
		if s.live.Load() {
			x.Phase = "live"
		}
		s.mu.Lock()
		x.QueuedBytes = s.qBytes
		s.mu.Unlock()
		j.Consumers = append(j.Consumers, x)
	}
	return j
}

// ---- 판 올리기 : 실시간 소비자 연결을 새 판에 넘김 (0.5.0, 상태 형식 3~) ----

// streamHand : 상태 파일에 넣는 소비자 연결 하나 (새 판은 hello / 스냅숏 없이 다음 실시간 줄부터)
type streamHand struct {
	Fd       int
	Addr     string
	Views    string // 첫 줄의 views= 글자
	Since    time.Time
	SnapRows int64
	LiveRows int64
}

// handoff : (옛 판, 라우터가 멈춘 뒤) 실시간 소비자마다 쌓인 줄을 다 쓰고 멈추게 함. 돌려주는 것 = 멈춘 소비자 (넘길 것).
// 스냅숏 중인 소비자 / 시간 안에 못 쓴 소비자는 넘기지 않음 (exec 때 닫힘 = 다시 붙어 스냅숏부터)
func (h *streamHub) handoff(ctx context.Context) []*streamSub {
	if h == nil {
		return nil
	}
	var parked []*streamSub
	for _, s := range *h.subs.Load() {
		if !s.live.Load() {
			log.Printf("handover: stream %s : in snapshot, not passed (it reconnects)", s.addr)
			continue
		}
		reply := make(chan error, 1)
		select {
		case s.park <- reply:
		case <-s.done:
			continue
		case <-ctx.Done():
			log.Printf("handover: stream %s : writer busy, not passed (it reconnects)", s.addr)
			continue
		}
		select {
		case err := <-reply:
			if err == nil {
				parked = append(parked, s)
			}
		case <-ctx.Done(): // 쓰는 중 : 이 소비자는 넘기지 않음 (답은 버퍼 1 칸이라 쓰는 쪽이 막히지 않음)
			log.Printf("handover: stream %s : buffer not written in %s, not passed (it reconnects)", s.addr, streamParkWait)
			go func() { // 다 쓰면 (실패해 되돌리면) 다시 씀
				if err := <-reply; err == nil {
					s.resume <- struct{}{}
				}
			}()
		}
	}
	return parked
}

// resumeParked : 판 올리기 실패 = 멈춘 소비자를 다시 씀
func (h *streamHub) resumeParked(parked []*streamSub) {
	for _, s := range parked {
		select {
		case s.resume <- struct{}{}:
		case <-s.done:
		}
	}
}

// hand : 멈춘 소비자 -> 상태 파일 칸 (fd 는 부르는 쪽이 dup)
func (s *streamSub) hand(fd int) streamHand {
	return streamHand{Fd: fd, Addr: s.addr, Views: s.viewText, Since: s.since, SnapRows: s.snapRows.Load(), LiveRows: s.liveRows.Load()}
}

// adopt : (새 판) 넘겨받은 소비자 연결을 실시간 단계로 이어 감. 돌려주는 것 = 이어 받은 수
func (h *streamHub) adopt(list []streamHand) int {
	n := 0
	for _, x := range list {
		f := fileFd(x.Fd, "stream "+x.Addr)
		conn, err := net.FileConn(f)
		f.Close()
		if err != nil {
			log.Printf("handover: stream %s : %v", x.Addr, err)
			continue
		}
		views, err := parseViewList(x.Views)
		if err != nil {
			log.Printf("handover: stream %s : %v", x.Addr, err)
			conn.Close()
			continue
		}
		s := newStreamSub(h, conn, x.Addr, x.Since, views, x.Views)
		s.allDone = true
		s.live.Store(true)
		s.snapRows.Store(x.SnapRows)
		s.liveRows.Store(x.LiveRows)
		if !h.add(s) {
			conn.Close()
			continue
		}
		go s.readUntilClose(bufio.NewReaderSize(conn, 512))
		go s.run(s.liveLoop)
		n++
		log.Printf("handover: stream %s : resumed, views=%s (no new snapshot)", x.Addr, x.Views)
	}
	h.reallow() // 새 판의 stream.allow 밖이면 끊음
	return n
}
