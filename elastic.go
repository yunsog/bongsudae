// SPDX-License-Identifier: Apache-2.0

// Elasticsearch 출력 (0.5.0~, 설정 [elastic], docs/elastic.md)
//
// Kafka 로 보내는 openbmp 메시지를 그대로 받아 (producer.send -> put) 줄마다 ES 문서로 바꿔 _bulk 로 보냄.
// 문서 꼴 / 거르기 = esdoc.go, 이름 파일 / 샘플 목록 = esnames.go.
//
// 흐름 (C 로 치면 생산자 하나 + 큐 + 소비자 여럿) :
//
//	라우터 goroutine --put--> 큐 (상한 elastic.buffer MB, 넘치면 버림) --> 일꾼 goroutine N 개 : 문서로 바꿔 묶음 (5000 문서 / 5 초) -> ES _bulk
//
// 일꾼마다 자기 묶음을 만들고 직접 보냄 (한 일꾼이 보내는 동안 다른 일꾼이 만듦). 문서 순서는 ES 에서 상관없음.
// 라우터 읽기는 절대 기다리지 않음 : ES 가 느리면 큐가 차고, 찬 뒤 메시지는 버리고 셈 (es_drop).
// ES 가 429 / 5xx / 끊김이면 같은 묶음을 기다렸다 다시 보냄 (그동안 큐가 차면 버림).
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	esBatchDocs  = 5000             // 묶음 하나의 문서 수 (그 전 소비자와 같음)
	esBatchAge   = 5 * time.Second  // 덜 찼어도 이만큼 지나면 보냄
	esTimeout    = 30 * time.Second // 요청 하나의 시간 제한
	esRetryMax   = 30 * time.Second // 다시 보내기 간격의 상한 (1 초부터 두 배씩)
	esFlushWait  = 10 * time.Second // 끝낼 때 / 판 올리기 때 남은 것을 보내는 시간
	esSampleEach = 10 * time.Minute // 샘플 목록을 다시 읽는 간격
)

// esRetryFirst : 처음 다시 보내기까지 (그 뒤 두 배씩, 시험은 줄임)
var esRetryFirst = time.Second

// esH : 켜져 있으면 ES 출력 (stats_api.go / metrics.go 가 읽음). 꺼져 있으면 nil
var esH *esOut

// esItem : 큐 한 칸 = Kafka 메시지 하나 (value 는 Kafka 와 같은 slice, 읽기만)
type esItem struct {
	kind  string
	value []byte
}

// esBatch : _bulk 요청 하나. docs[i] = "{action}\n{source}\n"
type esBatch struct {
	docs [][]byte
}

type esOut struct {
	base  string // ES 주소 (끝 / 없음)
	index string // index 이름 앞부분 (bmp -> bmp-<날짜>, bmpvpn-<날짜>, bmpflowspec-<날짜>)
	auth  string // Authorization 머리 ("ApiKey ..."), 빈칸 = 없음
	hc    *http.Client

	mu     sync.Mutex
	q      []esItem
	qBytes int
	qMax   int
	wake   chan struct{}        // put -> 일꾼 (한 칸 : 깨우기만)
	now    []chan chan struct{} // flush -> 일꾼마다 하나 : 큐를 비우고 지금 묶음을 보낸 뒤 닫음

	giveUp   atomic.Int64 // 이 시각 (unix 나노초) 이 지나면 다시 보내기를 그만둠 (끝낼 때만, 0 = 없음)
	docs     atomic.Int64 // ES 가 받은 문서 (시작 뒤 모두)
	dropped  atomic.Int64 // 버린 줄 (큐가 참 / 끝낼 때 못 보냄)
	failed   atomic.Int64 // ES 가 거절한 문서 (매핑 오류 등)
	badtime  atomic.Int64 // BMP 시각이 이상해 지금 시각을 쓴 문서
	retries  atomic.Int64 // 다시 보낸 요청
	lastOK   atomic.Int64 // 마지막으로 보내기에 성공한 시각
	lastFail atomic.Int64

	filter atomic.Pointer[esFilter]        // 거르기 (reload)
	names  atomic.Pointer[esNames]         // IP -> 이름 (reload, 파일이 바뀌면)
	sample atomic.Pointer[map[string]bool] // 1 % 만 남길 프리픽스 (ES 에서 10 분마다)

	minute esMinute // logStat 이 앞 분과 빼서 1 분 값을 냄
}

// esMinute : 앞 분 끝의 누적 값
type esMinute struct{ docs, dropped, failed int64 }

var esErrs = &errLog{count: map[string]int{}} // ES 오류 기록 (같은 글자는 1 분에 한 줄)

// esConf : newES 에 주는 값 (옵션 -elastic-*)
type esConf struct {
	url, keyFile, caFile, index string
	insecure                    bool
	bufMB, workers              int
	sampleIndex                 string
}

// newES : 설정 확인 (key / ca 파일) 후 goroutine 시작
func newES(ctx context.Context, cf esConf) (*esOut, error) {
	h, err := esHTTP(cf)
	if err != nil {
		return nil, err
	}
	e := &esOut{base: strings.TrimRight(cf.url, "/"), index: cf.index, qMax: cf.bufMB << 20,
		wake: make(chan struct{}, 1), auth: h.auth, hc: h.hc}
	e.filter.Store(&esFilter{})
	e.names.Store(&esNames{})
	empty := map[string]bool{}
	e.sample.Store(&empty)
	for i := 0; i < cf.workers; i++ {
		ch := make(chan chan struct{})
		e.now = append(e.now, ch)
		go e.worker(ch)
	}
	if cf.sampleIndex != "" {
		go e.sampleLoop(ctx, cf.sampleIndex)
	}
	return e, nil
}

// esConn : 주소 확인 + 인증 머리 + HTTP 클라이언트 (checkESOpts 와 newES 가 함께 씀)
type esConn struct {
	auth string
	hc   *http.Client
}

func esHTTP(cf esConf) (*esConn, error) {
	u, err := url.Parse(cf.url)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("-elastic %q : http(s)://host:port", cf.url)
	}
	c := &esConn{}
	if cf.keyFile != "" {
		b, err := os.ReadFile(cf.keyFile)
		if err != nil {
			return nil, fmt.Errorf("-elastic-key : %w", err)
		}
		k := strings.TrimSpace(string(b))
		if k == "" || strings.ContainsAny(k, " \t\r\n") {
			return nil, fmt.Errorf("-elastic-key %s : want one line (the encoded API key)", cf.keyFile)
		}
		c.auth = "ApiKey " + k
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = cf.workers + 1
	if cf.caFile != "" || cf.insecure {
		tc := &tls.Config{InsecureSkipVerify: cf.insecure}
		if cf.caFile != "" {
			pem, err := os.ReadFile(cf.caFile)
			if err != nil {
				return nil, fmt.Errorf("-elastic-ca : %w", err)
			}
			tc.RootCAs = x509.NewCertPool()
			if !tc.RootCAs.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("-elastic-ca %s : no PEM certificate", cf.caFile)
			}
		}
		tr.TLSClientConfig = tc
	}
	c.hc = &http.Client{Transport: tr, Timeout: esTimeout}
	return c, nil
}

// ---- 큐 (라우터 goroutine 쪽) ----

// esKindOK : ES 로 보내는 메시지 종류 (그 전 소비자가 읽던 토픽과 같음). unicast_prefix 는 규칙이 기본 토픽으로 보내는 것만
func esKindOK(m *outMsg) bool {
	switch m.kind {
	case kindPeer, kindRouter, kindL3VPN, kindFlowSpec:
		return true
	case kindPrefix:
		for _, t := range m.topics {
			if t == kindPrefix {
				return true
			}
		}
	}
	return false
}

// put : 메시지들을 큐에 (막히지 않음). 큐가 차면 그 메시지는 버리고 줄 수를 셈
func (e *esOut) put(msgs []outMsg) {
	if e == nil || len(msgs) == 0 {
		return
	}
	added := false
	e.mu.Lock()
	for i := range msgs {
		m := &msgs[i]
		if !esKindOK(m) {
			continue
		}
		if e.qBytes+len(m.value) > e.qMax {
			e.dropped.Add(int64(max(m.rows, 1)))
			continue
		}
		e.q = append(e.q, esItem{kind: m.kind, value: m.value})
		e.qBytes += len(m.value)
		added = true
	}
	e.mu.Unlock()
	if added {
		select {
		case e.wake <- struct{}{}:
		default:
		}
	}
}

// esTakeMax : 일꾼이 한 번에 꺼내는 메시지 수 (나머지는 다른 일꾼이 함께)
const esTakeMax = 256

// take : 앞에서 esTakeMax 개까지 꺼냄. 더 남았으면 다른 일꾼을 깨움
func (e *esOut) take() []esItem {
	e.mu.Lock()
	n := min(len(e.q), esTakeMax)
	q := e.q[:n:n]
	e.q = e.q[n:]
	for _, it := range q {
		e.qBytes -= len(it.value)
	}
	more := len(e.q) > 0
	if !more {
		e.q = nil // 뒤 배열을 놓아 줌
	}
	e.mu.Unlock()
	if more {
		select {
		case e.wake <- struct{}{}:
		default:
		}
	}
	return q
}

// bufBytes : 지금 큐 크기 (/metrics)
func (e *esOut) bufBytes() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.qBytes
}

// ---- 일꾼 (goroutine N 개) ----

// worker : 큐 -> 문서 -> 묶음 -> 보내기. 묶음이 차거나 5 초 지나면 보냄. 보내는 동안 큐는 다른 일꾼이 비움 (모두 바쁘면 큐가 참)
func (e *esOut) worker(flushReq chan chan struct{}) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	b := &esBatch{}
	since := time.Now()
	ship := func() {
		if len(b.docs) > 0 {
			e.send(b)
		}
		b, since = &esBatch{}, time.Now()
	}
	for {
		var done chan struct{} // flush 가 기다리는 중이면 다 보낸 뒤 닫음
		select {
		case <-e.wake:
		case <-tick.C:
		case done = <-flushReq:
		}
		for {
			items := e.take()
			if len(items) == 0 {
				break
			}
			now := time.Now()
			for _, it := range items {
				e.appendDocs(b, it.kind, it.value, now)
				if len(b.docs) >= esBatchDocs {
					ship()
				}
			}
		}
		if done != nil || time.Since(since) >= esBatchAge {
			ship()
		}
		if done != nil {
			close(done)
		}
	}
}

// send : 묶음 하나를 다 보낼 때까지 (429 문서 / 요청 실패는 다시). 끝낼 때 시간이 지나면 남은 것을 버림
func (e *esOut) send(b *esBatch) {
	wait := esRetryFirst
	for len(b.docs) > 0 {
		again, err := e.post(b)
		if err == nil && len(again) == 0 {
			e.lastOK.Store(time.Now().UnixNano())
			return
		}
		if err != nil {
			e.lastFail.Store(time.Now().UnixNano())
			esErrs.add(fmt.Sprintf("elastic bulk : %v (retrying)", err))
		} else {
			b.docs = again // 429 받은 문서만 다시
		}
		if g := e.giveUp.Load(); g != 0 && time.Now().UnixNano() > g {
			e.dropped.Add(int64(len(b.docs)))
			return
		}
		e.retries.Add(1)
		time.Sleep(wait)
		wait = min(wait*2, esRetryMax)
	}
}

// esBulkResp : _bulk 응답 중 쓰는 것 (filter_path 로 줄임)
type esBulkResp struct {
	Errors bool `json:"errors"`
	Items  []map[string]struct {
		Status int             `json:"status"`
		Error  json.RawMessage `json:"error"`
	} `json:"items"`
}

// esRetryable : 다시 보내면 될 HTTP 상태 (너무 많음 / 서버 오류)
func esRetryable(code int) bool {
	return code == http.StatusTooManyRequests || code >= 500
}

// post : _bulk 한 번. 돌려주는 것 = 다시 보낼 문서 (429), 요청 전체가 실패해 다시 보낼 것이면 err
// 다시 보내도 안 될 오류 (4xx, 문서 매핑 오류) 는 failed 로 세고 기록만 (그 전 소비자와 같음)
func (e *esOut) post(b *esBatch) ([][]byte, error) {
	body := bytes.Join(b.docs, nil)
	req, err := http.NewRequest(http.MethodPost, e.base+"/_bulk?filter_path=errors,items.*.status,items.*.error", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	if e.auth != "" {
		req.Header.Set("Authorization", e.auth)
	}
	resp, err := e.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if esRetryable(resp.StatusCode) {
		return nil, fmt.Errorf("HTTP %d %s", resp.StatusCode, firstLine(raw))
	}
	if resp.StatusCode != http.StatusOK {
		e.failed.Add(int64(len(b.docs)))
		e.lastFail.Store(time.Now().UnixNano())
		esErrs.add(fmt.Sprintf("elastic bulk : HTTP %d %s (%d docs dropped)", resp.StatusCode, firstLine(raw), len(b.docs)))
		return nil, nil
	}
	var r esBulkResp
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, fmt.Errorf("bad response : %v", err)
	}
	ok := int64(len(b.docs))
	if !r.Errors {
		e.docs.Add(ok)
		return nil, nil
	}
	if len(r.Items) != len(b.docs) {
		return nil, errors.New("bad response : item count")
	}
	var again [][]byte
	bad := 0
	for i, it := range r.Items {
		for _, x := range it { // 한 칸짜리 map ({"index": {...}})
			switch {
			case x.Status < 300:
			case x.Status == http.StatusTooManyRequests:
				again = append(again, b.docs[i])
				ok--
			default:
				if bad == 0 {
					esErrs.add(fmt.Sprintf("elastic doc : status %d %s", x.Status, firstLine(x.Error)))
				}
				bad++
				ok--
			}
		}
	}
	e.docs.Add(ok)
	e.failed.Add(int64(bad))
	return again, nil
}

// firstLine : 오류 응답을 기록에 (앞 200 바이트, 한 줄)
func firstLine(b []byte) string {
	s := strings.ReplaceAll(strings.TrimSpace(string(b)), "\n", " ")
	if len(s) > 200 {
		s = s[:200]
	}
	return s
}

// ---- 끝낼 때 ----

// flush : 일꾼마다 큐를 비우고 묶음을 보낼 때까지 기다림 (ctx 시간까지). 남은 것은 버리고 셈. 끝 (SIGTERM) / 판 올리기 (exec 전) 에서
func (e *esOut) flush(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if d, ok := ctx.Deadline(); ok {
		e.giveUp.Store(d.UnixNano())
		defer e.giveUp.Store(0) // 판 올리기가 실패해 되돌릴 때는 다시 계속 보냄
	}
	dones := make([]chan struct{}, len(e.now))
	for i := range dones {
		dones[i] = make(chan struct{})
		select {
		case e.now[i] <- dones[i]:
		case <-ctx.Done():
			return e.lost()
		}
	}
	for _, d := range dones {
		select {
		case <-d:
		case <-ctx.Done():
			return e.lost()
		}
	}
	return nil
}

// lost : flush 시간이 지남 = 아직 큐에 남은 크기를 기록
func (e *esOut) lost() error {
	return fmt.Errorf("elastic flush timeout : %d bytes queued, and batches being sent, are lost", e.bufBytes())
}

// ---- 1 분 통계 ----

// minuteCounts : 지난 1 분의 문서 / 버림 / 거절 (logStat 이 1 분에 한 번)
func (e *esOut) minuteCounts() (docs, dropped, failed int64) {
	d, dr, f := e.docs.Load(), e.dropped.Load(), e.failed.Load()
	docs, dropped, failed = d-e.minute.docs, dr-e.minute.dropped, f-e.minute.failed
	e.minute = esMinute{d, dr, f}
	esErrs.flush()
	return
}

// esJSON : GET /api/stats 의 elastic
type esJSON struct {
	Index       string `json:"index"`
	DocsTotal   int64  `json:"docs_total"`
	Dropped     int64  `json:"dropped_total"`
	Failed      int64  `json:"failed_total"`
	BadTime     int64  `json:"badtime_total"`
	Retries     int64  `json:"retries_total"`
	BufferBytes int    `json:"buffer_bytes"`
	Names       int    `json:"names"`
	Sample      int    `json:"sample_prefixes"`
	LastOK      string `json:"last_ok,omitempty"`
	LastFail    string `json:"last_fail,omitempty"`
}

func (e *esOut) statsInfo() *esJSON {
	if e == nil {
		return nil
	}
	return &esJSON{Index: e.index, DocsTotal: e.docs.Load(), Dropped: e.dropped.Load(), Failed: e.failed.Load(),
		BadTime: e.badtime.Load(), Retries: e.retries.Load(), BufferBytes: e.bufBytes(),
		Names: len(e.names.Load().m), Sample: len(*e.sample.Load()),
		LastOK: unixStr(e.lastOK.Load()), LastFail: unixStr(e.lastFail.Load())}
}

// ---- 옵션 (main.go 가 부름) ----

// checkESOpts : -elastic-* 검사 (시작 때, -t). 판 올리기는 새 실행 파일을 -t 로 먼저 부르므로
// 여기서 key / CA 파일까지 읽어 봄 = 틀린 설정으로는 넘기지 않음 (지금 판이 그대로 돎)
func checkESOpts() error {
	if _, err := esFilterFromOpts(); err != nil { // 꺼져 있어도 (켜는 날 틀리지 않게)
		return err
	}
	if *optES == "" {
		return nil
	}
	if _, err := esHTTP(esConf{url: *optES, keyFile: *optESKey, caFile: *optESCA, insecure: *optESInsec, workers: *optESWorkers}); err != nil {
		return err
	}
	if *optFormat != "openbmp" {
		return errors.New("-elastic needs -format openbmp")
	}
	if *optESBuf < 1 || *optESBuf > 65536 {
		return fmt.Errorf("-elastic-buffer %d : 1 to 65536 (MB)", *optESBuf)
	}
	if *optESWorkers < 1 || *optESWorkers > 64 {
		return fmt.Errorf("-elastic-workers %d : 1 to 64", *optESWorkers)
	}
	if *optESIndex == "" || strings.ToLower(*optESIndex) != *optESIndex || strings.ContainsAny(*optESIndex, ` "*,/\<>|?#`) {
		return fmt.Errorf("-elastic-index %q : lower case name", *optESIndex)
	}
	if *optESNames != "" {
		if _, err := readNames(*optESNames); err != nil {
			return fmt.Errorf("-elastic-names : %w", err)
		}
	}
	return nil
}

// esFilterFromOpts : 지금 옵션 값으로 거르기를 만듦 (시작, reload)
func esFilterFromOpts() (*esFilter, error) {
	f := &esFilter{keep: *optESKeep, mode: *optESIBGPMode}
	var err error
	if f.localAS, err = asSet(*optESLocalAS); err != nil {
		return nil, err
	}
	if err := checkIBGPMode(f.mode); err != nil {
		return nil, err
	}
	if f.routers, err = addrSet(*optESIBGP); err != nil {
		return nil, fmt.Errorf("-elastic-ibgp-routers : %w", err)
	}
	if f.skipBetween, err = addrSet(*optESSkip); err != nil {
		return nil, fmt.Errorf("-elastic-ibgp-skip-between : %w", err)
	}
	if err := checkKeep(*optESKeep); err != nil {
		return nil, err
	}
	return f, nil
}

// asSet : "64500, 64501" -> AS 집합 (10 진 글자 : 줄의 peer AS 칸과 비교)
func asSet(s string) (map[string]bool, error) {
	m := map[string]bool{}
	for _, x := range strings.Split(s, ",") {
		if x = strings.TrimSpace(x); x == "" {
			continue
		}
		n, err := strconv.ParseUint(x, 10, 32)
		if err != nil || n == 0 {
			return nil, fmt.Errorf("-elastic-local-as %q : AS numbers (comma separated)", s)
		}
		m[strconv.FormatUint(n, 10)] = true
	}
	return m, nil
}

func checkIBGPMode(v string) error {
	switch v {
	case "all", "none", "routers":
		return nil
	}
	return fmt.Errorf("-elastic-ibgp %q : all, none or routers", v)
}

func checkKeep(v float64) error {
	if v < 0 || v > 1 {
		return fmt.Errorf("-elastic-sample-keep %v : 0 to 1", v)
	}
	return nil
}

// addrSet : "a,b,c" (주소) -> 정규형 주소 집합 (줄의 주소 글자와 비교하므로 netip 글자로)
func addrSet(s string) (map[string]bool, error) {
	m := map[string]bool{}
	for _, x := range strings.Split(s, ",") {
		if x = strings.TrimSpace(x); x == "" {
			continue
		}
		a, err := netip.ParseAddr(x)
		if err != nil {
			return nil, fmt.Errorf("%q : not an address", x)
		}
		m[a.String()] = true
	}
	return m, nil
}

// startES : -elastic 이 있으면 켬 (tcp / kafka 입력)
func startES(ctx context.Context, out *producer) error {
	if *optES == "" {
		return nil
	}
	e, err := newES(ctx, esConf{url: *optES, keyFile: *optESKey, caFile: *optESCA, index: *optESIndex, insecure: *optESInsec,
		bufMB: *optESBuf, workers: *optESWorkers, sampleIndex: *optESSample})
	if err != nil {
		return err
	}
	f, err := esFilterFromOpts()
	if err != nil {
		return err
	}
	e.filter.Store(f)
	if err := e.setNames(*optESNames); err != nil {
		return fmt.Errorf("-elastic-names : %w", err)
	}
	go e.namesLoop(ctx)
	out.es, esH = e, e
	log.Printf("elastic -> %s index %s-* (buffer %d MB, workers %d, local_as %q, ibgp %s (routers %d, skip between %d), sample %q keep %v)",
		e.base, e.index, *optESBuf, *optESWorkers, *optESLocalAS, f.mode, len(f.routers), len(f.skipBetween), *optESSample, f.keep)
	if len(f.localAS) == 0 && f.mode != "all" {
		log.Printf("elastic : ibgp = %s has no effect without local_as (every row is stored)", f.mode)
	}
	return nil
}

// addESHooks : reload 로 바로 바뀌는 elastic 설정 (거르기 / 샘플 비율 / 이름 파일). 연결 / 크기는 재시작
func addESHooks() {
	refilter := func(string) string {
		if esH == nil {
			return "elastic off"
		}
		f, err := esFilterFromOpts()
		if err != nil { // check 를 지났으면 없어야 함
			return err.Error()
		}
		esH.filter.Store(f)
		return ""
	}
	addrs := func(v string) error { _, err := addrSet(v); return err }
	confHooks["elastic-local-as"] = confHook{check: func(v string) error { _, err := asSet(v); return err }, apply: refilter}
	confHooks["elastic-ibgp"] = confHook{check: checkIBGPMode, apply: refilter}
	confHooks["elastic-ibgp-routers"] = confHook{check: addrs, apply: refilter}
	confHooks["elastic-ibgp-skip-between"] = confHook{check: addrs, apply: refilter}
	confHooks["elastic-sample-keep"] = confHook{
		check: func(v string) error {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return err
			}
			return checkKeep(f)
		},
		apply: refilter,
	}
	confHooks["elastic-names"] = confHook{
		check: func(v string) error {
			if v == "" {
				return nil
			}
			_, err := readNames(v)
			return err
		},
		apply: func(v string) string {
			if esH == nil {
				return "elastic off"
			}
			if err := esH.setNames(v); err != nil {
				return err.Error()
			}
			return fmt.Sprintf("%d names", len(esH.names.Load().m))
		},
	}
}

// esMinuteJSON : GET /api/stats 의 minutes[].elastic (그 1 분)
type esMinuteJSON struct {
	Docs    int64 `json:"docs"`
	Dropped int64 `json:"dropped"`
	Failed  int64 `json:"failed"`
}
