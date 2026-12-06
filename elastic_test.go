// SPDX-License-Identifier: Apache-2.0

// Elasticsearch 출력 시험 (elastic.go, esdoc.go, esnames.go)
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// testES : 보내는 goroutine 없이 문서만 만드는 esOut
func testES() *esOut {
	e := &esOut{index: "bmp", qMax: 1 << 20}
	e.filter.Store(&esFilter{keep: 0.01})
	e.names.Store(&esNames{})
	empty := map[string]bool{}
	e.sample.Store(&empty)
	return e
}

// tsvLine : 칸 번호 -> 값 (없는 칸은 빈칸) 으로 n 칸 줄
func tsvLine(n int, v map[int]string) string {
	f := make([]string, n)
	for i, s := range v {
		f[i] = s
	}
	return strings.Join(f, "\t")
}

// oneDoc : 줄 하나 -> (index, 문서 JSON). 버리면 ""
func oneDoc(t *testing.T, e *esOut, kind, line string, now time.Time) (string, string) {
	t.Helper()
	b := &esBatch{}
	e.appendDocs(b, kind, []byte("V: 1.7\nT: x\n\n"+line+"\n"), now)
	if len(b.docs) == 0 {
		return "", ""
	}
	if len(b.docs) != 1 {
		t.Fatalf("%d docs", len(b.docs))
	}
	act, doc, _ := strings.Cut(string(b.docs[0]), "\n")
	var a struct {
		Index struct {
			Index string `json:"_index"`
		} `json:"index"`
	}
	if err := json.Unmarshal([]byte(act), &a); err != nil {
		t.Fatalf("action %q : %v", act, err)
	}
	doc = strings.TrimSuffix(doc, "\n")
	if !json.Valid([]byte(doc)) {
		t.Fatalf("bad JSON %q", doc)
	}
	return a.Index.Index, doc
}

var esNow = time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC)

const esTS = "2026-11-28 00:59:58.123456"

func TestESDocs(t *testing.T) {
	e := testES()
	e.names.Store(&esNames{m: map[string]string{"192.0.2.1": "r1", "2001:db8::7": "p6"}})
	e.filter.Store(&esFilter{localAS: map[string]bool{"64500": true}, mode: "routers", routers: map[string]bool{"192.0.2.1": true}, keep: 0.01})
	prefixAdd := tsvLine(32, map[int]string{0: "add", 1: "5", 4: "192.0.2.1", 7: "198.51.100.7", 8: "64500", 9: esTS, 10: "203.0.113.0", 11: "24",
		12: "1", 13: "igp", 14: " 64500 64501", 15: "2", 16: "64501", 17: "2001:db8:0:0::7", 18: "10", 19: "100", 21: "64500:1", 22: "rt=64500:2",
		23: "192.0.2.9", 26: "192.0.2.1", 29: "1", 30: "0", 31: "64500:1:2"})
	peerDown := tsvLine(27, map[int]string{0: "down", 6: "192.0.2.2", 7: esTS, 8: "64501", 9: "198.51.100.7", 21: "1", 22: "6", 23: "2", 24: "admin shutdown", 26: "1"})
	vpnAdd := tsvLine(34, map[int]string{0: "add", 4: "192.0.2.2", 7: "198.51.100.7", 8: "64501", 9: esTS, 10: "203.0.113.0", 11: "25", 12: "1",
		13: "incomplete", 14: " 64501 ", 15: "1", 16: "64501", 17: "198.51.100.7", 18: "", 19: "200", 27: "3", 28: "16", 29: "0", 30: "1", 31: "64500:10", 32: "0"})
	flowAdd := tsvLine(43, map[int]string{0: "add", 4: "192.0.2.2", 7: "198.51.100.7", 8: "64501", 9: esTS, 10: "1", 12: "dst 203.0.113.1/32 proto =6",
		13: "203.0.113.1/32", 15: "=6", 26: "0", 27: "terminal", 30: "igp", 31: " 64501", 32: "1", 33: "64501", 34: "", 36: "100", 40: "0", 41: "1", 42: "1"})
	cases := []struct {
		kind, line, index, want string
	}{
		{kindPrefix, prefixAdd, "bmp-2026-11-28", `{"action":"add","router":"r1","peer_ip":"198.51.100.7","peer_asn":64500,"timestamp":"2026-11-28T00:59:58.123+00:00","@timestamp":"2026-11-28T00:59:58.123+00:00","prefix":"203.0.113.0/24","is_ipv4":true,"origin":"igp","as_path":" 64500 64501","as_path_count":2,"origin_as":"64501","next_hop":"p6","med":10,"community_list":"64500:1","ext_community_list":"rt=64500:2","is_pre_policy":true,"is_adj_in":false,"large_community_list":"64500:1:2","local_pref":100,"cluster_list":"192.0.2.9","originator_id":"r1"}`},
		{kindPrefix, tsvLine(31, map[int]string{0: "del", 4: "192.0.2.2", 7: "198.51.100.7", 8: "64501", 9: esTS, 10: "2001:db8:1::", 11: "48", 12: "0", 29: "0", 30: "1"}),
			"bmp-2026-11-28", `{"action":"del","router":"192.0.2.2","peer_ip":"198.51.100.7","peer_asn":64501,"timestamp":"2026-11-28T00:59:58.123+00:00","@timestamp":"2026-11-28T00:59:58.123+00:00","prefix":"2001:db8:1::/48","is_ipv4":false,"is_pre_policy":false,"is_adj_in":true}`},
		{kindPrefix, strings.Replace(prefixAdd, "192.0.2.1", "192.0.2.2", 1), "", ""}, // 자기 AS peer, ibgp 라우터 아님 = 버림
		{kindPeer, peerDown, "bmp-2026-11-28", `{"action":"peer_down","router":"192.0.2.2","peer_ip":"198.51.100.7","peer_asn":64501,"timestamp":"2026-11-28T00:59:58.123+00:00","@timestamp":"2026-11-28T00:59:58.123+00:00","is_pre_policy":true,"reason":"admin shutdown (bmp 1, bgp 6/2)"}`},
		{kindRouter, tsvLine(12, map[int]string{0: "term", 4: "192.0.2.1", 6: "0", 7: "session closed", 10: esTS}),
			"bmp-2026-11-28", `{"action":"router_term","router":"r1","timestamp":"2026-11-28T00:59:58.123+00:00","@timestamp":"2026-11-28T00:59:58.123+00:00","reason":"session closed (term 0)"}`},
		{kindL3VPN, vpnAdd, "bmpvpn-2026-11-28", `{"action":"add","router":"192.0.2.2","peer_ip":"198.51.100.7","peer_asn":64501,"timestamp":"2026-11-28T00:59:58.123+00:00","@timestamp":"2026-11-28T00:59:58.123+00:00","family":"vpnv4","rd":"64500:10","rd_type":0,"prefix":"203.0.113.0/25","is_ipv4":true,"path_id":3,"is_pre_policy":false,"is_adj_in":true,"labels":"16","origin":"incomplete","as_path":"64501","as_path_count":1,"origin_as":"64501","next_hop":"198.51.100.7","med":0,"local_pref":200,"community_list":"","ext_community_list":"","cluster_list":"","originator_id":"","large_community_list":""}`},
		{kindFlowSpec, flowAdd, "bmpflowspec-2026-11-28", `{"action":"add","router":"192.0.2.2","peer_ip":"198.51.100.7","peer_asn":64501,"timestamp":"2026-11-28T00:59:58.123+00:00","@timestamp":"2026-11-28T00:59:58.123+00:00","family":"ipv4-flowspec","is_ipv4":true,"rule":"dst 203.0.113.1/32 proto =6","path_id":0,"is_pre_policy":true,"is_adj_in":true,"dst_prefix":"203.0.113.1/32","protocol":"=6","traffic_rate":0.0,"traffic_action":"terminal","origin":"igp","as_path":"64501","as_path_count":1,"origin_as":"64501","next_hop":"","med":0,"local_pref":100,"community_list":"","ext_community_list":"","large_community_list":""}`},
		{kindPrefix, strings.Replace(prefixAdd, "\t64500\t", "\tx\t", 1), "", ""}, // AS 를 못 읽음 = 버림
	}
	for i, c := range cases {
		idx, doc := oneDoc(t, e, c.kind, c.line, esNow)
		if idx != c.index || doc != c.want {
			t.Errorf("case %d %s :\n got  %s %s\n want %s %s", i, c.kind, idx, doc, c.index, c.want)
		}
	}
}

func TestESFilterSkip(t *testing.T) {
	local := map[string]bool{"64500": true, "64502": true}
	routers := map[string]bool{"192.0.2.1": true, "192.0.2.2": true}
	between := map[string]bool{"192.0.2.2": true, "2001:db8::2": true}
	cases := []struct {
		mode, router, peer, asn string
		skip                    bool
	}{
		{"all", "192.0.2.9", "198.51.100.1", "64500", false},     // all : iBGP 도 저장
		{"all", "192.0.2.2", "2001:db8::2", "64500", true},       // all 이어도 skip_between 끼리는 버림
		{"none", "192.0.2.1", "198.51.100.1", "64500", true},     // none : iBGP 버림
		{"none", "192.0.2.1", "198.51.100.1", "64501", false},    // eBGP 는 늘 저장
		{"none", "192.0.2.1", "198.51.100.1", "64502", true},     // local_as 여럿
		{"none", "192.0.2.1", "0.0.0.0", "64500", false},         // Loc-RIB 는 iBGP 아님
		{"none", "192.0.2.1", "::", "64500", false},              // Loc-RIB (IPv6 꼴)
		{"routers", "192.0.2.9", "198.51.100.1", "64500", true},  // 목록 밖 라우터의 iBGP
		{"routers", "192.0.2.1", "198.51.100.1", "64500", false}, // 목록 안
		{"routers", "192.0.2.2", "2001:db8::2", "64500", true},   // 목록 안이어도 skip_between 끼리
		{"routers", "192.0.2.1", "2001:db8::2", "64500", false},  // 라우터가 skip_between 밖
		{"routers", "192.0.2.9", "198.51.100.1", "64501", false}, // eBGP
	}
	for _, c := range cases {
		f := &esFilter{localAS: local, mode: c.mode, routers: routers, skipBetween: between}
		if got := f.skip(c.router, c.peer, c.asn); got != c.skip {
			t.Errorf("%+v : got %v", c, got)
		}
	}
	if (&esFilter{mode: "none"}).skip("192.0.2.1", "198.51.100.1", "64500") { // local_as 가 없으면 iBGP 를 가리지 않음
		t.Error("no local_as : skips")
	}
}

func TestESTime(t *testing.T) {
	cases := []struct {
		ts   string
		want string
		ok   bool
	}{
		{"2026-11-28 00:59:58.123999", "2026-11-28T00:59:58.123+00:00", true}, // 밀리초는 버림 (반올림 아님)
		{"2026-11-28 00:59:58", "2026-11-28T00:59:58.000+00:00", true},
		{"2026-11-27 18:00:00.000000", "2026-11-28T01:00:00.000+00:00", false}, // 7 시간 전
		{"2026-11-28 01:06:00.000000", "2026-11-28T01:00:00.000+00:00", false}, // 6 분 뒤
		{"bad", "2026-11-28T01:00:00.000+00:00", false},
	}
	for _, c := range cases {
		got, ok := esTime(c.ts, esNow)
		if got != c.want || ok != c.ok {
			t.Errorf("%q : got %s %v, want %s %v", c.ts, got, ok, c.want, c.ok)
		}
	}
	for v, want := range map[float64]string{0: "0.0", 1250000: "1250000.0", 1.5: "1.5", 1e20: "1e+20"} {
		if got := string(appendPyFloat(nil, v)); got != want {
			t.Errorf("float %v : %s, want %s", v, got, want)
		}
	}
}

func TestESSample(t *testing.T) {
	e := testES()
	s := map[string]bool{"203.0.113.0/24": true}
	e.sample.Store(&s)
	line := tsvLine(32, map[int]string{0: "del", 4: "192.0.2.2", 7: "198.51.100.7", 8: "64501", 9: esTS, 10: "203.0.113.0", 11: "24", 12: "1", 29: "0", 30: "1"})
	n := 0
	for i := 0; i < 2000; i++ {
		if idx, _ := oneDoc(t, e, kindPrefix, line, esNow); idx != "" {
			n++
		}
	}
	if n < 5 || n > 60 { // 1 % = 20 안팎
		t.Errorf("sampled %d of 2000 (keep 1 %%)", n)
	}
}

func TestESNamesFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "names.tsv")
	os.WriteFile(p, []byte("# comment\n192.0.2.1\tr1\n2001:DB8::1\tr1-v6\n192.0.2.1\tr1-new\n\n"), 0644)
	n, err := readNames(p)
	if err != nil {
		t.Fatal(err)
	}
	for ip, want := range map[string]string{"192.0.2.1": "r1-new", "2001:db8::1": "r1-v6", "2001:db8:0::1": "r1-v6", "192.0.2.3": "192.0.2.3", "": ""} {
		if got := n.lookup(ip); got != want {
			t.Errorf("%q : %q, want %q", ip, got, want)
		}
	}
	os.WriteFile(p, []byte("192.0.2.1 r1\n"), 0644)
	if _, err := readNames(p); err == nil {
		t.Error("no tab : want error")
	}
}

func TestESKindOK(t *testing.T) {
	cases := []struct {
		m  outMsg
		ok bool
	}{
		{outMsg{kind: kindPrefix, topics: []string{kindPrefix}}, true},
		{outMsg{kind: kindPrefix, topics: []string{"unicast_prefix_lab"}}, false}, // 규칙으로 다른 토픽만
		{outMsg{kind: kindPeer}, true},
		{outMsg{kind: kindLabeled}, false},
	}
	for _, c := range cases {
		if esKindOK(&c.m) != c.ok {
			t.Errorf("%s %v : want %v", c.m.kind, c.m.topics, c.ok)
		}
	}
}

func TestESBufferFull(t *testing.T) {
	e := testES()
	e.qMax = 100
	e.wake = make(chan struct{}, 1)
	msg := outMsg{kind: kindPeer, value: make([]byte, 60), rows: 1}
	e.put([]outMsg{msg, msg, msg})
	if e.bufBytes() != 60 || e.dropped.Load() != 2 {
		t.Errorf("buffer %d dropped %d, want 60 / 2", e.bufBytes(), e.dropped.Load())
	}
}

// TestESBulk : 가짜 ES. 첫 요청은 503, 둘째는 문서 하나 429 + 하나 400, 셋째 (429 문서만) 는 성공
func TestESBulk(t *testing.T) {
	var calls atomic.Int32
	var lastBody atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		lastBody.Store(string(body))
		if r.Header.Get("Authorization") != "ApiKey k1" || r.Header.Get("Content-Type") != "application/x-ndjson" {
			w.WriteHeader(401)
			return
		}
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(503)
		case 2:
			fmt.Fprint(w, `{"errors":true,"items":[{"index":{"status":201}},{"index":{"status":429,"error":{"type":"es_rejected_execution_exception"}}},{"index":{"status":400,"error":{"type":"mapper_parsing_exception"}}}]}`)
		default:
			fmt.Fprint(w, `{"errors":false}`)
		}
	}))
	defer srv.Close()
	esRetryFirst = 10 * time.Millisecond
	defer func() { esRetryFirst = time.Second }()
	key := filepath.Join(t.TempDir(), "key")
	os.WriteFile(key, []byte("k1\n"), 0600)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e, err := newES(ctx, esConf{url: srv.URL, keyFile: key, index: "test-bmp", bufMB: 1, workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	e.send(&esBatch{docs: [][]byte{[]byte("a\nA\n"), []byte("b\nB\n"), []byte("c\nC\n")}})
	if calls.Load() != 3 || e.docs.Load() != 2 || e.failed.Load() != 1 || e.retries.Load() != 2 {
		t.Errorf("calls %d docs %d failed %d retries %d, want 3 2 1 2", calls.Load(), e.docs.Load(), e.failed.Load(), e.retries.Load())
	}
	if b := lastBody.Load(); b != "b\nB\n" {
		t.Errorf("retry body %q", b)
	}
}

// TestESFlush : put -> flush 가 묶음을 다 보내고 돌아옴
func TestESFlush(t *testing.T) {
	var got atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got.Add(int64(strings.Count(string(body), "\n") / 2))
		fmt.Fprint(w, `{"errors":false}`)
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e, err := newES(ctx, esConf{url: srv.URL, index: "test-bmp", bufMB: 1, workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	line := tsvLine(12, map[int]string{0: "init", 4: "192.0.2.1", 10: esTS})
	e.put([]outMsg{{kind: kindRouter, value: []byte("V: 1.7\n\n" + line + "\n" + line + "\n"), rows: 2}})
	fctx, fcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer fcancel()
	if err := e.flush(fctx); err != nil {
		t.Fatal(err)
	}
	if got.Load() != 2 || e.docs.Load() != 2 {
		t.Errorf("server got %d, docs %d, want 2", got.Load(), e.docs.Load())
	}
}

// TestESDocDump : 실제 덤프 (kafka_dump / -input file -out 꼴) 로 문서를 만들어 파일로 (그 전 소비자와 비교할 때만).
// BSD_ES_DUMPS = 폴더 (<이름>.<종류>.dump), BSD_ES_OUT = 출력 NDJSON, BSD_ES_NOW (RFC 3339) = 시각 검사의 "지금",
// BSD_ES_LOCAL_AS / BSD_ES_IBGP (all|none|routers) / BSD_ES_ROUTERS / BSD_ES_SKIP = 거르기, BSD_ES_NAMES = 이름 파일
func TestESDocDump(t *testing.T) {
	dir := os.Getenv("BSD_ES_DUMPS")
	if dir == "" {
		t.Skip("BSD_ES_DUMPS not set")
	}
	now, err := time.Parse(time.RFC3339, os.Getenv("BSD_ES_NOW"))
	if err != nil {
		t.Fatal(err)
	}
	e := testES()
	f := &esFilter{mode: os.Getenv("BSD_ES_IBGP")}
	if f.localAS, err = asSet(os.Getenv("BSD_ES_LOCAL_AS")); err != nil {
		t.Fatal(err)
	}
	if f.routers, err = addrSet(os.Getenv("BSD_ES_ROUTERS")); err != nil {
		t.Fatal(err)
	}
	if f.skipBetween, err = addrSet(os.Getenv("BSD_ES_SKIP")); err != nil {
		t.Fatal(err)
	}
	e.filter.Store(f)
	if p := os.Getenv("BSD_ES_NAMES"); p != "" {
		if err := e.setNames(p); err != nil {
			t.Fatal(err)
		}
	}
	out, err := os.Create(os.Getenv("BSD_ES_OUT"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	w := bufio.NewWriter(out)
	defer w.Flush()
	files, _ := filepath.Glob(filepath.Join(dir, "*.dump"))
	sort.Strings(files)
	for _, p := range files {
		kind := ""
		for _, k := range []string{kindPrefix, kindPeer, kindRouter, kindL3VPN, kindFlowSpec} {
			if strings.Contains(filepath.Base(p), "."+k+".") {
				kind = k
			}
		}
		if kind == "" {
			continue
		}
		fh, err := os.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		r := bufio.NewReaderSize(fh, 1<<20)
		for {
			d, err := readDump(r)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			b := &esBatch{}
			e.appendDocs(b, kind, d.value, now)
			for _, doc := range b.docs {
				w.Write(doc)
			}
		}
		fh.Close()
	}
}

// BenchmarkESDocs : unicast_prefix add 줄 하나 -> 문서 (이름 파일 200 줄, next_hop 은 이름 없음)
func BenchmarkESDocs(b *testing.B) {
	e := testES()
	m := map[string]string{}
	for i := 0; i < 200; i++ {
		m[fmt.Sprintf("192.0.2.%d", i)] = fmt.Sprintf("node-%d", i)
	}
	e.names.Store(&esNames{m: m})
	e.filter.Store(&esFilter{localAS: map[string]bool{"64500": true}, mode: "none", keep: 0.01})
	line := tsvLine(32, map[int]string{0: "add", 1: "5", 4: "192.0.2.1", 7: "198.51.100.7", 8: "64501", 9: esTS, 10: "203.0.113.0", 11: "24",
		12: "1", 13: "igp", 14: " 64501 64502 64503", 15: "3", 16: "64503", 17: "2001:db8::7", 21: "64501:1 64501:2", 29: "1", 30: "0"})
	var v []byte
	v = append(v, "V: 1.7\nT: unicast_prefix\n\n"...)
	for i := 0; i < 100; i++ {
		v = append(v, line+"\n"...)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.appendDocs(&esBatch{}, kindPrefix, v, esNow)
	}
	b.ReportMetric(float64(b.N*100)/b.Elapsed().Seconds(), "rows/s")
}

// FuzzESDoc : 아무 줄이나 넣어도 죽지 않고, 나온 문서는 늘 올바른 JSON
func FuzzESDoc(f *testing.F) {
	f.Add(tsvLine(32, map[int]string{0: "add", 8: "64500", 9: esTS, 10: "203.0.113.0", 11: "24"}), uint8(0))
	f.Add(tsvLine(43, map[int]string{0: "add", 8: "64500", 26: "1e3"}), uint8(4))
	f.Add("up\t\xff\"\\\x01", uint8(1))
	kinds := []string{kindPrefix, kindPeer, kindRouter, kindL3VPN, kindFlowSpec}
	e := testES()
	e.filter.Store(&esFilter{localAS: map[string]bool{"64500": true}, mode: "routers", keep: 0.5})
	f.Fuzz(func(t *testing.T, line string, k uint8) {
		b := &esBatch{}
		e.appendDocs(b, kinds[int(k)%len(kinds)], []byte("V: 1.7\n\n"+line), esNow)
		for _, d := range b.docs {
			act, doc, ok := strings.Cut(string(d), "\n")
			if !ok || !json.Valid([]byte(act)) || !json.Valid([]byte(strings.TrimSuffix(doc, "\n"))) {
				t.Fatalf("bad doc %q", d)
			}
		}
	})
}
