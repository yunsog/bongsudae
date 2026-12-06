// SPDX-License-Identifier: Apache-2.0

// Elasticsearch 문서 : openbmp 줄 하나 -> 문서 하나 (0.5.0~, docs/elastic.md 2 장)
//
// 문서 꼴은 그 전에 Kafka 를 읽어 ES 에 쓰던 소비자 (Python) 와 같게 맞춤 = 이미 있는 index / 화면이 그대로 씀.
// 칸 번호는 docs/kafka.md 의 각 토픽 표. 줄을 나누는 법 / 숫자로 못 읽으면 문서를 버리는 것까지 그 소비자와 같음.
//
//	unicast_prefix / peer / router -> <index>-<날짜>        (예 bmp-2026-11-28)
//	l3vpn                          -> <index>vpn-<날짜>
//	flowspec                       -> <index>flowspec-<날짜>
//
// 날짜 = 문서 timestamp (BMP 시각, UTC) 의 날짜.
package main

import (
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
)

const (
	esTimePast   = 6 * time.Hour   // BMP 시각이 이보다 오래면 이상 (지금 시각을 씀)
	esTimeFuture = 5 * time.Minute // 이보다 미래면 이상
)

// esFilter : iBGP 거르기와 샘플 (설정 elastic.local_as / ibgp / ibgp_routers / ibgp_skip_between / sample_keep, reload 로 바뀜)
type esFilter struct {
	localAS     map[string]bool // 우리 AS (10 진 글자). peer AS 가 이 중 하나면 iBGP. 비면 iBGP 를 가리지 않음
	mode        string          // iBGP 줄 : all (모두 저장) | none (저장 안 함) | routers (routers 의 라우터만)
	routers     map[string]bool // mode = routers 일 때 iBGP 를 저장할 라우터
	skipBetween map[string]bool // 라우터와 peer 가 둘 다 이 목록이면 iBGP 를 저장 안 함 (예 route reflector 끼리)
	keep        float64         // 샘플 프리픽스를 남기는 비율 (0.01 = 1 %)
}

// esLocRIBPeer : Loc-RIB 의 peer 주소 (RFC 9069 : 0). BGP 세션이 아니라 라우터가 고른 결과라 iBGP 로 보지 않음
func esLocRIBPeer(peerIP string) bool { return peerIP == "0.0.0.0" || peerIP == "::" }

// skip : 이 peer 의 줄을 버리는가 (unicast_prefix / peer 줄). eBGP 와 Loc-RIB 는 늘 저장, iBGP 는 설정대로
func (f *esFilter) skip(router, peerIP, asn string) bool {
	if !f.localAS[asn] || esLocRIBPeer(peerIP) {
		return false
	}
	if f.skipBetween[router] && f.skipBetween[peerIP] {
		return true
	}
	switch f.mode {
	case "none":
		return true
	case "routers":
		return !f.routers[router]
	}
	return false
}

// ---- JSON 쓰기 (칸 순서를 정해 두고 append 로 : map + encoding/json 보다 빠르고 순서가 늘 같음) ----

type esJW struct {
	b     []byte
	first bool
}

func (w *esJW) key(k string) {
	if w.first {
		w.first = false
	} else {
		w.b = append(w.b, ',')
	}
	w.b = appendJSONStr(w.b, k)
	w.b = append(w.b, ':')
}

func (w *esJW) str(k, v string) { w.key(k); w.b = appendJSONStr(w.b, v) }
func (w *esJW) num(k string, v int64) {
	w.key(k)
	w.b = strconv.AppendInt(w.b, v, 10)
}
func (w *esJW) flag(k string, v bool) { w.key(k); w.b = strconv.AppendBool(w.b, v) }
func (w *esJW) float(k string, v float64) {
	w.key(k)
	w.b = appendPyFloat(w.b, v)
}

// (JSON 문자열은 jsonrow.go 의 appendJSONStr)

// appendPyFloat : 소수 (Python json 과 같은 꼴 : 정수 값은 "1250000.0", 아주 크면 "1e+16")
// 새 날짜 index 에서 ES 가 칸 형을 처음 문서로 정할 때 long 이 아니라 float 가 되게
func appendPyFloat(b []byte, v float64) []byte {
	if math.IsInf(v, 0) || math.IsNaN(v) {
		return append(b, '0')
	}
	if v == math.Trunc(v) && math.Abs(v) < 1e16 {
		return append(strconv.AppendFloat(b, v, 'f', -1, 64), '.', '0')
	}
	return strconv.AppendFloat(b, v, 'g', -1, 64)
}

// ---- 시각 ----

// esTime : openbmp 시각 ("2026-11-28 01:02:03.456789", UTC) -> "2026-11-28T01:02:03.456+00:00" (밀리초, 버림).
// 못 읽거나 6 시간보다 오래 / 5 분보다 미래면 지금 시각과 false
func esTime(ts string, now time.Time) (string, bool) {
	t, err := time.Parse("2006-01-02 15:04:05.999999999", ts)
	ok := err == nil
	if ok {
		d := t.Sub(now)
		ok = d >= -esTimePast && d <= esTimeFuture
	}
	if !ok {
		t = now
	}
	return t.UTC().Format("2006-01-02T15:04:05.000") + "+00:00", ok
}

// ---- 줄 -> 문서 ----

// esDocCtx : 문서 하나를 만들 때 쓰는 것 (묶음마다 한 번 읽음)
type esDocCtx struct {
	f      *esFilter
	names  *esNames
	sample map[string]bool
	now    time.Time
	bad    int // 시각이 이상한 문서 수
}

func (x *esDocCtx) name(ip string) string { return x.names.lookup(ip) }

func (x *esDocCtx) time(ts string) string {
	s, ok := esTime(ts, x.now)
	if !ok {
		x.bad++
	}
	return s
}

// atoiOr0 : 빈칸이면 0, 숫자가 아니면 ok = false (그 문서를 버림 : Python int() 의 ValueError 와 같음)
func atoiOr0(s string) (int64, bool) {
	if s == "" {
		return 0, true
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

// intLoose : 숫자 (앞의 - 허용) 이면 그 값, 아니면 0 (못 읽어도 문서는 남김)
func intLoose(s string) int64 {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// appendDocs : 메시지 하나 (openbmp 머리 + 줄들) 의 줄마다 문서를 b 에
func (e *esOut) appendDocs(b *esBatch, kind string, value []byte, now time.Time) {
	x := esDocCtx{f: e.filter.Load(), names: e.names.Load(), sample: *e.sample.Load(), now: now}
	body := string(value) // 한 번 복사 (줄을 나눈 칸을 문자열로 씀)
	if i := strings.Index(body, "\n\n"); i >= 0 {
		body = body[i+2:]
	}
	for _, line := range strings.Split(body, "\n") {
		if line == "" {
			continue
		}
		w := esJW{b: make([]byte, 0, 640), first: true}
		w.b = append(w.b, '{')
		var suffix string
		ok := false
		switch kind {
		case kindPrefix:
			ok = x.prefixDoc(&w, line)
		case kindPeer:
			ok = x.peerDoc(&w, line)
		case kindRouter:
			ok = x.routerDoc(&w, line)
		case kindL3VPN:
			ok, suffix = x.vpnDoc(&w, line), "vpn"
		case kindFlowSpec:
			ok, suffix = x.flowDoc(&w, line), "flowspec"
		}
		if !ok {
			continue
		}
		w.b = append(w.b, '}', '\n')
		b.docs = append(b.docs, e.withAction(suffix, w.b))
	}
	e.badtime.Add(int64(x.bad))
}

// withAction : "{"index":{"_index":"bmp-2026-11-28"}}\n" + 문서. 날짜는 문서의 "timestamp" 값 앞 10 글자
func (e *esOut) withAction(suffix string, doc []byte) []byte {
	date := "1970-01-01"
	if i := strings.Index(string(doc), `"timestamp":"`); i >= 0 && i+13+10 <= len(doc) {
		date = string(doc[i+13 : i+23])
	}
	out := make([]byte, 0, len(doc)+64)
	out = append(out, `{"index":{"_index":`...)
	out = appendJSONStr(out, e.index+suffix+"-"+date)
	out = append(out, "}}\n"...)
	return append(out, doc...)
}

// prefixDoc : unicast_prefix 줄 (32 칸, 끝 칸이 비면 31 칸)
func (x *esDocCtx) prefixDoc(w *esJW, line string) bool {
	f := strings.Split(strings.TrimSpace(line), "\t")
	if len(f) < 31 || x.f.skip(f[4], f[7], f[8]) {
		return false
	}
	prefix := f[10] + "/" + f[11]
	if x.sample[prefix] && rand.Float64() >= x.f.keep {
		return false
	}
	asn, err := strconv.ParseInt(f[8], 10, 64)
	if err != nil {
		return false
	}
	ts := x.time(f[9])
	w.str("action", f[0])
	w.str("router", x.name(f[4]))
	w.str("peer_ip", x.name(f[7]))
	w.num("peer_asn", asn)
	w.str("timestamp", ts)
	w.str("@timestamp", ts)
	w.str("prefix", prefix)
	w.flag("is_ipv4", f[12] == "1")
	if f[0] == "del" {
		w.flag("is_pre_policy", f[29] == "1")
		w.flag("is_adj_in", f[30] == "1")
		return true
	}
	count, ok1 := atoiOr0(f[15])
	med, ok2 := atoiOr0(f[18])
	if !ok1 || !ok2 {
		return false
	}
	w.str("origin", f[13])
	w.str("as_path", f[14])
	w.num("as_path_count", count)
	w.str("origin_as", f[16])
	w.str("next_hop", x.name(f[17]))
	w.num("med", med)
	w.str("community_list", f[21])
	w.str("ext_community_list", f[22])
	w.flag("is_pre_policy", f[29] == "1")
	w.flag("is_adj_in", f[30] == "1")
	large := ""
	if len(f) > 31 {
		large = f[31]
	}
	w.str("large_community_list", large)
	if x.f.localAS[f[8]] { // 우리 AS 의 peer (iBGP, Loc-RIB) : 그 안에서만 뜻이 있는 속성
		lp, ok := atoiOr0(f[19])
		if !ok {
			return false
		}
		w.num("local_pref", lp)
		w.str("cluster_list", f[23])
		w.str("originator_id", x.name(f[26]))
	}
	return true
}

// peerDoc : peer 줄 (up / down 만)
func (x *esDocCtx) peerDoc(w *esJW, line string) bool {
	f := strings.Split(strings.Trim(line, "\r\n"), "\t")
	if len(f) < 27 || (f[0] != "up" && f[0] != "down") {
		return false
	}
	router, peerIP, asnText := f[6], f[9], f[8]
	if x.f.skip(router, peerIP, asnText) {
		return false
	}
	asn, err := strconv.ParseInt(asnText, 10, 64)
	if err != nil {
		return false
	}
	ts := x.time(f[7])
	w.str("action", "peer_"+f[0])
	w.str("router", x.name(router))
	w.str("peer_ip", x.name(peerIP))
	w.num("peer_asn", asn)
	w.str("timestamp", ts)
	w.str("@timestamp", ts)
	w.flag("is_pre_policy", f[26] == "1")
	if f[0] == "down" {
		w.str("reason", f[24]+" (bmp "+f[21]+", bgp "+f[22]+"/"+f[23]+")")
	}
	return true
}

// routerDoc : router 줄 (init / term 만)
func (x *esDocCtx) routerDoc(w *esJW, line string) bool {
	f := strings.Split(strings.Trim(line, "\r\n"), "\t")
	if len(f) < 11 || (f[0] != "init" && f[0] != "term") {
		return false
	}
	ts := x.time(f[10])
	w.str("action", "router_"+f[0])
	w.str("router", x.name(f[4]))
	w.str("timestamp", ts)
	w.str("@timestamp", ts)
	if f[0] == "term" {
		w.str("reason", f[7]+" (term "+f[6]+")")
	}
	return true
}

// routeBase : l3vpn / flowspec 의 앞 칸. peer_asn 을 못 읽으면 false
func (x *esDocCtx) routeBase(w *esJW, f []string, family string) bool {
	asn, err := strconv.ParseInt(f[8], 10, 64)
	if err != nil {
		return false
	}
	ts := x.time(f[9])
	w.str("action", f[0])
	w.str("router", x.name(f[4]))
	w.str("peer_ip", x.name(f[7]))
	w.num("peer_asn", asn)
	w.str("timestamp", ts)
	w.str("@timestamp", ts)
	w.str("family", family)
	return true
}

// vpnDoc : l3vpn 줄 (34 칸, VPNv4 + VPNv6)
func (x *esDocCtx) vpnDoc(w *esJW, line string) bool {
	f := strings.Split(strings.Trim(line, "\r\n"), "\t")
	if len(f) < 33 || (f[0] != "add" && f[0] != "del") {
		return false
	}
	v4 := f[12] == "1"
	family := "vpnv6"
	if v4 {
		family = "vpnv4"
	}
	if !x.routeBase(w, f, family) {
		return false
	}
	w.str("rd", f[31])
	w.num("rd_type", intLoose(f[32]))
	w.str("prefix", f[10]+"/"+f[11])
	w.flag("is_ipv4", v4)
	w.num("path_id", intLoose(f[27]))
	w.flag("is_pre_policy", f[29] == "1")
	w.flag("is_adj_in", f[30] == "1")
	if f[28] != "" {
		w.str("labels", f[28])
	}
	if f[0] != "add" {
		return true
	}
	w.str("origin", f[13])
	w.str("as_path", strings.TrimSpace(f[14]))
	w.num("as_path_count", intLoose(f[15]))
	w.str("origin_as", f[16])
	w.str("next_hop", x.name(f[17]))
	w.num("med", intLoose(f[18]))
	w.num("local_pref", intLoose(f[19]))
	w.str("community_list", f[21])
	w.str("ext_community_list", f[22])
	w.str("cluster_list", f[23])
	orig := ""
	if f[26] != "" {
		orig = x.name(f[26])
	}
	w.str("originator_id", orig)
	large := ""
	if len(f) > 33 {
		large = f[33]
	}
	w.str("large_community_list", large)
	return true
}

// esFlowParts : flowspec 칸 13 ~ 25 의 이름 (빈칸은 문서에 넣지 않음)
var esFlowParts = [...]string{"dst_prefix", "src_prefix", "protocol", "port", "dst_port", "src_port", "icmp_type", "icmp_code",
	"tcp_flags", "packet_length", "dscp", "fragment", "flow_label"}

// flowDoc : flowspec 줄 (43 칸)
func (x *esDocCtx) flowDoc(w *esJW, line string) bool {
	f := strings.Split(strings.Trim(line, "\r\n"), "\t")
	if len(f) < 43 || (f[0] != "add" && f[0] != "del") {
		return false
	}
	v4 := f[10] == "1"
	family := "ipv6-flowspec"
	switch {
	case f[11] != "" && v4:
		family = "vpnv4-flowspec"
	case f[11] != "":
		family = "vpnv6-flowspec"
	case v4:
		family = "ipv4-flowspec"
	}
	rate := 0.0
	if f[26] != "" {
		var err error
		if rate, err = strconv.ParseFloat(f[26], 64); err != nil {
			return false
		}
	}
	if !x.routeBase(w, f, family) {
		return false
	}
	w.flag("is_ipv4", v4)
	w.str("rule", f[12])
	w.num("path_id", intLoose(f[40]))
	w.flag("is_pre_policy", f[41] == "1")
	w.flag("is_adj_in", f[42] == "1")
	if f[11] != "" {
		w.str("rd", f[11])
	}
	for i, k := range esFlowParts {
		if v := f[13+i]; v != "" {
			w.str(k, v)
		}
	}
	if f[26] != "" {
		w.float("traffic_rate", rate) // 바이트/초, 0 = drop
	}
	if f[27] != "" {
		w.str("traffic_action", f[27])
	}
	if f[28] != "" {
		w.str("redirect", f[28])
	}
	if f[29] != "" {
		w.num("traffic_marking", intLoose(f[29]))
	}
	if f[0] != "add" {
		return true
	}
	w.str("origin", f[30])
	w.str("as_path", strings.TrimSpace(f[31]))
	w.num("as_path_count", intLoose(f[32]))
	w.str("origin_as", f[33])
	nh := ""
	if f[34] != "" {
		nh = x.name(f[34])
	}
	w.str("next_hop", nh)
	w.num("med", intLoose(f[35]))
	w.num("local_pref", intLoose(f[36]))
	w.str("community_list", f[37])
	w.str("ext_community_list", f[38])
	w.str("large_community_list", f[39])
	return true
}
