// SPDX-License-Identifier: Apache-2.0

// TCP 스트림 (stream.go) 시험 : 스냅숏 -> snapshot_end -> 실시간, del 줄 origin, 느린 소비자 끊기, 스냅숏 줄 = Kafka 줄
package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"
	"unique"
)

// ---- BMP 메시지 만들기 (시험용) ----

func bmpWrap(typ byte, body []byte) []byte {
	b := []byte{3, 0, 0, 0, 0, typ}
	binary.BigEndian.PutUint32(b[1:5], uint32(6+len(body)))
	return append(b, body...)
}

// perPeerHdr : IPv4 global peer, pre-policy, 4 바이트 AS
func perPeerHdr(peer string, as uint32) []byte {
	h := make([]byte, 42)
	a := netip.MustParseAddr(peer).As4()
	copy(h[22:26], a[:])
	binary.BigEndian.PutUint32(h[26:30], as)
	copy(h[30:34], a[:])
	binary.BigEndian.PutUint32(h[34:38], 1793160000)
	return h
}

func nlriBytes(ps []string) []byte {
	var b []byte
	for _, s := range ps {
		p := netip.MustParsePrefix(s)
		a := p.Addr().As4()
		b = append(append(b, byte(p.Bits())), a[:(p.Bits()+7)/8]...)
	}
	return b
}

// routeMonMsg : Route Monitoring (UPDATE : 지울 것, AS_PATH, 넣을 것)
func routeMonMsg(peer string, as uint32, del []string, path []uint32, add []string) []byte {
	var attr []byte
	if len(add) > 0 {
		seg := []byte{2, byte(len(path))}
		for _, n := range path {
			seg = binary.BigEndian.AppendUint32(seg, n)
		}
		attr = append(attr, 0x40, 1, 1, 0)
		attr = append(append(attr, 0x40, 2, byte(len(seg))), seg...)
		attr = append(attr, 0x40, 3, 4, 192, 0, 2, 9)
	}
	w := nlriBytes(del)
	body := binary.BigEndian.AppendUint16(nil, uint16(len(w)))
	body = append(body, w...)
	body = binary.BigEndian.AppendUint16(body, uint16(len(attr)))
	body = append(append(body, attr...), nlriBytes(add)...)
	m := []byte(strings.Repeat("\xff", 16))
	m = binary.BigEndian.AppendUint16(m, uint16(19+len(body)))
	m = append(append(m, 2), body...)
	return bmpWrap(bmpRouteMon, append(perPeerHdr(peer, as), m...))
}

func initMsg(name string) []byte {
	return bmpWrap(bmpInit, append([]byte{0, 2, 0, byte(len(name))}, name...))
}

// ---- 시험 ----

// readUntil : 줄을 읽어 모음 (stop 으로 시작하는 줄까지, 없으면 실패)
func readUntil(t *testing.T, sc *bufio.Scanner, conn net.Conn, stop string) []string {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var got []string
	for sc.Scan() {
		got = append(got, sc.Text())
		if strings.HasPrefix(sc.Text(), stop) {
			return got
		}
	}
	t.Fatalf("no %q line, got %q (%v)", stop, got, sc.Err())
	return nil
}

// 스냅숏 = router init + peer up + 경로 add (seq 0), 그 뒤 실시간 줄 (del 은 origin_as 를 채움, Kafka 줄은 그대로)
func TestStreamSnapshotLive(t *testing.T) {
	c := ribCollector("x")
	now := time.Now()
	c.handle("192.0.2.1", "", initMsg("r1"), now)
	c.handle("192.0.2.1", "", routeMonMsg("198.51.100.1", 64496, nil, []uint32{64496, 64497}, []string{"203.0.113.0/24", "203.0.113.128/25"}), now)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h, err := startStream(ctx, "127.0.0.1:0", nil, c, "openbmp.test", 1)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", h.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write([]byte("views=in-pre\n"))
	sc := bufio.NewScanner(conn)
	got := readUntil(t, sc, conn, "stream\tsnapshot_end")
	if len(got) != 6 || !strings.HasPrefix(got[0], "stream\thello\t") || !strings.HasPrefix(got[1], "openbmp.test.router\tinit\t0\tr1\t") ||
		!strings.HasPrefix(got[2], "openbmp.test.peer\tup\t0\t") || got[5] != "stream\tsnapshot_end\t4" {
		t.Fatalf("snapshot %q", got)
	}
	for _, l := range got[3:5] {
		f := strings.Split(l, "\t")
		if f[0] != "openbmp.test.unicast_prefix" || f[1] != "add" || f[2] != "0" || f[17] != "64497" || strings.TrimSpace(f[15]) != "64496 64497" {
			t.Fatalf("route row %q", f)
		}
	}

	// 실시간 : del (origin 채움), 새 라우터 (스냅숏 뒤에 생김)
	out := c.handle("192.0.2.1", "", routeMonMsg("198.51.100.1", 64496, []string{"203.0.113.0/24"}, nil, nil), now)
	if kf := strings.Split(strings.SplitN(string(out[0].value), "\n\n", 2)[1], "\t"); kf[0] != "del" || kf[16] != "" {
		t.Fatalf("kafka del row changed %q", kf)
	}
	c.handle("192.0.2.2", "", initMsg("r2"), now)
	c.handle("192.0.2.2", "", routeMonMsg("198.51.100.2", 64498, nil, []uint32{64498}, []string{"198.51.100.0/24"}), now)
	got = readUntil(t, sc, conn, "openbmp.test.unicast_prefix\tadd")
	if len(got) != 3 {
		t.Fatalf("live %q", got)
	}
	if f := strings.Split(got[0], "\t"); f[1] != "del" || f[11] != "203.0.113.0" || f[17] != "64497" {
		t.Fatalf("live del %q", f)
	}
	if !strings.HasPrefix(got[1], "openbmp.test.router\tinit\t") {
		t.Fatalf("live router %q", got[1])
	}
	if st := h.statsInfo(); len(st.Consumers) != 1 || st.Consumers[0].Phase != "live" || st.Consumers[0].SnapshotRows != 4 {
		t.Fatalf("stats %+v", st)
	}
}

// 버퍼가 차면 그 소비자만 끊음 (push 는 기다리지 않음)
func TestStreamSlowConsumer(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	h := &streamHub{bufMax: 10, closed: map[string]int64{}}
	s := &streamSub{hub: h, conn: a, wake: make(chan struct{}, 1), done: make(chan struct{})}
	h.subs.Store(&[]*streamSub{s})
	s.push(streamChunkQ{b: []byte("12345"), rows: 1})
	s.push(streamChunkQ{b: []byte("123456"), rows: 1})
	select {
	case <-s.done:
	case <-time.After(2 * time.Second):
		t.Fatal("not closed")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed["slow"] != 1 || len(*h.subs.Load()) != 0 {
		t.Fatalf("closed %v subs %d", h.closed, len(*h.subs.Load()))
	}
}

// 라우팅 테이블에서 만든 줄 = UPDATE 로 만든 줄 (seq, 시각, 줄 해시 밖 모든 칸)
func TestStreamSnapRowSame(t *testing.T) {
	var a attrs
	a.setPath([]asSeg{{typ: 2, asns: []uint32{64496, 64497}}, {typ: 1, asns: []uint32{64498, 64499}}})
	a.nextHop, a.origin, a.med, a.localPref, a.community, a.clusterList = "192.0.2.9", "igp", 5, 100, "64496:1", "192.0.2.7 "
	rp := rowPeer{routerHash: "r", routerIP: "192.0.2.1", peerHash: "p", peerIP: "198.51.100.1", peerAS: 64496, ts: "t", prePolicy: true, adjRibIn: true}
	p := prefix{addr: netip.MustParseAddr("203.0.113.0"), length: 24}
	var e rowEnc
	e.reset(false, false, &rp, &a)
	want := strings.Split(string(e.row(nil, 7, p, true)), "\t")
	x := snapRoute{pfx: p, rt: route{a: unique.Make(attrOf(&a, true)), t: 1793160000}, view: viewInPre}
	got := strings.Split(string(snapRow(&e, nil, &rp, 0, &x)), "\t")
	if len(got) != len(want) {
		t.Fatalf("fields %d %d", len(got), len(want))
	}
	for i := range want {
		if i != 1 && i != 9 && want[i] != got[i] {
			t.Fatalf("field %d : %q != %q", i, got[i], want[i])
		}
	}
	if pathCount(" (64500 64501) 64496 {64498,64499} [64502]") != 2 {
		t.Fatal("pathCount")
	}
}

// 스냅숏 줄 만들기 속도 (경로 하나) : go test -bench StreamSnapRow -run x
func BenchmarkStreamSnapRow(b *testing.B) {
	var a attrs
	a.setPath([]asSeg{{typ: 2, asns: []uint32{64496, 64497, 64498, 64499}}})
	a.nextHop, a.origin, a.community, a.localPref = "192.0.2.9", "igp", "64496:1 64496:2 64496:3", 100
	rp := rowPeer{routerHash: "r", routerIP: "192.0.2.1", peerHash: "p", peerIP: "198.51.100.1", peerAS: 64496}
	x := snapRoute{pfx: prefix{addr: netip.MustParseAddr("203.0.113.0"), length: 24}, rt: route{a: unique.Make(attrOf(&a, true)), t: 1793160000}}
	var e rowEnc
	var buf []byte
	b.ReportAllocs()
	for b.Loop() {
		buf = snapRow(&e, buf[:0], &rp, 0, &x)
	}
	b.SetBytes(int64(len(buf)))
}
